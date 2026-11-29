/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.fluss.flink.lake;

import org.apache.fluss.client.admin.DvAdmin;
import org.apache.fluss.client.initializer.NoStoppingOffsetsInitializer;
import org.apache.fluss.client.initializer.OffsetsInitializer;
import org.apache.fluss.client.metadata.LakeIndexHistory;
import org.apache.fluss.client.metadata.LakeSnapshot;
import org.apache.fluss.client.table.scanner.batch.dv.DvPinnedViews;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.exception.LakeTableSnapshotNotExistException;
import org.apache.fluss.flink.lake.split.DvBucketSplit;
import org.apache.fluss.flink.lake.split.LakeSnapshotAndFlussLogSplit;
import org.apache.fluss.flink.lake.split.LakeSnapshotSplit;
import org.apache.fluss.flink.sink.testutils.TestAdminAdapter;
import org.apache.fluss.flink.source.split.SourceSplitBase;
import org.apache.fluss.lake.source.LakeSource;
import org.apache.fluss.lake.source.LakeSplit;
import org.apache.fluss.lake.source.TestingLakeSource;
import org.apache.fluss.lake.source.TestingLakeSplit;
import org.apache.fluss.metadata.PartitionInfo;
import org.apache.fluss.metadata.ResolvedPartitionSpec;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.rpc.messages.GetDvSnapshotRequest;
import org.apache.fluss.rpc.messages.GetDvSnapshotResponse;
import org.apache.fluss.types.DataTypes;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Stream;

import static org.apache.fluss.client.table.scanner.log.LogScanner.EARLIEST_OFFSET;
import static org.apache.fluss.utils.PartitionUtils.HISTORICAL_PARTITION_VALUE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests lake and log split planning for partitioned tables and tables with deletion vectors. */
class LakeSplitGeneratorTest {

    /** Table-level bucket count, kept different from the per-partition counts used below. */
    private static final int TABLE_LEVEL_BUCKET_COUNT = 3;

    private static final long TABLE_ID = 1L;
    private static final PartitionInfo ACTIVE = partition(10L, "20260916");
    private static final PartitionInfo HISTORICAL = partition(20L, HISTORICAL_PARTITION_VALUE);
    private static final TablePath TABLE_PATH = TablePath.of("test_db", "test_table");
    private static final int BUCKET_COUNT = 3;

    /**
     * Builds a {@link LakeSplitGenerator} for a partitioned primary-key table (schema: a INT, b
     * STRING, c STRING; PK a+c) whose single partition "p" has {@code partitionBucketCount}
     * enumerated buckets and a single lake split landing in {@code lakeSplitBucket}.
     */
    private static LakeSplitGenerator createGenerator(int partitionBucketCount, int lakeSplitBucket)
            throws Exception {
        TablePath tablePath = TablePath.of("db", "pk_table");
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(
                                Schema.newBuilder()
                                        .column("a", DataTypes.INT())
                                        .column("b", DataTypes.STRING())
                                        .column("c", DataTypes.STRING())
                                        .primaryKey("a", "c")
                                        .build())
                        .distributedBy(TABLE_LEVEL_BUCKET_COUNT, "a")
                        .partitionedBy("c")
                        .build();
        TableInfo tableInfo = TableInfo.of(tablePath, 1L, 1, descriptor, null, 1L, 1L);

        LakeSplit lakeSplit = new TestingLakeSplit(lakeSplitBucket, Collections.singletonList("p"));
        LakeSource<LakeSplit> lakeSource =
                TestingLakeSource.fromSplits(Collections.singletonList(lakeSplit));
        TestAdminAdapter admin =
                new TestAdminAdapter() {
                    @Override
                    public CompletableFuture<LakeSnapshot> getReadableLakeSnapshot(
                            TablePath ignored) {
                        return CompletableFuture.completedFuture(
                                new LakeSnapshot(1L, new HashMap<>()));
                    }
                };
        OffsetsInitializer.BucketOffsetsRetriever retriever = new ZeroOffsetsRetriever();

        // the partition "p" carries its own bucket count (so an out-of-range lake bucket can be
        // detected against the enumerated range [0, partitionBucketCount))
        PartitionInfo partitionInfo =
                new PartitionInfo(
                        7L,
                        ResolvedPartitionSpec.fromPartitionName(tableInfo.getPartitionKeys(), "p"),
                        null,
                        partitionBucketCount);

        return new LakeSplitGenerator(
                tableInfo,
                admin,
                lakeSource,
                retriever,
                OffsetsInitializer.latest(),
                partitionBucketCount,
                () -> Collections.singleton(partitionInfo));
    }

    private static class ZeroOffsetsRetriever implements OffsetsInitializer.BucketOffsetsRetriever {

        @Override
        public Map<Integer, Long> latestOffsets(String partitionName, Collection<Integer> buckets) {
            return zeroOffsets(buckets);
        }

        @Override
        public Map<Integer, Long> earliestOffsets(
                String partitionName, Collection<Integer> buckets) {
            return zeroOffsets(buckets);
        }

        @Override
        public Map<Integer, Long> offsetsFromTimestamp(
                String partitionName, Collection<Integer> buckets, long timestamp) {
            return zeroOffsets(buckets);
        }

        private static Map<Integer, Long> zeroOffsets(Collection<Integer> buckets) {
            Map<Integer, Long> offsets = new HashMap<>();
            for (Integer bucket : buckets) {
                offsets.put(bucket, 0L);
            }
            return offsets;
        }
    }

    @Test
    void testPrimaryKeyOutOfRangeLakeBucketFailsLoud() throws Exception {
        // lake split lands in bucket 5, which is outside [0, 2)
        LakeSplitGenerator generator = createGenerator(2, 5);
        assertThatThrownBy(generator::generateHybridLakeFlussSplits)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("outside the enumerated range")
                .hasMessageContaining("refusing to generate union-read splits");
    }

    @Test
    void testPrimaryKeyInRangeLakeBucketSucceeds() throws Exception {
        // lake split lands in bucket 1, which is within [0, 4)
        int partitionBucketCount = 4;
        LakeSplitGenerator generator = createGenerator(partitionBucketCount, 1);

        // no out-of-range bucket: generation succeeds and produces one hybrid lake+log split per
        // bucket of the partition's enumerated range [0, partitionBucketCount)
        List<SourceSplitBase> splits = generator.generateHybridLakeFlussSplits();
        assertThat(partitionBucketCount).isNotEqualTo(TABLE_LEVEL_BUCKET_COUNT);
        assertThat(splits).isNotNull().hasSize(partitionBucketCount);
        for (int bucket = 0; bucket < partitionBucketCount; bucket++) {
            SourceSplitBase split = splits.get(bucket);
            assertThat(split).isInstanceOf(LakeSnapshotAndFlussLogSplit.class);
            assertThat(split.getPartitionName()).isEqualTo("p");
            assertThat(split.getTableBucket().getPartitionId()).isEqualTo(7L);
            assertThat(split.getTableBucket().getBucket()).isEqualTo(bucket);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testPrunedLakePartitionRetainsCommittedLogOffsets(boolean primaryKey) throws Exception {
        TablePath path = TablePath.of("db", "pruned_partition");
        Schema.Builder schema =
                Schema.newBuilder().column("id", DataTypes.INT()).column("day", DataTypes.STRING());
        if (primaryKey) {
            schema.primaryKey("id", "day");
        }
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(schema.build())
                        .partitionedBy("day")
                        .distributedBy(2, "id")
                        .build();
        TableInfo info = TableInfo.of(path, 1L, 1, descriptor, null, 1L, 1L);
        PartitionInfo partition =
                new PartitionInfo(
                        7L,
                        ResolvedPartitionSpec.fromPartitionName(info.getPartitionKeys(), "p"),
                        null,
                        2);
        TestAdminAdapter admin =
                new TestAdminAdapter() {
                    @Override
                    public CompletableFuture<LakeSnapshot> getReadableLakeSnapshot(
                            TablePath ignored) {
                        // Bucket 0 is tiered through offset 100. Bucket 1 has not been tiered.
                        return CompletableFuture.completedFuture(
                                new LakeSnapshot(
                                        1L,
                                        Collections.singletonMap(
                                                new TableBucket(1L, 7L, 0), 100L)));
                    }
                };
        OffsetsInitializer.BucketOffsetsRetriever retriever =
                new ZeroOffsetsRetriever() {
                    @Override
                    public Map<Integer, Long> latestOffsets(
                            String partitionName, Collection<Integer> buckets) {
                        Map<Integer, Long> offsets = new HashMap<>();
                        offsets.put(0, 110L);
                        offsets.put(1, 20L);
                        return offsets;
                    }
                };
        LakeSplitGenerator generator =
                new LakeSplitGenerator(
                        info,
                        admin,
                        // A pushed-down predicate has pruned every lake split of this partition.
                        TestingLakeSource.fromSplits(Collections.emptyList()),
                        retriever,
                        OffsetsInitializer.latest(),
                        2,
                        () -> Collections.singleton(partition));

        List<SourceSplitBase> splits = generator.generateHybridLakeFlussSplits();

        assertThat(splits).hasSize(2);
        assertThat(splits.get(0).getTableBucket()).isEqualTo(new TableBucket(1L, 7L, 0));
        assertThat(splits.get(1).getTableBucket()).isEqualTo(new TableBucket(1L, 7L, 1));
        assertThat(splits)
                .extracting(
                        split ->
                                primaryKey
                                        ? ((LakeSnapshotAndFlussLogSplit) split).getStartingOffset()
                                        : split.asLogSplit().getStartingOffset())
                .containsExactly(100L, EARLIEST_OFFSET);
        assertThat(splits)
                .extracting(
                        split ->
                                primaryKey
                                        ? ((LakeSnapshotAndFlussLogSplit) split)
                                                .getStoppingOffset()
                                                .get()
                                        : split.asLogSplit().getStoppingOffset().get())
                .containsExactly(110L, 20L);
    }

    private static Stream<Arguments> historicalPartitionCases() {
        return Stream.of(
                Arguments.of("primary-key table with lake splits", true, true),
                Arguments.of("primary-key table with all lake splits pruned", true, false),
                Arguments.of("log table with lake splits", false, true),
                Arguments.of("log table with all lake splits pruned", false, false));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("historicalPartitionCases")
    void testHistoricalPartitionSplits(
            String description, boolean primaryKey, boolean hasLakeSplits) throws Exception {
        Map<TableBucket, Long> offsets = new HashMap<>();
        for (int bucket = 0; bucket < 2; bucket++) {
            offsets.put(new TableBucket(TABLE_ID, ACTIVE.getPartitionId(), bucket), 100L);
        }
        // Historical bucket 0 resumes at its tiered offset; bucket 1 starts from earliest.
        offsets.put(new TableBucket(TABLE_ID, HISTORICAL.getPartitionId(), 0), 50L);
        // Partition predicates may prune every lake split without changing the log offsets.
        List<SourceSplitBase> splits =
                generateSplits(
                        primaryKey,
                        hasLakeSplits
                                ? Arrays.asList(
                                        ACTIVE,
                                        partition(1L, "20240101"),
                                        partition(2L, "20240102"))
                                : Collections.emptyList(),
                        offsets);

        // Both table types retain four log subscriptions. Log tables also have six independent
        // lake splits; primary-key tables group the lake splits with the corresponding logs.
        boolean hasIndependentLakeSplits = !primaryKey && hasLakeSplits;
        assertThat(splits).hasSize(hasIndependentLakeSplits ? 10 : 4);
        assertThat(splits)
                .filteredOn(split -> !(split instanceof LakeSnapshotSplit))
                .extracting(SourceSplitBase::getTableBucket)
                .containsExactlyInAnyOrder(
                        new TableBucket(TABLE_ID, ACTIVE.getPartitionId(), 0),
                        new TableBucket(TABLE_ID, ACTIVE.getPartitionId(), 1),
                        new TableBucket(TABLE_ID, HISTORICAL.getPartitionId(), 0),
                        new TableBucket(TABLE_ID, HISTORICAL.getPartitionId(), 1));
        if (hasIndependentLakeSplits) {
            assertThat(splits)
                    .filteredOn(split -> split instanceof LakeSnapshotSplit)
                    .extracting(SourceSplitBase::getPartitionName)
                    .containsExactlyInAnyOrder(
                            ACTIVE.getPartitionName(),
                            ACTIVE.getPartitionName(),
                            "20240101",
                            "20240101",
                            "20240102",
                            "20240102");
        }
        for (SourceSplitBase split : splits) {
            if (split instanceof LakeSnapshotSplit) {
                continue;
            }
            long expectedOffset = offsets.getOrDefault(split.getTableBucket(), EARLIEST_OFFSET);
            if (!primaryKey) {
                assertThat(split.isLogSplit()).isTrue();
                assertThat(split.asLogSplit().getStartingOffset()).isEqualTo(expectedOffset);
                continue;
            }
            assertThat(split).isInstanceOf(LakeSnapshotAndFlussLogSplit.class);
            LakeSnapshotAndFlussLogSplit hybrid = (LakeSnapshotAndFlussLogSplit) split;
            assertThat(hybrid.getStartingOffset()).isEqualTo(expectedOffset);
            assertThat(hybrid.isLakeSplitFinished()).isEqualTo(!hasLakeSplits);
            if (!hasLakeSplits) {
                assertThat(hybrid.getLakeSplits()).isNull();
                continue;
            }
            assertThat(hybrid.getLakeSplits())
                    .allSatisfy(
                            lakeSplit ->
                                    assertThat(lakeSplit.bucket())
                                            .isEqualTo(split.getTableBucket().getBucket()));
            if (HISTORICAL_PARTITION_VALUE.equals(split.getPartitionName())) {
                assertThat(hybrid.getLakeSplits())
                        .extracting(LakeSplit::partition)
                        .containsExactlyInAnyOrder(
                                Collections.singletonList("20240101"),
                                Collections.singletonList("20240102"));
            } else {
                assertThat(hybrid.getLakeSplits())
                        .extracting(LakeSplit::partition)
                        .containsExactly(Collections.singletonList(ACTIVE.getPartitionName()));
            }
        }
    }

    private List<SourceSplitBase> generateSplits(
            boolean primaryKey, List<PartitionInfo> lakePartitions, Map<TableBucket, Long> offsets)
            throws Exception {
        TablePath tablePath = TablePath.of("db", "historical");
        Schema.Builder schemaBuilder =
                Schema.newBuilder().column("id", DataTypes.INT()).column("dt", DataTypes.STRING());
        if (primaryKey) {
            schemaBuilder.primaryKey("id", "dt");
        }
        TableInfo tableInfo =
                TableInfo.of(
                        tablePath,
                        TABLE_ID,
                        0,
                        TableDescriptor.builder()
                                .schema(schemaBuilder.build())
                                .distributedBy(2, "id")
                                .partitionedBy("dt")
                                .build(),
                        null,
                        0,
                        0);
        TestAdminAdapter admin =
                new TestAdminAdapter() {
                    @Override
                    public CompletableFuture<LakeSnapshot> getReadableLakeSnapshot(
                            TablePath ignored) {
                        return CompletableFuture.completedFuture(new LakeSnapshot(1L, offsets));
                    }
                };
        LakeSplitGenerator generator =
                new LakeSplitGenerator(
                        tableInfo,
                        admin,
                        new TestingLakeSource(2, lakePartitions),
                        new ZeroOffsetsRetriever(),
                        new NoStoppingOffsetsInitializer(),
                        2,
                        () -> new HashSet<>(Arrays.asList(ACTIVE, HISTORICAL)));
        return generator.generateHybridLakeFlussSplits();
    }

    private static PartitionInfo partition(long id, String value) {
        return new PartitionInfo(
                id, ResolvedPartitionSpec.fromPartitionValue("dt", value), null, 2);
    }

    /**
     * Planning pins one view per bucket under one pin id and reads each bucket through it; the
     * coordinator's readable snapshot is read once.
     */
    @Test
    void testEveryBucketIsReadThroughTheViewItsLeaderPinned() throws Exception {
        Map<TableBucket, Long> lakeOffsets = new HashMap<>();
        for (int b = 0; b < BUCKET_COUNT; b++) {
            lakeOffsets.put(new TableBucket(TABLE_ID, b), 100L * (b + 1));
        }
        TestAdmin admin = new TestAdmin(lakeOffsets, Collections.emptyMap());
        LakeSplitGenerator generator = createGenerator(true, false, admin, Collections.emptyMap());

        List<SourceSplitBase> splits = generator.generateHybridLakeFlussSplits();

        assertThat(admin.dvRequests)
                .hasSize(BUCKET_COUNT)
                .allSatisfy(
                        request -> {
                            assertThat(request.isPin()).isTrue();
                            assertThat(request.hasReadableSnapshotId()).isFalse();
                            assertThat(request.hasWaitForLatest()).isFalse();
                            assertThat(request.getPinId())
                                    .isEqualTo(admin.dvRequests.get(0).getPinId());
                        });
        DvPinnedViews views = generator.pinnedViews();
        assertThat(views).isNotNull();
        assertThat(views.pinId()).isEqualTo(admin.dvRequests.get(0).getPinId());
        assertThat(splits).hasSize(BUCKET_COUNT);
        for (int b = 0; b < BUCKET_COUNT; b++) {
            DvBucketSplit split = findDvSplitForBucket(splits, b);
            assertThat(split.getPinId()).isEqualTo(views.pinId());
            assertThat(split.getFileGroup()).isEqualTo(DvBucketSplit.WHOLE_BUCKET);
            assertThat(split.getSnapshotId()).isEqualTo(1L);
            assertThat(split.getSnapshotLogOffset()).isEqualTo(100L * (b + 1));
            assertThat(split.getMaskLogEndOffset()).isEqualTo(TestAdmin.cutOf(b));
            assertThat(split.getLakeSplits()).hasSize(1);
            assertThat(split.readsLog()).isTrue();
            assertThat(split.getMaskState()).isNull();
        }
        assertThat(admin.lakeSnapshotRequests).isEqualTo(1);

        views.release();
        assertThat(admin.dvRequests.subList(BUCKET_COUNT, admin.dvRequests.size()))
                .hasSize(BUCKET_COUNT)
                .allMatch(GetDvSnapshotRequest::isRelease);
    }

    /** Pins go out in parallel, at most {@link DvPinnedViews#MAX_CONCURRENT_REQUESTS} at a time. */
    @Test
    void testPlanningPinsBucketsWithBoundedConcurrency() throws Exception {
        int buckets = 256;
        Map<TableBucket, Long> lakeOffsets = new HashMap<>();
        for (int b = 0; b < buckets; b++) {
            lakeOffsets.put(new TableBucket(TABLE_ID, b), 1_000L);
        }
        TestAdmin admin = new TestAdmin(lakeOffsets, Collections.emptyMap());
        admin.responseDelayMs = 20;
        // two lake files per bucket, each a split of its own
        List<LakeSplit> lakeSplits = new ArrayList<>();
        for (int b = 0; b < buckets; b++) {
            lakeSplits.add(new TestingLakeSplit(b, Collections.emptyList()));
            lakeSplits.add(new TestingLakeSplit(b, Collections.emptyList()));
        }
        LakeSplitGenerator generator =
                new LakeSplitGenerator(
                        createTableInfo(true, false),
                        admin,
                        TestingLakeSource.fromSplits(lakeSplits),
                        new ZeroOffsetsRetriever(),
                        OffsetsInitializer.latest(),
                        buckets,
                        Collections::emptySet);

        List<SourceSplitBase> splits = generator.generateHybridLakeFlussSplits();

        // a split per lake file, and one for each bucket's log
        assertThat(splits).hasSize(3 * buckets).allMatch(split -> split instanceof DvBucketSplit);
        assertThat(admin.dvRequests).hasSize(buckets);
        assertThat(admin.maxInFlight.get())
                .isGreaterThan(1)
                .isLessThanOrEqualTo(DvPinnedViews.MAX_CONCURRENT_REQUESTS);
        assertThat(admin.lakeSnapshotRequests).isEqualTo(1);
    }

    /**
     * A bucket with several lake files is read by a split per file and one for its log, all through
     * the bucket's view. A bucket whose view has neither lake files nor log has no split.
     */
    @Test
    void testBucketsAreSplitPerLakeFile() throws Exception {
        Map<TableBucket, Long> lakeOffsets = new HashMap<>();
        lakeOffsets.put(new TableBucket(TABLE_ID, 0), 100L);
        lakeOffsets.put(new TableBucket(TABLE_ID, 1), 200L);
        lakeOffsets.put(new TableBucket(TABLE_ID, 2), TestAdmin.cutOf(2));
        TestAdmin admin = new TestAdmin(lakeOffsets, Collections.emptyMap());
        List<LakeSplit> lakeSplits = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            lakeSplits.add(new TestingLakeSplit(0, Collections.emptyList()));
        }
        lakeSplits.add(new TestingLakeSplit(1, Collections.emptyList()));
        LakeSplitGenerator generator =
                new LakeSplitGenerator(
                        createTableInfo(true, false),
                        admin,
                        TestingLakeSource.fromSplits(lakeSplits),
                        new ZeroOffsetsRetriever(),
                        OffsetsInitializer.latest(),
                        BUCKET_COUNT,
                        Collections::emptySet);

        List<SourceSplitBase> splits = generator.generateHybridLakeFlussSplits();

        List<DvBucketSplit> bucket0 = new ArrayList<>();
        for (SourceSplitBase split : splits) {
            if (split.getTableBucket().getBucket() == 0) {
                bucket0.add((DvBucketSplit) split);
            }
        }
        assertThat(bucket0)
                .extracting(DvBucketSplit::getFileGroup)
                .containsExactly(0, 1, 2, DvBucketSplit.BUCKET_LOG);
        assertThat(bucket0).extracting(DvBucketSplit::lakeSplitCount).containsExactly(1, 1, 1, 0);
        assertThat(bucket0)
                .allMatch(split -> split.getMaskLogEndOffset() == TestAdmin.cutOf(0))
                .extracting(SourceSplitBase::splitId)
                .doesNotHaveDuplicates();
        DvBucketSplit bucket1 = findDvSplitForBucket(splits, 1);
        assertThat(bucket1.readsWholeBucket()).isTrue();
        assertThat(bucket1.lakeSplitCount()).isEqualTo(1);
        assertThat(splits).noneMatch(split -> split.getTableBucket().getBucket() == 2);
    }

    /** Nothing tiered yet: the leaders' views are of the empty lake, the whole log masked. */
    @Test
    void testDvReadOfEmptyLake() throws Exception {
        TestAdmin admin = new TestAdmin(Collections.emptyMap(), Collections.emptyMap());
        admin.noLakeSnapshot = true;

        List<SourceSplitBase> splits =
                createGenerator(true, false, admin, Collections.emptyMap())
                        .generateHybridLakeFlussSplits();

        assertThat(splits).hasSize(BUCKET_COUNT).allMatch(split -> split instanceof DvBucketSplit);
        for (SourceSplitBase split : splits) {
            DvBucketSplit dvSplit = (DvBucketSplit) split;
            assertThat(dvSplit.getSnapshotId()).isEqualTo(-1L);
            assertThat(dvSplit.getSnapshotLogOffset()).isZero();
            assertThat(dvSplit.getLakeSplits()).isNull();
        }
        assertThat(admin.dvRequests).hasSize(BUCKET_COUNT);
    }

    @Test
    void testStreamingReadOfDvTableFallsBackToFlussSplits() throws Exception {
        Map<TableBucket, Long> lakeOffsets = new HashMap<>();
        lakeOffsets.put(new TableBucket(TABLE_ID, 0), 100L);
        TestAdmin admin = new TestAdmin(lakeOffsets, Collections.emptyMap());

        LakeSplitGenerator generator =
                createGenerator(true, admin, new NoStoppingOffsetsInitializer());

        // Masks serve bounded reads only; a streaming read uses the KV snapshot and changelog.
        assertThat(generator.generateHybridLakeFlussSplits()).isNull();
        assertThat(admin.lakeSnapshotRequests).isZero();
        assertThat(admin.dvRequests).isEmpty();

        // Without deletion vectors a streaming read still gets hybrid lake and log splits.
        LakeSplitGenerator noDv = createGenerator(false, admin, new NoStoppingOffsetsInitializer());
        assertThat(noDv.generateHybridLakeFlussSplits()).isNotNull();
    }

    @Test
    void testDvDisabled() throws Exception {
        Map<TableBucket, Long> lakeOffsets = new HashMap<>();
        lakeOffsets.put(new TableBucket(TABLE_ID, 0), 100L);

        Map<Integer, Long> stoppingOffsets = new HashMap<>();
        stoppingOffsets.put(0, 200L);
        stoppingOffsets.put(1, 200L);
        stoppingOffsets.put(2, 200L);

        TestAdmin admin = new TestAdmin(lakeOffsets, stoppingOffsets);

        LakeSplitGenerator generator = createGenerator(false, false, admin, stoppingOffsets);
        List<SourceSplitBase> splits = generator.generateHybridLakeFlussSplits();

        assertThat(splits).isNotNull();
        assertThat(splits).noneMatch(split -> split instanceof DvBucketSplit);
        assertThat(admin.dvRequests).isEmpty();
    }

    @Test
    void testDvEnabledPartitionedTable() throws Exception {
        long partition1Id = 1001L;
        long partition2Id = 1002L;

        Map<TableBucket, Long> lakeOffsets = new HashMap<>();
        lakeOffsets.put(new TableBucket(TABLE_ID, partition1Id, 0), 100L);
        lakeOffsets.put(new TableBucket(TABLE_ID, partition1Id, 1), 200L);
        lakeOffsets.put(new TableBucket(TABLE_ID, partition2Id, 0), 50L);
        lakeOffsets.put(new TableBucket(TABLE_ID, partition2Id, 1), 60L);
        lakeOffsets.put(new TableBucket(TABLE_ID, partition1Id, 2), 70L);
        lakeOffsets.put(new TableBucket(TABLE_ID, partition2Id, 2), 30L);

        List<PartitionInfo> partitionInfos = new ArrayList<>();
        partitionInfos.add(
                new PartitionInfo(
                        partition1Id,
                        new ResolvedPartitionSpec(
                                Collections.singletonList("dt"),
                                Collections.singletonList("2025-01-01")),
                        null,
                        BUCKET_COUNT));
        partitionInfos.add(
                new PartitionInfo(
                        partition2Id,
                        new ResolvedPartitionSpec(
                                Collections.singletonList("dt"),
                                Collections.singletonList("2025-01-02")),
                        null,
                        BUCKET_COUNT));
        TestAdmin admin = new TestAdmin(lakeOffsets, Collections.emptyMap());
        // bucket 2 of each partition has its lake files and no log after them
        admin.emptyBuckets.add(2);

        LakeSplitGenerator generator =
                createPartitionedGenerator(true, admin, partitionInfos, BUCKET_COUNT);
        List<SourceSplitBase> splits = generator.generateHybridLakeFlussSplits();

        assertThat(admin.dvRequests).hasSize(2 * BUCKET_COUNT);
        assertThat(splits).hasSize(6).allMatch(split -> split instanceof DvBucketSplit);
        DvBucketSplit p1b0 = (DvBucketSplit) only(splitsOf(splits, partition1Id, 0));
        assertThat(p1b0.getPartitionName()).isEqualTo("2025-01-01");
        assertThat(p1b0.getSnapshotLogOffset()).isEqualTo(100L);
        assertThat(p1b0.getMaskLogEndOffset()).isEqualTo(TestAdmin.cutOf(0));
        assertThat(p1b0.getLakeSplits())
                .singleElement()
                .satisfies(
                        lakeSplit ->
                                assertThat(lakeSplit.partition()).containsExactly("2025-01-01"));
        DvBucketSplit p2b1 = (DvBucketSplit) only(splitsOf(splits, partition2Id, 1));
        assertThat(p2b1.getSnapshotLogOffset()).isEqualTo(60L);
        DvBucketSplit p1b2 = (DvBucketSplit) only(splitsOf(splits, partition1Id, 2));
        assertThat(p1b2.lakeSplitCount()).isEqualTo(1);
        assertThat(p1b2.getMaskLogEndOffset()).isEqualTo(p1b2.getSnapshotLogOffset());
    }

    /**
     * The lake files of a partition dropped from Fluss but still in the readable snapshot are read
     * as lake-only splits, and its buckets are not pinned. The live partition reads with masks.
     */
    @Test
    void testDvEnabledPartitionedTableWithDroppedPartition() throws Exception {
        long droppedId = 1000L;
        long liveId = 1001L;
        Map<TableBucket, Long> lakeOffsets = new HashMap<>();
        lakeOffsets.put(new TableBucket(TABLE_ID, droppedId, 0), 100L);
        lakeOffsets.put(new TableBucket(TABLE_ID, droppedId, 1), 80L);
        lakeOffsets.put(new TableBucket(TABLE_ID, liveId, 0), 50L);
        lakeOffsets.put(new TableBucket(TABLE_ID, liveId, 1), 60L);
        lakeOffsets.put(new TableBucket(TABLE_ID, liveId, 2), 30L);
        PartitionInfo dropped =
                new PartitionInfo(
                        droppedId,
                        new ResolvedPartitionSpec(
                                Collections.singletonList("dt"),
                                Collections.singletonList("2025-01-01")),
                        null,
                        BUCKET_COUNT);
        PartitionInfo live =
                new PartitionInfo(
                        liveId,
                        new ResolvedPartitionSpec(
                                Collections.singletonList("dt"),
                                Collections.singletonList("2025-01-02")),
                        null,
                        BUCKET_COUNT);
        TestAdmin admin = new TestAdmin(lakeOffsets, Collections.emptyMap());
        admin.emptyBuckets.add(2);
        // The lake still has both partitions; Fluss only the live one.
        LakeSplitGenerator generator =
                new LakeSplitGenerator(
                        createTableInfo(true, true),
                        admin,
                        new TestingLakeSource(BUCKET_COUNT, Arrays.asList(dropped, live)),
                        new ZeroOffsetsRetriever(),
                        OffsetsInitializer.latest(),
                        BUCKET_COUNT,
                        () -> Collections.singleton(live));

        List<SourceSplitBase> splits = generator.generateHybridLakeFlussSplits();

        assertThat(admin.dvRequests)
                .hasSize(BUCKET_COUNT)
                .allMatch(request -> request.getPartitionId() == liveId);
        List<SourceSplitBase> droppedSplits = new ArrayList<>();
        for (SourceSplitBase split : splits) {
            if ("2025-01-01".equals(split.getPartitionName())) {
                droppedSplits.add(split);
            }
        }
        assertThat(droppedSplits)
                .isNotEmpty()
                .allSatisfy(split -> assertThat(split).isInstanceOf(LakeSnapshotSplit.class));
        DvBucketSplit live0 = (DvBucketSplit) only(splitsOf(splits, liveId, 0));
        assertThat(live0.getSnapshotLogOffset()).isEqualTo(50L);
        assertThat(live0.getLakeSplits()).hasSize(1);
        assertThat(splitsOf(splits, liveId, 1)).singleElement().isInstanceOf(DvBucketSplit.class);
        assertThat(splitsOf(splits, liveId, 2)).singleElement().isInstanceOf(DvBucketSplit.class);
    }

    private static List<SourceSplitBase> splitsOf(
            List<SourceSplitBase> splits, long partitionId, int bucketId) {
        List<SourceSplitBase> out = new ArrayList<>();
        for (SourceSplitBase split : splits) {
            TableBucket tb = split.getTableBucket();
            if (tb.getBucket() == bucketId
                    && tb.getPartitionId() != null
                    && tb.getPartitionId() == partitionId) {
                out.add(split);
            }
        }
        return out;
    }

    private static SourceSplitBase only(List<SourceSplitBase> splits) {
        assertThat(splits).hasSize(1);
        return splits.get(0);
    }

    private static DvBucketSplit findDvSplitForBucket(List<SourceSplitBase> splits, int bucketId) {
        for (SourceSplitBase split : splits) {
            if (split.getTableBucket().getBucket() == bucketId && split instanceof DvBucketSplit) {
                return (DvBucketSplit) split;
            }
        }
        throw new IllegalStateException("No DvBucketSplit found for bucket " + bucketId);
    }

    private LakeSplitGenerator createGenerator(
            boolean dvEnabled,
            boolean isPartitioned,
            TestAdmin admin,
            Map<Integer, Long> stoppingOffsets) {
        return createGenerator(
                dvEnabled,
                isPartitioned,
                admin,
                stoppingOffsets,
                (partitionName, buckets, retriever) -> stoppingOffsets);
    }

    private LakeSplitGenerator createGenerator(
            boolean dvEnabled, TestAdmin admin, OffsetsInitializer stoppingInitializer) {
        return createGenerator(
                dvEnabled, false, admin, Collections.emptyMap(), stoppingInitializer);
    }

    private LakeSplitGenerator createGenerator(
            boolean dvEnabled,
            boolean isPartitioned,
            TestAdmin admin,
            Map<Integer, Long> stoppingOffsets,
            OffsetsInitializer stoppingInitializer) {
        TableInfo tableInfo = createTableInfo(dvEnabled, isPartitioned);
        List<PartitionInfo> partitions =
                Collections.singletonList(
                        new PartitionInfo(
                                0L,
                                new ResolvedPartitionSpec(
                                        Collections.emptyList(), Collections.emptyList()),
                                null,
                                BUCKET_COUNT));
        TestingLakeSource lakeSource = new TestingLakeSource(BUCKET_COUNT, partitions);

        OffsetsInitializer.BucketOffsetsRetriever retriever =
                new OffsetsInitializer.BucketOffsetsRetriever() {
                    @Override
                    public Map<Integer, Long> latestOffsets(
                            String partitionName, Collection<Integer> buckets) {
                        return stoppingOffsets;
                    }

                    @Override
                    public Map<Integer, Long> earliestOffsets(
                            String partitionName, Collection<Integer> buckets) {
                        return Collections.emptyMap();
                    }

                    @Override
                    public Map<Integer, Long> offsetsFromTimestamp(
                            String partitionName, Collection<Integer> buckets, long timestamp) {
                        return Collections.emptyMap();
                    }
                };

        return new LakeSplitGenerator(
                tableInfo,
                admin,
                lakeSource,
                retriever,
                stoppingInitializer,
                BUCKET_COUNT,
                () -> Collections.emptySet());
    }

    private LakeSplitGenerator createPartitionedGenerator(
            boolean dvEnabled,
            TestAdmin admin,
            List<PartitionInfo> partitionInfos,
            int bucketCount) {
        TableInfo tableInfo = createTableInfo(dvEnabled, true);
        TestingLakeSource lakeSource = new TestingLakeSource(bucketCount, partitionInfos);

        OffsetsInitializer stoppingInitializer =
                (partitionName, buckets, retriever) ->
                        admin.getStoppingOffsetsForPartition(partitionName);

        OffsetsInitializer.BucketOffsetsRetriever retriever =
                new OffsetsInitializer.BucketOffsetsRetriever() {
                    @Override
                    public Map<Integer, Long> latestOffsets(
                            String partitionName, Collection<Integer> buckets) {
                        return admin.getStoppingOffsetsForPartition(partitionName);
                    }

                    @Override
                    public Map<Integer, Long> earliestOffsets(
                            String partitionName, Collection<Integer> buckets) {
                        return Collections.emptyMap();
                    }

                    @Override
                    public Map<Integer, Long> offsetsFromTimestamp(
                            String partitionName, Collection<Integer> buckets, long timestamp) {
                        return Collections.emptyMap();
                    }
                };

        return new LakeSplitGenerator(
                tableInfo,
                admin,
                lakeSource,
                retriever,
                stoppingInitializer,
                bucketCount,
                () -> new HashSet<>(partitionInfos));
    }

    private static TableInfo createTableInfo(boolean dvEnabled, boolean isPartitioned) {
        Schema.Builder schemaBuilder =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("name", DataTypes.STRING());
        if (isPartitioned) {
            schemaBuilder.column("dt", DataTypes.STRING()).primaryKey("id", "dt");
        } else {
            schemaBuilder.primaryKey("id");
        }

        TableDescriptor.Builder descriptorBuilder =
                TableDescriptor.builder()
                        .schema(schemaBuilder.build())
                        .distributedBy(BUCKET_COUNT, "id")
                        .property(ConfigOptions.TABLE_DATALAKE_DELETION_VECTORS_ENABLED, dvEnabled);
        if (isPartitioned) {
            descriptorBuilder.partitionedBy("dt");
        }

        return TableInfo.of(
                TABLE_PATH,
                TABLE_ID,
                0,
                descriptorBuilder.build(),
                null,
                System.currentTimeMillis(),
                System.currentTimeMillis());
    }

    /**
     * A mock Admin whose leaders pin views of snapshot 1 (or of the empty lake) from each bucket's
     * lake offset up to {@link #cutOf}, and release them.
     */
    private static class TestAdmin extends TestAdminAdapter implements DvAdmin {
        private final Map<TableBucket, Long> lakeOffsets;
        @Nullable private final Map<Integer, Long> defaultStoppingOffsets;
        final List<GetDvSnapshotRequest> dvRequests =
                java.util.Collections.synchronizedList(new ArrayList<>());
        int lakeSnapshotRequests;
        // nothing tiered yet
        boolean noLakeSnapshot;
        // the buckets whose views end at their lake offset; a bucket of the lake source without a
        // lake offset has nothing tiered, so its lake files are not its own
        final java.util.Set<Integer> emptyBuckets = new java.util.HashSet<>();
        long responseDelayMs;
        final java.util.concurrent.atomic.AtomicInteger inFlight =
                new java.util.concurrent.atomic.AtomicInteger();
        final java.util.concurrent.atomic.AtomicInteger maxInFlight =
                new java.util.concurrent.atomic.AtomicInteger();

        TestAdmin(
                Map<TableBucket, Long> lakeOffsets,
                @Nullable Map<Integer, Long> defaultStoppingOffsets) {
            this.lakeOffsets = lakeOffsets;
            this.defaultStoppingOffsets = defaultStoppingOffsets;
        }

        static long cutOf(int bucket) {
            return 10_000L + bucket;
        }

        protected Map<Integer, Long> getStoppingOffsetsForPartition(String partitionName) {
            return defaultStoppingOffsets != null ? defaultStoppingOffsets : Collections.emptyMap();
        }

        @Override
        public CompletableFuture<LakeSnapshot> getReadableLakeSnapshot(TablePath tablePath) {
            lakeSnapshotRequests++;
            if (noLakeSnapshot) {
                CompletableFuture<LakeSnapshot> none = new CompletableFuture<>();
                none.completeExceptionally(new LakeTableSnapshotNotExistException("none"));
                return none;
            }
            return CompletableFuture.completedFuture(new LakeSnapshot(1L, lakeOffsets));
        }

        @Override
        public CompletableFuture<LakeIndexHistory> lakeIndexHistory(TablePath tablePath) {
            throw new UnsupportedOperationException();
        }

        @Override
        public CompletableFuture<LakeSnapshot> readableLakeSnapshot(TablePath tablePath) {
            return getReadableLakeSnapshot(tablePath);
        }

        @Override
        public CompletableFuture<GetDvSnapshotResponse> getDvSnapshot(
                TablePath tablePath, GetDvSnapshotRequest request) {
            dvRequests.add(request);
            if (request.hasRelease() && request.isRelease()) {
                return CompletableFuture.completedFuture(new GetDvSnapshotResponse());
            }
            TableBucket bucket =
                    new TableBucket(
                            request.getTableId(),
                            request.hasPartitionId() ? request.getPartitionId() : null,
                            request.getBucketId());
            long start = noLakeSnapshot ? 0L : lakeOffsets.getOrDefault(bucket, 0L);
            GetDvSnapshotResponse response =
                    new GetDvSnapshotResponse()
                            .setReadableSnapshotId(noLakeSnapshot ? -1L : 1L)
                            .setSnapshotStartOffset(start)
                            .setLogEndOffset(
                                    emptyBuckets.contains(request.getBucketId())
                                            ? start
                                            : cutOf(request.getBucketId()))
                            .setViewIdleTimeoutMs(300_000L);
            int now = inFlight.incrementAndGet();
            maxInFlight.accumulateAndGet(now, Math::max);
            return CompletableFuture.supplyAsync(
                    () -> {
                        try {
                            Thread.sleep(responseDelayMs);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                        inFlight.decrementAndGet();
                        return response;
                    });
        }
    }
}
