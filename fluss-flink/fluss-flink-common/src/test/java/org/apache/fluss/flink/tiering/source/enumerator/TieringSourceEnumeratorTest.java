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

package org.apache.fluss.flink.tiering.source.enumerator;

import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.client.admin.ListOffsetsResult;
import org.apache.fluss.client.admin.OffsetSpec;
import org.apache.fluss.client.metadata.KvSnapshots;
import org.apache.fluss.client.metadata.LakeSnapshot;
import org.apache.fluss.client.tiering.TieringCommitterInitContext;
import org.apache.fluss.client.tiering.TieringLogSplit;
import org.apache.fluss.client.tiering.TieringRowPosSplit;
import org.apache.fluss.client.tiering.TieringSnapshotSplit;
import org.apache.fluss.client.tiering.TieringSplit;
import org.apache.fluss.client.tiering.TieringSplitGenerator;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.LakeTableSnapshotNotExistException;
import org.apache.fluss.exception.NetworkException;
import org.apache.fluss.flink.sink.testutils.TestAdminAdapter;
import org.apache.fluss.flink.tiering.TestingLakeTieringFactory;
import org.apache.fluss.flink.tiering.TestingWriteResult;
import org.apache.fluss.flink.tiering.committer.TestingCommittable;
import org.apache.fluss.flink.tiering.event.FailedTieringEvent;
import org.apache.fluss.flink.tiering.event.FinishedTieringEvent;
import org.apache.fluss.flink.tiering.event.RowPosRequestEvent;
import org.apache.fluss.flink.tiering.event.TieringReachMaxDurationEvent;
import org.apache.fluss.flink.tiering.source.TieringTestBase;
import org.apache.fluss.flink.tiering.source.split.FlinkTieringSplit;
import org.apache.fluss.lake.committer.CommittedLakeSnapshot;
import org.apache.fluss.lake.committer.CommitterInitContext;
import org.apache.fluss.lake.committer.LakeCommitResult;
import org.apache.fluss.lake.committer.LakeCommitter.CommitContext;
import org.apache.fluss.lake.committer.PartitionMarkDoneCommitter;
import org.apache.fluss.lake.committer.SupportsPositionDeleteCommit;
import org.apache.fluss.lake.source.LakeSource;
import org.apache.fluss.lake.writer.LakeTieringFactory;
import org.apache.fluss.lake.writer.SupportsDeletionVectorTiering;
import org.apache.fluss.metadata.PartitionInfo;
import org.apache.fluss.metadata.ResolvedPartitionSpec;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableChange;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.rpc.messages.CommitLakeTableSnapshotRequest;
import org.apache.fluss.rpc.messages.GetDvSnapshotResponse;
import org.apache.fluss.rpc.messages.PbLakeTableOffsetForBucket;
import org.apache.fluss.rpc.messages.PbLakeTableSnapshotInfo;
import org.apache.fluss.utils.concurrent.FutureUtils;

import org.apache.flink.api.connector.source.SourceEvent;
import org.apache.flink.api.connector.source.SplitsAssignment;
import org.apache.flink.api.connector.source.mocks.MockSplitEnumeratorContext;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.util.FlinkRuntimeException;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nullable;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.apache.fluss.client.table.scanner.log.LogScanner.EARLIEST_OFFSET;
import static org.apache.fluss.config.ConfigOptions.TABLE_AUTO_PARTITION_NUM_PRECREATE;
import static org.apache.fluss.testutils.common.CommonTestUtils.retry;
import static org.apache.fluss.utils.PartitionUtils.HISTORICAL_PARTITION_VALUE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

/** Unit tests for {@link TieringSourceEnumerator} and {@link TieringSplitGenerator}. */
class TieringSourceEnumeratorTest extends TieringTestBase {

    private static Configuration flussConf;

    @BeforeAll
    protected static void beforeAll() {
        TieringTestBase.beforeAll();
        flussConf = new Configuration(clientConf);
    }

    @BeforeEach
    protected void beforeEach() throws Exception {
        super.beforeEach();
    }

    @ParameterizedTest
    @NullSource
    @ValueSource(strings = {"2026", HISTORICAL_PARTITION_VALUE})
    void testKvSnapshotsOnlyRequestedForUntieredBuckets(@Nullable String partitionName)
            throws Exception {
        boolean partitioned = partitionName != null;
        boolean historicalPartition = HISTORICAL_PARTITION_VALUE.equals(partitionName);
        long tableId = 1L;
        Long partitionId = partitioned ? 2L : null;
        TableInfo tableInfo =
                TableInfo.of(
                        defaultTablePath,
                        tableId,
                        1,
                        partitioned
                                ? DEFAULT_AUTO_PARTITIONED_PK_TABLE_DESCRIPTOR
                                : DEFAULT_PK_TABLE_DESCRIPTOR,
                        null,
                        0,
                        0);
        List<PartitionInfo> partitions =
                partitioned
                        ? Collections.singletonList(
                                new PartitionInfo(
                                        partitionId,
                                        ResolvedPartitionSpec.fromPartitionValue(
                                                "date", partitionName),
                                        null,
                                        DEFAULT_BUCKET_NUM))
                        : Collections.emptyList();
        Map<Integer, CompletableFuture<Long>> offsets = new HashMap<>();
        for (int bucket = 0; bucket < DEFAULT_BUCKET_NUM; bucket++) {
            offsets.put(bucket, CompletableFuture.completedFuture(0L));
        }
        ListOffsetsResult latestOffsets = new ListOffsetsResult(offsets);
        AtomicReference<LakeSnapshot> lakeSnapshot = new AtomicReference<>();
        AtomicReference<KvSnapshots> kvSnapshots =
                new AtomicReference<>(
                        new KvSnapshots(
                                tableId,
                                partitionId,
                                Collections.singletonMap(2, 1L),
                                Collections.singletonMap(2, 6L)));
        AtomicInteger kvSnapshotRequests = new AtomicInteger();
        Admin tieringAdmin =
                new TestAdminAdapter() {
                    @Override
                    public CompletableFuture<LakeSnapshot> getLatestLakeSnapshot(TablePath path) {
                        return lakeSnapshot.get() == null
                                ? FutureUtils.completedExceptionally(
                                        new LakeTableSnapshotNotExistException("No lake snapshot"))
                                : CompletableFuture.completedFuture(lakeSnapshot.get());
                    }

                    @Override
                    public ListOffsetsResult listOffsets(
                            TablePath path, Collection<Integer> buckets, OffsetSpec spec) {
                        return latestOffsets;
                    }

                    @Override
                    public ListOffsetsResult listOffsets(
                            TablePath path,
                            String partition,
                            Collection<Integer> buckets,
                            OffsetSpec spec) {
                        return latestOffsets;
                    }

                    @Override
                    public CompletableFuture<KvSnapshots> getLatestKvSnapshots(TablePath path) {
                        return getLatestKvSnapshots(path, null);
                    }

                    @Override
                    public CompletableFuture<KvSnapshots> getLatestKvSnapshots(
                            TablePath path, @Nullable String partition) {
                        assertThat(partition).isEqualTo(partitionName);
                        kvSnapshotRequests.incrementAndGet();
                        return CompletableFuture.completedFuture(kvSnapshots.get());
                    }
                };
        TieringSplitGenerator generator = new TieringSplitGenerator(tieringAdmin);

        assertThat(generator.generateTableSplits(tableInfo, partitions)).isEmpty();
        assertThat(kvSnapshotRequests).hasValue(0);

        TableBucket bucket0 = new TableBucket(tableId, partitionId, 0);
        TableBucket bucket1 = new TableBucket(tableId, partitionId, 1);
        TableBucket bucket2 = new TableBucket(tableId, partitionId, 2);
        Map<TableBucket, Long> committedOffsets = new HashMap<>();
        committedOffsets.put(bucket0, 0L);
        committedOffsets.put(bucket1, 10L);
        committedOffsets.put(bucket2, 12L);
        lakeSnapshot.set(new LakeSnapshot(1, committedOffsets));
        offsets.replaceAll((bucket, offset) -> CompletableFuture.completedFuture(10L));
        TieringLogSplit logSplit =
                new TieringLogSplit(defaultTablePath, bucket0, partitionName, 0, 10, 0);

        assertThat(generator.generateTableSplits(tableInfo, partitions)).containsExactly(logSplit);
        assertThat(kvSnapshotRequests).hasValue(0);

        committedOffsets.remove(bucket1);
        committedOffsets.remove(bucket2);
        lakeSnapshot.set(new LakeSnapshot(2, committedOffsets));
        TieringLogSplit bucket1LogSplit =
                new TieringLogSplit(
                        defaultTablePath, bucket1, partitionName, EARLIEST_OFFSET, 10, 0);
        TieringLogSplit bucket2LogSplit =
                new TieringLogSplit(
                        defaultTablePath, bucket2, partitionName, EARLIEST_OFFSET, 10, 0);
        TieringSplit untieredBucketSplit =
                historicalPartition
                        ? bucket2LogSplit
                        : new TieringSnapshotSplit(
                                defaultTablePath, bucket2, partitionName, 1, 6, 0);

        assertThat(generator.generateTableSplits(tableInfo, partitions))
                .containsExactly(logSplit, bucket1LogSplit, untieredBucketSplit);
        assertThat(kvSnapshotRequests).hasValue(historicalPartition ? 0 : 1);
        if (!historicalPartition) {
            kvSnapshots.set(
                    new KvSnapshots(
                            tableId, partitionId, Collections.emptyMap(), Collections.emptyMap()));
            assertThat(generator.generateTableSplits(tableInfo, partitions))
                    .containsExactly(logSplit, bucket1LogSplit, bucket2LogSplit);
            assertThat(kvSnapshotRequests).hasValue(2);

            kvSnapshots.set(null);
            assertThatThrownBy(() -> generator.generateTableSplits(tableInfo, partitions))
                    .isInstanceOf(IllegalStateException.class);

            kvSnapshots.set(
                    new KvSnapshots(
                            tableId,
                            partitionId,
                            Collections.singletonMap(2, 1L),
                            Collections.emptyMap()));
            assertThatThrownBy(() -> generator.generateTableSplits(tableInfo, partitions))
                    .isInstanceOf(IllegalStateException.class);
        }
    }

    /**
     * The rounds of a table with deletion vectors are planned at the buckets' leaders: from the
     * bucket's offset in the latest lake snapshot, or from 0 for a bucket the snapshot does not
     * have, up to the end the leader picked. Buckets with nothing past their start are not planned,
     * and a bucket whose leader has nothing to tier gets no split. Without a planner the rounds end
     * at the high watermark, as on a lake that merges by key.
     */
    @Test
    void testRoundsOfDeletionVectorTablesArePlannedAtTheirLeaders() throws Exception {
        TableInfo tableInfo = pkTableInfo(true);
        long tableId = tableInfo.getTableId();
        Map<Integer, CompletableFuture<Long>> offsets = new HashMap<>();
        for (int bucket = 0; bucket < DEFAULT_BUCKET_NUM; bucket++) {
            offsets.put(bucket, CompletableFuture.completedFuture(50L));
        }
        AtomicReference<LakeSnapshot> lakeSnapshot = new AtomicReference<>();
        Admin tieringAdmin =
                new TestAdminAdapter() {
                    @Override
                    public CompletableFuture<LakeSnapshot> getLatestLakeSnapshot(TablePath path) {
                        return lakeSnapshot.get() == null
                                ? FutureUtils.completedExceptionally(
                                        new LakeTableSnapshotNotExistException("No lake snapshot"))
                                : CompletableFuture.completedFuture(lakeSnapshot.get());
                    }

                    @Override
                    public ListOffsetsResult listOffsets(
                            TablePath path, Collection<Integer> buckets, OffsetSpec spec) {
                        return new ListOffsetsResult(offsets);
                    }
                };
        // {snapshot id, bucket, start} of each bucket planned
        List<List<Object>> planned = new ArrayList<>();
        TieringSplitGenerator generator =
                new TieringSplitGenerator(tieringAdmin, 20, 1 << 20) {
                    @Override
                    protected Map<TableBucket, GetDvSnapshotResponse> planRounds(
                            TablePath path, long snapshotId, Map<TableBucket, Long> starts) {
                        Map<TableBucket, GetDvSnapshotResponse> plans = new HashMap<>();
                        for (Map.Entry<TableBucket, Long> start : starts.entrySet()) {
                            int bucket = start.getKey().getBucket();
                            planned.add(Arrays.asList(snapshotId, bucket, start.getValue()));
                            // bucket 1's leader has nothing past the start; the others cap at 20
                            long end =
                                    bucket == 1
                                            ? start.getValue()
                                            : Math.min(start.getValue() + 20, 50);
                            plans.put(
                                    start.getKey(),
                                    new GetDvSnapshotResponse()
                                            .setRoundEndOffset(end)
                                            .setRoundCapped(end < 50));
                        }
                        return plans;
                    }
                };
        TablePath path = tableInfo.getTablePath();
        TableBucket bucket0 = new TableBucket(tableId, 0);
        TableBucket bucket1 = new TableBucket(tableId, 1);
        TableBucket bucket2 = new TableBucket(tableId, 2);

        // nothing tiered yet: every round starts at 0, on the empty lake
        assertThat(generator.generateTableSplits(tableInfo, Collections.emptyList()))
                .containsExactlyInAnyOrder(
                        TieringLogSplit.plannedRound(path, bucket0, null, 0, 20, -1, true),
                        TieringLogSplit.plannedRound(path, bucket2, null, 0, 20, -1, true));
        assertThat(planned)
                .containsExactlyInAnyOrder(
                        Arrays.asList(-1L, 0, 0L),
                        Arrays.asList(-1L, 1, 0L),
                        Arrays.asList(-1L, 2, 0L));

        // bucket 0 tiered up to its high watermark, bucket 1 to 40, bucket 2 not in the snapshot
        planned.clear();
        Map<TableBucket, Long> tiered = new HashMap<>();
        tiered.put(bucket0, 50L);
        tiered.put(bucket1, 40L);
        lakeSnapshot.set(new LakeSnapshot(7, tiered));
        assertThat(generator.generateTableSplits(tableInfo, Collections.emptyList()))
                .containsExactly(TieringLogSplit.plannedRound(path, bucket2, null, 0, 20, 7, true));
        assertThat(planned)
                .containsExactlyInAnyOrder(Arrays.asList(7L, 1, 40L), Arrays.asList(7L, 2, 0L));

        // without the caps the round of a bucket ends at its high watermark
        assertThat(
                        new TieringSplitGenerator(tieringAdmin)
                                .generateTableSplits(tableInfo, Collections.emptyList()))
                .containsExactlyInAnyOrder(
                        new TieringLogSplit(path, bucket1, null, 40, 50),
                        new TieringLogSplit(path, bucket2, null, EARLIEST_OFFSET, 50));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testPrimaryKeyTableWithNoSnapshotSplits(boolean markDoneEnabled) throws Throwable {
        TablePath tablePath = defaultTablePath;
        long tableId = createTable(tablePath, DEFAULT_PK_TABLE_DESCRIPTOR);
        int numSubtasks = 4;
        int expectNumberOfSplits = 3;
        Configuration tieringConfig = new Configuration();
        tieringConfig.set(ConfigOptions.LAKE_TIERING_PARTITION_MARK_DONE_ENABLED, markDoneEnabled);
        // test get snapshot split & log split and the assignment
        try (FlussMockSplitEnumeratorContext<FlinkTieringSplit> context =
                new FlussMockSplitEnumeratorContext<>(numSubtasks)) {
            TieringSourceEnumerator enumerator =
                    new TieringSourceEnumerator(
                            flussConf,
                            tieringConfig,
                            context,
                            new TestingLakeTieringFactory(),
                            500);

            enumerator.start();
            assertThat(context.getSplitsAssignmentSequence()).isEmpty();

            // register all readers
            registerReaderAndHandleSplitRequests(context, enumerator, numSubtasks, 0);

            // try to assign splits
            context.runPeriodicCallable(0);

            List<FlinkTieringSplit> actualAssignment = new ArrayList<>();
            context.getSplitsAssignmentSequence()
                    .forEach(a -> a.assignment().values().forEach(actualAssignment::addAll));

            // no split assignment for empty buckets
            assertThat(actualAssignment).isEmpty();

            // mock finished tiered this round, check second round
            context.getSplitsAssignmentSequence().clear();
            final Map<Integer, Long> bucketOffsetOfInitialWrite = new HashMap<>();
            for (int tableBucket = 0; tableBucket < DEFAULT_BUCKET_NUM; tableBucket++) {
                bucketOffsetOfInitialWrite.put(tableBucket, 0L);
            }
            // commit and notify this table tiering task finished
            coordinatorGateway
                    .commitLakeTableSnapshot(
                            genCommitLakeTableSnapshotRequest(
                                    tableId, null, 0, bucketOffsetOfInitialWrite))
                    .get();

            enumerator.handleSourceEvent(1, new FinishedTieringEvent(tableId));

            Map<Integer, Long> bucketOffsetOfSecondWrite =
                    upsertRow(tablePath, DEFAULT_PK_TABLE_DESCRIPTOR, 0, 10);
            triggerAndWaitSnapshot(tableId);

            // request tiering table splits
            for (int subtaskId = 0; subtaskId < 3; subtaskId++) {
                enumerator.handleSplitRequest(subtaskId, "localhost-" + subtaskId);
            }
            waitUntilTieringTableSplitAssignmentReady(context, DEFAULT_BUCKET_NUM, 500L);

            List<TieringSplit> expectedLogAssignment = new ArrayList<>();
            for (int tableBucket = 0; tableBucket < DEFAULT_BUCKET_NUM; tableBucket++) {
                expectedLogAssignment.add(
                        new TieringLogSplit(
                                tablePath,
                                new TableBucket(tableId, tableBucket),
                                null,
                                bucketOffsetOfInitialWrite.get(tableBucket),
                                bucketOffsetOfInitialWrite.get(tableBucket)
                                        + bucketOffsetOfSecondWrite.get(tableBucket),
                                expectNumberOfSplits));
            }
            List<FlinkTieringSplit> actualLogAssignment = new ArrayList<>();
            context.getSplitsAssignmentSequence()
                    .forEach(a -> a.assignment().values().forEach(actualLogAssignment::addAll));
            assertTieringSplitsMatch(actualLogAssignment, expectedLogAssignment);
        }
    }

    @Test
    void testPrimaryKeyTableWithSnapshotSplits() throws Throwable {
        TablePath tablePath = tableNames.tablePath(DEFAULT_DB, "tiering-test-pk-table");
        long tableId = createTable(tablePath, DEFAULT_PK_TABLE_DESCRIPTOR);
        int numSubtasks = 3;
        final Map<Integer, Long> bucketOffsetOfInitialWrite =
                upsertRow(tablePath, DEFAULT_PK_TABLE_DESCRIPTOR, 0, 10);
        long snapshotId = 0;
        triggerAndWaitSnapshot(tableId);

        int expectNumberOfSplits = 3;

        // test get snapshot split assignment
        try (FlussMockSplitEnumeratorContext<FlinkTieringSplit> context =
                new FlussMockSplitEnumeratorContext<>(numSubtasks)) {
            TieringSourceEnumerator enumerator = createTieringSourceEnumerator(flussConf, context);

            enumerator.start();
            assertThat(context.getSplitsAssignmentSequence()).isEmpty();

            // register all readers
            registerReaderAndHandleSplitRequests(context, enumerator, numSubtasks, 0);
            waitUntilTieringTableSplitAssignmentReady(context, DEFAULT_BUCKET_NUM, 3000L);

            List<TieringSplit> expectedSnapshotAssignment = new ArrayList<>();
            for (int tableBucket = 0; tableBucket < DEFAULT_BUCKET_NUM; tableBucket++) {
                expectedSnapshotAssignment.add(
                        new TieringSnapshotSplit(
                                tablePath,
                                new TableBucket(tableId, tableBucket),
                                null,
                                snapshotId,
                                bucketOffsetOfInitialWrite.get(tableBucket),
                                expectNumberOfSplits));
            }
            List<FlinkTieringSplit> actualAssignment = new ArrayList<>();
            context.getSplitsAssignmentSequence()
                    .forEach(a -> a.assignment().values().forEach(actualAssignment::addAll));
            assertTieringSplitsMatch(actualAssignment, expectedSnapshotAssignment);

            // mock finished tiered this round, check second round
            context.getSplitsAssignmentSequence().clear();
            final Map<Integer, Long> initialBucketOffsets = new HashMap<>();
            for (int tableBucket = 0; tableBucket < DEFAULT_BUCKET_NUM; tableBucket++) {
                initialBucketOffsets.put(tableBucket, EARLIEST_OFFSET);
            }
            // commit and notify this table tiering task finished
            coordinatorGateway
                    .commitLakeTableSnapshot(
                            genCommitLakeTableSnapshotRequest(
                                    tableId, null, 1, bucketOffsetOfInitialWrite))
                    .get();

            enumerator.handleSourceEvent(1, new FinishedTieringEvent(tableId));

            Map<Integer, Long> bucketOffsetOfSecondWrite =
                    upsertRow(tablePath, DEFAULT_PK_TABLE_DESCRIPTOR, 10, 20);
            triggerAndWaitSnapshot(tableId);

            // request tiering table splits
            for (int subtaskId = 0; subtaskId < 3; subtaskId++) {
                String hostName = "localhost-" + subtaskId;
                enumerator.handleSplitRequest(subtaskId, hostName);
            }

            // three log splits will be ready soon
            waitUntilTieringTableSplitAssignmentReady(context, DEFAULT_BUCKET_NUM, 500L);
            List<TieringSplit> expectedLogAssignment = new ArrayList<>();
            for (int tableBucket = 0; tableBucket < DEFAULT_BUCKET_NUM; tableBucket++) {
                expectedLogAssignment.add(
                        new TieringLogSplit(
                                tablePath,
                                new TableBucket(tableId, tableBucket),
                                null,
                                bucketOffsetOfInitialWrite.get(tableBucket),
                                bucketOffsetOfInitialWrite.get(tableBucket)
                                        + bucketOffsetOfSecondWrite.get(tableBucket),
                                expectNumberOfSplits));
            }
            List<FlinkTieringSplit> actualLogAssignment = new ArrayList<>();
            context.getSplitsAssignmentSequence()
                    .forEach(a -> a.assignment().values().forEach(actualLogAssignment::addAll));
            assertTieringSplitsMatch(actualLogAssignment, expectedLogAssignment);
        }
    }

    @Test
    void testLogTableSplits() throws Throwable {
        TablePath tablePath = tableNames.tablePath(DEFAULT_DB, "tiering-test-log-table");
        long tableId = createTable(tablePath, DEFAULT_LOG_TABLE_DESCRIPTOR);
        int numSubtasks = 4;
        int expectNumberOfSplits = 3;
        // test get log split and the assignment
        try (FlussMockSplitEnumeratorContext<FlinkTieringSplit> context =
                new FlussMockSplitEnumeratorContext<>(numSubtasks)) {
            TieringSourceEnumerator enumerator = createTieringSourceEnumerator(flussConf, context);

            enumerator.start();
            assertThat(context.getSplitsAssignmentSequence()).isEmpty();

            // register all readers
            registerReaderAndHandleSplitRequests(context, enumerator, numSubtasks, 0);

            // write one row to one bucket, keep the other buckets empty
            Map<Integer, Long> bucketOffsetOfFirstWrite =
                    appendRow(tablePath, DEFAULT_LOG_TABLE_DESCRIPTOR, 0, 1);

            // only non-empty buckets should generate splits
            waitUntilTieringTableSplitAssignmentReady(context, 1, 200L);
            List<TieringSplit> expectedAssignment = new ArrayList<>();
            for (int bucketId : bucketOffsetOfFirstWrite.keySet()) {
                expectedAssignment.add(
                        new TieringLogSplit(
                                tablePath,
                                new TableBucket(tableId, bucketId),
                                null,
                                EARLIEST_OFFSET,
                                bucketOffsetOfFirstWrite.get(bucketId),
                                bucketOffsetOfFirstWrite.size()));
            }
            List<FlinkTieringSplit> actualAssignment = new ArrayList<>();
            context.getSplitsAssignmentSequence()
                    .forEach(a -> a.assignment().values().forEach(actualAssignment::addAll));

            assertTieringSplitsMatch(actualAssignment, expectedAssignment);

            // mock finished tiered this round, check second round
            context.getSplitsAssignmentSequence().clear();
            final Map<Integer, Long> bucketOffsetOfInitialWrite = new HashMap<>();
            for (int tableBucket = 0; tableBucket < DEFAULT_BUCKET_NUM; tableBucket++) {
                bucketOffsetOfInitialWrite.put(
                        tableBucket, bucketOffsetOfFirstWrite.getOrDefault(tableBucket, 0L));
            }
            // commit and notify this table tiering task finished
            coordinatorGateway
                    .commitLakeTableSnapshot(
                            genCommitLakeTableSnapshotRequest(
                                    tableId, null, 0, bucketOffsetOfInitialWrite))
                    .get();
            enumerator.handleSourceEvent(1, new FinishedTieringEvent(tableId));

            // write rows to every bucket
            Map<Integer, Long> bucketOffsetOfSecondWrite =
                    appendRow(tablePath, DEFAULT_LOG_TABLE_DESCRIPTOR, 1, 10);

            // request tiering table splits
            for (int subtaskId = 0; subtaskId < numSubtasks; subtaskId++) {
                enumerator.handleSplitRequest(subtaskId, "localhost-" + subtaskId);
            }

            waitUntilTieringTableSplitAssignmentReady(context, DEFAULT_BUCKET_NUM, 500L);

            List<TieringSplit> expectedLogAssignment = new ArrayList<>();
            for (int tableBucket = 0; tableBucket < DEFAULT_BUCKET_NUM; tableBucket++) {
                expectedLogAssignment.add(
                        new TieringLogSplit(
                                tablePath,
                                new TableBucket(tableId, tableBucket),
                                null,
                                bucketOffsetOfInitialWrite.get(tableBucket),
                                bucketOffsetOfInitialWrite.get(tableBucket)
                                        + bucketOffsetOfSecondWrite.get(tableBucket),
                                expectNumberOfSplits));
            }
            List<FlinkTieringSplit> actualLogAssignment = new ArrayList<>();
            context.getSplitsAssignmentSequence()
                    .forEach(a -> a.assignment().values().forEach(actualLogAssignment::addAll));
            assertTieringSplitsMatch(actualLogAssignment, expectedLogAssignment);
        }
    }

    @Test
    void testPartitionedPrimaryKeyTable() throws Throwable {
        TablePath tablePath = tableNames.tablePath(DEFAULT_DB, "tiering-test-partitioned-pk-table");
        long tableId =
                createPartitionedTable(tablePath, DEFAULT_AUTO_PARTITIONED_PK_TABLE_DESCRIPTOR);
        Map<String, Long> partitionNameByIds =
                FLUSS_CLUSTER_EXTENSION.waitUntilPartitionsCreated(
                        tablePath, TABLE_AUTO_PARTITION_NUM_PRECREATE.defaultValue());

        int numSubtasks = 6;
        int expectNumberOfSplits = 6;
        Configuration tieringConfig = new Configuration();
        LakeTieringFactory<?, ?> factory = mock(LakeTieringFactory.class);
        when(factory.supportsPartitionMarkDone()).thenReturn(true);
        // test get snapshot split assignment
        try (FlussMockSplitEnumeratorContext<FlinkTieringSplit> context =
                        new FlussMockSplitEnumeratorContext<>(numSubtasks);
                TieringSourceEnumerator enumerator =
                        new TieringSourceEnumerator(
                                flussConf, tieringConfig, context, factory, 500)) {
            enumerator.start();
            assertThat(context.getSplitsAssignmentSequence()).isEmpty();

            // register all readers
            registerReaderAndHandleSplitRequests(context, enumerator, numSubtasks, 0);

            // try to assign splits
            context.runPeriodicCallable(0);

            List<FlinkTieringSplit> actualSnapshotAssignment = new ArrayList<>();
            for (SplitsAssignment<FlinkTieringSplit> splitsAssignment :
                    context.getSplitsAssignmentSequence()) {
                splitsAssignment.assignment().values().forEach(actualSnapshotAssignment::addAll);
            }

            // no snapshot split should be assigned for empty buckets
            assertThat(actualSnapshotAssignment).isEmpty();

            tieringConfig.set(ConfigOptions.LAKE_TIERING_PARTITION_MARK_DONE_ENABLED, true);
            enumerator.generateAndAssignSplits(Tuple3.of(tableId, 1L, tablePath), null);
            List<FlinkTieringSplit> maintenanceSplits = new ArrayList<>();
            context.getSplitsAssignmentSequence()
                    .forEach(a -> a.assignment().values().forEach(maintenanceSplits::addAll));
            assertThat(maintenanceSplits)
                    .singleElement()
                    .satisfies(
                            split -> {
                                assertThat(split.unwrap().getTableBucket().getTableId())
                                        .isEqualTo(tableId);
                                assertThat(split.unwrap().shouldSkipCurrentRound()).isTrue();
                            });
            assertValidTieringRound(maintenanceSplits);
            verify(factory).supportsPartitionMarkDone();
            verifyNoMoreInteractions(factory);
            tieringConfig.set(ConfigOptions.LAKE_TIERING_PARTITION_MARK_DONE_ENABLED, false);

            // mock finished tiered this round, check second round
            context.getSplitsAssignmentSequence().clear();
            long snapshotId = 1;
            final Map<Long, Map<Integer, Long>> bucketOffsetOfInitialWrite = new HashMap<>();
            for (Map.Entry<String, Long> partitionNameById : partitionNameByIds.entrySet()) {
                Map<Integer, Long> partitionBucketOffsetOfEarliest = new HashMap<>();
                Map<Integer, Long> partitionBucketOffsetOfInitialWrite = new HashMap<>();
                for (int tableBucket = 0; tableBucket < DEFAULT_BUCKET_NUM; tableBucket++) {
                    partitionBucketOffsetOfEarliest.put(tableBucket, EARLIEST_OFFSET);
                    partitionBucketOffsetOfInitialWrite.put(tableBucket, 0L);
                }
                bucketOffsetOfInitialWrite.put(
                        partitionNameById.getValue(), partitionBucketOffsetOfInitialWrite);
                // commit lake table partition
                coordinatorGateway
                        .commitLakeTableSnapshot(
                                genCommitLakeTableSnapshotRequest(
                                        tableId,
                                        partitionNameById.getValue(),
                                        snapshotId++,
                                        bucketOffsetOfInitialWrite.get(
                                                partitionNameById.getValue())))
                        .get();
            }
            // notify this table tiering task finished
            enumerator.handleSourceEvent(1, new FinishedTieringEvent(tableId));

            Map<Long, Map<Integer, Long>> bucketOffsetOfSecondWrite =
                    upsertRowForPartitionedTable(
                            tablePath, DEFAULT_PK_TABLE_DESCRIPTOR, partitionNameByIds, 10, 20);
            triggerAndWaitUntilPartitionTableSnapshot(tableId, partitionNameByIds);

            // request tiering table splits
            for (int subtaskId = 0; subtaskId < numSubtasks; subtaskId++) {
                enumerator.handleSplitRequest(subtaskId, "localhost-" + subtaskId);
            }

            waitUntilTieringTableSplitAssignmentReady(
                    context, DEFAULT_BUCKET_NUM * partitionNameByIds.size(), 500L);
            List<TieringSplit> expectedLogAssignment = new ArrayList<>();
            for (Map.Entry<String, Long> partitionNameById : partitionNameByIds.entrySet()) {
                for (int tableBucket = 0; tableBucket < DEFAULT_BUCKET_NUM; tableBucket++) {
                    long partitionId = partitionNameById.getValue();
                    expectedLogAssignment.add(
                            new TieringLogSplit(
                                    tablePath,
                                    new TableBucket(tableId, partitionId, tableBucket),
                                    partitionNameById.getKey(),
                                    bucketOffsetOfInitialWrite.get(partitionId).get(tableBucket),
                                    bucketOffsetOfInitialWrite.get(partitionId).get(tableBucket)
                                            + bucketOffsetOfSecondWrite
                                                    .get(partitionId)
                                                    .get(tableBucket),
                                    expectNumberOfSplits));
                }
            }
            List<FlinkTieringSplit> actualLogAssignment = new ArrayList<>();
            for (SplitsAssignment<FlinkTieringSplit> splitsAssignment :
                    context.getSplitsAssignmentSequence()) {
                splitsAssignment.assignment().values().forEach(actualLogAssignment::addAll);
            }
            assertTieringSplitsMatch(actualLogAssignment, expectedLogAssignment);
        }
    }

    @Test
    void testPartitionedLogTableSplits() throws Throwable {
        TablePath tablePath =
                tableNames.tablePath(DEFAULT_DB, "tiering-test-partitioned-log-table");
        long tableId =
                createPartitionedTable(tablePath, DEFAULT_AUTO_PARTITIONED_LOG_TABLE_DESCRIPTOR);
        Map<String, Long> partitionNameByIds =
                FLUSS_CLUSTER_EXTENSION.waitUntilPartitionsCreated(
                        tablePath, TABLE_AUTO_PARTITION_NUM_PRECREATE.defaultValue());

        int numSubtasks = 6;
        int expectNumberOfSplits = 6;
        // test get log split assignment
        try (FlussMockSplitEnumeratorContext<FlinkTieringSplit> context =
                new FlussMockSplitEnumeratorContext<>(numSubtasks)) {
            TieringSourceEnumerator enumerator = createTieringSourceEnumerator(flussConf, context);

            enumerator.start();
            assertThat(context.getSplitsAssignmentSequence()).isEmpty();

            // register all readers
            registerReaderAndHandleSplitRequests(context, enumerator, numSubtasks, 0);

            Map<Long, Map<Integer, Long>> bucketOffsetOfFirstWrite =
                    appendRowForPartitionedTable(
                            tablePath,
                            DEFAULT_AUTO_PARTITIONED_LOG_TABLE_DESCRIPTOR,
                            partitionNameByIds,
                            0,
                            1);

            waitUntilTieringTableSplitAssignmentReady(context, partitionNameByIds.size(), 3000L);

            List<TieringSplit> expectedAssignment = new ArrayList<>();
            for (Map.Entry<String, Long> partitionNameById : partitionNameByIds.entrySet()) {
                long partitionId = partitionNameById.getValue();
                for (int tableBucket : bucketOffsetOfFirstWrite.get(partitionId).keySet()) {
                    expectedAssignment.add(
                            new TieringLogSplit(
                                    tablePath,
                                    new TableBucket(tableId, partitionId, tableBucket),
                                    partitionNameById.getKey(),
                                    EARLIEST_OFFSET,
                                    bucketOffsetOfFirstWrite.get(partitionId).get(tableBucket),
                                    bucketOffsetOfFirstWrite.size()));
                }
            }
            List<FlinkTieringSplit> actualAssignment = new ArrayList<>();
            for (SplitsAssignment<FlinkTieringSplit> splitsAssignment :
                    context.getSplitsAssignmentSequence()) {
                splitsAssignment.assignment().values().forEach(actualAssignment::addAll);
            }
            assertTieringSplitsMatch(actualAssignment, expectedAssignment);

            // mock finished tiered this round, check second round
            context.getSplitsAssignmentSequence().clear();
            final Map<Long, Map<Integer, Long>> bucketOffsetOfInitialWrite = new HashMap<>();
            long snapshot = 1;
            for (Map.Entry<String, Long> partitionNameById : partitionNameByIds.entrySet()) {
                long partitionId = partitionNameById.getValue();
                Map<Integer, Long> partitionBucketOffsetOfInitialWrite = new HashMap<>();
                for (int tableBucket = 0; tableBucket < DEFAULT_BUCKET_NUM; tableBucket++) {
                    partitionBucketOffsetOfInitialWrite.put(
                            tableBucket,
                            bucketOffsetOfFirstWrite
                                    .getOrDefault(partitionId, Collections.emptyMap())
                                    .getOrDefault(tableBucket, 0L));
                }
                bucketOffsetOfInitialWrite.put(partitionId, partitionBucketOffsetOfInitialWrite);
                // commit lake table partition
                coordinatorGateway
                        .commitLakeTableSnapshot(
                                genCommitLakeTableSnapshotRequest(
                                        tableId,
                                        partitionId,
                                        snapshot++,
                                        bucketOffsetOfInitialWrite.get(partitionId)))
                        .get();
            }
            // notify this table tiering task finished
            enumerator.handleSourceEvent(1, new FinishedTieringEvent(tableId));

            Map<Long, Map<Integer, Long>> bucketOffsetOfSecondWrite =
                    appendRowForPartitionedTable(
                            tablePath,
                            DEFAULT_AUTO_PARTITIONED_LOG_TABLE_DESCRIPTOR,
                            partitionNameByIds,
                            1,
                            10);

            // request tiering table splits
            for (int subtaskId = 0; subtaskId < numSubtasks; subtaskId++) {
                enumerator.handleSplitRequest(subtaskId, "localhost-" + subtaskId);
            }

            waitUntilTieringTableSplitAssignmentReady(
                    context, DEFAULT_BUCKET_NUM * partitionNameByIds.size(), 500L);
            List<TieringSplit> expectedLogAssignment = new ArrayList<>();
            for (Map.Entry<String, Long> partitionNameById : partitionNameByIds.entrySet()) {
                for (int tableBucket = 0; tableBucket < DEFAULT_BUCKET_NUM; tableBucket++) {
                    long partionId = partitionNameById.getValue();
                    expectedLogAssignment.add(
                            new TieringLogSplit(
                                    tablePath,
                                    new TableBucket(tableId, partionId, tableBucket),
                                    partitionNameById.getKey(),
                                    bucketOffsetOfInitialWrite.get(partionId).get(tableBucket),
                                    bucketOffsetOfInitialWrite.get(partionId).get(tableBucket)
                                            + bucketOffsetOfSecondWrite
                                                    .get(partionId)
                                                    .get(tableBucket),
                                    expectNumberOfSplits));
                }
            }
            List<FlinkTieringSplit> actualLogAssignment = new ArrayList<>();
            for (SplitsAssignment<FlinkTieringSplit> splitsAssignment :
                    context.getSplitsAssignmentSequence()) {
                splitsAssignment.assignment().values().forEach(actualLogAssignment::addAll);
            }
            assertTieringSplitsMatch(actualLogAssignment, expectedLogAssignment);
        }
    }

    @Test
    void testHandleFailedTieringTableEvent() throws Throwable {
        TablePath tablePath = tableNames.tablePath(DEFAULT_DB, "tiering-fail-test-log-table");
        long tableId = createTable(tablePath, DEFAULT_LOG_TABLE_DESCRIPTOR);
        int numSubtasks = 4;
        int expectNumberOfSplits = 3;
        Map<Integer, Long> bucketOffsetOfWrite =
                appendRow(tablePath, DEFAULT_LOG_TABLE_DESCRIPTOR, 0, 10);
        // test get log split and the assignment
        try (FlussMockSplitEnumeratorContext<FlinkTieringSplit> context =
                new FlussMockSplitEnumeratorContext<>(numSubtasks)) {
            TieringSourceEnumerator enumerator = createTieringSourceEnumerator(flussConf, context);

            enumerator.start();
            assertThat(context.getSplitsAssignmentSequence()).isEmpty();

            // register all readers
            registerReaderAndHandleSplitRequests(context, enumerator, numSubtasks, 0);
            waitUntilTieringTableSplitAssignmentReady(context, DEFAULT_BUCKET_NUM, 200);

            List<TieringSplit> expectedAssignment = new ArrayList<>();
            for (int bucketId = 0; bucketId < DEFAULT_BUCKET_NUM; bucketId++) {
                expectedAssignment.add(
                        new TieringLogSplit(
                                tablePath,
                                new TableBucket(tableId, bucketId),
                                null,
                                EARLIEST_OFFSET,
                                bucketOffsetOfWrite.get(bucketId),
                                expectNumberOfSplits));
            }
            List<FlinkTieringSplit> actualAssignment = new ArrayList<>();
            context.getSplitsAssignmentSequence()
                    .forEach(a -> a.assignment().values().forEach(actualAssignment::addAll));

            assertTieringSplitsMatch(actualAssignment, expectedAssignment);

            // mock tiering fail by send tiering fail event
            context.getSplitsAssignmentSequence().clear();
            enumerator.handleSourceEvent(1, new FailedTieringEvent(tableId, "test_reason"));
            assertThat(enumerator.getConsecutiveFailedRounds(tableId)).isEqualTo(1);

            // request tiering table splits, should get splits
            for (int subtaskId = 0; subtaskId < numSubtasks; subtaskId++) {
                enumerator.handleSplitRequest(subtaskId, "localhost-" + subtaskId);
            }
            waitUntilTieringTableSplitAssignmentReady(context, DEFAULT_BUCKET_NUM, 500L);
            List<FlinkTieringSplit> actualAssignment1 = new ArrayList<>();
            context.getSplitsAssignmentSequence()
                    .forEach(a -> a.assignment().values().forEach(actualAssignment1::addAll));
            assertTieringSplitsMatch(actualAssignment1, expectedAssignment);

            // the table's next round fails too, then one finishes
            enumerator.handleSourceEvent(1, new FailedTieringEvent(tableId, "test_reason"));
            assertThat(enumerator.getConsecutiveFailedRounds(tableId)).isEqualTo(2);
            assertThat(enumerator.maxConsecutiveFailedRounds()).isEqualTo(2);
            context.getSplitsAssignmentSequence().clear();
            for (int subtaskId = 0; subtaskId < numSubtasks; subtaskId++) {
                enumerator.handleSplitRequest(subtaskId, "localhost-" + subtaskId);
            }
            waitUntilTieringTableSplitAssignmentReady(context, DEFAULT_BUCKET_NUM, 500L);
            enumerator.handleSourceEvent(1, new FinishedTieringEvent(tableId));
            assertThat(enumerator.getConsecutiveFailedRounds(tableId)).isZero();
            assertThat(enumerator.maxConsecutiveFailedRounds()).isZero();
        }
    }

    /**
     * A re-index request names its splits by reference: each becomes a row position split of its
     * bucket's files, assigned like any other split.
     */
    @Test
    void testRowPosRequestSplitsAreAssigned() throws Throwable {
        TablePath tablePath = TablePath.of(DEFAULT_DB, "tiering-row-pos-request");
        try (FlussMockSplitEnumeratorContext<FlinkTieringSplit> context =
                new FlussMockSplitEnumeratorContext<>(3)) {
            TieringSourceEnumerator enumerator = createTieringSourceEnumerator(flussConf, context);
            enumerator.start();
            registerReaderAndHandleSplitRequests(context, enumerator, 3, 0);

            enumerator.handleSourceEvent(
                    1,
                    new RowPosRequestEvent(
                            77L,
                            tablePath,
                            5L,
                            "/lake",
                            Arrays.asList(
                                    new RowPosRequestEvent.Split(
                                            null, null, 0, 0, new int[] {10, 11}, "/lake/plan/0"),
                                    new RowPosRequestEvent.Split(
                                            null, null, 0, 1, new int[] {12}, "/lake/plan/1"),
                                    new RowPosRequestEvent.Split(
                                            null, null, 2, 2, new int[] {13}, "/lake/plan/2")),
                            3));

            List<TieringSplit> assigned = new ArrayList<>();
            context.getSplitsAssignmentSequence()
                    .forEach(
                            a ->
                                    a.assignment()
                                            .values()
                                            .forEach(
                                                    l -> l.forEach(f -> assigned.add(f.unwrap()))));
            assertThat(assigned)
                    .containsExactlyInAnyOrder(
                            new TieringRowPosSplit(
                                    tablePath,
                                    new TableBucket(77L, 0),
                                    null,
                                    new int[] {10, 11},
                                    "/lake/plan/0",
                                    0,
                                    3,
                                    5L,
                                    "/lake"),
                            new TieringRowPosSplit(
                                    tablePath,
                                    new TableBucket(77L, 0),
                                    null,
                                    new int[] {12},
                                    "/lake/plan/1",
                                    1,
                                    3,
                                    5L,
                                    "/lake"),
                            new TieringRowPosSplit(
                                    tablePath,
                                    new TableBucket(77L, 2),
                                    null,
                                    new int[] {13},
                                    "/lake/plan/2",
                                    2,
                                    3,
                                    5L,
                                    "/lake"));
        }
    }

    /**
     * A re-index request whose splits cannot be built fails only the round of its table. The
     * re-index another table's held round waits for is still assigned, and the failed table is
     * scheduled again. The job does not fail over and lose every held round.
     */
    @Test
    void testBadRowPosRequestFailsOnlyTheRoundOfItsTable() throws Throwable {
        TablePath tablePath = TablePath.of(DEFAULT_DB, "tiering-bad-row-pos-request");
        long tableId = createTable(tablePath, DEFAULT_LOG_TABLE_DESCRIPTOR);
        appendRow(tablePath, DEFAULT_LOG_TABLE_DESCRIPTOR, 0, 10);
        TablePath heldTablePath = TablePath.of(DEFAULT_DB, "tiering-held-round");
        long heldTableId = 78L;
        int numSubtasks = 3;
        try (FlussMockSplitEnumeratorContext<FlinkTieringSplit> context =
                new FlussMockSplitEnumeratorContext<>(numSubtasks)) {
            TieringSourceEnumerator enumerator = createTieringSourceEnumerator(flussConf, context);
            enumerator.start();
            registerReaderAndHandleSplitRequests(context, enumerator, numSubtasks, 0);
            waitUntilTieringTableSplitAssignmentReady(context, DEFAULT_BUCKET_NUM, 200L);
            context.getSplitsAssignmentSequence().clear();

            // another table's round is held for this re-index
            enumerator.handleSourceEvent(
                    1,
                    new RowPosRequestEvent(
                            heldTableId,
                            heldTablePath,
                            5L,
                            "/lake",
                            Arrays.asList(
                                    new RowPosRequestEvent.Split(
                                            null, null, 0, 0, new int[] {10}, "/lake/plan/0"),
                                    new RowPosRequestEvent.Split(
                                            null, null, 1, 1, new int[] {11}, "/lake/plan/1")),
                            2));
            // a partition without an id cannot make a split
            enumerator.handleSourceEvent(
                    1,
                    new RowPosRequestEvent(
                            tableId,
                            tablePath,
                            6L,
                            "/lake",
                            Collections.singletonList(
                                    new RowPosRequestEvent.Split(
                                            "p", null, 0, 0, new int[] {12}, "/lake/plan/0")),
                            1));

            for (int subtaskId = 0; subtaskId < numSubtasks; subtaskId++) {
                enumerator.handleSplitRequest(subtaskId, "localhost-" + subtaskId);
            }
            retry(
                    Duration.ofSeconds(30),
                    () -> {
                        if (!context.getPeriodicCallables().isEmpty()) {
                            context.runPeriodicCallable(0);
                        }
                        for (int subtaskId = 0; subtaskId < numSubtasks; subtaskId++) {
                            enumerator.handleSplitRequest(subtaskId, "localhost-" + subtaskId);
                        }
                        // the failed table is tiered again
                        assertThat(assignedSplits(context))
                                .anySatisfy(
                                        split -> {
                                            assertThat(split.isTieringLogSplit()).isTrue();
                                            assertThat(split.getTableBucket().getTableId())
                                                    .isEqualTo(tableId);
                                        });
                    });
            assertThat(assignedSplits(context))
                    .filteredOn(TieringSplit::isTieringRowPosSplit)
                    .extracting(split -> split.getTableBucket().getTableId())
                    .containsExactly(heldTableId, heldTableId);
        }
    }

    /**
     * The idle round of a table with deletion vectors names a bucket of its latest snapshot whose
     * partition still exists. The snapshot keeps a dropped partition's offsets until the table
     * registers again, and the idle round must not fail to register.
     */
    @Test
    void testIdleRoundNamesABucketOfAPartitionTheTableHas() {
        Map<TableBucket, Long> offsets = new LinkedHashMap<>();
        offsets.put(new TableBucket(7L, 1L, 0), 10L);
        offsets.put(new TableBucket(7L, 1L, 1), 11L);
        offsets.put(new TableBucket(7L, 2L, 0), 12L);
        Map<Long, String> partitions = Collections.singletonMap(2L, "b");

        Map.Entry<TableBucket, Long> idle =
                TieringSourceEnumerator.idleRoundBucket(offsets, partitions);

        assertThat(idle.getKey()).isEqualTo(new TableBucket(7L, 2L, 0));
        assertThat(idle.getValue()).isEqualTo(12L);
        assertThat(TieringSourceEnumerator.idleRoundBucket(offsets, Collections.emptyMap()))
                .isNull();
        Map<TableBucket, Long> unpartitioned = Collections.singletonMap(new TableBucket(7L, 0), 3L);
        assertThat(
                        TieringSourceEnumerator.idleRoundBucket(
                                        unpartitioned, Collections.emptyMap())
                                .getKey())
                .isEqualTo(new TableBucket(7L, 0));
    }

    @Test
    void testHandleReaderFailOver() throws Throwable {
        TableDescriptor tableDescriptor =
                TableDescriptor.builder(DEFAULT_LOG_TABLE_DESCRIPTOR)
                        .distributedBy(4, "id")
                        .build();
        TablePath tablePath1 = tableNames.tablePath(DEFAULT_DB, "tiering-failover-test-log-table1");
        long tableId1 = createTable(tablePath1, tableDescriptor);
        appendRow(tablePath1, tableDescriptor, 0, 10);

        TablePath tablePath2 = tableNames.tablePath(DEFAULT_DB, "tiering-failover-test-log-table2");
        createTable(tablePath2, tableDescriptor);
        appendRow(tablePath2, tableDescriptor, 0, 10);

        try (FlussMockSplitEnumeratorContext<FlinkTieringSplit> context =
                new FlussMockSplitEnumeratorContext<>(3)) {
            TieringSourceEnumerator enumerator = createTieringSourceEnumerator(flussConf, context);

            enumerator.start();
            assertThat(context.getSplitsAssignmentSequence()).isEmpty();

            // register readers and handle split requests for attempt 0
            registerReaderAndHandleSplitRequests(context, enumerator, 3, 0);

            // Assign three of the four splits, leaving one pending when failover starts.
            verifyTieringSplitAssignment(context, 3, tablePath1);
            assertThat(context.getSplitsAssignmentSequence())
                    .flatExtracting(assignment -> assignment.assignment().values())
                    .flatExtracting(splits -> splits)
                    .extracting(split -> split.unwrap().getNumberOfSplits())
                    .containsOnly(4);

            // clean assignment
            context.getSplitsAssignmentSequence().clear();

            // readers failover: Enumerator marks tablePath1 as failed and clears its splits
            // register readers and handle split requests (attempt 1)
            registerReaderAndHandleSplitRequests(context, enumerator, 3, 1);
            // the failover is a failed round of the table, which the enumerator counts across
            // the failovers that restart the committer
            assertThat(enumerator.getConsecutiveFailedRounds(tableId1)).isEqualTo(1);

            // Only tablePath2 splits are assigned; the pending tablePath1 split was cleared.
            verifyTieringSplitAssignment(context, 3, tablePath2);

            // clean assignment
            context.getSplitsAssignmentSequence().clear();

            // readers failover again: Enumerator marks tablePath2 as failed and clears its splits
            // register readers and process split requests for attempt 2
            registerReaderAndHandleSplitRequests(context, enumerator, 2, 2);

            // now, should get no tiering split, since all pending split for tablePath1 and
            // tablePath2 is clear and there still one sub-task is not registered
            verifyTieringSplitAssignment(context, 0, tablePath2);

            // Once reader 2 restarts, failover completes and tablePath1 splits can be assigned.
            registerSingleReaderAndHandleSplitRequests(context, enumerator, 2, 2);
            verifyTieringSplitAssignment(context, 3, tablePath1);
        }
    }

    private static CommitLakeTableSnapshotRequest genCommitLakeTableSnapshotRequest(
            long tableId,
            @Nullable Long partitionId,
            long snapshotId,
            Map<Integer, Long> bucketLogEndOffsets) {
        CommitLakeTableSnapshotRequest commitLakeTableSnapshotRequest =
                new CommitLakeTableSnapshotRequest();
        PbLakeTableSnapshotInfo reqForTable = commitLakeTableSnapshotRequest.addTablesReq();
        reqForTable.setTableId(tableId);
        reqForTable.setSnapshotId(snapshotId);
        for (Map.Entry<Integer, Long> bucketLogEndOffset : bucketLogEndOffsets.entrySet()) {
            int bucketId = bucketLogEndOffset.getKey();
            TableBucket tb = new TableBucket(tableId, partitionId, bucketId);
            PbLakeTableOffsetForBucket lakeTableOffsetForBucket = reqForTable.addBucketsReq();
            if (tb.getPartitionId() != null) {
                lakeTableOffsetForBucket.setPartitionId(tb.getPartitionId());
            }
            lakeTableOffsetForBucket.setBucketId(tb.getBucket());
            lakeTableOffsetForBucket.setLogEndOffset(bucketLogEndOffset.getValue());
        }
        return commitLakeTableSnapshotRequest;
    }

    // --------------------- Test Utils ---------------------

    /**
     * Asserts that the actual assigned splits match the expected ones. {@code splitIndex} and
     * {@code tieringRoundTimestamp} are assigned at split-generation time and unknown to the
     * expected splits constructed in tests, so they are validated as round metadata via {@link
     * #assertValidTieringRound} and then normalized away before comparing the remaining fields with
     * the regular {@code equals}.
     */
    private static void assertTieringSplitsMatch(
            List<FlinkTieringSplit> actualSplits, List<TieringSplit> expectedSplits) {
        assertValidTieringRound(actualSplits);
        List<TieringSplit> normalizedActualSplits =
                actualSplits.stream()
                        .map(
                                flinkSplit -> {
                                    TieringSplit split = flinkSplit.unwrap();
                                    return split.copy(
                                            split.getNumberOfSplits(),
                                            TieringSplit.UNKNOWN_SPLIT_INDEX,
                                            TieringSplit.UNKNOWN_TIERING_ROUND_TIMESTAMP);
                                })
                        .collect(Collectors.toList());
        assertThat(normalizedActualSplits).containsExactlyInAnyOrderElementsOf(expectedSplits);
    }

    /**
     * Validates the per-round metadata of the assigned splits: the split indexes cover {@code
     * 0..size-1} with exactly one first split, every split reports the round size as its number of
     * splits, and all splits share the same positive tiering round timestamp.
     */
    private static void assertValidTieringRound(List<FlinkTieringSplit> tieringSplits) {
        assertThat(tieringSplits).isNotEmpty();
        assertThat(tieringSplits).filteredOn(split -> split.unwrap().isFirstSplit()).hasSize(1);
        assertThat(tieringSplits)
                .extracting(split -> split.unwrap().getSplitIndex())
                .containsExactlyInAnyOrderElementsOf(
                        IntStream.range(0, tieringSplits.size())
                                .boxed()
                                .collect(Collectors.toList()));
        long tieringRoundTimestamp = tieringSplits.get(0).unwrap().getTieringRoundTimestamp();
        assertThat(tieringRoundTimestamp).isPositive();
        // the epoch the coordinator assigned the table under, which fences the round's commits
        long tieringEpoch = tieringSplits.get(0).unwrap().getTieringEpoch();
        assertThat(tieringEpoch).isPositive();
        assertThat(tieringSplits)
                .allSatisfy(
                        split -> {
                            assertThat(split.unwrap().getNumberOfSplits())
                                    .isEqualTo(tieringSplits.size());
                            assertThat(split.unwrap().getTieringRoundTimestamp())
                                    .isEqualTo(tieringRoundTimestamp);
                            assertThat(split.unwrap().getTieringEpoch()).isEqualTo(tieringEpoch);
                        });
    }

    private static List<TieringSplit> assignedSplits(
            FlussMockSplitEnumeratorContext<FlinkTieringSplit> context) {
        List<TieringSplit> assigned = new ArrayList<>();
        context.getSplitsAssignmentSequence()
                .forEach(
                        a ->
                                a.assignment()
                                        .values()
                                        .forEach(l -> l.forEach(f -> assigned.add(f.unwrap()))));
        return assigned;
    }

    private void registerReaderAndHandleSplitRequests(
            FlussMockSplitEnumeratorContext<FlinkTieringSplit> context,
            TieringSourceEnumerator enumerator,
            int numSubtasks,
            int attemptNumber) {
        for (int subtaskId = 0; subtaskId < numSubtasks; subtaskId++) {
            registerSingleReaderAndHandleSplitRequests(
                    context, enumerator, subtaskId, attemptNumber);
        }
    }

    private void registerSingleReaderAndHandleSplitRequests(
            FlussMockSplitEnumeratorContext<FlinkTieringSplit> context,
            TieringSourceEnumerator enumerator,
            int subtaskId,
            int attemptNumber) {
        context.registerSourceReader(subtaskId, attemptNumber, "localhost-" + subtaskId);
        enumerator.addReader(subtaskId);
        enumerator.handleSplitRequest(subtaskId, "localhost-" + subtaskId);
    }

    private void waitUntilTieringTableSplitAssignmentReady(
            FlussMockSplitEnumeratorContext<FlinkTieringSplit> context,
            int expectedSplitsNum,
            long sleepMs)
            throws Throwable {
        while (context.getSplitsAssignmentSequence().size() < expectedSplitsNum) {
            if (!context.getPeriodicCallables().isEmpty()) {
                context.runPeriodicCallable(0);
            } else {
                context.runNextOneTimeCallable();
            }
            Thread.sleep(sleepMs);
        }
    }

    private void verifyTieringSplitAssignment(
            FlussMockSplitEnumeratorContext<FlinkTieringSplit> context,
            int expectedSplitSize,
            TablePath expectedTablePath)
            throws Throwable {
        waitUntilTieringTableSplitAssignmentReady(context, expectedSplitSize, 200);
        List<SplitsAssignment<FlinkTieringSplit>> actualAssignment =
                context.getSplitsAssignmentSequence();

        List<FlinkTieringSplit> allTieringSplits =
                actualAssignment.stream()
                        .flatMap(assignments -> assignments.assignment().values().stream())
                        .flatMap(List::stream)
                        .collect(Collectors.toList());
        assertThat(allTieringSplits).hasSize(expectedSplitSize);
        assertThat(allTieringSplits)
                .allMatch(
                        tieringSplit ->
                                tieringSplit.unwrap().getTablePath().equals(expectedTablePath));
    }

    private TieringSourceEnumerator createTieringSourceEnumerator(
            Configuration flussConf, MockSplitEnumeratorContext<FlinkTieringSplit> context) {
        return createTieringSourceEnumerator(flussConf, context, new TestingLakeTieringFactory());
    }

    private TieringSourceEnumerator createTieringSourceEnumerator(
            Configuration flussConf,
            MockSplitEnumeratorContext<FlinkTieringSplit> context,
            LakeTieringFactory<?, ?> lakeTieringFactory) {
        return new TieringSourceEnumerator(flussConf, context, lakeTieringFactory, 500);
    }

    @Test
    void testTableValidationFailureDoesNotAssignSplits() throws Exception {
        TablePath tablePath = tableNames.tablePath(DEFAULT_DB, "tiering-validation-failure");
        createTable(tablePath, DEFAULT_LOG_TABLE_DESCRIPTOR);
        AtomicReference<TableInfo> validatedTable = new AtomicReference<>();
        TestingLakeTieringFactory lakeTieringFactory =
                new TestingLakeTieringFactory() {
                    @Override
                    public void validateTable(TableInfo tableInfo) throws IOException {
                        validatedTable.set(tableInfo);
                        throw new IOException("expected validation failure");
                    }
                };

        try (FlussMockSplitEnumeratorContext<FlinkTieringSplit> context =
                        new FlussMockSplitEnumeratorContext<>(1);
                TieringSourceEnumerator enumerator =
                        createTieringSourceEnumerator(flussConf, context, lakeTieringFactory)) {
            enumerator.start();
            context.registerSourceReader(0, 0, "localhost-0");
            enumerator.addReader(0);

            // createTable returns before the coordinator moves the table to Pending
            retry(
                    Duration.ofMinutes(1),
                    () -> {
                        context.runPeriodicCallable(0);
                        assertThat(validatedTable.get()).isNotNull();
                    });
            assertThat(validatedTable.get().getTablePath()).isEqualTo(tablePath);
            assertThat(context.getSplitsAssignmentSequence()).isEmpty();
        }
    }

    /** A table with deletion vectors on a lake format without them is refused before its round. */
    @Test
    void testDeletionVectorTableOnLakeWithoutThemIsRefused() throws Exception {
        TableInfo dvTable = pkTableInfo(true);
        assertThatThrownBy(
                        () ->
                                TieringSourceEnumerator.validateTable(
                                        new TestingLakeTieringFactory(), dvTable, null))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining(SupportsDeletionVectorTiering.class.getName())
                .hasMessageContaining(ConfigOptions.TABLE_DATALAKE_DELETION_VECTORS_ENABLED.key())
                .hasMessageContaining(dvTable.getTablePath().toString());
        // a table without deletion vectors passes
        TieringSourceEnumerator.validateTable(
                new TestingLakeTieringFactory(), pkTableInfo(false), null);
    }

    /**
     * A lake with deletion vectors validates their tables as every table, and then with what Fluss
     * registered; other tables only as every table.
     */
    @Test
    void testDeletionVectorTableIsValidatedByItsLake() throws Exception {
        List<String> validations = new ArrayList<>();
        DvTestingLakeTieringFactory factory = new DvTestingLakeTieringFactory(validations);
        TieringSourceEnumerator.validateTable(factory, pkTableInfo(true), 5L);
        TieringSourceEnumerator.validateTable(factory, pkTableInfo(false), null);
        assertThat(validations).containsExactly("plain", "deletion vectors, registered 5", "plain");
    }

    /**
     * The lake committer of a table with deletion vectors is checked before the table's first round
     * writes data: one that does not commit the way its lake does is refused.
     */
    @Test
    void testDeletionVectorCommitterIsCheckedBeforeTheRoundWrites() throws Exception {
        TableInfo dvTable = pkTableInfo(true);
        CommitterInitContext context =
                new TieringCommitterInitContext(
                        dvTable.getTablePath(), dvTable, new Configuration(), flussConf);
        // the testing lake committer takes no deletes
        assertThatThrownBy(
                        () ->
                                TieringSourceEnumerator.checkDeletionVectorCommitter(
                                        new DvTestingLakeTieringFactory(new ArrayList<>()),
                                        dvTable,
                                        context))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining(SupportsPositionDeleteCommit.class.getName())
                .hasMessageContaining(dvTable.getTablePath().toString());

        PositionDeleteCommitter takesDeletes = new PositionDeleteCommitter();
        TieringSourceEnumerator.checkDeletionVectorCommitter(
                new DvTestingLakeTieringFactory(new ArrayList<>()) {
                    @Override
                    public PartitionMarkDoneCommitter<TestingWriteResult, TestingCommittable>
                            createLakeCommitter(CommitterInitContext committerInitContext) {
                        return takesDeletes;
                    }
                },
                dvTable,
                context);
    }

    private static TableInfo pkTableInfo(boolean deletionVectors) {
        return TableInfo.of(
                TablePath.of(DEFAULT_DB, "dv-validation"),
                1L,
                1,
                TableDescriptor.builder()
                        .schema(DEFAULT_PK_TABLE_SCHEMA)
                        .distributedBy(DEFAULT_BUCKET_NUM, "id")
                        .property(ConfigOptions.TABLE_DATALAKE_ENABLED, true)
                        .property(
                                ConfigOptions.TABLE_DATALAKE_DELETION_VECTORS_ENABLED,
                                deletionVectors)
                        .build(),
                "/remote",
                1L,
                1L);
    }

    /** A lake committer that takes deletes by row position; the check only creates it. */
    private static final class PositionDeleteCommitter
            implements PartitionMarkDoneCommitter<TestingWriteResult, TestingCommittable>,
                    SupportsPositionDeleteCommit<TestingWriteResult, TestingCommittable> {

        @Override
        public TestingCommittable toCommittable(List<TestingWriteResult> writeResults) {
            throw new UnsupportedOperationException();
        }

        @Override
        public LakeCommitResult commit(TestingCommittable committable, CommitContext context) {
            throw new UnsupportedOperationException();
        }

        @Override
        public LakeCommitResult commitWithDeletes(
                TestingCommittable committable,
                Map<String, String> snapshotProperties,
                Map<String, long[]> deletedPositionsByFile,
                long baseSnapshotId,
                Collection<TestingWriteResult> prepared) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Long commitPendingRewrite(TestingCommittable committable) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void expireSnapshots(@Nullable Long keepFromSnapshotId) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void checkCurrentSnapshotDescendsFrom(long snapshotId) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void protectReadableSnapshot(long snapshotId) {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean preparePartitionMarkDone(TestingCommittable committable) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void abort(TestingCommittable committable) {
            throw new UnsupportedOperationException();
        }

        @Nullable
        @Override
        public CommittedLakeSnapshot getMissingLakeSnapshot(
                @Nullable Long latestLakeSnapshotIdOfFluss) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void close() {}
    }

    /** A testing lake that tiers tables with deletion vectors, recording its validations. */
    private static class DvTestingLakeTieringFactory extends TestingLakeTieringFactory
            implements SupportsDeletionVectorTiering {
        private final List<String> validations;

        private DvTestingLakeTieringFactory(List<String> validations) {
            this.validations = validations;
        }

        @Override
        public void validateTable(TableInfo tableInfo) {
            validations.add("plain");
        }

        @Override
        public boolean mergesByPrimaryKey() {
            return false;
        }

        @Override
        public LakeSource<?> createLakeSource(TablePath lakeTablePath) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void validateDeletionVectorTable(
                TableInfo tableInfo, @Nullable Long registeredSnapshotId) {
            validations.add("deletion vectors, registered " + registeredSnapshotId);
        }
    }

    @Test
    void testNetworkErrorInHeartbeatTriggersFailover() throws Exception {
        try (FlussMockSplitEnumeratorContext<FlinkTieringSplit> context =
                new FlussMockSplitEnumeratorContext<>(1)) {
            TieringSourceEnumerator enumerator = createTieringSourceEnumerator(flussConf, context);
            FlinkRuntimeException networkError =
                    new FlinkRuntimeException(
                            "Failed to wait heartbeat response due to ",
                            new NetworkException("coordinator disconnected"));
            assertThatThrownBy(() -> enumerator.generateAndAssignSplits(null, networkError))
                    .isSameAs(networkError);
        }
    }

    @Test
    void testTableReachMaxTieringDuration() throws Throwable {
        TablePath tablePath =
                tableNames.tablePath(DEFAULT_DB, "tiering-max-duration-test-log-table");
        long tableId = createTable(tablePath, DEFAULT_LOG_TABLE_DESCRIPTOR);
        int numSubtasks = 2;

        try (FlussMockSplitEnumeratorContext<FlinkTieringSplit> context =
                        new FlussMockSplitEnumeratorContext<>(numSubtasks);
                TieringSourceEnumerator enumerator =
                        createTieringSourceEnumerator(flussConf, context)) {
            enumerator.start();

            // Register all readers
            for (int subtaskId = 0; subtaskId < numSubtasks; subtaskId++) {
                context.registerSourceReader(subtaskId, subtaskId, "localhost-" + subtaskId);
            }

            appendRow(tablePath, DEFAULT_LOG_TABLE_DESCRIPTOR, 0, 10);

            for (int subTask = 0; subTask < numSubtasks; subTask++) {
                enumerator.handleSplitRequest(subTask, "localhost-" + subTask);
            }

            // Wait for initial assignment
            waitUntilTieringTableSplitAssignmentReady(context, 2, 200L);

            retry(
                    Duration.ofSeconds(30),
                    () -> {
                        // Verify that TieringReachMaxDurationEvent was sent to all readers
                        // Use reflection to access events sent to readers
                        Map<Integer, List<SourceEvent>> eventsToReaders =
                                context.getSentSourceEvent();
                        assertThat(eventsToReaders).hasSize(numSubtasks);
                        for (Map.Entry<Integer, List<SourceEvent>> entry :
                                eventsToReaders.entrySet()) {
                            assertThat(entry.getValue())
                                    .containsExactly(new TieringReachMaxDurationEvent(tableId));
                        }
                    });

            // clear split assignment
            context.getSplitsAssignmentSequence().clear();

            // request a split again
            enumerator.handleSplitRequest(0, "localhost-0");

            // the split should be marked as skipCurrentRound
            waitUntilTieringTableSplitAssignmentReady(context, 1, 100L);

            List<FlinkTieringSplit> assignedSplits = new ArrayList<>();
            context.getSplitsAssignmentSequence()
                    .forEach(a -> a.assignment().values().forEach(assignedSplits::addAll));
            assertThat(assignedSplits).hasSize(1);
            assertThat(assignedSplits.get(0).unwrap().shouldSkipCurrentRound()).isTrue();

            // alter table freshness to 10 min to make sure we won't assign in
            // normal finish
            conn.getAdmin()
                    .alterTable(
                            tablePath,
                            Collections.singletonList(
                                    TableChange.set(
                                            ConfigOptions.TABLE_DATALAKE_FRESHNESS.key(), "10min")),
                            false)
                    .get();

            // Mock tiering finished
            // This simulates the reader finishing tiering after reaching max duration
            enumerator.handleSourceEvent(0, new FinishedTieringEvent(tableId));

            // Clear split assignment to prepare for next round
            context.getSplitsAssignmentSequence().clear();

            // Run periodic callable to trigger heartbeat, which will report force finish to
            // coordinator
            // The coordinator will move the table from Tiered to Pending state
            if (!context.getPeriodicCallables().isEmpty()) {
                context.runPeriodicCallable(0);
            }

            // Request table again - since the table was force finished, it should be immediately
            // available in Pending state
            for (int subTask = 0; subTask < numSubtasks; subTask++) {
                enumerator.handleSplitRequest(subTask, "localhost-" + subTask);
            }

            // Run periodic callable again to request table from coordinator
            if (!context.getPeriodicCallables().isEmpty()) {
                context.runPeriodicCallable(0);
            }

            // The table should be immediately requested again (epoch should be 2)
            // Wait for the table to be assigned again
            waitUntilTieringTableSplitAssignmentReady(context, 2, 500L);

            List<FlinkTieringSplit> reassignedSplits = new ArrayList<>();
            context.getSplitsAssignmentSequence()
                    .forEach(a -> a.assignment().values().forEach(reassignedSplits::addAll));
            assertThat(reassignedSplits).hasSize(2);
            // Verify that the table is requested again with a new epoch (epoch 2)
            assertThat(reassignedSplits)
                    .allMatch(
                            split ->
                                    split.unwrap().getTableBucket().getTableId() == tableId
                                            && !split.unwrap().shouldSkipCurrentRound());
        }
    }
}
