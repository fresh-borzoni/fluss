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

package org.apache.fluss.flink.tiering.source;

import org.apache.fluss.client.Connection;
import org.apache.fluss.client.ConnectionFactory;
import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.client.admin.OffsetSpec;
import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.writer.UpsertWriter;
import org.apache.fluss.client.tiering.DvRoundRequests;
import org.apache.fluss.client.tiering.TableBucketWriteResult;
import org.apache.fluss.client.tiering.TableBucketWriteResult.PreparationFailureKind;
import org.apache.fluss.client.tiering.TieringLogSplit;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.LakeTableTieringStoppedException;
import org.apache.fluss.exception.NotLeaderOrFollowerException;
import org.apache.fluss.flink.tiering.TestingLakeTieringFactory;
import org.apache.fluss.flink.tiering.TestingWriteResult;
import org.apache.fluss.flink.tiering.source.metrics.TieringMetrics;
import org.apache.fluss.flink.tiering.source.split.FlinkTieringSplit;
import org.apache.fluss.lake.source.LakeSource;
import org.apache.fluss.lake.writer.CompactionJoinMismatchException;
import org.apache.fluss.lake.writer.DeletionVectorPreparer;
import org.apache.fluss.lake.writer.DeletionVectorWriterInitContext;
import org.apache.fluss.lake.writer.LakeWriter;
import org.apache.fluss.lake.writer.SupportsDeletionVectorTiering;
import org.apache.fluss.lake.writer.WriterInitContext;
import org.apache.fluss.lake.writer.WriterMemoryPool;
import org.apache.fluss.metadata.DataLakeFormat;
import org.apache.fluss.metadata.DatabaseDescriptor;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.metrics.MetricNames;
import org.apache.fluss.record.LogRecord;
import org.apache.fluss.rpc.messages.GetDvSnapshotResponse;
import org.apache.fluss.server.testutils.FlussClusterExtension;
import org.apache.fluss.testutils.common.CommonTestUtils;
import org.apache.fluss.types.DataTypes;

import org.apache.flink.connector.base.source.reader.RecordsWithSplitIds;
import org.apache.flink.connector.base.source.reader.splitreader.SplitsAddition;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.testutils.MetricListener;
import org.apache.flink.runtime.metrics.groups.InternalSourceReaderMetricGroup;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.roaringbitmap.longlong.Roaring64Bitmap;

import javax.annotation.Nullable;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.PrimitiveIterator;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import static org.apache.fluss.testutils.DataTestUtils.row;
import static org.apache.fluss.utils.Preconditions.checkNotNull;
import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link TieringSplitReader} preparing the delete files of planned rounds. */
class TieringSplitReaderRoundDeletesTest {

    @RegisterExtension
    public static final FlussClusterExtension FLUSS_CLUSTER_EXTENSION =
            FlussClusterExtension.builder()
                    .setClusterConf(
                            new Configuration()
                                    .set(ConfigOptions.DATALAKE_FORMAT, DataLakeFormat.ICEBERG))
                    .setNumOfTabletServers(1)
                    .build();

    private static final String DB = "round_deletes";
    private static final int BUCKETS = 3;
    // the lake snapshot the rounds are planned on; the leaders' masks are of the empty lake
    private static final long SNAPSHOT = 7L;
    // the write result a preparer of these tests hands on
    private static final int PREPARED = -1;
    private static final TableDescriptor DV_TABLE_DESCRIPTOR =
            TableDescriptor.builder()
                    .schema(
                            Schema.newBuilder()
                                    .primaryKey("id")
                                    .column("id", DataTypes.INT())
                                    .column("name", DataTypes.STRING())
                                    .build())
                    .distributedBy(BUCKETS, "id")
                    .property(ConfigOptions.TABLE_DATALAKE_ENABLED, true)
                    .property(ConfigOptions.TABLE_DATALAKE_DELETION_VECTORS_ENABLED, true)
                    .build();

    private Connection conn;
    private Admin admin;

    @BeforeEach
    void beforeEach() throws Exception {
        conn = ConnectionFactory.createConnection(FLUSS_CLUSTER_EXTENSION.getClientConfig());
        admin = conn.getAdmin();
        admin.createDatabase(DB, DatabaseDescriptor.EMPTY, true).get();
    }

    @AfterEach
    void afterEach() throws Exception {
        if (conn != null) {
            conn.close();
        }
    }

    /** The write result carries the delete files prepared for the round's snapshot and offsets. */
    @Test
    void testDeletesStreamIntoThePreparationOfTheRound() throws Exception {
        Map<TableBucket, TieringLogSplit> plans = plannedRounds("prepared_deletes", SNAPSHOT);
        Leaders leaders = new Leaders(null);
        PreparingFactory factory = new PreparingFactory(null);
        MetricListener metrics = new MetricListener();

        Map<TableBucket, TableBucketWriteResult<TestingWriteResult>> results =
                readAll(plans, leaders, factory, metrics, null);

        assertThat(results).hasSize(plans.size());
        for (TieringLogSplit split : plans.values()) {
            TableBucket bucket = split.getTableBucket();
            TableBucketWriteResult<TestingWriteResult> result = results.get(bucket);
            assertThat(result.preparationFailure()).isNull();
            assertThat(checkNotNull(result.writeResult()).getWriteResult()).isEqualTo(PREPARED);
            RecordedPreparation preparation = factory.preparations.get(bucket);
            assertThat(preparation.round)
                    .containsExactly(
                            SNAPSHOT, split.getStartingOffset(), split.getStoppingOffset());
            // two parts of the leader's deletes, of one file each
            assertThat(preparation.deletes).containsOnlyKeys("data-" + bucket.getBucket());
            assertThat(preparation.deletes.get("data-" + bucket.getBucket()))
                    .containsExactly(1L, 2L);
            assertThat(preparation.finished).isTrue();
        }
        assertThat(leaders.parts.get()).isEqualTo(2 * plans.size());
        assertThat(preparationFailures(metrics)).isZero();
        assertThat(factory.created.get()).isEqualTo(1);
        assertThat(factory.closed.get()).isEqualTo(1);
    }

    /**
     * The lake writers of the rounds a reader reads share one memory pool of {@code
     * lake.tiering.deletion-vectors.write-buffer-size} to buffer their rounds.
     */
    @Test
    void testWritersShareOneMemoryPool() throws Exception {
        Map<TableBucket, TieringLogSplit> plans = plannedRounds("shared_writer_pool", SNAPSHOT);
        PreparingFactory factory = new PreparingFactory(null);

        readAll(plans, new Leaders(null), factory, new MetricListener(), null);

        assertThat(plans).hasSizeGreaterThan(1);
        assertThat(factory.contexts).containsOnlyKeys(plans.keySet());
        WriterMemoryPool pool = null;
        for (WriterInitContext context : factory.contexts.values()) {
            assertThat(context).isInstanceOf(DeletionVectorWriterInitContext.class);
            WriterMemoryPool contextPool =
                    ((DeletionVectorWriterInitContext) context).writerMemoryPool();
            if (pool == null) {
                pool = contextPool;
            }
            assertThat(contextPool).isNotNull().isSameAs(pool);
        }
        assertThat(checkNotNull(pool).capacity())
                .isEqualTo(
                        ConfigOptions.LAKE_TIERING_DELETION_VECTORS_WRITE_BUFFER_SIZE
                                .defaultValue()
                                .getBytes());
    }

    /**
     * A bucket's first round gets no base: files under its partition and bucket there are of an
     * earlier partition of the same name, which the writer must not compact.
     */
    @Test
    void testWriterOfABucketsFirstRoundGetsNoBase() throws Exception {
        Map<TableBucket, TieringLogSplit> plans = plannedRounds("first_round_base", SNAPSHOT);
        PreparingFactory factory = new PreparingFactory(null);

        readAll(plans, new Leaders(null), factory, new MetricListener(), null);

        assertThat(factory.contexts).containsOnlyKeys(plans.keySet());
        for (TieringLogSplit split : plans.values()) {
            assertThat(split.getStartingOffset()).isZero();
            assertThat(split.getRoundSnapshotId()).isEqualTo(SNAPSHOT);
            WriterInitContext context = factory.contexts.get(split.getTableBucket());
            assertThat(((DeletionVectorWriterInitContext) context).roundSnapshotId())
                    .isEqualTo(-1L);
        }
    }

    /** The result waits with its split still open and goes on prepared once the deletes come. */
    @Test
    void testResultWaitsForDeletesStillBeingFetched() throws Exception {
        Map<TableBucket, TieringLogSplit> plans = plannedRounds("waiting_results", SNAPSHOT);
        CountDownLatch release = new CountDownLatch(1);
        Leaders leaders = new Leaders(release);
        PreparingFactory factory = new PreparingFactory(null);
        Map<TableBucket, TableBucketWriteResult<TestingWriteResult>> results = new HashMap<>();
        Set<String> finished = new HashSet<>();
        try (TieringSplitReader<TestingWriteResult> reader =
                new DeletesReader(conn, leaders, factory, Duration.ofMillis(200), null)) {
            addSplits(reader, plans);
            fetchUntil(reader, results, finished, () -> factory.completed() == plans.size());
            // the writers completed, the results wait
            for (int i = 0; i < 3; i++) {
                fetch(reader, results, finished);
            }
            assertThat(results).isEmpty();
            assertThat(finished).isEmpty();

            release.countDown();
            long start = System.currentTimeMillis();
            fetchUntil(reader, results, finished, () -> finished.size() == plans.size());
            // woken up by the preparations, not after a poll's time
            assertThat(System.currentTimeMillis() - start).isLessThan(5_000);
        }
        for (TableBucketWriteResult<TestingWriteResult> result : results.values()) {
            assertThat(result.preparationFailure()).isNull();
            assertThat(checkNotNull(result.writeResult()).getWriteResult()).isEqualTo(PREPARED);
        }
    }

    /**
     * The failed round's result goes on for the committer to delete its files; a preparation that
     * did not finish is discarded.
     */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testRoundFailsWhenItsDeletesFailOrComeLate(boolean fail) throws Exception {
        Map<TableBucket, TieringLogSplit> plans =
                plannedRounds(fail ? "failed_deletes" : "late_deletes", SNAPSHOT);
        Leaders leaders = fail ? Leaders.failing() : new Leaders(new CountDownLatch(1));
        PreparingFactory factory = new PreparingFactory(null);
        MetricListener metrics = new MetricListener();

        Map<TableBucket, TableBucketWriteResult<TestingWriteResult>> results =
                readAll(plans, leaders, factory, metrics, 500L);

        assertThat(results).hasSize(plans.size());
        for (TableBucketWriteResult<TestingWriteResult> result : results.values()) {
            assertThat(result.preparationFailure())
                    .contains(fail ? "moved" : "not prepared within 500 ms");
            assertThat(checkNotNull(result.writeResult()).getWriteResult()).isNotEqualTo(PREPARED);
        }
        assertThat(preparationFailures(metrics)).isEqualTo(plans.size());
        assertThat(factory.preparations).hasSize(plans.size());
        for (RecordedPreparation preparation : factory.preparations.values()) {
            assertThat(preparation.finished).isFalse();
            assertThat(preparation.closed).isTrue();
        }
    }

    /** A round read again keeps its preparation, which depends on its snapshot and offsets only. */
    @Test
    void testRoundReadAgainKeepsItsPreparation() throws Exception {
        Map<TableBucket, TieringLogSplit> plans = plannedRounds("read_again_deletes", SNAPSHOT);
        Leaders leaders = new Leaders(null);
        PreparingFactory factory = new PreparingFactory(null);
        Map<TableBucket, TableBucketWriteResult<TestingWriteResult>> results = new HashMap<>();
        Set<TableBucket> miscounted = ConcurrentHashMap.newKeySet();
        try (TieringSplitReader<TestingWriteResult> reader =
                new DeletesReader(conn, leaders, factory, Duration.ofMillis(200), null) {
                    @Override
                    protected CompletableFuture<RoundMask.Fetched> fetchRoundMask(
                            TieringLogSplit split) {
                        CompletableFuture<RoundMask.Fetched> fetched = super.fetchRoundMask(split);
                        if (!miscounted.add(split.getTableBucket())) {
                            return fetched;
                        }
                        return fetched.thenApply(
                                mask ->
                                        new RoundMask.Fetched(
                                                mask.offsets,
                                                mask.changes + 1,
                                                mask.changesWithInserts));
                    }
                }) {
            addSplits(reader, plans);
            fetchUntil(reader, results, new HashSet<>(), () -> results.size() == plans.size());
        }
        // the first attempt's writer dropped, the second's completed per bucket
        assertThat(factory.writers).hasSize(2 * plans.size());
        assertThat(factory.completed()).isEqualTo(plans.size());
        assertThat(factory.preparations).hasSize(plans.size());
        assertThat(leaders.parts.get()).isEqualTo(2 * plans.size());
        for (TableBucketWriteResult<TestingWriteResult> result : results.values()) {
            assertThat(checkNotNull(result.writeResult()).getWriteResult()).isEqualTo(PREPARED);
        }
    }

    /** No deletes are fetched nor prepared for a round on the empty lake, which deletes nothing. */
    @Test
    void testNothingIsPreparedOnTheEmptyLake() throws Exception {
        Map<TableBucket, TieringLogSplit> plans = plannedRounds("empty_lake_deletes", -1L);
        Leaders leaders = new Leaders(null);
        PreparingFactory factory = new PreparingFactory(null);

        Map<TableBucket, TableBucketWriteResult<TestingWriteResult>> results =
                readAll(plans, leaders, factory, new MetricListener(), null);

        assertThat(leaders.parts.get()).isZero();
        assertThat(factory.preparations).isEmpty();
        assertThat(results).hasSize(plans.size());
        for (TableBucketWriteResult<TestingWriteResult> result : results.values()) {
            assertThat(result.preparationFailure()).isNull();
            assertThat(checkNotNull(result.writeResult()).getWriteResult()).isNotEqualTo(PREPARED);
        }
    }

    /** A wait for delete files returns once the reader is woken up, not after a poll's time. */
    @Test
    void testWakeUpEndsTheWaitForDeletes() throws Exception {
        Map<TableBucket, TieringLogSplit> plans = plannedRounds("woken_reader", SNAPSHOT);
        Leaders leaders = new Leaders(new CountDownLatch(1));
        PreparingFactory factory = new PreparingFactory(null);
        try (TieringSplitReader<TestingWriteResult> reader =
                new DeletesReader(conn, leaders, factory, Duration.ofMinutes(5), null)) {
            addSplits(reader, plans);
            fetchUntil(
                    reader,
                    new HashMap<>(),
                    new HashSet<>(),
                    () -> factory.completed() == plans.size());
            Thread waker =
                    new Thread(
                            () -> {
                                try {
                                    Thread.sleep(500);
                                } catch (InterruptedException e) {
                                    return;
                                }
                                reader.wakeUp();
                            });
            long start = System.currentTimeMillis();
            waker.start();
            RecordsWithSplitIds<TableBucketWriteResult<TestingWriteResult>> fetched =
                    reader.fetch();
            waker.join();
            assertThat(fetched.finishedSplits()).isEmpty();
            assertThat(System.currentTimeMillis() - start).isLessThan(30_000);
        }
    }

    @Test
    void testClosedReaderDiscardsThePreparationsItsResultsWaitFor() throws Exception {
        Map<TableBucket, TieringLogSplit> plans = plannedRounds("closed_reader", SNAPSHOT);
        Leaders leaders = new Leaders(new CountDownLatch(1));
        PreparingFactory factory = new PreparingFactory(null);
        try (TieringSplitReader<TestingWriteResult> reader =
                new DeletesReader(conn, leaders, factory, Duration.ofMillis(200), null)) {
            addSplits(reader, plans);
            fetchUntil(
                    reader,
                    new HashMap<>(),
                    new HashSet<>(),
                    () -> factory.completed() == plans.size());
        }
        assertThat(factory.preparations).hasSize(plans.size());
        for (RecordedPreparation preparation : factory.preparations.values()) {
            assertThat(preparation.closed).isTrue();
        }
        assertThat(factory.closed.get()).isEqualTo(1);
    }

    /** The leader does not cover the planned snapshot, so the reader's own fetch fails. */
    @Test
    void testOwnFetchAsksTheLeaderAndFailsTheRoundOnAFailedFetch() throws Exception {
        Map<TableBucket, TieringLogSplit> plans = plannedRounds("own_fetch", SNAPSHOT);
        PreparingFactory factory = new PreparingFactory(null);
        Map<TableBucket, TableBucketWriteResult<TestingWriteResult>> results =
                readAll(plans, null, factory, new MetricListener(), 2_000L);
        assertThat(results).hasSize(plans.size());
        for (TableBucketWriteResult<TestingWriteResult> result : results.values()) {
            assertThat(result.preparationFailure()).isNotNull();
        }
    }

    /** A preparer that cannot be created fails the round like a failed preparation. */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testFailedPreparationFailsTheRound(boolean noPreparer) throws Exception {
        Map<TableBucket, TieringLogSplit> plans =
                plannedRounds(noPreparer ? "no_preparer" : "failed_preparation", SNAPSHOT);
        PreparingFactory factory =
                new PreparingFactory(noPreparer ? "no catalog" : null) {
                    @Override
                    TestingWriteResult finish(RecordedPreparation preparation) throws IOException {
                        throw new IOException("the lake is not there");
                    }
                };
        MetricListener metrics = new MetricListener();
        Map<TableBucket, TableBucketWriteResult<TestingWriteResult>> results =
                readAll(plans, new Leaders(null), factory, metrics, null);
        for (TableBucketWriteResult<TestingWriteResult> result : results.values()) {
            assertThat(result.preparationFailure())
                    .contains(noPreparer ? "no catalog" : "the lake is not there");
            assertThat(result.preparationFailureKind()).isEqualTo(PreparationFailureKind.RETRIABLE);
        }
        assertThat(preparationFailures(metrics)).isEqualTo(plans.size());
        assertThat(compactionJoinMismatches(metrics)).isZero();
        assertThat(factory.preparations.values()).allMatch(p -> p.closed);
    }

    /** A compaction join mismatch fails like any preparation and is also counted as a mismatch. */
    @Test
    void testCompactionJoinMismatchFailsTheRound() throws Exception {
        Map<TableBucket, TieringLogSplit> plans = plannedRounds("join_mismatch", SNAPSHOT);
        PreparingFactory factory =
                new PreparingFactory(null) {
                    @Override
                    TestingWriteResult finish(RecordedPreparation preparation) throws IOException {
                        throw new CompactionJoinMismatchException("the join does not match");
                    }
                };
        MetricListener metrics = new MetricListener();
        Map<TableBucket, TableBucketWriteResult<TestingWriteResult>> results =
                readAll(plans, new Leaders(null), factory, metrics, null);
        assertThat(results).hasSize(plans.size());
        for (TableBucketWriteResult<TestingWriteResult> result : results.values()) {
            assertThat(result.preparationFailure()).contains("the join does not match");
            assertThat(result.preparationFailureKind())
                    .isEqualTo(PreparationFailureKind.COMPACTION_JOIN_MISMATCH);
        }
        assertThat(preparationFailures(metrics)).isEqualTo(plans.size());
        assertThat(compactionJoinMismatches(metrics)).isEqualTo(plans.size());
    }

    /** The stop's message names the table, the snapshot and the cause. */
    @Test
    void testPreparationThatNoAttemptCanDoStopsTiering() throws Exception {
        Map<TableBucket, TieringLogSplit> plans = plannedRounds("stop_preparation", SNAPSHOT);
        String stop =
                LakeTableTieringStoppedException.of(
                                "db.stop_preparation",
                                SNAPSHOT,
                                "data file f.parquet has 2 deletion vectors",
                                "rewrite the data file")
                        .getMessage();
        PreparingFactory factory =
                new PreparingFactory(null) {
                    @Override
                    TestingWriteResult finish(RecordedPreparation preparation) {
                        throw new LakeTableTieringStoppedException(stop);
                    }
                };
        MetricListener metrics = new MetricListener();
        Map<TableBucket, TableBucketWriteResult<TestingWriteResult>> results =
                readAll(plans, new Leaders(null), factory, metrics, null);
        assertThat(results).hasSize(plans.size());
        for (TableBucketWriteResult<TestingWriteResult> result : results.values()) {
            assertThat(result.preparationFailure()).isEqualTo(stop);
            assertThat(result.preparationFailureKind())
                    .isEqualTo(PreparationFailureKind.STOPS_TIERING);
        }
        assertThat(preparationFailures(metrics)).isEqualTo(plans.size());
        assertThat(compactionJoinMismatches(metrics)).isZero();
    }

    @Test
    void testLatePreparationFailsTheRoundAndIsDiscarded() throws Exception {
        Map<TableBucket, TieringLogSplit> plans = plannedRounds("late_prepared", SNAPSHOT);
        CountDownLatch release = new CountDownLatch(1);
        PreparingFactory factory =
                new PreparingFactory(null) {
                    @Override
                    TestingWriteResult finish(RecordedPreparation preparation) throws IOException {
                        try {
                            release.await();
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new IOException(e);
                        }
                        return super.finish(preparation);
                    }
                };
        Map<TableBucket, TableBucketWriteResult<TestingWriteResult>> results = new HashMap<>();
        try (TieringSplitReader<TestingWriteResult> reader =
                new DeletesReader(conn, new Leaders(null), factory, Duration.ofMillis(200), 500L)) {
            addSplits(reader, plans);
            fetchUntil(reader, results, new HashSet<>(), () -> results.size() == plans.size());

            for (TableBucketWriteResult<TestingWriteResult> result : results.values()) {
                assertThat(result.preparationFailure()).contains("not prepared within 500 ms");
            }
            release.countDown();
            CommonTestUtils.waitUntil(
                    () ->
                            factory.preparations.values().stream()
                                    .allMatch(p -> p.finished && p.closed),
                    Duration.ofMinutes(1),
                    "the late preparations are discarded");
        }
    }

    private static byte[] serialized(long... positions) {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream data = new DataOutputStream(bytes)) {
            Roaring64Bitmap.bitmapOf(positions).serialize(data);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return bytes.toByteArray();
    }

    /**
     * The leaders' answers to the fetches of a round's deletes: two parts, the rows at positions 1
     * and 2 of the bucket's data file, once {@code release}, if any, is counted down.
     */
    private static class Leaders implements DvRoundRequests.Fetcher {
        @Nullable private final CountDownLatch release;
        final AtomicInteger parts = new AtomicInteger();

        Leaders(@Nullable CountDownLatch release) {
            this.release = release;
        }

        static Leaders failing() {
            return new Leaders(null) {
                @Override
                public GetDvSnapshotResponse fetch(
                        TableBucket bucket, long snapshotId, @Nullable Long from, long end) {
                    throw new NotLeaderOrFollowerException("moved");
                }
            };
        }

        @Override
        public GetDvSnapshotResponse fetch(
                TableBucket bucket, long snapshotId, @Nullable Long from, long end)
                throws Exception {
            if (release != null) {
                release.await();
            }
            parts.incrementAndGet();
            GetDvSnapshotResponse part =
                    new GetDvSnapshotResponse()
                            .setSnapshotStartOffset(0L)
                            .setRoundNextOffset(from == null ? 1L : end);
            part.addLakeDvEntry()
                    .setFilePath("data-" + bucket.getBucket())
                    .setDeletedPositionsBitmap(serialized(from == null ? 1L : 2L));
            return part;
        }
    }

    /**
     * A reader that polls {@code pollTimeout} at most, its rounds' deletes fetched from {@code
     * leaders} if not null, and their masks fetched from the leaders as of the empty lake.
     */
    private static class DeletesReader extends TieringSplitReader<TestingWriteResult> {
        @Nullable private final Leaders leaders;

        DeletesReader(
                Connection connection,
                @Nullable Leaders leaders,
                RecordingFactory factory,
                Duration pollTimeout,
                @Nullable Long deletesTimeoutMs) {
            this(connection, leaders, factory, pollTimeout, deletesTimeoutMs, new MetricListener());
        }

        DeletesReader(
                Connection connection,
                @Nullable Leaders leaders,
                RecordingFactory factory,
                Duration pollTimeout,
                @Nullable Long deletesTimeoutMs,
                MetricListener metrics) {
            super(
                    connection,
                    factory,
                    Thread.currentThread().getContextClassLoader(),
                    pollTimeout,
                    new TieringMetrics(
                            InternalSourceReaderMetricGroup.mock(metrics.getMetricGroup())),
                    null,
                    new Configuration());
            this.leaders = leaders;
            if (deletesTimeoutMs != null) {
                setDeletesTimeout(deletesTimeoutMs);
            }
        }

        @Override
        protected CompletableFuture<RoundMask.Fetched> fetchRoundMask(TieringLogSplit split) {
            return super.fetchRoundMask(onSnapshot(split, -1L));
        }

        @Override
        protected DvRoundRequests.Fetcher roundDeletesFetcher(TablePath tablePath) {
            return leaders == null ? super.roundDeletesFetcher(tablePath) : leaders;
        }
    }

    private Map<TableBucket, TableBucketWriteResult<TestingWriteResult>> readAll(
            Map<TableBucket, TieringLogSplit> plans,
            @Nullable Leaders leaders,
            RecordingFactory factory,
            MetricListener metrics,
            @Nullable Long deletesTimeoutMs)
            throws Exception {
        Map<TableBucket, TableBucketWriteResult<TestingWriteResult>> results = new HashMap<>();
        Set<String> finished = new HashSet<>();
        try (TieringSplitReader<TestingWriteResult> reader =
                new DeletesReader(
                        conn,
                        leaders,
                        factory,
                        Duration.ofMillis(200),
                        deletesTimeoutMs,
                        metrics)) {
            addSplits(reader, plans);
            fetchUntil(reader, results, finished, () -> finished.size() == plans.size());
        }
        return results;
    }

    private static TieringLogSplit onSnapshot(TieringLogSplit split, long snapshotId) {
        return TieringLogSplit.plannedRound(
                split.getTablePath(),
                split.getTableBucket(),
                split.getPartitionName(),
                split.getStartingOffset(),
                split.getStoppingOffset(),
                snapshotId,
                split.isRoundCapped());
    }

    private static void addSplits(
            TieringSplitReader<TestingWriteResult> reader,
            Map<TableBucket, TieringLogSplit> plans) {
        List<FlinkTieringSplit> splits = new ArrayList<>();
        for (TieringLogSplit split : plans.values()) {
            splits.add(new FlinkTieringSplit(split.copy(plans.size())));
        }
        reader.handleSplitsChanges(new SplitsAddition<>(splits));
    }

    private static void fetch(
            TieringSplitReader<TestingWriteResult> reader,
            Map<TableBucket, TableBucketWriteResult<TestingWriteResult>> results,
            Set<String> finished)
            throws Exception {
        RecordsWithSplitIds<TableBucketWriteResult<TestingWriteResult>> fetched = reader.fetch();
        finished.addAll(fetched.finishedSplits());
        while (fetched.nextSplit() != null) {
            TableBucketWriteResult<TestingWriteResult> result = fetched.nextRecordFromSplit();
            results.put(result.tableBucket(), result);
        }
    }

    private static void fetchUntil(
            TieringSplitReader<TestingWriteResult> reader,
            Map<TableBucket, TableBucketWriteResult<TestingWriteResult>> results,
            Set<String> finished,
            BooleanSupplier done)
            throws Exception {
        long deadline = System.currentTimeMillis() + Duration.ofMinutes(2).toMillis();
        do {
            assertThat(System.currentTimeMillis())
                    .as("the rounds end, %s ended", finished.size())
                    .isLessThan(deadline);
            fetch(reader, results, finished);
        } while (!done.getAsBoolean());
    }

    /** Writes two versions of 30 keys and plans every bucket's round on {@code snapshotId}. */
    private Map<TableBucket, TieringLogSplit> plannedRounds(String table, long snapshotId)
            throws Exception {
        TablePath tablePath = TablePath.of(DB, table);
        admin.createTable(tablePath, DV_TABLE_DESCRIPTOR, true).get();
        long tableId = admin.getTableInfo(tablePath).get().getTableId();
        for (int bucket = 0; bucket < BUCKETS; bucket++) {
            FLUSS_CLUSTER_EXTENSION.waitUntilAllReplicaReady(new TableBucket(tableId, bucket));
        }
        try (Table t = conn.getTable(tablePath)) {
            UpsertWriter writer = t.newUpsert().createWriter();
            for (int version = 0; version < 2; version++) {
                for (int key = 0; key < 30; key++) {
                    writer.upsert(row(key, "v" + version + "_" + key));
                }
                writer.flush();
            }
        }
        Map<TableBucket, TieringLogSplit> plans = new HashMap<>();
        for (int bucket = 0; bucket < BUCKETS; bucket++) {
            TableBucket tb = new TableBucket(tableId, bucket);
            long highWatermark =
                    admin.listOffsets(
                                    tablePath,
                                    Collections.singletonList(bucket),
                                    new OffsetSpec.LatestSpec())
                            .all()
                            .get()
                            .get(bucket);
            plans.put(
                    tb,
                    TieringLogSplit.plannedRound(
                            tablePath, tb, null, 0, highWatermark, snapshotId, false));
        }
        return plans;
    }

    private static long compactionJoinMismatches(MetricListener metrics) {
        return metrics.getCounter(
                        TieringMetrics.FLUSS_METRIC_GROUP,
                        TieringMetrics.TIERING_SERVICE_GROUP,
                        MetricNames.TIERING_SERVICE_DV_COMPACTION_JOIN_MISMATCHES)
                .map(Counter::getCount)
                .orElse(0L);
    }

    private static long preparationFailures(MetricListener metrics) {
        return metrics.getCounter(
                        TieringMetrics.FLUSS_METRIC_GROUP,
                        TieringMetrics.TIERING_SERVICE_GROUP,
                        MetricNames.TIERING_SERVICE_DV_ROUND_PREPARATION_FAILURES)
                .map(Counter::getCount)
                .orElse(0L);
    }

    /** What a preparation of a {@link PreparingFactory} was given and did. */
    private static final class RecordedPreparation {
        final long[] round;
        final Map<String, List<Long>> deletes = new ConcurrentHashMap<>();
        volatile boolean finished;
        volatile boolean closed;

        RecordedPreparation(long snapshotId, long startOffset, long endOffset) {
            this.round = new long[] {snapshotId, startOffset, endOffset};
        }
    }

    /**
     * A factory whose preparers record what they get and finish with {@link #PREPARED}, or fail to
     * be created with {@code createFailure} if given.
     */
    private static class PreparingFactory extends RecordingFactory
            implements SupportsDeletionVectorTiering {
        @Nullable private final String createFailure;
        final Map<TableBucket, RecordedPreparation> preparations = new ConcurrentHashMap<>();
        final AtomicInteger created = new AtomicInteger();
        final AtomicInteger closed = new AtomicInteger();

        PreparingFactory(@Nullable String createFailure) {
            this.createFailure = createFailure;
        }

        TestingWriteResult finish(RecordedPreparation preparation) throws IOException {
            return new TestingWriteResult(PREPARED);
        }

        @Override
        public LakeSource<?> createLakeSource(TablePath lakeTablePath) {
            throw new UnsupportedOperationException();
        }

        @Override
        public DeletionVectorPreparer<TestingWriteResult> createDeletionVectorPreparer(
                TableInfo tableInfo) throws IOException {
            created.incrementAndGet();
            if (createFailure != null) {
                throw new IOException(createFailure);
            }
            return new DeletionVectorPreparer<TestingWriteResult>() {
                @Override
                public DeletionVectorPreparer.Preparation<TestingWriteResult> start(
                        TableBucket bucket, long snapshotId, long startOffset, long endOffset) {
                    RecordedPreparation recorded =
                            new RecordedPreparation(snapshotId, startOffset, endOffset);
                    preparations.put(bucket, recorded);
                    return new DeletionVectorPreparer.Preparation<TestingWriteResult>() {
                        @Override
                        public void delete(String dataFile, PrimitiveIterator.OfLong positions) {
                            List<Long> list =
                                    recorded.deletes.computeIfAbsent(
                                            dataFile, f -> new CopyOnWriteArrayList<>());
                            positions.forEachRemaining((long p) -> list.add(p));
                        }

                        @Override
                        public TestingWriteResult finish(TestingWriteResult writeResult)
                                throws IOException {
                            TestingWriteResult prepared = PreparingFactory.this.finish(recorded);
                            recorded.finished = true;
                            return prepared;
                        }

                        @Override
                        public void close() {
                            recorded.closed = true;
                        }
                    };
                }

                @Override
                public void close() {
                    closed.incrementAndGet();
                }
            };
        }
    }

    /** Creates writers that count their records and whether they completed. */
    private static class RecordingFactory extends TestingLakeTieringFactory {
        final List<RecordingWriter> writers = new CopyOnWriteArrayList<>();

        final Map<TableBucket, WriterInitContext> contexts = new ConcurrentHashMap<>();

        @Override
        public LakeWriter<TestingWriteResult> createLakeWriter(WriterInitContext context) {
            contexts.put(context.tableBucket(), context);
            RecordingWriter writer = new RecordingWriter();
            writers.add(writer);
            return writer;
        }

        int completed() {
            int completed = 0;
            for (RecordingWriter writer : writers) {
                if (writer.completed) {
                    completed++;
                }
            }
            return completed;
        }
    }

    private static class RecordingWriter implements LakeWriter<TestingWriteResult> {
        volatile int records;
        volatile boolean completed;

        @Override
        public void write(LogRecord record) {
            records++;
        }

        @Override
        public TestingWriteResult complete() {
            completed = true;
            return new TestingWriteResult(records);
        }

        @Override
        public void close() {}
    }
}
