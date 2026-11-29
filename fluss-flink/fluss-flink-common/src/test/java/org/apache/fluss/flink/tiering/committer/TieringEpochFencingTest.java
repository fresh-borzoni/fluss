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

package org.apache.fluss.flink.tiering.committer;

import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.client.admin.DvAdmin;
import org.apache.fluss.client.metadata.LakeSnapshot;
import org.apache.fluss.client.tiering.FlussTableLakeSnapshotCommitter;
import org.apache.fluss.client.tiering.TableBucketWriteResult;
import org.apache.fluss.client.tiering.TieringCommitter;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.FlussConfigUtils;
import org.apache.fluss.exception.FencedTieringEpochException;
import org.apache.fluss.exception.LakeTableSnapshotNotExistException;
import org.apache.fluss.flink.tiering.TestingWriteResult;
import org.apache.fluss.flink.tiering.source.TieringTestBase;
import org.apache.fluss.lake.committer.CommittedLakeSnapshot;
import org.apache.fluss.lake.committer.CommitterInitContext;
import org.apache.fluss.lake.committer.LakeBaseChangedException;
import org.apache.fluss.lake.committer.LakeCommitResult;
import org.apache.fluss.lake.committer.LakeCommitter;
import org.apache.fluss.lake.committer.PartitionMarkDoneCommitter;
import org.apache.fluss.lake.committer.SupportsPositionDeleteCommit;
import org.apache.fluss.lake.dv.PreparedDeletionVectors;
import org.apache.fluss.lake.dv.PreparedDeletionVectorsProvider;
import org.apache.fluss.lake.dv.index.IndexRegistration;
import org.apache.fluss.lake.dv.index.PositionIndexStore;
import org.apache.fluss.lake.serializer.SimpleVersionedSerializer;
import org.apache.fluss.lake.source.FileChangePlan;
import org.apache.fluss.lake.source.LakeSource;
import org.apache.fluss.lake.source.LakeSplit;
import org.apache.fluss.lake.source.Planner;
import org.apache.fluss.lake.source.RecordReader;
import org.apache.fluss.lake.source.SupportsFileChangePlanning;
import org.apache.fluss.lake.writer.DeletionVectorPreparer;
import org.apache.fluss.lake.writer.LakeTieringFactory;
import org.apache.fluss.lake.writer.LakeWriter;
import org.apache.fluss.lake.writer.SupportsDeletionVectorTiering;
import org.apache.fluss.lake.writer.WriterInitContext;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.predicate.Predicate;
import org.apache.fluss.rpc.messages.LakeTieringHeartbeatRequest;
import org.apache.fluss.rpc.messages.LakeTieringHeartbeatResponse;
import org.apache.fluss.rpc.messages.PbLakeTieringTableInfo;
import org.apache.fluss.utils.ExceptionUtils;

import org.apache.flink.metrics.groups.UnregisteredMetricsGroup;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import javax.annotation.Nullable;

import java.io.IOException;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;

import static org.apache.fluss.lake.committer.LakeCommitter.FLUSS_LAKE_SNAP_BASE_PROPERTY;
import static org.apache.fluss.testutils.common.CommonTestUtils.waitValue;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests that rounds of a table the coordinator took from their tiering service stop instead of
 * committing, like when the service is cut off for longer than the tiering service timeout.
 */
class TieringEpochFencingTest extends TieringTestBase {

    private Configuration flussConfig;
    private FlussTableLakeSnapshotCommitter snapshotCommitter;
    private FakeLakeCommitter lakeCommitter;
    private FakeLakeTieringFactory lakeTieringFactory;

    @BeforeEach
    protected void beforeEach() throws Exception {
        super.beforeEach();
        flussConfig = new Configuration(clientConf);
        // the derived committer's position index lives under the remote data dir
        flussConfig.set(ConfigOptions.REMOTE_DATA_DIR, FLUSS_CLUSTER_EXTENSION.getRemoteDataDir());
        snapshotCommitter = new FlussTableLakeSnapshotCommitter(flussConfig);
        snapshotCommitter.open();
        lakeCommitter = new FakeLakeCommitter();
        lakeTieringFactory = new FakeLakeTieringFactory(lakeCommitter);
    }

    @AfterEach
    void afterEach() throws Exception {
        snapshotCommitter.close();
    }

    @Test
    void testRoundOfTakenTableStopsBeforeItsLakeCommit() throws Exception {
        TablePath tablePath = TablePath.of(DEFAULT_DB, "taken_before_lake_commit");
        long tableId = createTable(tablePath, DEFAULT_PK_TABLE_DESCRIPTOR);
        TieringCommitter<TestingWriteResult, TestingCommittable> committer = plainCommitter();
        long epoch = takeTable(tableId);
        snapshotCommitter.fenceOnTieringEpoch(tableId, epoch);
        committer.commitWriteResults(tableId, tablePath, roundResults(tableId, tablePath, 10));
        assertThat(registeredSnapshot(tablePath).getSnapshotId()).isEqualTo(1);

        // the table is handed to another tiering service: this one's next round stops before
        // its lake commit
        failTable(tableId, epoch);
        assertThat(takeTable(tableId)).isEqualTo(epoch + 1);
        assertThatThrownBy(
                        () ->
                                committer.commitWriteResults(
                                        tableId, tablePath, roundResults(tableId, tablePath, 20)))
                .satisfies(TieringEpochFencingTest::assertFenced);
        assertThat(lakeCommitter.commits).hasValue(1);
        LakeSnapshot registered = registeredSnapshot(tablePath);
        assertThat(registered.getSnapshotId()).isEqualTo(1);
        assertThat(registered.getTableBucketsOffset())
                .containsEntry(new TableBucket(tableId, 0), 10L);
    }

    /**
     * A committer that does not derive deletion vectors refuses a table with them: its lake commit
     * would add the round's rows without deleting their old versions.
     */
    @Test
    void testPlainCommitterRefusesTableWithDeletionVectors() throws Exception {
        TablePath tablePath = TablePath.of(DEFAULT_DB, "plain_committer_dv_table");
        long tableId = createTable(tablePath, DEFAULT_PK_TABLE_DESCRIPTOR);
        // the cluster's lake format refuses to create a table with deletion vectors, so the
        // committer is shown the table as one with them
        TableInfo plain = admin.getTableInfo(tablePath).get();
        TableInfo withDeletionVectors =
                TableInfo.of(
                        tablePath,
                        tableId,
                        plain.getSchemaId(),
                        TableDescriptor.builder(plain.toTableDescriptor())
                                .property(
                                        ConfigOptions.TABLE_DATALAKE_DELETION_VECTORS_ENABLED, true)
                                .build(),
                        plain.getRemoteDataDir(),
                        plain.getCreatedTime(),
                        plain.getModifiedTime());
        Admin dvAdmin =
                (Admin)
                        Proxy.newProxyInstance(
                                Admin.class.getClassLoader(),
                                new Class<?>[] {Admin.class},
                                (proxy, method, args) ->
                                        method.getName().equals("getTableInfo")
                                                ? CompletableFuture.completedFuture(
                                                        withDeletionVectors)
                                                : method.invoke(admin, args));

        assertThatThrownBy(
                        () ->
                                new TieringCommitter<>(
                                                dvAdmin,
                                                flussConfig,
                                                new Configuration(),
                                                lakeTieringFactory,
                                                snapshotCommitter)
                                        .commitWriteResults(
                                                tableId,
                                                tablePath,
                                                roundResults(tableId, tablePath, 10)))
                .hasMessageContaining(ConfigOptions.TABLE_DATALAKE_DELETION_VECTORS_ENABLED.key());
        assertThat(lakeCommitter.commits).hasValue(0);
        assertThatThrownBy(() -> admin.getLatestLakeSnapshot(tablePath).get())
                .hasCauseInstanceOf(LakeTableSnapshotNotExistException.class);
    }

    @Test
    void testFencedRegistrationStopsTheRound() throws Exception {
        TablePath tablePath = TablePath.of(DEFAULT_DB, "taken_during_lake_commit");
        long tableId = createTable(tablePath, DEFAULT_PK_TABLE_DESCRIPTOR);
        TieringCommitter<TestingWriteResult, TestingCommittable> committer = plainCommitter();
        long epoch = takeTable(tableId);
        snapshotCommitter.fenceOnTieringEpoch(tableId, epoch);

        // the table is handed to another tiering service while the lake commit runs: the lake
        // snapshot stays unregistered, for the new owner's next round to register
        lakeCommitter.onCommit = () -> failTable(tableId, epoch);
        assertThatThrownBy(
                        () ->
                                committer.commitWriteResults(
                                        tableId, tablePath, roundResults(tableId, tablePath, 10)))
                .satisfies(TieringEpochFencingTest::assertFenced);
        assertThat(lakeCommitter.commits).hasValue(1);
        assertThat(lakeCommitter.aborts).hasValue(0);
        assertThatThrownBy(() -> admin.getLatestLakeSnapshot(tablePath).get())
                .hasCauseInstanceOf(LakeTableSnapshotNotExistException.class);
    }

    /**
     * A foreign commit on the round's base fails the round without a replan; the lake rejected the
     * round's commit, so its files are deleted.
     */
    @Test
    void testBaseChangeFailsTheRound() throws Exception {
        TablePath tablePath = TablePath.of(DEFAULT_DB, "base_change");
        long tableId = createTable(tablePath, DEFAULT_PK_TABLE_DESCRIPTOR);
        snapshotCommitter.fenceOnTieringEpoch(tableId, takeTable(tableId));

        lakeCommitter.onRoundCommit =
                () -> {
                    throw new LakeBaseChangedException(
                            "moved past base", new IOException("another engine committed"));
                };
        assertThatThrownBy(
                        () ->
                                derivedCommitter()
                                        .commitRound(
                                                tableId,
                                                tablePath,
                                                admin.getTableInfo(tablePath).get(),
                                                roundResults(tableId, tablePath, 10, -1L, 0L)))
                .isInstanceOf(LakeBaseChangedException.class);
        assertThat(lakeCommitter.roundCommits).hasValue(1);
        // not planned again
        assertThat(lakeCommitter.attempts).hasValue(1);
        assertThat(lakeCommitter.aborts).hasValue(1);
        assertThatThrownBy(() -> admin.getLatestLakeSnapshot(tablePath).get())
                .hasCauseInstanceOf(LakeTableSnapshotNotExistException.class);
    }

    /**
     * A cut-off service's rewrite reaches the lake and the index store but not Fluss. Its change is
     * an orphan, so a rewrite on top of it must not stop the table.
     */
    @Test
    void testRewriteLeftOutOfFlussByCutOffServiceIsTakenOver() throws Exception {
        TablePath tablePath = TablePath.of(DEFAULT_DB, "rewrite_left_out_of_fluss");
        long tableId = createTable(tablePath, DEFAULT_PK_TABLE_DESCRIPTOR);
        snapshotCommitter.fenceOnTieringEpoch(tableId, takeTable(tableId));
        DerivedDvTieringCommitter<TestingWriteResult, TestingCommittable> committer =
                derivedCommitter();
        committer.commitRound(
                tableId,
                tablePath,
                admin.getTableInfo(tablePath).get(),
                roundResults(tableId, tablePath, 10, -1L, 0L));
        long base = registeredSnapshot(tablePath).getSnapshotId();

        // the cut-off service's rewrite base + 1: its change is in the store, never in Fluss
        PositionIndexStore store =
                PositionIndexStore.forTable(
                        FlussConfigUtils.getDefaultRemoteDataDir(flussConfig),
                        tablePath,
                        tableId,
                        null);
        store.commitChange(77L, base, IndexRegistration.NO_FILE_ID, Collections.emptyMap());
        // the next service's rewrite, base + 2 on top of it
        lakeTieringFactory.lakeSource = new FakeLakeSource(base + 2);
        lakeCommitter.snapshots.set((int) base + 2);

        // the round, prepared on the base, re-indexes both rewrites at once and is tiered again
        assertThatThrownBy(
                        () ->
                                committer.commitRound(
                                        tableId,
                                        tablePath,
                                        admin.getTableInfo(tablePath).get(),
                                        roundResults(tableId, tablePath, 20, base, 10L)))
                .hasMessageContaining("was rewritten since base snapshot " + base);
        assertThat(registeredSnapshot(tablePath).getSnapshotId()).isEqualTo(base + 2);
        RoundOutcome<TestingCommittable> outcome =
                committer.commitRound(
                        tableId,
                        tablePath,
                        admin.getTableInfo(tablePath).get(),
                        roundResults(tableId, tablePath, 20, base + 2, 10L));

        assertThat(outcome.reindex()).isNull();
        LakeSnapshot registered = registeredSnapshot(tablePath);
        assertThat(registered.getSnapshotId()).isEqualTo(base + 3);
        assertThat(registered.getTableBucketsOffset())
                .containsEntry(new TableBucket(tableId, 0), 20L);
        assertThat(DvAdmin.of(admin).lakeIndexHistory(tablePath).get().registrations())
                .containsOnlyKeys(base, base + 2, base + 3);
    }

    private TieringCommitter<TestingWriteResult, TestingCommittable> plainCommitter() {
        return new TieringCommitter<>(
                admin, flussConfig, new Configuration(), lakeTieringFactory, snapshotCommitter);
    }

    private DerivedDvTieringCommitter<TestingWriteResult, TestingCommittable> derivedCommitter() {
        return new DerivedDvTieringCommitter<>(
                admin,
                flussConfig,
                new Configuration(),
                lakeTieringFactory,
                snapshotCommitter,
                UnregisteredMetricsGroup.createOperatorMetricGroup(),
                null);
    }

    private static List<TableBucketWriteResult<TestingWriteResult>> roundResults(
            long tableId, TablePath tablePath, long logEndOffset) {
        List<TableBucketWriteResult<TestingWriteResult>> results = new ArrayList<>();
        results.add(
                new TableBucketWriteResult<>(
                        tablePath,
                        new TableBucket(tableId, 0),
                        null,
                        new TestingWriteResult(1),
                        logEndOffset,
                        logEndOffset,
                        1));
        return results;
    }

    /**
     * The results of a round of a table with deletion vectors on {@code base}, whose delete files
     * its reader prepared from {@code baseOffset} on; a base of -1 for the first round.
     */
    private static List<TableBucketWriteResult<TestingWriteResult>> roundResults(
            long tableId, TablePath tablePath, long logEndOffset, long base, long baseOffset) {
        List<TableBucketWriteResult<TestingWriteResult>> results = new ArrayList<>();
        results.add(
                new TableBucketWriteResult<>(
                        tablePath,
                        new TableBucket(tableId, 0),
                        null,
                        base > 0
                                ? new PreparedTestingWriteResult(
                                        1,
                                        new PreparedDeletionVectors(base, baseOffset, logEndOffset))
                                : new TestingWriteResult(1),
                        logEndOffset,
                        logEndOffset,
                        1));
        return results;
    }

    /** A write result whose reader prepared its delete files for a round. */
    static final class PreparedTestingWriteResult extends TestingWriteResult
            implements PreparedDeletionVectorsProvider {
        private final PreparedDeletionVectors round;

        PreparedTestingWriteResult(int writeResult, PreparedDeletionVectors round) {
            super(writeResult);
            this.round = round;
        }

        @Override
        public PreparedDeletionVectors preparedDeletionVectors() {
            return round;
        }
    }

    static void assertFenced(Throwable error) {
        assertThat(ExceptionUtils.findThrowable(error, FencedTieringEpochException.class))
                .as("%s", ExceptionUtils.stringifyException(error))
                .isPresent();
    }

    private static LakeSnapshot registeredSnapshot(TablePath tablePath) throws Exception {
        return admin.getLatestLakeSnapshot(tablePath).get();
    }

    /** Acts as the tiering service the coordinator hands the table to; returns its epoch. */
    static long takeTable(long tableId) {
        return waitValue(
                () -> {
                    LakeTieringHeartbeatResponse response =
                            coordinatorGateway
                                    .lakeTieringHeartbeat(
                                            new LakeTieringHeartbeatRequest().setRequestTable(true))
                                    .get();
                    if (!response.hasTieringTable()) {
                        return Optional.empty();
                    }
                    PbLakeTieringTableInfo table = response.getTieringTable();
                    // tables of other tests are left assigned
                    return table.getTableId() == tableId
                            ? Optional.of(table.getTieringEpoch())
                            : Optional.empty();
                },
                Duration.ofMinutes(1),
                "The coordinator did not hand out table " + tableId);
    }

    /** Fails the round of the table, so the coordinator hands it out under the next epoch. */
    static void failTable(long tableId, long tieringEpoch) throws Exception {
        int coordinatorEpoch =
                coordinatorGateway
                        .lakeTieringHeartbeat(new LakeTieringHeartbeatRequest())
                        .get()
                        .getCoordinatorEpoch();
        LakeTieringHeartbeatRequest request = new LakeTieringHeartbeatRequest();
        request.addFailedTable()
                .setTableId(tableId)
                .setCoordinatorEpoch(coordinatorEpoch)
                .setTieringEpoch(tieringEpoch);
        assertThat(
                        coordinatorGateway
                                .lakeTieringHeartbeat(request)
                                .get()
                                .getFailedTableRespAt(0)
                                .hasError())
                .isFalse();
    }

    /** A lake action run during a commit. */
    @FunctionalInterface
    interface CommitAction {
        void run() throws Exception;
    }

    /** A lake committer counting its commits, which runs the test's actions during them. */
    static final class FakeLakeCommitter
            implements PartitionMarkDoneCommitter<TestingWriteResult, TestingCommittable>,
                    SupportsPositionDeleteCommit<TestingWriteResult, TestingCommittable> {

        // attempted commits of tables without deletion vectors, and fenced round commits of
        // tables with them
        final AtomicInteger commits = new AtomicInteger();
        final AtomicInteger roundCommits = new AtomicInteger();
        final AtomicInteger aborts = new AtomicInteger();
        final AtomicInteger markDones = new AtomicInteger();
        // one per attempt of a derived round, which looks for a lost commit first
        final AtomicInteger attempts = new AtomicInteger();
        final AtomicInteger snapshots = new AtomicInteger();
        @Nullable volatile CommitAction onCommit;
        @Nullable volatile CommitAction onRoundCommit;
        // whether a partition mark-done changes the state
        volatile boolean markDoneChanges;
        // the commit of this service the lake has and Fluss has not registered, if any
        @Nullable volatile CommittedLakeSnapshot missing;
        // the snapshot properties of the last commit of another table
        @Nullable volatile Map<String, String> lastProperties;
        // the snapshot properties of the last round of a table with deletion vectors
        @Nullable volatile Map<String, String> lastRoundProperties;
        volatile long lastSnapshotId;

        @Override
        public TestingCommittable toCommittable(List<TestingWriteResult> writeResults) {
            List<Integer> results = new ArrayList<>();
            writeResults.forEach(r -> results.add(r.getWriteResult()));
            return new TestingCommittable(results);
        }

        @Override
        public LakeCommitResult commit(TestingCommittable committable, CommitContext context)
                throws IOException {
            if (context.snapshotProperties().containsKey(FLUSS_LAKE_SNAP_BASE_PROPERTY)) {
                roundCommits.incrementAndGet();
                lastRoundProperties = context.snapshotProperties();
                run(onRoundCommit);
                return LakeCommitResult.unknownReadableSnapshot(nextSnapshot());
            }
            commits.incrementAndGet();
            lastProperties = context.snapshotProperties();
            run(onCommit);
            return LakeCommitResult.committedIsReadable(nextSnapshot());
        }

        private long nextSnapshot() {
            lastSnapshotId = snapshots.incrementAndGet();
            return lastSnapshotId;
        }

        private static void run(@Nullable CommitAction action) throws IOException {
            if (action == null) {
                return;
            }
            try {
                action.run();
            } catch (IOException e) {
                throw e;
            } catch (Exception e) {
                throw new IOException(e);
            }
        }

        @Override
        public boolean preparePartitionMarkDone(TestingCommittable committable) {
            markDones.incrementAndGet();
            return markDoneChanges;
        }

        @Override
        public void abort(TestingCommittable committable) {
            aborts.incrementAndGet();
        }

        @Nullable
        @Override
        public CommittedLakeSnapshot getMissingLakeSnapshot(@Nullable Long knownSnapshotId) {
            attempts.incrementAndGet();
            return missing;
        }

        @Override
        public void close() {}
    }

    /**
     * A lake rewritten up to snapshot {@code lastRewrite} after the first round; no rewritten file
     * needs the tiering readers.
     */
    static final class FakeLakeSource
            implements LakeSource<LakeSplit>, SupportsFileChangePlanning<LakeSplit> {

        private final long lastRewrite;

        FakeLakeSource(long lastRewrite) {
            this.lastRewrite = lastRewrite;
        }

        @Nullable
        @Override
        public FileChangePlan<LakeSplit> planFileChanges(
                long baseSnapshotId, @Nullable Long targetSnapshotId) {
            long target = targetSnapshotId == null ? lastRewrite : targetSnapshotId;
            return baseSnapshotId >= target
                    ? null
                    : new FileChangePlan<>(target, Collections.emptyList(), Collections.emptyMap());
        }

        @Override
        public void withProject(int[][] project) {}

        @Override
        public void withLimit(int limit) {}

        @Override
        public FilterPushDownResult withFilters(List<Predicate> predicates) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Planner<LakeSplit> createPlanner(PlannerContext context) {
            throw new UnsupportedOperationException();
        }

        @Override
        public RecordReader createRecordReader(ReaderContext<LakeSplit> context) {
            throw new UnsupportedOperationException();
        }

        @Override
        public SimpleVersionedSerializer<LakeSplit> getSplitSerializer() {
            throw new UnsupportedOperationException();
        }

        @Override
        public LakeSource<LakeSplit> copy() {
            return this;
        }
    }

    /** A lake tiering factory whose committer and lake source are the test's. */
    static final class FakeLakeTieringFactory
            implements LakeTieringFactory<TestingWriteResult, TestingCommittable>,
                    SupportsDeletionVectorTiering {

        private final FakeLakeCommitter lakeCommitter;
        @Nullable volatile LakeSource<?> lakeSource;

        FakeLakeTieringFactory(FakeLakeCommitter lakeCommitter) {
            this.lakeCommitter = lakeCommitter;
        }

        @Override
        public boolean supportsPartitionMarkDone() {
            return true;
        }

        @Override
        public LakeWriter<TestingWriteResult> createLakeWriter(WriterInitContext context) {
            throw new UnsupportedOperationException();
        }

        @Override
        public SimpleVersionedSerializer<TestingWriteResult> getWriteResultSerializer() {
            throw new UnsupportedOperationException();
        }

        @Override
        public LakeCommitter<TestingWriteResult, TestingCommittable> createLakeCommitter(
                CommitterInitContext context) {
            return lakeCommitter;
        }

        @Override
        public SimpleVersionedSerializer<TestingCommittable> getCommittableSerializer() {
            throw new UnsupportedOperationException();
        }

        @Override
        public LakeSource<?> createLakeSource(TablePath tablePath) {
            // a lake source that finds no rewrite unless the test sets one
            LakeSource<?> source = lakeSource;
            return source == null ? new FakeLakeSource(0) : source;
        }

        @Override
        public DeletionVectorPreparer<TestingWriteResult> createDeletionVectorPreparer(
                TableInfo tableInfo) {
            throw new UnsupportedOperationException();
        }

        /** The last snapshot of the lake, which the committer or the test made. */
        @Override
        public Long currentSnapshotId(TableInfo tableInfo) {
            return (long) lakeCommitter.snapshots.get();
        }
    }
}
