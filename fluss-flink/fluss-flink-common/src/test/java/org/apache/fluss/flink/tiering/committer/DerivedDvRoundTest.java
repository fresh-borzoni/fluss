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

import org.apache.fluss.client.admin.DvAdmin;
import org.apache.fluss.client.metadata.LakeSnapshot;
import org.apache.fluss.client.tiering.FlussTableLakeSnapshotCommitter;
import org.apache.fluss.client.tiering.TableBucketWriteResult;
import org.apache.fluss.client.tiering.TableBucketWriteResult.PreparationFailureKind;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.FlussConfigUtils;
import org.apache.fluss.exception.LakeTableSnapshotNotExistException;
import org.apache.fluss.exception.LakeTableTieringStoppedException;
import org.apache.fluss.flink.tiering.TestingWriteResult;
import org.apache.fluss.flink.tiering.committer.TieringEpochFencingTest.FakeLakeCommitter;
import org.apache.fluss.flink.tiering.committer.TieringEpochFencingTest.FakeLakeSource;
import org.apache.fluss.flink.tiering.committer.TieringEpochFencingTest.FakeLakeTieringFactory;
import org.apache.fluss.flink.tiering.committer.TieringEpochFencingTest.PreparedTestingWriteResult;
import org.apache.fluss.flink.tiering.source.TieringTestBase;
import org.apache.fluss.fs.FileStatus;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.lake.committer.CommittedLakeSnapshot;
import org.apache.fluss.lake.committer.LakeCommitRejectedException;
import org.apache.fluss.lake.committer.LakeCommitResult;
import org.apache.fluss.lake.dv.FilePos;
import org.apache.fluss.lake.dv.PreparedDeletionVectors;
import org.apache.fluss.lake.dv.PreparedDeletionVectorsProvider;
import org.apache.fluss.lake.dv.RowPosSstIndex;
import org.apache.fluss.lake.dv.index.IndexRegistration;
import org.apache.fluss.lake.dv.index.PositionIndexStore;
import org.apache.fluss.lake.dv.index.StagedIndexPart;
import org.apache.fluss.lake.dv.index.StagedIndexPartProvider;
import org.apache.fluss.lake.source.RowPosResult;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.testutils.common.CommonTestUtils;
import org.apache.fluss.utils.clock.Clock;
import org.apache.fluss.utils.clock.SystemClock;

import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.groups.UnregisteredMetricsGroup;
import org.apache.flink.metrics.testutils.MetricListener;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import javax.annotation.Nullable;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.apache.fluss.flink.tiering.committer.TieringEpochFencingTest.failTable;
import static org.apache.fluss.flink.tiering.committer.TieringEpochFencingTest.takeTable;
import static org.apache.fluss.lake.committer.LakeCommitter.FLUSS_LAKE_SNAP_BUCKET_OFFSET_PROPERTY;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

/** Tests the steps of a round of a table with deletion vectors and the order they run in. */
class DerivedDvRoundTest extends TieringTestBase {

    private Configuration flussConfig;
    private Configuration lakeTieringConfig;
    private FlussTableLakeSnapshotCommitter snapshotCommitter;
    private FakeLakeCommitter lakeCommitter;
    private FakeLakeTieringFactory lakeTieringFactory;
    // the metrics of the committer of the last round
    private MetricListener metrics;
    private int trimInterval;
    private int trimRetain;

    @BeforeEach
    protected void beforeEach() throws Exception {
        super.beforeEach();
        flussConfig = new Configuration(clientConf);
        flussConfig.set(ConfigOptions.REMOTE_DATA_DIR, FLUSS_CLUSTER_EXTENSION.getRemoteDataDir());
        lakeTieringConfig = new Configuration();
        snapshotCommitter = new FlussTableLakeSnapshotCommitter(flussConfig);
        snapshotCommitter.open();
        lakeCommitter = new FakeLakeCommitter();
        lakeTieringFactory = new FakeLakeTieringFactory(lakeCommitter);
        trimInterval = DerivedDvRegistrations.TRIM_INTERVAL;
        trimRetain = DerivedDvRegistrations.TRIM_RETAIN;
    }

    @AfterEach
    void afterEach() throws Exception {
        snapshotCommitter.close();
        DerivedDvTestHooks.trimAsInProduction();
    }

    /**
     * The trim runs only after the round is registered in Fluss. Before that, a restarted tablet
     * server rebuilds from the registered snapshot, which an earlier trim must leave rebuildable.
     */
    @Test
    void testTrimRunsOnlyAfterTheRoundIsRegistered() throws Exception {
        TablePath tablePath = TablePath.of(DEFAULT_DB, "trim_after_registration");
        long tableId = createTable(tablePath, DEFAULT_PK_TABLE_DESCRIPTOR);
        trimInterval = 1;
        long epoch = takeTable(tableId);
        snapshotCommitter.fenceOnTieringEpoch(tableId, epoch);
        FsPath checkpoints = new FsPath(lakeTableDir(tablePath), "rowPos/_ckpt");

        // the table is handed to another tiering service during the lake commit, so Fluss
        // rejects the round's registration
        lakeCommitter.onRoundCommit = () -> failTable(tableId, epoch);
        assertThatThrownBy(() -> commitRound(tablePath, roundResults(tableId, tablePath, 10)))
                .satisfies(TieringEpochFencingTest::assertFenced);
        assertThat(checkpoints.getFileSystem().exists(checkpoints)).isFalse();

        // a registered round trims, which checkpoints the bucket first
        lakeCommitter.onRoundCommit = null;
        TablePath registeredPath = TablePath.of(DEFAULT_DB, "trim_after_registration_ok");
        long registeredId = createTable(registeredPath, DEFAULT_PK_TABLE_DESCRIPTOR);
        snapshotCommitter.fenceOnTieringEpoch(registeredId, takeTable(registeredId));
        commitRound(registeredPath, roundResults(registeredId, registeredPath, 20));
        FsPath registeredCheckpoints = new FsPath(lakeTableDir(registeredPath), "rowPos/_ckpt");
        assertThat(registeredCheckpoints.getFileSystem().exists(registeredCheckpoints)).isTrue();
    }

    /**
     * A fresh committer trims once the history is as long as the interval, so a service that fails
     * over more often than the interval still trims.
     */
    @Test
    void testTrimIsDueOnceTheHistoryIsLongEnough() throws Exception {
        TablePath tablePath = TablePath.of(DEFAULT_DB, "trim_across_restarts");
        long tableId = createTable(tablePath, DEFAULT_PK_TABLE_DESCRIPTOR);
        trimInterval = 2;
        snapshotCommitter.fenceOnTieringEpoch(tableId, takeTable(tableId));
        FsPath checkpoints = new FsPath(lakeTableDir(tablePath), "rowPos/_ckpt");

        // every round runs on a new committer, as after a failover
        commitRound(tablePath, roundResults(tableId, tablePath, 10));
        assertThat(exists(checkpoints)).isFalse();
        commitRound(tablePath, roundResults(tableId, tablePath, 20));
        assertThat(exists(checkpoints)).isTrue();
    }

    /**
     * A trim finds the registrations no bucket needs; the next registration drops them in Fluss,
     * and the next trim deletes their changes.
     */
    @Test
    void testTrimmedRegistrationsAreDroppedWithTheNextRegistration() throws Exception {
        TablePath tablePath = TablePath.of(DEFAULT_DB, "registrations_follow_trim");
        long tableId = createTable(tablePath, DEFAULT_PK_TABLE_DESCRIPTOR);
        trimInterval = 1;
        snapshotCommitter.fenceOnTieringEpoch(tableId, takeTable(tableId));
        PositionIndexStore store = PositionIndexStore.forTable(lakeTableDir(tablePath), null);
        TableInfo tableInfo = admin.getTableInfo(tablePath).get();
        DerivedDvTieringCommitter<TestingWriteResult, TestingCommittable> committer =
                newCommitter();
        List<Long> snapshots = new ArrayList<>();
        for (int round = 1; round <= 6; round++) {
            List<PositionIndexStore.ChainEntry> before = chain(tablePath);
            if (!before.isEmpty()) {
                // the bucket's leader checkpoints the history's end, so the trim can cut up to it
                store.writeCheckpoint(
                        before.get(before.size() - 1),
                        new TableBucket(tableId, 0),
                        null,
                        Collections.emptyMap());
            }
            committer.commitRound(
                    tableId, tablePath, tableInfo, roundResults(tableId, tablePath, 10L * round));
            snapshots.add(admin.getLatestLakeSnapshot(tablePath).get().getSnapshotId());
        }

        List<PositionIndexStore.ChainEntry> chain = chain(tablePath);
        assertThat(chain)
                .extracting(e -> e.snapshotId)
                .containsExactlyElementsOf(snapshots.subList(1, 6));
        assertThat(chain.get(0).parentSnapshotId).isEqualTo(snapshots.get(0));
        for (PositionIndexStore.ChainEntry e : chain) {
            assertThat(store.readRecoveryManifest(e.manifest).baseSnapshotId())
                    .isEqualTo(e.parentSnapshotId);
        }
        // the dropped registration's change is gone, the one the next registration drops is not
        assertThat(changeDirs(tablePath)).hasSize(chain.size());
    }

    /** Registrations of foreign rewrites count toward the trim like those of rounds. */
    @Test
    void testReindexedRewritesOfAnIdleTableAreTrimmed() throws Exception {
        TablePath tablePath = TablePath.of(DEFAULT_DB, "idle_rewrites_trim");
        long tableId = createTable(tablePath, DEFAULT_PK_TABLE_DESCRIPTOR);
        trimInterval = 2;
        snapshotCommitter.fenceOnTieringEpoch(tableId, takeTable(tableId));
        TableInfo tableInfo = admin.getTableInfo(tablePath).get();
        DerivedDvTieringCommitter<TestingWriteResult, TestingCommittable> committer =
                newCommitter();
        committer.commitRound(tableId, tablePath, tableInfo, roundResults(tableId, tablePath, 10));
        FsPath checkpoints = new FsPath(lakeTableDir(tablePath), "rowPos/_ckpt");
        assertThat(exists(checkpoints)).isFalse();

        for (int rewrite = 0; rewrite < 2; rewrite++) {
            // another engine rewrote the lake as the next snapshot
            lakeTieringFactory.lakeSource =
                    new FakeLakeSource(lakeCommitter.snapshots.incrementAndGet());
            // the idle round registers the rewrite, whatever it then reports
            catchThrowable(
                    () ->
                            committer.commitRound(
                                    tableId,
                                    tablePath,
                                    tableInfo,
                                    emptyRoundResults(tableId, tablePath, 10)));
        }

        assertThat(chain(tablePath)).hasSize(3);
        assertThat(exists(checkpoints)).isTrue();
    }

    /**
     * The trim judges ages by the time it read the history, so what was young then is kept however
     * late the trim deletes: it may belong to a registration made after the read.
     */
    @Test
    void testTrimKeepsWhatWasYoungWhenItReadTheHistory() throws Exception {
        TablePath tablePath = TablePath.of(DEFAULT_DB, "trim_ages_at_history_read");
        long tableId = createTable(tablePath, DEFAULT_PK_TABLE_DESCRIPTOR);
        trimInterval = 1;
        snapshotCommitter.fenceOnTieringEpoch(tableId, takeTable(tableId));
        commitRound(tablePath, roundResults(tableId, tablePath, 10));
        long base = admin.getLatestLakeSnapshot(tablePath).get().getSnapshotId();
        // a change and its checkpoint, of a registration the trim's history does not have
        PositionIndexStore store = PositionIndexStore.forTable(lakeTableDir(tablePath), null);
        long late = 4242;
        IndexRegistration registration =
                store.commitChange(late, base, IndexRegistration.NO_FILE_ID, new HashMap<>());
        store.writeCheckpoint(
                new PositionIndexStore.ChainEntry(base, base + 100, registration.manifest()),
                new TableBucket(tableId, 0),
                null,
                Collections.emptyMap());

        newCommitter(new PausedAfterFirstReading())
                .commitRound(
                        tableId,
                        tablePath,
                        admin.getTableInfo(tablePath).get(),
                        roundResults(tableId, tablePath, 20));

        assertThat(changeDirs(tablePath)).contains(String.valueOf(late));
        FsPath checkpoint =
                new FsPath(lakeTableDir(tablePath), "rowPos/_ckpt/0/" + late + "/_DONE");
        assertThat(exists(checkpoint)).isTrue();
    }

    /**
     * A history without the latest snapshot's registration, as an older tablet server answers,
     * fails the round before it hands out a file id: ids would restart at 0 and mask other files.
     */
    @Test
    void testRoundOnAHistoryWithoutTheLatestRegistrationFails() throws Exception {
        TablePath tablePath = TablePath.of(DEFAULT_DB, "history_without_registration");
        long tableId = createTable(tablePath, DEFAULT_PK_TABLE_DESCRIPTOR);
        snapshotCommitter.fenceOnTieringEpoch(tableId, takeTable(tableId));
        commitRound(tablePath, roundResults(tableId, tablePath, 10));
        // the latest snapshot is registered without its index change
        TableBucket bucket = new TableBucket(tableId, 0);
        long latest = lakeCommitter.snapshots.incrementAndGet();
        String offsets =
                snapshotCommitter.prepareCompleteLakeSnapshot(
                        tableId, tablePath, Collections.singletonMap(bucket, 10L));
        snapshotCommitter.commit(
                tableId,
                latest,
                offsets,
                offsets,
                Collections.singletonMap(bucket, 10L),
                Collections.emptyMap(),
                LakeCommitResult.KEEP_ALL_PREVIOUS);
        int commits = lakeCommitter.roundCommits.get();

        assertThatThrownBy(() -> commitRound(tablePath, roundResults(tableId, tablePath, 20)))
                .hasStackTraceContaining("has no registration of its latest lake snapshot")
                .hasStackTraceContaining("Upgrade all tablet servers");
        assertThat(lakeCommitter.roundCommits).hasValue(commits);
    }

    /**
     * A round that advanced its buckets without writing a row registers the offsets, so the next
     * round does not read the log again. A round that advanced nothing commits nothing.
     */
    @Test
    void testRoundWithoutRowsRegistersItsAdvancedOffsets() throws Exception {
        TablePath tablePath = TablePath.of(DEFAULT_DB, "round_without_rows");
        long tableId = createTable(tablePath, DEFAULT_PK_TABLE_DESCRIPTOR);
        snapshotCommitter.fenceOnTieringEpoch(tableId, takeTable(tableId));
        commitRound(tablePath, roundResults(tableId, tablePath, 10));
        int commits = lakeCommitter.roundCommits.get();

        commitRound(tablePath, emptyRoundResults(tableId, tablePath, 15));
        LakeSnapshot registered = admin.getLatestLakeSnapshot(tablePath).get();
        assertThat(registered.getTableBucketsOffset())
                .containsEntry(new TableBucket(tableId, 0), 15L);
        assertThat(lakeCommitter.roundCommits).hasValue(commits + 1);

        // an idle round: its bucket ends at the registered offset
        commitRound(tablePath, emptyRoundResults(tableId, tablePath, 15));
        assertThat(lakeCommitter.roundCommits).hasValue(commits + 1);
        assertThat(admin.getLatestLakeSnapshot(tablePath).get().getSnapshotId())
                .isEqualTo(registered.getSnapshotId());
    }

    /** A job that tiers no table with deletion vectors has none of their metrics. */
    @Test
    void testMetricsAreRegisteredAtTheFirstRound() throws Exception {
        TablePath tablePath = TablePath.of(DEFAULT_DB, "metrics_at_first_round");
        long tableId = createTable(tablePath, DEFAULT_PK_TABLE_DESCRIPTOR);
        snapshotCommitter.fenceOnTieringEpoch(tableId, takeTable(tableId));
        TableInfo tableInfo = admin.getTableInfo(tablePath).get();
        DerivedDvTieringCommitter<TestingWriteResult, TestingCommittable> committer =
                newCommitter();
        assertThat(metrics.getCounter("derivedDeletionVectors", "rounds")).isEmpty();

        committer.commitRound(tableId, tablePath, tableInfo, roundResults(tableId, tablePath, 10));

        assertThat(derivedDvCounter("rounds")).isEqualTo(1L);
    }

    /** The trim checks the tiering epoch first, as a paused service's would. */
    @Test
    void testRoundFencedAfterItsRegistrationDoesNotTrim() throws Exception {
        TablePath tablePath = TablePath.of(DEFAULT_DB, "trim_fenced_after_registration");
        long tableId = createTable(tablePath, DEFAULT_PK_TABLE_DESCRIPTOR);
        trimInterval = 1;
        long epoch = takeTable(tableId);
        snapshotCommitter.close();
        snapshotCommitter =
                new FlussTableLakeSnapshotCommitter(flussConfig) {
                    @Override
                    public void commitIndexed(
                            long tableId,
                            long snapshotId,
                            String lakeBucketTieredOffsetsPath,
                            IndexRegistration indexRegistration,
                            Long earliestSnapshotIDToKeep,
                            Map<TableBucket, Long> logEndOffsets,
                            Map<TableBucket, Long> logMaxTieredTimestamps)
                            throws IOException {
                        super.commitIndexed(
                                tableId,
                                snapshotId,
                                lakeBucketTieredOffsetsPath,
                                indexRegistration,
                                earliestSnapshotIDToKeep,
                                logEndOffsets,
                                logMaxTieredTimestamps);
                        // the table is handed away right after the registration
                        try {
                            failTable(tableId, epoch);
                        } catch (Exception e) {
                            throw new IOException(e);
                        }
                    }
                };
        snapshotCommitter.open();
        snapshotCommitter.fenceOnTieringEpoch(tableId, epoch);

        commitRound(tablePath, roundResults(tableId, tablePath, 10));

        FsPath checkpoints = new FsPath(lakeTableDir(tablePath), "rowPos/_ckpt");
        assertThat(checkpoints.getFileSystem().exists(checkpoints)).isFalse();
    }

    /** A resumed round registers the re-index on the rewritten snapshot. */
    @Test
    void testReindexIsPublishedFromOneResultPerBucket() throws Exception {
        TablePath tablePath = TablePath.of(DEFAULT_DB, "reindex_one_result_per_bucket");
        long tableId = createTable(tablePath, DEFAULT_PK_TABLE_DESCRIPTOR);
        snapshotCommitter.fenceOnTieringEpoch(tableId, takeTable(tableId));
        commitRound(tablePath, roundResults(tableId, tablePath, 10));
        long base = admin.getLatestLakeSnapshot(tablePath).get().getSnapshotId();
        PositionIndexStore store = PositionIndexStore.forTable(lakeTableDir(tablePath), null);

        Map<TableBucket, RowPosResult> results = new HashMap<>();
        TableBucket b0 = new TableBucket(tableId, 0);
        TableBucket b1 = new TableBucket(tableId, 1);
        results.put(b0, bucketResult(store, 56L, b0, 0, 100, "a.parquet", "k1", "k2"));
        results.put(b1, bucketResult(store, 56L, b1, 1, 101, "b.parquet", "k0", "k3"));
        resumeRound(
                tablePath,
                new Reindex(
                        tablePath,
                        base,
                        base + 1,
                        56L,
                        null,
                        Collections.emptyList(),
                        2,
                        System.currentTimeMillis()),
                results);
        assertThat(chain(tablePath)).extracting(e -> e.snapshotId).containsExactly(base, base + 1);
    }

    /**
     * An unknown outcome keeps the round's files even if the lake shows no commit of it: the commit
     * may still land after the call failed, like on a REST catalog.
     */
    @Test
    void testFailedLakeCommitDeletesItsFilesOnlyIfRejected() throws Exception {
        TablePath tablePath = TablePath.of(DEFAULT_DB, "failed_lake_commit");
        long tableId = createTable(tablePath, DEFAULT_PK_TABLE_DESCRIPTOR);
        snapshotCommitter.fenceOnTieringEpoch(tableId, takeTable(tableId));
        commitRound(tablePath, roundResults(tableId, tablePath, 10));
        int aborts = lakeCommitter.aborts.get();

        lakeCommitter.onRoundCommit =
                () -> {
                    throw new LakeCommitRejectedException(
                            "rejected", new IOException("conflicting commit"));
                };
        assertThatThrownBy(() -> commitRound(tablePath, roundResults(tableId, tablePath, 20)))
                .hasStackTraceContaining("conflicting commit");
        assertThat(lakeCommitter.aborts).hasValue(aborts + 1);
        assertThat(exists(offsetsFileOfLastRoundCommit())).isFalse();
        assertThat(exists(indexChangeOfLastRoundCommit())).isFalse();

        // the outcome is unknown, and the lake has no commit of the round yet
        lakeCommitter.onRoundCommit =
                () -> {
                    throw new IOException("lost connection");
                };
        assertThatThrownBy(() -> commitRound(tablePath, roundResults(tableId, tablePath, 20)))
                .hasStackTraceContaining("lost connection");
        assertThat(lakeCommitter.aborts).hasValue(aborts + 1);
        assertThat(exists(offsetsFileOfLastRoundCommit())).isTrue();
        assertThat(exists(indexChangeOfLastRoundCommit())).isTrue();
    }

    /**
     * The next round registers a lake commit that landed although its call failed, then deletes its
     * own files and fails, so it runs again on top of that snapshot.
     */
    @Test
    void testLostCommitIsRegisteredBeforeTheNextRoundCommits() throws Exception {
        TablePath tablePath = TablePath.of(DEFAULT_DB, "lost_commit_registered");
        long tableId = createTable(tablePath, DEFAULT_PK_TABLE_DESCRIPTOR);
        snapshotCommitter.fenceOnTieringEpoch(tableId, takeTable(tableId));
        commitRound(tablePath, roundResults(tableId, tablePath, 10));
        long base = admin.getLatestLakeSnapshot(tablePath).get().getSnapshotId();

        // the commit lands, then the call fails
        AtomicLong lost = new AtomicLong();
        lakeCommitter.onRoundCommit =
                () -> {
                    lost.set(lakeCommitter.snapshots.incrementAndGet());
                    lakeCommitter.missing =
                            new CommittedLakeSnapshot(
                                    lost.get(), lakeCommitter.lastRoundProperties);
                    throw new IOException("lost connection");
                };
        assertThatThrownBy(() -> commitRound(tablePath, roundResults(tableId, tablePath, 20)))
                .hasStackTraceContaining("lost connection");
        assertThat(admin.getLatestLakeSnapshot(tablePath).get().getSnapshotId()).isEqualTo(base);
        lakeCommitter.onRoundCommit = null;
        int aborts = lakeCommitter.aborts.get();
        int commits = lakeCommitter.roundCommits.get();

        assertThatThrownBy(() -> commitRound(tablePath, roundResults(tableId, tablePath, 20)))
                .hasMessageContaining("Repaired a lake snapshot left unregistered");
        // the leaders move to the repaired snapshot, as after a round, also if no round follows
        TableBucket bucket = new TableBucket(tableId, 0);
        CommonTestUtils.waitUntil(
                () ->
                        FLUSS_CLUSTER_EXTENSION
                                        .waitAndGetLeaderReplica(bucket)
                                        .getLogTablet()
                                        .getLakeTableSnapshotId()
                                == lost.get(),
                Duration.ofMinutes(1),
                "The leader of " + bucket + " was not told of the repaired snapshot.");
        assertThat(lakeCommitter.roundCommits).hasValue(commits);
        assertThat(lakeCommitter.aborts).hasValue(aborts + 1);
        LakeSnapshot registered = admin.getLatestLakeSnapshot(tablePath).get();
        assertThat(registered.getSnapshotId()).isEqualTo(lost.get());
        assertThat(registered.getTableBucketsOffset())
                .containsEntry(new TableBucket(tableId, 0), 20L);
        assertThat(chain(tablePath))
                .extracting(e -> e.snapshotId)
                .containsExactly(base, lost.get());

        lakeCommitter.missing = null;
        commitRound(tablePath, roundResults(tableId, tablePath, 30));
        assertThat(chain(tablePath))
                .extracting(e -> e.snapshotId)
                .containsExactly(base, lost.get(), lakeCommitter.lastSnapshotId);
    }

    /**
     * The coordinator fails over after registering a round's snapshot and before answering; the
     * repair registers the snapshot again as a no-op.
     */
    @Test
    void testRegistrationWhoseAnswerIsLostIsRegisteredAgainAsANoOp() throws Exception {
        TablePath tablePath = TablePath.of(DEFAULT_DB, "registration_answer_lost");
        long tableId = createTable(tablePath, DEFAULT_PK_TABLE_DESCRIPTOR);
        long epoch = takeTable(tableId);
        snapshotCommitter.close();
        AtomicLong lostAnswers = new AtomicLong();
        snapshotCommitter =
                new FlussTableLakeSnapshotCommitter(flussConfig) {
                    @Override
                    public void commitIndexed(
                            long tableId,
                            long snapshotId,
                            String lakeBucketTieredOffsetsPath,
                            IndexRegistration indexRegistration,
                            Long earliestSnapshotIDToKeep,
                            Map<TableBucket, Long> logEndOffsets,
                            Map<TableBucket, Long> logMaxTieredTimestamps)
                            throws IOException {
                        super.commitIndexed(
                                tableId,
                                snapshotId,
                                lakeBucketTieredOffsetsPath,
                                indexRegistration,
                                earliestSnapshotIDToKeep,
                                logEndOffsets,
                                logMaxTieredTimestamps);
                        if (lostAnswers.getAndIncrement() == 1) {
                            throw new IOException("coordinator failed over");
                        }
                    }
                };
        snapshotCommitter.open();
        snapshotCommitter.fenceOnTieringEpoch(tableId, epoch);
        commitRound(tablePath, roundResults(tableId, tablePath, 10));

        assertThatThrownBy(() -> commitRound(tablePath, roundResults(tableId, tablePath, 20)))
                .hasStackTraceContaining("coordinator failed over");
        long registered = admin.getLatestLakeSnapshot(tablePath).get().getSnapshotId();
        assertThat(registered).isEqualTo(lakeCommitter.lastSnapshotId);
        assertThat(exists(indexChangeOfLastRoundCommit())).isTrue();

        // the lake shows the round's snapshot as not registered, as after a lost registration
        lakeCommitter.missing =
                new CommittedLakeSnapshot(registered, lakeCommitter.lastRoundProperties);
        assertThatThrownBy(() -> commitRound(tablePath, roundResults(tableId, tablePath, 30)))
                .hasMessageContaining("Repaired a lake snapshot left unregistered");
        lakeCommitter.missing = null;
        commitRound(tablePath, roundResults(tableId, tablePath, 30));
        List<PositionIndexStore.ChainEntry> chain = chain(tablePath);
        assertThat(chain)
                .extracting(e -> e.snapshotId)
                .doesNotHaveDuplicates()
                .contains(registered);
        assertThat(chain.get(chain.size() - 1).parentSnapshotId).isEqualTo(registered);
    }

    /**
     * A round that will not resume deletes its re-index change, unless a registration names it: a
     * registration may land although its call failed, and its change must stay.
     */
    @Test
    void testDiscardedRoundKeepsARegisteredChange() throws Exception {
        TablePath tablePath = TablePath.of(DEFAULT_DB, "discard_keeps_registered");
        long tableId = createTable(tablePath, DEFAULT_PK_TABLE_DESCRIPTOR);
        snapshotCommitter.fenceOnTieringEpoch(tableId, takeTable(tableId));
        commitRound(tablePath, roundResults(tableId, tablePath, 10));
        long base = admin.getLatestLakeSnapshot(tablePath).get().getSnapshotId();
        FsPath registered = new FsPath(chain(tablePath).get(0).manifest).getParent();
        long registeredChange = Long.parseLong(registered.getName());
        PositionIndexStore store = PositionIndexStore.forTable(lakeTableDir(tablePath), null);
        TableBucket bucket = new TableBucket(tableId, 0);
        bucketResult(store, 77L, bucket, 0, 100, "a.parquet", "k1");
        FsPath unregistered = new FsPath(lakeTableDir(tablePath), "rowPos/77");

        for (long changeId : new long[] {registeredChange, 77L}) {
            newCommitter()
                    .discardRound(
                            tableId,
                            tablePath,
                            new Reindex(
                                    tablePath,
                                    base,
                                    base + 1,
                                    changeId,
                                    null,
                                    Collections.emptyList(),
                                    1,
                                    System.currentTimeMillis()),
                            Collections.emptyList());
        }
        assertThat(exists(registered)).isTrue();
        assertThat(exists(unregistered)).isFalse();
    }

    /**
     * A held round that cannot publish its re-index deletes its writers' files, which no lake
     * snapshot references.
     */
    @Test
    void testHeldRoundWhoseReindexIsNotPublishedDeletesItsFiles() throws Exception {
        TablePath tablePath = TablePath.of(DEFAULT_DB, "held_round_not_published");
        long tableId = createTable(tablePath, DEFAULT_PK_TABLE_DESCRIPTOR);
        long epoch = takeTable(tableId);
        snapshotCommitter.fenceOnTieringEpoch(tableId, epoch);
        commitRound(tablePath, roundResults(tableId, tablePath, 10));
        long base = admin.getLatestLakeSnapshot(tablePath).get().getSnapshotId();
        PositionIndexStore store = PositionIndexStore.forTable(lakeTableDir(tablePath), null);
        TableBucket bucket = new TableBucket(tableId, 0);
        Map<TableBucket, RowPosResult> results =
                Collections.singletonMap(
                        bucket, bucketResult(store, 57L, bucket, 0, 100, "a.parquet", "k1"));
        List<TableBucketWriteResult<TestingWriteResult>> held =
                roundResults(tableId, tablePath, 20);
        int aborts = lakeCommitter.aborts.get();

        failTable(tableId, epoch);
        assertThatThrownBy(
                        () ->
                                newCommitter()
                                        .resumeRound(
                                                tableId,
                                                new Reindex(
                                                        tablePath,
                                                        base,
                                                        base + 1,
                                                        57L,
                                                        null,
                                                        Collections.emptyList(),
                                                        1,
                                                        System.currentTimeMillis()),
                                                results,
                                                held))
                .satisfies(TieringEpochFencingTest::assertFenced);
        assertThat(lakeCommitter.aborts).hasValue(aborts + 1);
        assertThat(lakeCommitter.roundCommits).hasValue(1);
    }

    /**
     * A foreign rewrite since the base is re-indexed and registered; the round, prepared on the
     * base, fails and is planned again on the rewrite.
     */
    @Test
    void testForeignRewriteIsReindexedAndTheRoundPlannedAgain() throws Exception {
        TablePath tablePath = TablePath.of(DEFAULT_DB, "foreign_rewrite");
        long tableId = createTable(tablePath, DEFAULT_PK_TABLE_DESCRIPTOR);
        snapshotCommitter.fenceOnTieringEpoch(tableId, takeTable(tableId));
        commitRound(tablePath, roundResults(tableId, tablePath, 10));
        long base = admin.getLatestLakeSnapshot(tablePath).get().getSnapshotId();

        // another engine rewrote the lake as snapshot base + 1
        lakeCommitter.snapshots.incrementAndGet();
        lakeTieringFactory.lakeSource = new FakeLakeSource(base + 1);
        int aborts = lakeCommitter.aborts.get();
        assertThatThrownBy(() -> commitRound(tablePath, roundResults(tableId, tablePath, 20)))
                .hasMessageContaining("was rewritten since base snapshot " + base);
        assertThat(derivedDvCounter("roundReplans")).isEqualTo(1);
        assertThat(lakeCommitter.aborts).hasValue(aborts + 1);
        assertThat(lakeCommitter.roundCommits).hasValue(1);
        assertThat(admin.getLatestLakeSnapshot(tablePath).get().getSnapshotId())
                .isEqualTo(base + 1);

        commitRound(tablePath, roundResults(tableId, tablePath, 20));
        assertThat(chain(tablePath))
                .extracting(e -> e.snapshotId)
                .containsExactly(base, base + 1, base + 2);
        LakeSnapshot registered = admin.getLatestLakeSnapshot(tablePath).get();
        assertThat(registered.getSnapshotId()).isEqualTo(base + 2);
        assertThat(registered.getTableBucketsOffset())
                .containsEntry(new TableBucket(tableId, 0), 20L);
    }

    /** A failed preparation fails the round before the lake commit. */
    @Test
    void testRoundWithAFailedPreparationIsDeletedAndPlannedAgain() throws Exception {
        TablePath tablePath = TablePath.of(DEFAULT_DB, "failed_preparation");
        long tableId = createTable(tablePath, DEFAULT_PK_TABLE_DESCRIPTOR);
        snapshotCommitter.fenceOnTieringEpoch(tableId, takeTable(tableId));
        commitRound(tablePath, roundResults(tableId, tablePath, 10));
        int aborts = lakeCommitter.aborts.get();

        List<TableBucketWriteResult<TestingWriteResult>> failed = new ArrayList<>();
        for (TableBucketWriteResult<TestingWriteResult> r : roundResults(tableId, tablePath, 20)) {
            failed.add(
                    r.withPreparationFailure(
                            "the deletes were not fetched", PreparationFailureKind.RETRIABLE));
        }
        assertThatThrownBy(() -> commitRound(tablePath, failed))
                .hasMessageContaining("could not be prepared: the deletes were not fetched");
        assertThat(derivedDvCounter("roundReplans")).isEqualTo(1);
        assertThat(lakeCommitter.aborts).hasValue(aborts + 1);
        assertThat(lakeCommitter.roundCommits).hasValue(1);

        commitRound(tablePath, roundResults(tableId, tablePath, 20));
        assertThat(admin.getLatestLakeSnapshot(tablePath).get().getTableBucketsOffset())
                .containsEntry(new TableBucket(tableId, 0), 20L);
    }

    /**
     * A preparation that failed on a base expired under a rewrite registers the rewrite first, so
     * the round planned again does not fail the same way.
     */
    @Test
    void testFailedPreparationOnARewrittenBaseRegistersTheRewriteFirst() throws Exception {
        TablePath tablePath = TablePath.of(DEFAULT_DB, "failed_preparation_rewritten_base");
        long tableId = createTable(tablePath, DEFAULT_PK_TABLE_DESCRIPTOR);
        snapshotCommitter.fenceOnTieringEpoch(tableId, takeTable(tableId));
        commitRound(tablePath, roundResults(tableId, tablePath, 10));
        long base = admin.getLatestLakeSnapshot(tablePath).get().getSnapshotId();

        lakeCommitter.snapshots.incrementAndGet();
        lakeTieringFactory.lakeSource = new FakeLakeSource(base + 1);
        List<TableBucketWriteResult<TestingWriteResult>> failed = new ArrayList<>();
        for (TableBucketWriteResult<TestingWriteResult> r : roundResults(tableId, tablePath, 20)) {
            failed.add(
                    r.withPreparationFailure(
                            "base snapshot " + base + " is gone",
                            PreparationFailureKind.RETRIABLE));
        }
        assertThatThrownBy(() -> commitRound(tablePath, failed))
                .hasMessageContaining("was rewritten since base snapshot " + base);
        assertThat(admin.getLatestLakeSnapshot(tablePath).get().getSnapshotId())
                .isEqualTo(base + 1);

        commitRound(tablePath, roundResults(tableId, tablePath, 20));
        assertThat(admin.getLatestLakeSnapshot(tablePath).get().getSnapshotId())
                .isEqualTo(base + 2);
    }

    /**
     * The stop is not counted as a replan and keeps the lake table's current snapshot, here a
     * manifest-only rewrite, so tiering stays stopped until the lake table changes again.
     */
    @Test
    void testPreparationThatNoAttemptCanDoStopsTiering() throws Exception {
        TablePath tablePath = TablePath.of(DEFAULT_DB, "preparation_stops_tiering");
        long tableId = createTable(tablePath, DEFAULT_PK_TABLE_DESCRIPTOR);
        snapshotCommitter.fenceOnTieringEpoch(tableId, takeTable(tableId));
        commitRound(tablePath, roundResults(tableId, tablePath, 10));
        long base = admin.getLatestLakeSnapshot(tablePath).get().getSnapshotId();
        // another engine rewrote the lake table's manifests, which changes no data file
        long head = lakeCommitter.snapshots.incrementAndGet();
        int aborts = lakeCommitter.aborts.get();

        String stop =
                LakeTableTieringStoppedException.of(
                                tablePath.toString(),
                                base,
                                "data file f.parquet has 2 deletion vectors",
                                "rewrite the data file")
                        .getMessage();
        List<TableBucketWriteResult<TestingWriteResult>> stopped = new ArrayList<>();
        for (TableBucketWriteResult<TestingWriteResult> r : roundResults(tableId, tablePath, 20)) {
            stopped.add(r.withPreparationFailure(stop, PreparationFailureKind.STOPS_TIERING));
        }
        assertThatThrownBy(() -> commitRound(tablePath, stopped))
                .isInstanceOfSatisfying(
                        LakeTableTieringStoppedException.class,
                        e -> assertThat(e.lakeSnapshotId()).isEqualTo(head))
                .hasMessage(stop);
        assertThat(derivedDvCounter("roundReplans")).isZero();
        assertThat(lakeCommitter.aborts).hasValue(aborts + 1);
        assertThat(lakeCommitter.roundCommits).hasValue(1);
        assertThat(admin.getLatestLakeSnapshot(tablePath).get().getSnapshotId()).isEqualTo(base);
    }

    /**
     * A table whose index used every file id stops tiering, since ids are never reused. The stop
     * keeps the lake table's current snapshot.
     */
    @Test
    void testRoundOfATableOutOfFileIdsStopsTiering() throws Exception {
        TablePath tablePath = TablePath.of(DEFAULT_DB, "out_of_file_ids");
        long tableId = createTable(tablePath, DEFAULT_PK_TABLE_DESCRIPTOR);
        snapshotCommitter.fenceOnTieringEpoch(tableId, takeTable(tableId));
        commitRound(tablePath, roundResults(tableId, tablePath, 10));
        List<PositionIndexStore.ChainEntry> chain = chain(tablePath);
        PositionIndexStore.ChainEntry latest = chain.get(chain.size() - 1);
        TableBucket bucket = new TableBucket(tableId, 0);
        // a snapshot whose index uses the last file id
        snapshotCommitter.commitIndexed(
                tableId,
                latest.snapshotId + 100,
                snapshotCommitter.prepareCompleteLakeSnapshot(
                        tableId, tablePath, Collections.singletonMap(bucket, 10L)),
                new IndexRegistration(latest.manifest, latest.snapshotId, Integer.MAX_VALUE),
                IndexRegistration.NO_FILE_ID,
                Collections.singletonMap(bucket, 10L),
                Collections.emptyMap());

        PositionIndexStore store = PositionIndexStore.forTable(lakeTableDir(tablePath), null);
        long stagingId = StagedIndexPart.stagingIdOf(tableId, System.currentTimeMillis());
        StagedIndexPart part;
        try (PositionIndexStore.StagedPartWriter writer =
                store.stageBucket(stagingId, bucket, "w_", null)) {
            writer.put(new byte[] {1}, new FilePos(0, 0));
            part =
                    StagedIndexPart.of(
                            stagingId,
                            writer.finish(),
                            Collections.singletonMap(0, "new.parquet"),
                            Collections.emptyList(),
                            1,
                            0);
        }
        PreparedDeletionVectors prepared = roundResultsPrepared(tablePath, bucket, 20);
        // another engine rewrote the lake table's manifests, which changes no data file
        long head = lakeCommitter.snapshots.incrementAndGet();
        assertThatThrownBy(
                        () ->
                                commitRound(
                                        tablePath,
                                        results(
                                                tableId,
                                                tablePath,
                                                new StagedTestingWriteResult(prepared, part),
                                                20)))
                .isInstanceOf(LakeTableTieringStoppedException.class)
                .hasMessageContaining("ran out of position index file ids")
                .extracting(e -> ((LakeTableTieringStoppedException) e).lakeSnapshotId())
                .isEqualTo(head);
        assertThat(derivedDvCounter("roundReplans")).isZero();
    }

    /** The delete files of a round on the registered snapshot, prepared up to {@code end}. */
    private static PreparedDeletionVectors roundResultsPrepared(
            TablePath tablePath, TableBucket bucket, long end) throws Exception {
        LakeSnapshot registered = admin.getLatestLakeSnapshot(tablePath).get();
        return new PreparedDeletionVectors(
                registered.getSnapshotId(),
                registered.getTableBucketsOffset().getOrDefault(bucket, 0L),
                end);
    }

    /** A write result whose reader prepared its delete files and whose writer staged a part. */
    private static final class StagedTestingWriteResult extends TestingWriteResult
            implements PreparedDeletionVectorsProvider, StagedIndexPartProvider {

        private final PreparedDeletionVectors prepared;
        private final StagedIndexPart part;

        StagedTestingWriteResult(PreparedDeletionVectors prepared, StagedIndexPart part) {
            super(1);
            this.prepared = prepared;
            this.part = part;
        }

        @Override
        public PreparedDeletionVectors preparedDeletionVectors() {
            return prepared;
        }

        @Override
        public StagedIndexPart stagedIndexPart() {
            return part;
        }
    }

    /**
     * Only a compaction join that keeps not matching for {@link
     * DerivedDvRound#MAX_COMPACTION_JOIN_MISMATCH_ROUNDS} rounds in a row stops tiering; a round
     * that prepared its delete files resets the count.
     */
    @Test
    void testCompactionJoinThatKeepsNotMatchingStopsTiering() throws Exception {
        TablePath tablePath = TablePath.of(DEFAULT_DB, "join_mismatch_stops_tiering");
        long tableId = createTable(tablePath, DEFAULT_PK_TABLE_DESCRIPTOR);
        snapshotCommitter.fenceOnTieringEpoch(tableId, takeTable(tableId));
        TableInfo tableInfo = admin.getTableInfo(tablePath).get();
        DerivedDvTieringCommitter<TestingWriteResult, TestingCommittable> committer =
                new DerivedDvTieringCommitter<>(
                        admin,
                        flussConfig,
                        lakeTieringConfig,
                        lakeTieringFactory,
                        snapshotCommitter,
                        UnregisteredMetricsGroup.createOperatorMetricGroup(),
                        null);
        committer.commitRound(tableId, tablePath, tableInfo, roundResults(tableId, tablePath, 10));

        // a mismatch, a round that commits, then mismatches up to the bound
        int rounds = DerivedDvRound.MAX_COMPACTION_JOIN_MISMATCH_ROUNDS + 2;
        for (int round = 1; round <= rounds; round++) {
            List<TableBucketWriteResult<TestingWriteResult>> results =
                    roundResults(tableId, tablePath, 20);
            if (round == 2) {
                committer.commitRound(tableId, tablePath, tableInfo, results);
                continue;
            }
            List<TableBucketWriteResult<TestingWriteResult>> mismatched = new ArrayList<>();
            for (TableBucketWriteResult<TestingWriteResult> r : results) {
                mismatched.add(
                        r.withPreparationFailure(
                                "the join does not match",
                                PreparationFailureKind.COMPACTION_JOIN_MISMATCH));
            }
            boolean stops = round == rounds;
            assertThatThrownBy(
                            () -> committer.commitRound(tableId, tablePath, tableInfo, mismatched))
                    .isInstanceOf(
                            stops
                                    ? LakeTableTieringStoppedException.class
                                    : IllegalStateException.class)
                    .hasMessageContaining("the join does not match");
        }
    }

    /** Writes a bucket's re-index SST of the keys, at positions 0, 1, ... of one file. */
    private static RowPosResult bucketResult(
            PositionIndexStore store,
            long changeId,
            TableBucket bucket,
            int split,
            int fileId,
            String fileName,
            String... keys)
            throws IOException {
        TreeMap<byte[], FilePos> entries = new TreeMap<>(DerivedDvRoundTest::compareUnsigned);
        for (int i = 0; i < keys.length; i++) {
            entries.put(keys[i].getBytes(StandardCharsets.UTF_8), new FilePos(fileId, i));
        }
        PositionIndexStore.BucketPart part =
                store.writeBucket(changeId, bucket, entries.entrySet().iterator());
        List<RowPosResult.SstMeta> ssts = new ArrayList<>();
        for (RowPosSstIndex.SstFileEntry f : part.files) {
            ssts.add(new RowPosResult.SstMeta(f.getFileName(), f.getFileSize()));
        }
        return new RowPosResult(changeId, split, Collections.singletonMap(fileId, fileName), ssts);
    }

    private static int compareUnsigned(byte[] a, byte[] b) {
        for (int i = 0; i < Math.min(a.length, b.length); i++) {
            int c = Integer.compare(a[i] & 0xff, b[i] & 0xff);
            if (c != 0) {
                return c;
            }
        }
        return Integer.compare(a.length, b.length);
    }

    private void resumeRound(
            TablePath tablePath, Reindex reindex, Map<TableBucket, RowPosResult> results)
            throws Exception {
        TableInfo tableInfo = admin.getTableInfo(tablePath).get();
        newCommitter()
                .resumeRound(
                        tableInfo.getTableId(),
                        reindex,
                        results,
                        Collections.<TableBucketWriteResult<TestingWriteResult>>emptyList());
    }

    private FsPath offsetsFileOfLastCommit() {
        Map<String, String> properties = lakeCommitter.lastProperties;
        assertThat(properties).containsKey(FLUSS_LAKE_SNAP_BUCKET_OFFSET_PROPERTY);
        return new FsPath(properties.get(FLUSS_LAKE_SNAP_BUCKET_OFFSET_PROPERTY));
    }

    private FsPath offsetsFileOfLastRoundCommit() {
        Map<String, String> properties = lakeCommitter.lastRoundProperties;
        assertThat(properties).containsKey(FLUSS_LAKE_SNAP_BUCKET_OFFSET_PROPERTY);
        return new FsPath(properties.get(FLUSS_LAKE_SNAP_BUCKET_OFFSET_PROPERTY));
    }

    private FsPath indexChangeOfLastRoundCommit() {
        Map<String, String> properties = lakeCommitter.lastRoundProperties;
        assertThat(properties).containsKey(DerivedDvContext.DERIVED_MANIFEST_PROPERTY);
        return new FsPath(properties.get(DerivedDvContext.DERIVED_MANIFEST_PROPERTY)).getParent();
    }

    /** The registrations of the table's position index, oldest first. */
    private List<PositionIndexStore.ChainEntry> chain(TablePath tablePath) throws Exception {
        try {
            return DvAdmin.of(admin).lakeIndexHistory(tablePath).get().chain();
        } catch (ExecutionException e) {
            if (e.getCause() instanceof LakeTableSnapshotNotExistException) {
                return Collections.emptyList();
            }
            throw e;
        }
    }

    /** The changes stored in the table's position index. */
    private List<String> changeDirs(TablePath tablePath) throws Exception {
        FsPath rowPos = new FsPath(lakeTableDir(tablePath), "rowPos");
        List<String> changes = new ArrayList<>();
        for (FileStatus st : rowPos.getFileSystem().listStatus(rowPos)) {
            String name = st.getPath().getName();
            if (!name.startsWith("_")) {
                changes.add(name);
            }
        }
        return changes;
    }

    private static boolean exists(FsPath path) throws IOException {
        return path.getFileSystem().exists(path);
    }

    /**
     * A round without an index part fails before the lake commit: its rows would commit without the
     * entries that let the next round delete them.
     */
    @Test
    void testRoundWhoseWriterStagedNoIndexPartFailsBeforeTheLakeCommit() throws Exception {
        TablePath tablePath = TablePath.of(DEFAULT_DB, "round_without_index_part");
        long tableId = createTable(tablePath, DEFAULT_PK_TABLE_DESCRIPTOR);
        snapshotCommitter.fenceOnTieringEpoch(tableId, takeTable(tableId));

        assertThatThrownBy(
                        () ->
                                commitRound(
                                        tablePath,
                                        results(tableId, tablePath, new WithoutIndexPart(), 10)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("carries no position index part");
        assertThat(lakeCommitter.roundCommits).hasValue(0);
    }

    /** The write result of a writer that staged no position index part. */
    private static final class WithoutIndexPart extends TestingWriteResult
            implements StagedIndexPartProvider {

        WithoutIndexPart() {
            super(1);
        }

        @Nullable
        @Override
        public StagedIndexPart stagedIndexPart() {
            return null;
        }
    }

    private RoundOutcome<?> commitRound(
            TablePath tablePath, List<TableBucketWriteResult<TestingWriteResult>> results)
            throws Exception {
        TableInfo tableInfo = admin.getTableInfo(tablePath).get();
        return newCommitter().commitRound(tableInfo.getTableId(), tablePath, tableInfo, results);
    }

    private DerivedDvTieringCommitter<TestingWriteResult, TestingCommittable> newCommitter() {
        return newCommitter(SystemClock.getInstance());
    }

    private DerivedDvTieringCommitter<TestingWriteResult, TestingCommittable> newCommitter(
            Clock clock) {
        metrics = new MetricListener();
        DerivedDvTestHooks.trimEvery(trimInterval, trimRetain);
        return new DerivedDvTieringCommitter<>(
                admin,
                flussConfig,
                lakeTieringConfig,
                lakeTieringFactory,
                snapshotCommitter,
                metrics.getMetricGroup(),
                null,
                clock);
    }

    /** A clock that jumps two days after its first reading, like a service paused mid-trim. */
    private static final class PausedAfterFirstReading implements Clock {

        private static final long PAUSE_MS = Duration.ofDays(2).toMillis();
        private final AtomicInteger readings = new AtomicInteger();

        @Override
        public long milliseconds() {
            long now = System.currentTimeMillis();
            return readings.getAndIncrement() == 0 ? now : now + PAUSE_MS;
        }

        @Override
        public long nanoseconds() {
            return System.nanoTime();
        }
    }

    private long derivedDvCounter(String name) {
        return metrics.getCounter("derivedDeletionVectors", name).map(Counter::getCount).orElse(0L);
    }

    private FsPath lakeTableDir(TablePath tablePath) throws Exception {
        return PositionIndexStore.lakeTableDirOf(
                admin.getTableInfo(tablePath).get(),
                () -> FlussConfigUtils.getDefaultRemoteDataDir(flussConfig));
    }

    /**
     * The results of a round on the registered snapshot, whose reader prepared its delete files
     * from the snapshot's offset of the bucket on.
     */
    private static List<TableBucketWriteResult<TestingWriteResult>> roundResults(
            long tableId, TablePath tablePath, long logEndOffset) throws Exception {
        LakeSnapshot registered;
        try {
            registered = admin.getLatestLakeSnapshot(tablePath).get();
        } catch (ExecutionException e) {
            if (!(e.getCause() instanceof LakeTableSnapshotNotExistException)) {
                throw e;
            }
            // the table's first round deletes nothing
            return results(tableId, tablePath, new TestingWriteResult(1), logEndOffset);
        }
        Long baseOffset = registered.getTableBucketsOffset().get(new TableBucket(tableId, 0));
        return results(
                tableId,
                tablePath,
                new PreparedTestingWriteResult(
                        1,
                        new PreparedDeletionVectors(
                                registered.getSnapshotId(),
                                baseOffset == null ? 0 : baseOffset,
                                logEndOffset)),
                logEndOffset);
    }

    private static List<TableBucketWriteResult<TestingWriteResult>> emptyRoundResults(
            long tableId, TablePath tablePath, long logEndOffset) {
        return results(tableId, tablePath, null, logEndOffset);
    }

    private static List<TableBucketWriteResult<TestingWriteResult>> results(
            long tableId,
            TablePath tablePath,
            @Nullable TestingWriteResult writeResult,
            long logEndOffset) {
        List<TableBucketWriteResult<TestingWriteResult>> results = new ArrayList<>();
        results.add(
                new TableBucketWriteResult<>(
                        tablePath,
                        new TableBucket(tableId, 0),
                        null,
                        writeResult,
                        logEndOffset,
                        logEndOffset,
                        1));
        return results;
    }
}
