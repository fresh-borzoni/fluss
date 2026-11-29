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

import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.client.tiering.FlussTableLakeSnapshotCommitter;
import org.apache.fluss.client.tiering.TableBucketWriteResult;
import org.apache.fluss.client.tiering.TieringCommitterInitContext;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.LakeTableTieringStoppedException;
import org.apache.fluss.lake.committer.LakeCommitter;
import org.apache.fluss.lake.dv.index.StagedIndexPartProvider;
import org.apache.fluss.lake.source.RowPosResult;
import org.apache.fluss.lake.writer.LakeTieringFactory;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.utils.ExceptionUtils;
import org.apache.fluss.utils.clock.Clock;
import org.apache.fluss.utils.clock.SystemClock;

import org.apache.flink.metrics.MetricGroup;
import org.slf4j.Logger;

import javax.annotation.Nullable;

import java.io.File;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Commits the tiering rounds of tables with deletion vectors. A round commits data, deletes and its
 * compactions' rewrites in one lake commit fenced on its base, so every lake snapshot is consistent
 * at its tiered offsets. A round whose base another engine rewrote is held ({@link
 * RoundOutcome#held}) until the readers re-index the rewrite, which {@link #resumeRound} publishes.
 *
 * <p>The steps, each with its crash rules, are {@link DerivedDvRound}, {@link DerivedDvReindexer},
 * {@link DerivedDvRegistrations} and {@link DerivedDvRecovery}. Rounds run on the commit threads of
 * the {@link TieringCommitOperator}, at most one per table at a time; the state kept across rounds
 * is per table and thread-safe.
 */
final class DerivedDvTieringCommitter<WriteResult, Committable> {

    private static final Logger LOG = DerivedDvContext.LOG;

    private final DerivedDvContext<WriteResult, Committable> context;

    // a table's tiering stop is logged once
    private final Set<Long> stoppedTables = ConcurrentHashMap.newKeySet();

    private final DerivedDvReindexer<WriteResult, Committable> reindexer;
    private final DerivedDvRound<WriteResult, Committable> round;

    DerivedDvTieringCommitter(
            Admin admin,
            Configuration flussConfig,
            Configuration lakeTieringConfig,
            LakeTieringFactory<WriteResult, Committable> lakeTieringFactory,
            FlussTableLakeSnapshotCommitter flussTableLakeSnapshotCommitter,
            MetricGroup metricGroup,
            @Nullable File localTmpDir) {
        this(
                admin,
                flussConfig,
                lakeTieringConfig,
                lakeTieringFactory,
                flussTableLakeSnapshotCommitter,
                metricGroup,
                localTmpDir,
                SystemClock.getInstance());
    }

    /** With the clock the index history's trim uses. */
    @VisibleForTesting
    DerivedDvTieringCommitter(
            Admin admin,
            Configuration flussConfig,
            Configuration lakeTieringConfig,
            LakeTieringFactory<WriteResult, Committable> lakeTieringFactory,
            FlussTableLakeSnapshotCommitter flussTableLakeSnapshotCommitter,
            MetricGroup metricGroup,
            @Nullable File localTmpDir,
            Clock clock) {
        this.context =
                new DerivedDvContext<>(
                        admin,
                        flussConfig,
                        lakeTieringConfig,
                        lakeTieringFactory,
                        flussTableLakeSnapshotCommitter,
                        new DerivedDvMetrics(metricGroup),
                        localTmpDir);
        DerivedDvRegistrations<WriteResult, Committable> registrations =
                new DerivedDvRegistrations<>(context, clock);
        this.reindexer = new DerivedDvReindexer<>(context, registrations);
        DerivedDvRecovery<WriteResult, Committable> recovery =
                new DerivedDvRecovery<>(context, registrations);
        this.round = new DerivedDvRound<>(context, recovery, reindexer, registrations);
    }

    /** Commits a round of a table with deletion vectors, or holds it for a re-index. */
    RoundOutcome<Committable> commitRound(
            long tableId,
            TablePath tablePath,
            TableInfo tableInfo,
            List<TableBucketWriteResult<WriteResult>> writeResults)
            throws Exception {
        context.metrics.register();
        context.rememberLakeTableDir(tableId, tableInfo);
        return reportingStop(
                tableId, () -> round.commitRound(tableId, tablePath, tableInfo, writeResults));
    }

    /**
     * Publishes the re-index a held round waited for, then runs the round again, which fails since
     * its delete files were prepared before the rewrite, or is held again on a newer rewrite.
     */
    RoundOutcome<Committable> resumeRound(
            long tableId,
            Reindex reindex,
            Map<TableBucket, RowPosResult> rowPosResults,
            List<TableBucketWriteResult<WriteResult>> writeResults)
            throws Exception {
        return reportingStop(tableId, () -> resume(tableId, reindex, rowPosResults, writeResults));
    }

    private RoundOutcome<Committable> resume(
            long tableId,
            Reindex reindex,
            Map<TableBucket, RowPosResult> rowPosResults,
            List<TableBucketWriteResult<WriteResult>> writeResults)
            throws Exception {
        TableInfo tableInfo;
        try {
            // The readers skip the splits of a table dropped during the re-index. The change then
            // misses their parts, so it is not published.
            tableInfo = context.admin.getTableInfo(reindex.tablePath).get();
            if (tableInfo.getTableId() != tableId) {
                throw new IllegalStateException(
                        String.format(
                                "Table %s (id %d) was dropped while its round waited for a"
                                        + " re-index.",
                                reindex.tablePath, tableId));
            }
            context.rememberLakeTableDir(tableId, tableInfo);
            reindexer.publishReindex(
                    tableId,
                    reindex.tablePath,
                    reindex.baseSnapshotId,
                    reindex.compactSnapshotId,
                    reindex.changeId,
                    rowPosResults,
                    reindex.removedFiles,
                    reindex.startedAtMs);
        } catch (Exception e) {
            // No lake snapshot references the round's files. The re-index change stays, as its
            // registration may have landed although the call failed.
            discardRound(tableId, reindex.tablePath, null, writeResults);
            throw e;
        }
        return round.commitRound(tableId, reindex.tablePath, tableInfo, writeResults);
    }

    /**
     * Deletes what a stale round, or a held one ({@code reindex} not null) that will not resume,
     * wrote and no lake snapshot references. Best effort: leftovers are removed as orphans later.
     */
    void discardRound(
            long tableId,
            TablePath tablePath,
            @Nullable Reindex reindex,
            List<TableBucketWriteResult<WriteResult>> writeResults) {
        try {
            if (reindex != null) {
                // a re-index whose registration landed although its call failed stays
                context.deleteUnregisteredChange(tableId, tablePath, reindex.changeId);
            }
            if (hasStagedParts(writeResults)) {
                round.deleteStagedParts(tableId, tablePath, writeResults);
            }
            List<WriteResult> data = new ArrayList<>();
            for (TableBucketWriteResult<WriteResult> r : writeResults) {
                if (r.writeResult() != null) {
                    data.add(r.writeResult());
                }
            }
            TableInfo tableInfo = context.admin.getTableInfo(tablePath).get();
            if (data.isEmpty() || tableInfo.getTableId() != tableId) {
                return;
            }
            try (LakeCommitter<WriteResult, Committable> lakeCommitter =
                    context.lakeTieringFactory.createLakeCommitter(
                            new TieringCommitterInitContext(
                                    tablePath,
                                    tableInfo,
                                    context.lakeTieringConfig,
                                    context.flussConfig))) {
                lakeCommitter.abort(lakeCommitter.toCommittable(data));
            }
            LOG.info("Deleted the data files of a dropped round of {}.", tablePath);
        } catch (Exception e) {
            LOG.warn("Could not delete the files of a dropped round of {}.", tablePath, e);
        }
    }

    private static <WriteResult> boolean hasStagedParts(
            List<TableBucketWriteResult<WriteResult>> results) {
        return results.stream().anyMatch(r -> r.writeResult() instanceof StagedIndexPartProvider);
    }

    /**
     * Runs a round, logging a stop of the table's tiering once as an error that names what to do.
     * Rounds fail until the lake table changes.
     */
    private RoundOutcome<Committable> reportingStop(
            long tableId, Callable<RoundOutcome<Committable>> commit) throws Exception {
        try {
            RoundOutcome<Committable> outcome = commit.call();
            stoppedTables.remove(tableId);
            return outcome;
        } catch (Exception e) {
            Optional<LakeTableTieringStoppedException> stop =
                    ExceptionUtils.findThrowable(e, LakeTableTieringStoppedException.class);
            if (stop.isPresent() && stoppedTables.add(tableId)) {
                LOG.error(stop.get().getMessage());
            }
            throw e;
        }
    }

    @VisibleForTesting
    DerivedDvReindexer<WriteResult, Committable> reindexer() {
        return reindexer;
    }
}
