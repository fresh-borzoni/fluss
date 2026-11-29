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

import org.apache.fluss.client.metadata.LakeSnapshot;
import org.apache.fluss.client.tiering.TableBucketWriteResult;
import org.apache.fluss.client.tiering.TableBucketWriteResult.PreparationFailureKind;
import org.apache.fluss.client.tiering.TieringCommitResult;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.exception.FencedTieringEpochException;
import org.apache.fluss.exception.LakeTableTieringStoppedException;
import org.apache.fluss.lake.committer.LakeBaseChangedException;
import org.apache.fluss.lake.committer.LakeCommitRejectedException;
import org.apache.fluss.lake.committer.LakeCommitResult;
import org.apache.fluss.lake.committer.LakeCommitter;
import org.apache.fluss.lake.dv.FormatVersions;
import org.apache.fluss.lake.dv.PreparedDeletionVectors;
import org.apache.fluss.lake.dv.PreparedDeletionVectorsProvider;
import org.apache.fluss.lake.dv.index.IndexFileIds;
import org.apache.fluss.lake.dv.index.IndexRegistration;
import org.apache.fluss.lake.dv.index.PositionIndexStore;
import org.apache.fluss.lake.dv.index.StagedIndexPart;
import org.apache.fluss.lake.dv.index.StagedIndexPartProvider;
import org.apache.fluss.metadata.ResolvedPartitionSpec;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.utils.ExceptionUtils;

import org.slf4j.Logger;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.stream.Collectors;

import static org.apache.fluss.flink.tiering.committer.DerivedDvContext.DERIVED_MANIFEST_PROPERTY;
import static org.apache.fluss.flink.tiering.committer.DerivedDvContext.checkSameTable;
import static org.apache.fluss.lake.committer.LakeCommitter.FLUSS_LAKE_SNAP_BASE_PROPERTY;
import static org.apache.fluss.lake.committer.LakeCommitter.FLUSS_LAKE_SNAP_BUCKET_OFFSET_PROPERTY;
import static org.apache.fluss.utils.Preconditions.checkNotNull;

/**
 * Runs a round of a lake that takes deletes (Iceberg). The round publishes its index change I and
 * commits data, deletes and rewrites in one lake commit fenced on its base B, the snapshot
 * registered in Fluss when the round starts. That commit is the round's commit point.
 *
 * <p>An attempt ({@link #commitOnce}) re-indexes rewrites since B, writes the offsets file,
 * publishes I with its recovery manifest last, commits snapshot S to the lake and registers S in
 * Fluss as B → S. The {@link Phase} it reached tells what it leaves behind:
 *
 * <ul>
 *   <li>Before {@code LAKE_COMMITTING}, or at {@code LAKE_REJECTED}, a failure deletes everything
 *       the round wrote ({@link DerivedDvRecovery#cleanUpFailedRound}) and the round is tiered
 *       again from B's offsets. A crash leaves orphans.
 *   <li>At {@code LAKE_COMMITTING} or later every file stays, since a commit with an unknown
 *       outcome may still land. The next round finds S by its properties and registers it from I's
 *       recovery manifest ({@link DerivedDvRecovery#checkFlussNotMissingLakeSnapshot}).
 *   <li>The writers' staged parts are deleted when the round ends, unless it is held.
 * </ul>
 */
final class DerivedDvRound<WriteResult, Committable> {

    private static final Logger LOG = DerivedDvContext.LOG;

    /** Rounds in a row with a compaction join mismatch before the table's tiering stops. */
    static final int MAX_COMPACTION_JOIN_MISMATCH_ROUNDS = 3;

    private final DerivedDvContext<WriteResult, Committable> context;

    /** The last durable step an attempt took; see the class javadoc for what it leaves behind. */
    enum Phase {
        /** Only the writers' data, delete and rewritten files and staged index parts exist. */
        STARTED(false),
        /** The offsets file of the snapshot is written. */
        OFFSETS_WRITTEN(false, STARTED),
        /** The round's index change and its recovery manifest are written, not registered. */
        INDEX_PUBLISHED(false, OFFSETS_WRITTEN),
        /** The lake commit is called; until it returns, its outcome is unknown. */
        LAKE_COMMITTING(true, INDEX_PUBLISHED),
        /**
         * The lake surely refused the commit ({@link LakeCommitRejectedException}). Never inferred
         * from the lake's state after a failed call, since such a commit may still land.
         */
        LAKE_REJECTED(false, LAKE_COMMITTING),
        /** The lake commit landed. */
        LAKE_COMMITTED(true, LAKE_COMMITTING),
        /** The round's snapshot is registered in Fluss with its index change. */
        FLUSS_REGISTERED(true, LAKE_COMMITTED);

        /**
         * Whether a lake snapshot may reference the attempt's files, so a failed round keeps them
         * for the next round to register.
         */
        final boolean lakeMayReferenceFiles;

        private final Set<Phase> previous;

        Phase(boolean lakeMayReferenceFiles, Phase... previous) {
            this.lakeMayReferenceFiles = lakeMayReferenceFiles;
            this.previous = new HashSet<>(Arrays.asList(previous));
        }

        /** Whether an attempt in phase {@code phase} may move on to this phase. */
        boolean follows(Phase phase) {
            return previous.contains(phase);
        }
    }

    private final DerivedDvRecovery<WriteResult, Committable> recovery;
    private final DerivedDvReindexer<WriteResult, Committable> reindexer;
    private final DerivedDvRegistrations<WriteResult, Committable> registrations;

    // per table, the rounds in a row with a bucket whose compaction join did not match
    private final Map<Long, Integer> compactionJoinMismatchRounds = new ConcurrentHashMap<>();

    DerivedDvRound(
            DerivedDvContext<WriteResult, Committable> context,
            DerivedDvRecovery<WriteResult, Committable> recovery,
            DerivedDvReindexer<WriteResult, Committable> reindexer,
            DerivedDvRegistrations<WriteResult, Committable> registrations) {
        this.context = context;
        this.recovery = recovery;
        this.reindexer = reindexer;
        this.registrations = registrations;
    }

    /**
     * Runs a round until it commits, fails or is held. The writers' staged index parts are deleted
     * when it ends, not while it is held.
     */
    RoundOutcome<Committable> commitRound(
            long tableId,
            TablePath tablePath,
            TableInfo tableInfo,
            List<TableBucketWriteResult<WriteResult>> writeResults)
            throws Exception {
        boolean held = false;
        try {
            TieringCommitResult<Committable> result =
                    commitOnce(tableId, tablePath, tableInfo, writeResults);
            return RoundOutcome.committed(result);
        } catch (ReindexPending pending) {
            held = true;
            return RoundOutcome.held(checkNotNullReindex(pending));
        } finally {
            if (!held) {
                deleteStagedParts(tableId, tablePath, writeResults);
            }
        }
    }

    private static Reindex checkNotNullReindex(ReindexPending pending) {
        if (pending.reindex == null) {
            throw new IllegalStateException("A round without a pending re-index is not held.");
        }
        return pending.reindex;
    }

    private TieringCommitResult<Committable> commitOnce(
            long tableId,
            TablePath tablePath,
            TableInfo tableInfo,
            List<TableBucketWriteResult<WriteResult>> committableWriteResults)
            throws Exception {
        checkSameTable(tableId, tablePath, tableInfo);

        // The base is read before the partitions: a registration after a partition's drop leaves
        // out its buckets, so a partition the base lacks is not listed either and gets no commit.
        LakeSnapshot flussCurrentLakeSnapshot = context.getLatestLakeSnapshot(tablePath);
        List<TableBucketWriteResult<WriteResult>> results =
                context.withoutResultsOfDroppedPartitions(
                        tablePath, tableInfo, committableWriteResults);

        List<TableBucketWriteResult<WriteResult>> nonEmptyResults =
                results.stream().filter(r -> r.writeResult() != null).collect(Collectors.toList());

        // Nothing to commit, but rewrites since the latest snapshot are re-indexed, else an idle
        // table keeps reading the snapshot before them. Offsets advanced without a row still
        // commit, so the next round does not read those records again.
        if (nonEmptyResults.isEmpty() && !advancesOffsets(results, flussCurrentLakeSnapshot)) {
            reindexer.reindexIdleTable(tableId, tablePath, tableInfo);
            return new TieringCommitResult<>(null, null);
        }

        try (LakeCommitter<WriteResult, Committable> lakeCommitter =
                context.createDvLakeCommitter(tablePath, tableInfo)) {
            List<WriteResult> writeResults =
                    nonEmptyResults.stream()
                            .map(TableBucketWriteResult::writeResult)
                            .collect(Collectors.toList());

            // every bucket with known progress, also those without data, else their splits repeat
            Map<TableBucket, Long> logEndOffsets = new HashMap<>();
            Map<TableBucket, Long> logMaxTieredTimestamps = new HashMap<>();
            for (TableBucketWriteResult<WriteResult> writeResult : results) {
                if (writeResult.logEndOffset() < 0) {
                    continue;
                }
                TableBucket tableBucket = writeResult.tableBucket();
                logEndOffsets.put(tableBucket, writeResult.logEndOffset());
                if (writeResult.maxTimestamp() >= 0) {
                    logMaxTieredTimestamps.put(tableBucket, writeResult.maxTimestamp());
                }
            }

            Committable committable = lakeCommitter.toCommittable(writeResults);
            RoundFiles round = new RoundFiles();
            try {
                recovery.checkFlussNotMissingLakeSnapshot(
                        tablePath, tableId, lakeCommitter, snapshotIdOf(flussCurrentLakeSnapshot));
                if (context.lakeTieringConfig.get(
                                ConfigOptions.LAKE_TIERING_PARTITION_MARK_DONE_ENABLED)
                        && context.lakeTieringFactory.supportsPartitionMarkDone()) {
                    context.preparePartitionMarkDone(lakeCommitter, committable);
                }
                return commitPrepared(
                        tableId,
                        tablePath,
                        tableInfo,
                        lakeCommitter,
                        committable,
                        nonEmptyResults,
                        flussCurrentLakeSnapshot,
                        logEndOffsets,
                        logMaxTieredTimestamps,
                        firstTieredPartitions(
                                tableInfo.getPartitionKeys(), results, flussCurrentLakeSnapshot),
                        round);
            } catch (ReindexPending pending) {
                if (pending.reindex != null) {
                    // The round is held, and keeps the files it wrote.
                    throw pending;
                }
                recovery.cleanUpFailedRound(tableId, tablePath, lakeCommitter, committable, round);
                IllegalStateException rewritten =
                        new IllegalStateException(
                                String.format(
                                        "%s was rewritten since base snapshot %s, which the"
                                                + " round's delete files were prepared on; the"
                                                + " round is tiered again on the rewrite.",
                                        tablePath, snapshotIdOf(flussCurrentLakeSnapshot)));
                replanned(tablePath, flussCurrentLakeSnapshot, rewritten);
                throw rewritten;
            } catch (Exception e) {
                recovery.cleanUpFailedRound(tableId, tablePath, lakeCommitter, committable, round);
                replanned(tablePath, flussCurrentLakeSnapshot, e);
                throw e;
            }
        }
    }

    /**
     * Commits data, deletes and rewrites of the round in one lake commit, so every lake snapshot is
     * consistent at its tiered offsets.
     */
    private TieringCommitResult<Committable> commitPrepared(
            long tableId,
            TablePath tablePath,
            TableInfo tableInfo,
            LakeCommitter<WriteResult, Committable> lakeCommitter,
            Committable committable,
            List<TableBucketWriteResult<WriteResult>> nonEmptyResults,
            @Nullable LakeSnapshot flussCurrentLakeSnapshot,
            Map<TableBucket, Long> logEndOffsets,
            Map<TableBucket, Long> logMaxTieredTimestamps,
            Set<ResolvedPartitionSpec> firstTieredPartitions,
            RoundFiles round)
            throws Exception {
        long base =
                flussCurrentLakeSnapshot == null ? -1L : flussCurrentLakeSnapshot.getSnapshotId();
        // Re-index another engine's rewrites since the base before checking the preparations:
        // those on an expired base fail, and the next round needs the base the re-index moves to.
        if (base > 0) {
            reindexer.triggerReindex(tableId, tablePath, tableInfo, flussCurrentLakeSnapshot);
        }
        checkPreparationsSucceeded(
                tableId, tablePath, tableInfo, nonEmptyResults, flussCurrentLakeSnapshot);
        checkPreparedOnBase(tablePath, nonEmptyResults, flussCurrentLakeSnapshot);
        PositionIndexStore store = context.indexStore(tableId, tablePath);
        Map<TableBucket, StagedIndexPart> parts = stagedParts(tablePath, nonEmptyResults);
        long t1 = System.currentTimeMillis();
        // this round's offsets over the base's; dropped partitions are left out, since no tablet
        // server has their buckets
        Map<TableBucket, Long> readableOffsets = new HashMap<>();
        if (flussCurrentLakeSnapshot != null) {
            readableOffsets.putAll(
                    context.withoutDroppedPartitions(
                            tablePath, flussCurrentLakeSnapshot.getTableBucketsOffset()));
        }
        readableOffsets.putAll(logEndOffsets);
        Set<TableBucket> buckets = readableOffsets.keySet();
        String lakeBucketTieredOffsetsFile =
                context.flussTableLakeSnapshotCommitter.prepareCompleteLakeSnapshot(
                        tableId, tablePath, readableOffsets);
        round.offsetsFile = lakeBucketTieredOffsetsFile;
        round.advance(Phase.OFFSETS_WRITTEN);
        Map<String, String> snapshotProperties = new HashMap<>();
        snapshotProperties.put(FLUSS_LAKE_SNAP_BUCKET_OFFSET_PROPERTY, lakeBucketTieredOffsetsFile);
        // published before the lake commit, whose snapshot records the recovery manifest
        long indexId = ThreadLocalRandom.current().nextLong(1, Long.MAX_VALUE);
        round.indexChangeId = indexId;
        IndexFileIds fileIds = context.fileIds(tablePath, tableInfo, base);
        PublishedParts published =
                PublishedParts.publish(
                        store, indexId, fileIds, parts, PublishedParts.PUBLISH_THREADS);
        // The recovery manifest is written last, as repairSnapshot registers a crashed round's
        // snapshot from it. Only the buckets the round changed are in the change.
        IndexRegistration registration =
                store.commitChange(indexId, base, fileIds.max(), published.changes);
        round.advance(Phase.INDEX_PUBLISHED);
        long t2 = System.currentTimeMillis();
        // the commit also removes lake files of earlier partitions under the names this round
        // tiers first
        snapshotProperties.put(DERIVED_MANIFEST_PROPERTY, registration.manifest());
        snapshotProperties.put(FLUSS_LAKE_SNAP_BASE_PROPERTY, String.valueOf(base));
        FormatVersions.putSnapshotVersion(snapshotProperties);
        // The base is this service's only while its tiering epoch is current. A round of a table
        // taken from this service would commit its older rows on top of the new owner's round.
        context.flussTableLakeSnapshotCommitter.checkTieringEpoch(tableId);
        round.advance(Phase.LAKE_COMMITTING);
        LakeCommitResult result;
        try {
            result =
                    lakeCommitter.commit(
                            committable,
                            new LakeCommitter.CommitContext(
                                    snapshotProperties, readableOffsets, firstTieredPartitions));
        } catch (LakeCommitRejectedException e) {
            // Also when another engine committed during the round: the deletes and the index
            // change are relative to the base, so the round is tiered again on the new snapshot.
            round.advance(Phase.LAKE_REJECTED);
            if (e instanceof LakeBaseChangedException) {
                // or stops, if the commit on top is of the new owner of a table taken from here
                try {
                    context.flussTableLakeSnapshotCommitter.checkTieringEpoch(tableId);
                } catch (IOException fenced) {
                    fenced.addSuppressed(e);
                    throw fenced;
                }
            }
            throw e;
        }
        round.advance(Phase.LAKE_COMMITTED);
        long snapshotId = result.getCommittedSnapshotId();
        long t3 = System.currentTimeMillis();
        // The coordinator refuses this unless the base is the latest registered snapshot. The
        // base fence allows only snapshots without data file changes in between, so the change
        // from the base covers the new snapshot. All buckets' leaders catch up, as a union read
        // reads an idle bucket at its leader's snapshot.
        registrations.register(
                tableId,
                snapshotId,
                lakeBucketTieredOffsetsFile,
                registration,
                readableOffsets,
                logMaxTieredTimestamps);
        round.advance(Phase.FLUSS_REGISTERED);
        // only after registering: the trim keeps the latest registered snapshot rebuildable
        registrations.maybeTrim(tableId, tablePath, store);
        long t4 = System.currentTimeMillis();
        context.metrics.rounds.inc();
        context.metrics.changedKeys.inc(published.keys);
        context.metrics.compactionJoins.inc(published.compactedBuckets);
        context.metrics.lastPublishMs = t2 - t1;
        context.metrics.lastLakeCommitMs = t3 - t2;
        LOG.info(
                "Committed the round of {}: base {} -> snapshot {} (index {}); buckets {};"
                        + " changed keys {} ({} deleted); compacted buckets {}; index publish {} ms;"
                        + " lake commit (data+deletes) {} ms; fluss report {} ms.",
                tablePath,
                base,
                snapshotId,
                indexId,
                buckets.size(),
                published.keys,
                published.deletes,
                published.compactedBuckets,
                t2 - t1,
                t3 - t2,
                t4 - t3);
        return new TieringCommitResult<>(committable, result.getTieringStats());
    }

    /**
     * Counts a failed round, which the enumerator plans again from the registered offsets, unless
     * the table is tiered by another service now or its tiering stopped.
     */
    private void replanned(TablePath tablePath, @Nullable LakeSnapshot base, Exception cause) {
        if (ExceptionUtils.findThrowable(cause, FencedTieringEpochException.class).isPresent()
                || ExceptionUtils.findThrowable(cause, LakeTableTieringStoppedException.class)
                        .isPresent()) {
            return;
        }
        context.metrics.roundReplans.inc();
        LOG.info(
                "The round of {} on base snapshot {} failed and is planned again: {}",
                tablePath,
                snapshotIdOf(base),
                cause.getMessage());
    }

    @Nullable
    private static Long snapshotIdOf(@Nullable LakeSnapshot snapshot) {
        return snapshot == null ? null : snapshot.getSnapshotId();
    }

    /** The lake table's current snapshot, which a stop of the table's tiering waits to change. */
    @Nullable
    private Long currentLakeSnapshot(TablePath tablePath, TableInfo tableInfo) {
        return context.currentLakeSnapshot(tablePath, tableInfo);
    }

    /**
     * Fails the round if a bucket could not prepare its delete files. A preparation that cannot
     * succeed, or {@link #MAX_COMPACTION_JOIN_MISMATCH_ROUNDS} join mismatches in a row, stops the
     * table's tiering instead.
     */
    private void checkPreparationsSucceeded(
            long tableId,
            TablePath tablePath,
            TableInfo tableInfo,
            List<TableBucketWriteResult<WriteResult>> results,
            @Nullable LakeSnapshot base) {
        TableBucketWriteResult<WriteResult> failed = null;
        TableBucketWriteResult<WriteResult> joinMismatch = null;
        for (TableBucketWriteResult<WriteResult> r : results) {
            PreparationFailureKind kind = r.preparationFailureKind();
            if (kind == PreparationFailureKind.STOPS_TIERING) {
                compactionJoinMismatchRounds.remove(tableId);
                throw new LakeTableTieringStoppedException(
                        r.preparationFailure(), currentLakeSnapshot(tablePath, tableInfo));
            }
            if (kind == PreparationFailureKind.COMPACTION_JOIN_MISMATCH && joinMismatch == null) {
                joinMismatch = r;
            }
            if (kind != null && failed == null) {
                failed = r;
            }
        }
        if (joinMismatch == null) {
            compactionJoinMismatchRounds.remove(tableId);
        } else if (compactionJoinMismatchRounds.merge(tableId, 1, Integer::sum)
                >= MAX_COMPACTION_JOIN_MISMATCH_ROUNDS) {
            compactionJoinMismatchRounds.remove(tableId);
            throw new LakeTableTieringStoppedException(
                    LakeTableTieringStoppedException.of(
                                    tablePath.toString(),
                                    snapshotIdOf(base),
                                    String.format(
                                            "the compaction join of its round did not match its"
                                                    + " leaders' deletes in %d rounds in a row,"
                                                    + " last in bucket %s: %s",
                                            MAX_COMPACTION_JOIN_MISMATCH_ROUNDS,
                                            joinMismatch.tableBucket(),
                                            joinMismatch.preparationFailure()),
                                    "a rewrite of the table's data files, e.g. with Spark's"
                                            + " rewrite_data_files, which Fluss re-indexes, or a"
                                            + " restart of the tiering job tiers it again")
                            .getMessage(),
                    currentLakeSnapshot(tablePath, tableInfo));
        }
        if (failed != null) {
            throw new IllegalStateException(
                    String.format(
                            "The delete files of the round of bucket %s of %s up to offset %d"
                                    + " could not be prepared: %s",
                            failed.tableBucket(),
                            tablePath,
                            failed.logEndOffset(),
                            failed.preparationFailure()));
        }
    }

    /**
     * Checks that each bucket in the base prepared its delete files on the base, from the base's
     * offset to the round's end. Other buckets must not name another snapshot either.
     */
    private static <WriteResult> void checkPreparedOnBase(
            TablePath tablePath,
            List<TableBucketWriteResult<WriteResult>> nonEmptyResults,
            @Nullable LakeSnapshot base) {
        long baseId = base == null ? -1L : base.getSnapshotId();
        Map<TableBucket, Long> inBase =
                base == null ? Collections.emptyMap() : base.getTableBucketsOffset();
        for (TableBucketWriteResult<WriteResult> r : nonEmptyResults) {
            Object wr = r.writeResult();
            PreparedDeletionVectors prepared =
                    wr instanceof PreparedDeletionVectorsProvider
                            ? ((PreparedDeletionVectorsProvider) wr).preparedDeletionVectors()
                            : null;
            Long baseOffset = baseId > 0 ? inBase.get(r.tableBucket()) : null;
            boolean holds =
                    baseOffset == null
                            ? prepared == null || prepared.snapshotId() == baseId
                            : prepared != null
                                    && prepared.snapshotId() == baseId
                                    && prepared.startOffset() == baseOffset
                                    && prepared.endOffset() == r.logEndOffset();
            if (!holds) {
                throw new IllegalStateException(
                        String.format(
                                "The delete files of bucket %s of %s were prepared for %s, but the"
                                        + " round commits on base snapshot %s from offset %s to %s;"
                                        + " the round is tiered again.",
                                r.tableBucket(),
                                tablePath,
                                prepared == null ? "no round" : prepared,
                                baseId,
                                baseOffset,
                                r.logEndOffset()));
            }
        }
    }

    /** Returns the index part each bucket's writer staged when it completed. */
    private Map<TableBucket, StagedIndexPart> stagedParts(
            TablePath tablePath, List<TableBucketWriteResult<WriteResult>> nonEmptyResults) {
        Map<TableBucket, StagedIndexPart> parts = new HashMap<>();
        for (TableBucketWriteResult<WriteResult> r : nonEmptyResults) {
            Object wr = r.writeResult();
            StagedIndexPart part =
                    wr instanceof StagedIndexPartProvider
                            ? ((StagedIndexPartProvider) wr).stagedIndexPart()
                            : null;
            if (part != null) {
                parts.put(r.tableBucket(), part);
            } else if (wr instanceof StagedIndexPartProvider) {
                // committing its rows without their index entries and deletes would leave
                // superseded rows live
                throw new IllegalStateException(
                        String.format(
                                "The write result of bucket %s of %s carries no position index"
                                        + " part; was its writer given the position index"
                                        + " directory?",
                                r.tableBucket(), tablePath));
            }
        }
        return parts;
    }

    /** Deletes the staging changes of the writers' parts once their round ends. */
    void deleteStagedParts(
            long tableId, TablePath tablePath, List<TableBucketWriteResult<WriteResult>> results) {
        Set<Long> stagingIds = new HashSet<>();
        for (TableBucketWriteResult<WriteResult> r : results) {
            Object wr = r.writeResult();
            if (wr instanceof StagedIndexPartProvider) {
                StagedIndexPart part = ((StagedIndexPartProvider) wr).stagedIndexPart();
                if (part != null) {
                    stagingIds.add(part.stagingId());
                }
            }
        }
        for (long stagingId : stagingIds) {
            try {
                context.indexStore(tableId, tablePath).deleteChange(stagingId);
            } catch (Exception e) {
                // removed as an orphan later
                LOG.warn(
                        "Could not delete the staged position index parts {} of {}.",
                        stagingId,
                        tablePath,
                        e);
            }
        }
    }

    /**
     * The partitions the round tiers that the registered snapshot has no offsets of. Lake files
     * under their names belong to an earlier, dropped partition of the same name.
     */
    static <WriteResult> Set<ResolvedPartitionSpec> firstTieredPartitions(
            List<String> partitionKeys,
            List<TableBucketWriteResult<WriteResult>> results,
            @Nullable LakeSnapshot registered) {
        Set<Long> registeredPartitions = new HashSet<>();
        if (registered != null) {
            for (TableBucket bucket : registered.getTableBucketsOffset().keySet()) {
                registeredPartitions.add(bucket.getPartitionId());
            }
        }
        Set<ResolvedPartitionSpec> first = new HashSet<>();
        for (TableBucketWriteResult<WriteResult> r : results) {
            Long partitionId = r.tableBucket().getPartitionId();
            // only buckets whose offsets the round commits
            if (r.logEndOffset() >= 0
                    && partitionId != null
                    && !registeredPartitions.contains(partitionId)) {
                String name =
                        checkNotNull(r.partitionName(), "No partition name of %s", r.tableBucket());
                first.add(ResolvedPartitionSpec.fromPartitionName(partitionKeys, name));
            }
        }
        return first;
    }

    /**
     * Whether a round moves the tiered offset of a bucket past the registered snapshot's, or tiers
     * a bucket the snapshot does not have.
     */
    static <WriteResult> boolean advancesOffsets(
            List<TableBucketWriteResult<WriteResult>> results, @Nullable LakeSnapshot registered) {
        Map<TableBucket, Long> registeredOffsets =
                registered == null ? Collections.emptyMap() : registered.getTableBucketsOffset();
        for (TableBucketWriteResult<WriteResult> r : results) {
            if (r.logEndOffset() < 0) {
                continue;
            }
            Long offset = registeredOffsets.get(r.tableBucket());
            if (offset == null || r.logEndOffset() > offset) {
                return true;
            }
        }
        return false;
    }
}
