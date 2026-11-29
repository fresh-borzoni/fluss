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
import org.apache.fluss.client.metadata.LakeIndexHistory;
import org.apache.fluss.client.metadata.LakeSnapshot;
import org.apache.fluss.lake.committer.LakeCommitResult;
import org.apache.fluss.lake.dv.index.IndexRegistration;
import org.apache.fluss.lake.dv.index.PositionIndexStore;
import org.apache.fluss.metadata.PartitionInfo;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.utils.clock.Clock;

import org.slf4j.Logger;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Registers lake snapshots in Fluss with the position index changes that lead to them, and trims
 * the index history: a trim finds the registrations no bucket needs ({@link
 * PositionIndexStore#trim}), the next registrations drop them ({@link #earliestSnapshotToKeep}),
 * and the next trim deletes their changes. Every step is repeatable.
 */
final class DerivedDvRegistrations<WriteResult, Committable> {

    private static final Logger LOG = DerivedDvContext.LOG;

    static final int TRIM_INTERVAL = 20;
    // the registrations a trim keeps before the oldest one a bucket needs
    static final int TRIM_RETAIN = 2;
    // A change no registration names is removed once this old: older than any round, and than
    // any lake commit whose outcome is unknown, so a commit that lands late is registered first.
    static final long ORPHAN_MIN_AGE_MS = Duration.ofDays(1).toMillis();

    // for the committers created from now on; tests lower it to trim often
    private static volatile int trimIntervalOfNewCommitters = TRIM_INTERVAL;
    private static volatile int trimRetainOfNewCommitters = TRIM_RETAIN;

    private final DerivedDvContext<WriteResult, Committable> context;
    private final Clock clock;
    private final int trimInterval;
    private final int trimRetain;

    // Registrations since the last trim. An untrimmed table is due once its history reaches the
    // interval, so a service that fails over more often than that still trims.
    private final Map<Long, Integer> sinceTrim = new ConcurrentHashMap<>();
    // what the last trim found that no bucket needs
    private final Map<Long, PositionIndexStore.TrimResult> pendingTrims = new ConcurrentHashMap<>();

    DerivedDvRegistrations(DerivedDvContext<WriteResult, Committable> context, Clock clock) {
        this.context = context;
        this.clock = clock;
        this.trimInterval = trimIntervalOfNewCommitters;
        this.trimRetain = trimRetainOfNewCommitters;
    }

    /**
     * Makes the committers created from now on trim the index history every {@code trimInterval}
     * registrations, keeping {@code trimRetain} registrations before the oldest one a bucket needs.
     */
    @VisibleForTesting
    static void trimEvery(int trimInterval, int trimRetain) {
        trimIntervalOfNewCommitters = trimInterval;
        trimRetainOfNewCommitters = trimRetain;
    }

    /**
     * Registers a snapshot Fluss did not commit, like a rewrite, at the base's tiered offsets, then
     * trims the index history if due.
     */
    void registerSnapshot(
            long tableId,
            TablePath tablePath,
            long snapshotId,
            LakeSnapshot baseSnapshot,
            IndexRegistration registration)
            throws Exception {
        Map<TableBucket, Long> offsets =
                context.withoutDroppedPartitions(tablePath, baseSnapshot.getTableBucketsOffset());
        String offsetsFile =
                context.flussTableLakeSnapshotCommitter.prepareCompleteLakeSnapshot(
                        tableId, tablePath, offsets);
        // the leaders of all buckets catch up to it, as a round's do
        register(tableId, snapshotId, offsetsFile, registration, offsets, Collections.emptyMap());
        maybeTrim(tableId, tablePath, context.indexStore(tableId, tablePath));
    }

    /**
     * Registers a snapshot with the index change that leads to it; its base must be the latest
     * registered snapshot. The leaders of the buckets of {@code logEndOffsets} catch up to it.
     */
    void register(
            long tableId,
            long snapshotId,
            String offsetsFile,
            IndexRegistration registration,
            Map<TableBucket, Long> logEndOffsets,
            Map<TableBucket, Long> logMaxTieredTimestamps)
            throws IOException {
        context.flussTableLakeSnapshotCommitter.commitIndexed(
                tableId,
                snapshotId,
                offsetsFile,
                registration,
                earliestSnapshotToKeep(tableId),
                logEndOffsets,
                logMaxTieredTimestamps);
    }

    /**
     * The earliest registered snapshot Fluss must keep: the first one a bucket needed at the last
     * trim, or all of them before the first trim.
     */
    Long earliestSnapshotToKeep(long tableId) {
        PositionIndexStore.TrimResult pending = pendingTrims.get(tableId);
        return pending == null ? LakeCommitResult.KEEP_ALL_PREVIOUS : pending.keepFrom;
    }

    /**
     * Trims the table's index history if due, after a registration succeeded. Best effort: a
     * failure fails no round, and a later trim does it.
     */
    void maybeTrim(long tableId, TablePath tablePath, PositionIndexStore store) {
        Integer since = sinceTrim.get(tableId);
        if (since != null && since + 1 < trimInterval) {
            sinceTrim.put(tableId, since + 1);
            return;
        }
        try {
            // A service that lost the table meanwhile (paused) trims nothing.
            context.flussTableLakeSnapshotCommitter.checkTieringEpoch(tableId);
            long t0 = System.currentTimeMillis();
            // Taken before the history is read: a change younger than the minimum age may belong
            // to a registration made after the read, however late this service deletes.
            long now = clock.milliseconds();
            LakeIndexHistory history = context.lakeIndexHistory(tablePath);
            List<PositionIndexStore.ChainEntry> chain =
                    history == null ? Collections.emptyList() : history.chain();
            if (since == null && chain.size() < trimInterval) {
                // the registrations a trim before this service's start may have left
                sinceTrim.put(tableId, chain.size());
                return;
            }
            sinceTrim.put(tableId, 0);
            if (chain.isEmpty()) {
                return;
            }
            int deleted = deleteDropped(tableId, store, chain);
            List<TableBucket> withData = new ArrayList<>();
            for (Map.Entry<TableBucket, Long> e :
                    context.withoutDroppedPartitions(
                                    tablePath, history.latest().getTableBucketsOffset())
                            .entrySet()) {
                if (e.getValue() != null && e.getValue() > 0) {
                    withData.add(e.getKey());
                }
            }
            PositionIndexStore.TrimResult result =
                    store.trim(
                            chain,
                            withData,
                            () -> bucketsWithData(tablePath, chain.get(0).snapshotId),
                            trimRetain,
                            droppedPartitions(tablePath),
                            now);
            if (result.keepFrom != null) {
                pendingTrims.put(tableId, result);
            }
            context.metrics.trimmed(tableId, result.chainLength, result.holdingBuckets);
            context.metrics.checkpointBuildsFailed.inc(result.failedBuilds);
            int orphans = store.deleteOrphanChanges(chain, ORPHAN_MIN_AGE_MS, now);
            context.metrics.orphanChangesRemoved.inc(orphans);
            if (orphans > 0) {
                LOG.info("Removed {} orphan position index changes of {}.", orphans, tablePath);
            }
            LOG.info(
                    "Trimmed the position index history of {} in {} ms: {} dropped registrations"
                            + " deleted, {} more to drop from snapshot {} on ({} buckets with"
                            + " data).",
                    tablePath,
                    System.currentTimeMillis() - t0,
                    deleted,
                    result.trimmed.size(),
                    result.keepFrom,
                    withData.size());
        } catch (Exception e) {
            context.metrics.indexTrimsFailed.inc();
            LOG.warn("Trimming the position index history of {} failed.", tablePath, e);
        }
    }

    /**
     * Deletes the changes of the registrations the last trim found unneeded, once Fluss dropped
     * them; returns how many.
     */
    private int deleteDropped(
            long tableId, PositionIndexStore store, List<PositionIndexStore.ChainEntry> chain)
            throws IOException {
        PositionIndexStore.TrimResult pending = pendingTrims.remove(tableId);
        if (pending == null) {
            return 0;
        }
        List<PositionIndexStore.ChainEntry> dropped = new ArrayList<>(pending.trimmed);
        dropped.removeAll(chain);
        store.deleteChanges(dropped);
        context.metrics.chainEntriesTrimmed.inc(dropped.size());
        return dropped.size();
    }

    /** The buckets with data in the registration of {@code snapshotId}. */
    private List<TableBucket> bucketsWithData(TablePath tablePath, long snapshotId)
            throws IOException {
        try {
            List<TableBucket> withData = new ArrayList<>();
            for (Map.Entry<TableBucket, Long> e :
                    context.admin
                            .getLakeSnapshot(tablePath, snapshotId)
                            .get()
                            .getTableBucketsOffset()
                            .entrySet()) {
                if (e.getValue() != null && e.getValue() > 0) {
                    withData.add(e.getKey());
                }
            }
            return withData;
        } catch (Exception e) {
            throw new IOException(
                    "Cannot read the buckets with data of snapshot "
                            + snapshotId
                            + " of "
                            + tablePath,
                    e);
        }
    }

    /** The table's dropped partitions, listed once on first use: partition ids are never reused. */
    private PositionIndexStore.DroppedPartitions droppedPartitions(TablePath tablePath) {
        AtomicReference<Set<Long>> live = new AtomicReference<>();
        return partitionId -> {
            if (live.get() == null) {
                Set<Long> ids = new HashSet<>();
                try {
                    // Includes system partitions such as the historical partition.
                    for (PartitionInfo partition :
                            context.admin.listPartitionInfos(tablePath, true).get()) {
                        ids.add(partition.getPartitionId());
                    }
                } catch (Exception e) {
                    throw new IOException("Cannot list the partitions of " + tablePath, e);
                }
                live.set(ids);
            }
            return !live.get().contains(partitionId);
        };
    }
}
