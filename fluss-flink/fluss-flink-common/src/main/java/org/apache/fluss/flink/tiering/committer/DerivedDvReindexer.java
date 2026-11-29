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
import org.apache.fluss.exception.LakeTableRolledBackException;
import org.apache.fluss.flink.tiering.event.RowPosRequestEvent;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.lake.dv.DeletionVectorCapabilities;
import org.apache.fluss.lake.dv.RowPosSstIndex;
import org.apache.fluss.lake.dv.index.IndexFileIds;
import org.apache.fluss.lake.dv.index.IndexRegistration;
import org.apache.fluss.lake.dv.index.PositionIndexStore;
import org.apache.fluss.lake.serializer.SimpleVersionedSerializer;
import org.apache.fluss.lake.source.FileChangePlan;
import org.apache.fluss.lake.source.LakeSource;
import org.apache.fluss.lake.source.LakeSplit;
import org.apache.fluss.lake.source.RowPosResult;
import org.apache.fluss.lake.source.SupportsFileChangePlanning;
import org.apache.fluss.metadata.PartitionInfo;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;

import org.slf4j.Logger;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ThreadLocalRandom;

import static org.apache.fluss.flink.tiering.committer.DerivedDvContext.partitionName;
import static org.apache.fluss.utils.Preconditions.checkState;

/**
 * Re-indexes, on the tiering readers, lake files that another engine rewrote, or that a compaction
 * rewrote without handing their positions over. A rewrite that only removed files is published at
 * once; otherwise the round is held ({@link RoundOutcome#held}) until the readers report to {@link
 * #publishReindex}.
 */
final class DerivedDvReindexer<WriteResult, Committable> {

    private static final Logger LOG = DerivedDvContext.LOG;

    private final DerivedDvContext<WriteResult, Committable> context;

    // keeps a request event at a few hundred KB
    @VisibleForTesting static final int SPLITS_PER_REQUEST = 1_000;

    private final DerivedDvRegistrations<WriteResult, Committable> registrations;

    DerivedDvReindexer(
            DerivedDvContext<WriteResult, Committable> context,
            DerivedDvRegistrations<WriteResult, Committable> registrations) {
        this.context = context;
        this.registrations = registrations;
    }

    /**
     * Runs a round without data: re-indexes the lake files another engine rewrote since the latest
     * snapshot. The resumed round finds nothing new unless the table was rewritten again.
     */
    void reindexIdleTable(long tableId, TablePath tablePath, TableInfo tableInfo) throws Exception {
        LakeSnapshot base = context.getLatestLakeSnapshot(tablePath);
        if (base == null) {
            LOG.info(
                    "Commit tiering write results is empty for table {} ({}).", tablePath, tableId);
            return;
        }
        triggerReindex(tableId, tablePath, tableInfo, base);
        LOG.info(
                "Idle round of {} found no rewrite since snapshot {}.",
                tablePath,
                base.getSnapshotId());
    }

    /**
     * Plans the re-index of files rewritten since the base and returns if nothing was rewritten.
     * Otherwise throws {@link ReindexPending}: with the {@link Reindex} the round waits for, or
     * without one if the re-index is already published.
     */
    @SuppressWarnings("unchecked")
    void triggerReindex(long tableId, TablePath tablePath, TableInfo tableInfo, LakeSnapshot base)
            throws Exception {
        if (base == null) {
            return;
        }
        // the lake table may live under a custom lake table path
        LakeSource<?> lakeSource =
                context.dvTiering(tablePath).createLakeSource(tableInfo.getLakeTablePath());
        triggerReindex(tableId, tablePath, tableInfo, (LakeSource<LakeSplit>) lakeSource, base);
    }

    private <Split extends LakeSplit> void triggerReindex(
            long tableId,
            TablePath tablePath,
            TableInfo tableInfo,
            LakeSource<Split> lakeSource,
            LakeSnapshot base)
            throws Exception {
        SupportsFileChangePlanning<Split> planning =
                DeletionVectorCapabilities.fileChangePlanning(lakeSource, tablePath);
        FileChangePlan<Split> plan = planning.planFileChanges(base.getSnapshotId(), null);
        if (plan == null) {
            return;
        }
        long compactSnapshotId = plan.getTargetSnapshotId();
        LakeIndexHistory history = context.lakeIndexHistory(tablePath);
        if (history != null && history.registrations().containsKey(compactSnapshotId)) {
            // The lake's current snapshot is the base or older: a rollback, not a rewrite.
            // Registering it with the base's offsets would lose the rows in between.
            throw LakeTableRolledBackException.of(
                    tablePath.toString(), compactSnapshotId, base.getSnapshotId());
        }
        Map<String, Long> partitionIds = tieredPartitionIds(tablePath, plan, base);
        plan = withoutFilesOfUntieredPartitions(tablePath, plan, partitionIds);
        // A new change id per attempt, so two attempts never share files.
        long changeId = ThreadLocalRandom.current().nextLong(1, Long.MAX_VALUE);
        if (plan.getAddedFiles().isEmpty()) {
            // Files were only removed: publish at once and run the round again. The round's
            // deletes must not name the removed files.
            publishReindex(
                    tableId,
                    tablePath,
                    base.getSnapshotId(),
                    compactSnapshotId,
                    changeId,
                    Collections.emptyMap(),
                    plan.getRemovedFiles(),
                    System.currentTimeMillis());
            throw new ReindexPending(null);
        }
        IndexFileIds fileIds = context.fileIds(tablePath, tableInfo, base.getSnapshotId());
        int firstFileId = fileIds.allocate(plan.getAddedFiles().size());
        FsPath lakeDir = context.lakeTableDir(tableId, tablePath);
        Reindex reindex =
                planReindexScan(
                        tableId,
                        tablePath,
                        lakeSource,
                        plan,
                        partitionIds,
                        firstFileId,
                        lakeDir,
                        base.getSnapshotId(),
                        changeId);
        LOG.info(
                "{} files of {} were rewritten since snapshot {}; snapshot {} is"
                        + " re-indexed on the tiering readers.",
                plan.getAddedFiles().size(),
                tablePath,
                base.getSnapshotId(),
                compactSnapshotId);
        throw new ReindexPending(reindex);
    }

    /**
     * Publishes and registers the re-index of a rewritten snapshot, then registers the snapshot in
     * Fluss so tablet servers catch up to it.
     */
    void publishReindex(
            long tableId,
            TablePath tablePath,
            long baseSnapshotId,
            long compactSnapshotId,
            long changeId,
            Map<TableBucket, RowPosResult> results,
            @Nullable Map<String, Map<Integer, List<String>>> replacedFiles,
            long startedAtMs)
            throws Exception {
        long t0 = System.currentTimeMillis();
        // a bucket's reader sorted all its keys, so they are distinct
        Map<TableBucket, PositionIndexStore.BucketChange> published = new HashMap<>();
        for (Map.Entry<TableBucket, RowPosResult> b : results.entrySet()) {
            List<RowPosSstIndex.SstFileEntry> ssts = new ArrayList<>();
            for (RowPosResult.SstMeta m : b.getValue().getSstMetas()) {
                ssts.add(new RowPosSstIndex.SstFileEntry(m.getFileName(), m.getFileSize()));
            }
            published.put(
                    b.getKey(),
                    new PositionIndexStore.BucketChange(
                            new PositionIndexStore.BucketPart(ssts),
                            new HashMap<>(b.getValue().getNewFileDictEntries()),
                            new ArrayList<>()));
        }
        int replaced = 0;
        if (replacedFiles != null && !replacedFiles.isEmpty()) {
            Map<String, Long> partitionIds = new HashMap<>();
            if (context.admin.getTableInfo(tablePath).get().isPartitioned()) {
                for (PartitionInfo pi : context.admin.listPartitionInfos(tablePath, true).get()) {
                    partitionIds.put(pi.getPartitionName(), pi.getPartitionId());
                }
            }
            for (Map.Entry<String, Map<Integer, List<String>>> pe : replacedFiles.entrySet()) {
                Long pid = pe.getKey() == null ? null : partitionIds.get(pe.getKey());
                if (pe.getKey() != null && pid == null) {
                    continue; // the partition is gone, so nothing references these files
                }
                for (Map.Entry<Integer, List<String>> be : pe.getValue().entrySet()) {
                    published
                            .computeIfAbsent(
                                    new TableBucket(tableId, pid, be.getKey()),
                                    k ->
                                            new PositionIndexStore.BucketChange(
                                                    PositionIndexStore.BucketPart.NONE,
                                                    Collections.emptyMap(),
                                                    new ArrayList<>()))
                            .removedFiles
                            .addAll(be.getValue());
                    replaced += be.getValue().size();
                }
            }
        }
        PositionIndexStore store = context.indexStore(tableId, tablePath);
        // The files take ids above the registered ones, which only this committer moves on.
        long maxFileId = context.registeredMaxFileId(tablePath, baseSnapshotId);
        for (PositionIndexStore.BucketChange change : published.values()) {
            for (int id : change.addedFiles.keySet()) {
                maxFileId = Math.max(maxFileId, id);
            }
        }
        IndexRegistration registration =
                store.commitChange(changeId, baseSnapshotId, maxFileId, published);
        registrations.registerSnapshot(
                tableId,
                tablePath,
                compactSnapshotId,
                context.getLatestLakeSnapshot(tablePath),
                registration);
        context.metrics.reindexes.inc();
        context.metrics.lastReindexMs = System.currentTimeMillis() - startedAtMs;
        context.metrics.reindexMs.inc(context.metrics.lastReindexMs);
        LOG.info(
                "Re-indexed rewritten snapshot {} of {} with {} parallel scans, {}"
                        + " files dropped, in {} ms since planned; published in {} ms.",
                compactSnapshotId,
                tablePath,
                results.size(),
                replaced,
                context.metrics.lastReindexMs,
                System.currentTimeMillis() - t0);
    }

    /**
     * Builds the tiering readers' re-index requests: one split per bucket with all its files, so
     * one reader sees all keys of the bucket and finds two live rows of one key. Requests carry
     * only references to the lake splits, which are stored with the change.
     */
    @VisibleForTesting
    <Split extends LakeSplit> Reindex planReindexScan(
            long tableId,
            TablePath tablePath,
            LakeSource<Split> lakeSource,
            FileChangePlan<Split> plan,
            Map<String, Long> partitionIds,
            int firstFileId,
            FsPath lakeDir,
            long baseSnapshotId,
            long changeId)
            throws IOException {
        SimpleVersionedSerializer<Split> splitSerializer = lakeSource.getSplitSerializer();
        Map<String, Map<Integer, List<Split>>> filesByPartitionAndBucket = new LinkedHashMap<>();
        for (Split split : plan.getAddedFiles()) {
            filesByPartitionAndBucket
                    .computeIfAbsent(partitionName(split), k -> new LinkedHashMap<>())
                    .computeIfAbsent(split.bucket(), k -> new ArrayList<>())
                    .add(split);
        }
        PositionIndexStore store = context.indexStore(tableId, lakeDir);
        List<RowPosRequestEvent.Split> splits = new ArrayList<>();
        int nextFileId = firstFileId;
        for (Map.Entry<String, Map<Integer, List<Split>>> pe :
                filesByPartitionAndBucket.entrySet()) {
            Long partitionId = null;
            if (pe.getKey() != null) {
                partitionId = partitionIds.get(pe.getKey());
                checkState(
                        partitionId != null,
                        "Planned the re-index of files of partition %s, which %s does not have.",
                        pe.getKey(),
                        tablePath);
            }
            for (Map.Entry<Integer, List<Split>> be : pe.getValue().entrySet()) {
                List<Split> files = be.getValue();
                int[] fileIds = new int[files.size()];
                List<byte[]> serialized = new ArrayList<>(files.size());
                for (int i = 0; i < files.size(); i++) {
                    fileIds[i] = nextFileId++;
                    serialized.add(splitSerializer.serialize(files.get(i)));
                }
                int index = splits.size();
                String reference =
                        store.writeReindexPlan(
                                changeId, index, splitSerializer.getVersion(), serialized);
                splits.add(
                        new RowPosRequestEvent.Split(
                                pe.getKey(), partitionId, be.getKey(), index, fileIds, reference));
            }
        }
        List<RowPosRequestEvent> requests = new ArrayList<>();
        for (int from = 0; from < splits.size(); from += SPLITS_PER_REQUEST) {
            requests.add(
                    new RowPosRequestEvent(
                            tableId,
                            tablePath,
                            changeId,
                            lakeDir.toString(),
                            new ArrayList<>(
                                    splits.subList(
                                            from,
                                            Math.min(splits.size(), from + SPLITS_PER_REQUEST))),
                            splits.size()));
        }
        return new Reindex(
                tablePath,
                baseSnapshotId,
                plan.getTargetSnapshotId(),
                changeId,
                plan.getRemovedFiles(),
                requests,
                splits.size(),
                System.currentTimeMillis());
    }

    /**
     * The ids, by name, of the table's partitions that {@code base} has offsets of. Lake files
     * under another name belong to a dropped partition, even if one of that name was created again.
     */
    private Map<String, Long> tieredPartitionIds(
            TablePath tablePath, FileChangePlan<?> plan, LakeSnapshot base) throws Exception {
        if (plan.getAddedFiles().stream().allMatch(split -> partitionName(split) == null)
                && plan.getRemovedFiles().keySet().stream().allMatch(Objects::isNull)) {
            return Collections.emptyMap();
        }
        Set<Long> tiered = new HashSet<>();
        for (TableBucket bucket : base.getTableBucketsOffset().keySet()) {
            tiered.add(bucket.getPartitionId());
        }
        Map<String, Long> ids = new HashMap<>();
        // Includes system partitions such as the historical partition, which are tiered too.
        for (PartitionInfo partition : context.admin.listPartitionInfos(tablePath, true).get()) {
            if (tiered.contains(partition.getPartitionId())) {
                ids.put(partition.getPartitionName(), partition.getPartitionId());
            }
        }
        return ids;
    }

    /**
     * The plan without files of partitions missing from {@code partitionIds}: dropped ones, which
     * no tablet server serves, and earlier ones under the name of a partition not tiered yet.
     */
    @VisibleForTesting
    static <Split extends LakeSplit> FileChangePlan<Split> withoutFilesOfUntieredPartitions(
            TablePath tablePath, FileChangePlan<Split> plan, Map<String, Long> partitionIds) {
        List<Split> kept = new ArrayList<>();
        Set<String> untiered = new TreeSet<>();
        for (Split split : plan.getAddedFiles()) {
            String partitionName = partitionName(split);
            if (partitionName == null || partitionIds.containsKey(partitionName)) {
                kept.add(split);
            } else {
                untiered.add(partitionName);
            }
        }
        Map<String, Map<Integer, List<String>>> keptRemoved = new HashMap<>();
        for (Map.Entry<String, Map<Integer, List<String>>> e : plan.getRemovedFiles().entrySet()) {
            if (e.getKey() == null || partitionIds.containsKey(e.getKey())) {
                keptRemoved.put(e.getKey(), e.getValue());
            } else {
                untiered.add(e.getKey());
            }
        }
        if (untiered.isEmpty()) {
            return plan;
        }
        LOG.info(
                "{} newly readable files of {} in partitions {}, dropped or not tiered yet, are not"
                        + " indexed.",
                plan.getAddedFiles().size() - kept.size(),
                tablePath,
                untiered);
        return new FileChangePlan<>(plan.getTargetSnapshotId(), kept, keptRemoved);
    }
}
