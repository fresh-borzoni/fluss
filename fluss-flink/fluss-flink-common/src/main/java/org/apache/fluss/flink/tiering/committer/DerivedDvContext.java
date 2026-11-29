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
import org.apache.fluss.client.metadata.LakeIndexHistory;
import org.apache.fluss.client.metadata.LakeSnapshot;
import org.apache.fluss.client.tiering.FlussTableLakeSnapshotCommitter;
import org.apache.fluss.client.tiering.TableBucketWriteResult;
import org.apache.fluss.client.tiering.TieringCommitterInitContext;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.FlussConfigUtils;
import org.apache.fluss.exception.FlussRuntimeException;
import org.apache.fluss.exception.LakeTableSnapshotNotExistException;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.lake.committer.LakeCommitter;
import org.apache.fluss.lake.committer.PartitionMarkDoneCommitter;
import org.apache.fluss.lake.committer.SupportsPositionDeleteCommit;
import org.apache.fluss.lake.dv.DeletionVectorCapabilities;
import org.apache.fluss.lake.dv.index.IndexFileIds;
import org.apache.fluss.lake.dv.index.IndexRegistration;
import org.apache.fluss.lake.dv.index.PositionIndexStore;
import org.apache.fluss.lake.source.LakeSplit;
import org.apache.fluss.lake.writer.LakeTieringFactory;
import org.apache.fluss.lake.writer.SupportsDeletionVectorTiering;
import org.apache.fluss.metadata.PartitionInfo;
import org.apache.fluss.metadata.ResolvedPartitionSpec;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.utils.IOUtils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;

import static org.apache.fluss.utils.Preconditions.checkState;

/** Configuration, clients and lookups shared by the derived DV committer and its round steps. */
final class DerivedDvContext<WriteResult, Committable> {

    // Every step logs as the committer: the tiering service's log configuration and tests filter
    // on its category.
    static final Logger LOG = LoggerFactory.getLogger(DerivedDvTieringCommitter.class);

    /** Snapshot property: the index change's recovery manifest, to redo a lost registration. */
    static final String DERIVED_MANIFEST_PROPERTY = "fluss-dv-manifest";

    final Admin admin;
    final Configuration flussConfig;
    final Configuration lakeTieringConfig;
    final LakeTieringFactory<WriteResult, Committable> lakeTieringFactory;
    final FlussTableLakeSnapshotCommitter flussTableLakeSnapshotCommitter;
    final DerivedDvMetrics metrics;
    // null for the JVM's temporary directory
    @Nullable final File localTmpDir;

    // One store per table, which caches what it read of the table's index.
    final Map<Long, PositionIndexStore> indexStores = new ConcurrentHashMap<>();
    // under the table's own remote data directory, which dropping the table deletes
    final Map<Long, FsPath> lakeTableDirs = new ConcurrentHashMap<>();

    DerivedDvContext(
            Admin admin,
            Configuration flussConfig,
            Configuration lakeTieringConfig,
            LakeTieringFactory<WriteResult, Committable> lakeTieringFactory,
            FlussTableLakeSnapshotCommitter flussTableLakeSnapshotCommitter,
            DerivedDvMetrics metrics,
            @Nullable File localTmpDir) {
        this.admin = admin;
        this.flussConfig = flussConfig;
        this.lakeTieringConfig = lakeTieringConfig;
        this.lakeTieringFactory = lakeTieringFactory;
        this.flussTableLakeSnapshotCommitter = flussTableLakeSnapshotCommitter;
        this.metrics = metrics;
        this.localTmpDir = localTmpDir;
    }

    /** Fails the round if the table was dropped and recreated: it would commit to the new one. */
    static void checkSameTable(long tableId, TablePath tablePath, TableInfo tableInfo) {
        if (tableInfo.getTableId() != tableId) {
            throw new IllegalStateException(
                    String.format(
                            "The current table id %s for table path %s is different from the table id %s in the committable. "
                                    + "This usually happens when a table was dropped and recreated during tiering. "
                                    + "Aborting commit to prevent dirty commit.",
                            tableInfo.getTableId(), tablePath, tableId));
        }
    }

    /** Returns the table's index store; one per table. */
    PositionIndexStore indexStore(long tableId, TablePath tablePath) {
        PositionIndexStore store = indexStores.get(tableId);
        return store != null ? store : indexStore(tableId, lakeTableDir(tableId, tablePath));
    }

    /** Returns the store of the table whose remote lake directory is {@code lakeDir}. */
    PositionIndexStore indexStore(long tableId, FsPath lakeDir) {
        return indexStores.computeIfAbsent(
                tableId, id -> PositionIndexStore.forTable(lakeDir, localTmpDir));
    }

    /** Remembers the remote lake directory of a table, the round's table being current. */
    void rememberLakeTableDir(long tableId, TableInfo tableInfo) {
        if (tableInfo.getTableId() == tableId) {
            lakeTableDirs.computeIfAbsent(
                    tableId,
                    id ->
                            PositionIndexStore.lakeTableDirOf(
                                    tableInfo,
                                    () -> FlussConfigUtils.getDefaultRemoteDataDir(flussConfig)));
        }
    }

    /** Returns the remote lake directory of a table, which holds its position index. */
    FsPath lakeTableDir(long tableId, TablePath tablePath) {
        FsPath known = lakeTableDirs.get(tableId);
        if (known != null) {
            return known;
        }
        TableInfo tableInfo;
        try {
            tableInfo = admin.getTableInfo(tablePath).get();
        } catch (Exception e) {
            throw new FlussRuntimeException(
                    "Failed to resolve the remote lake directory of " + tablePath, e);
        }
        if (tableInfo.getTableId() != tableId) {
            throw new IllegalStateException(
                    String.format(
                            "Table %s (id %d) was dropped; its position index is not resolved.",
                            tablePath, tableId));
        }
        rememberLakeTableDir(tableId, tableInfo);
        return lakeTableDirs.get(tableId);
    }

    @Nullable
    LakeSnapshot getLatestLakeSnapshot(TablePath tablePath) throws Exception {
        try {
            return admin.getLatestLakeSnapshot(tablePath).get();
        } catch (Exception e) {
            if (e.getCause() instanceof LakeTableSnapshotNotExistException) {
                return null;
            }
            throw e;
        }
    }

    /**
     * The table's position index history, or null if nothing is registered. Fails if the latest
     * snapshot has no registration, since file ids handed out from it would collide.
     */
    @Nullable
    LakeIndexHistory lakeIndexHistory(TablePath tablePath) throws Exception {
        LakeIndexHistory history;
        try {
            history = DvAdmin.of(admin).lakeIndexHistory(tablePath).get();
        } catch (Exception e) {
            if (e.getCause() instanceof LakeTableSnapshotNotExistException) {
                return null;
            }
            throw e;
        }
        if (history.latestRegistration() == null) {
            throw new IllegalStateException(
                    String.format(
                            "The position index history of %s has no registration of its latest"
                                    + " lake snapshot %d. A tablet server older than the"
                                    + " coordinator probably answered the request. Upgrade all"
                                    + " tablet servers before the tiering service.",
                            tablePath, history.latest().getSnapshotId()));
        }
        return history;
    }

    /**
     * Deletes change {@code changeId} unless a registration names it, as one may land although its
     * call failed. Best effort: a change left behind is removed later as an orphan.
     */
    void deleteUnregisteredChange(long tableId, TablePath tablePath, long changeId) {
        try {
            LakeIndexHistory history = lakeIndexHistory(tablePath);
            if (history != null) {
                for (IndexRegistration r : history.registrations().values()) {
                    if (String.valueOf(changeId)
                            .equals(new FsPath(r.manifest()).getParent().getName())) {
                        LOG.info(
                                "The position index change {} of {} is registered; it stays.",
                                changeId,
                                tablePath);
                        return;
                    }
                }
            }
            indexStore(tableId, tablePath).deleteChange(changeId);
        } catch (Exception e) {
            LOG.debug("Could not delete the position index change {}.", changeId, e);
        }
    }

    /**
     * File ids for a change on {@code base}, which must be the latest registered snapshot (-1 for
     * none): above the largest id the registered index uses.
     */
    IndexFileIds fileIds(TablePath tablePath, TableInfo tableInfo, long base) throws Exception {
        return fileIds(tablePath, base, () -> currentLakeSnapshot(tablePath, tableInfo));
    }

    private IndexFileIds fileIds(TablePath tablePath, long base, Supplier<Long> currentLakeSnapshot)
            throws Exception {
        LakeIndexHistory history = lakeIndexHistory(tablePath);
        long latest = history == null ? -1L : history.latest().getSnapshotId();
        checkState(
                latest == base,
                "The latest registered snapshot of %s is %s, not the base %s of the change.",
                tablePath,
                latest,
                base);
        IndexRegistration registration = history == null ? null : history.latestRegistration();
        return new IndexFileIds(
                registration == null ? IndexRegistration.NO_FILE_ID : registration.maxFileId(),
                currentLakeSnapshot);
    }

    /** The largest file id the index registered on {@code base} uses. */
    long registeredMaxFileId(TablePath tablePath, long base) throws Exception {
        return fileIds(tablePath, base, () -> null).max();
    }

    /** The lake table's current snapshot, which a stop waits to change; null if unknown. */
    @Nullable
    Long currentLakeSnapshot(TablePath tablePath, TableInfo tableInfo) {
        try {
            return dvTiering(tablePath).currentSnapshotId(tableInfo);
        } catch (Exception e) {
            LOG.warn("Could not read the current snapshot of the lake table of {}.", tablePath, e);
            return null;
        }
    }

    /** The offsets without those of dropped partitions, which no tablet server has any more. */
    Map<TableBucket, Long> withoutDroppedPartitions(
            TablePath tablePath, Map<TableBucket, Long> offsets) throws Exception {
        if (offsets.keySet().stream().allMatch(tb -> tb.getPartitionId() == null)) {
            return offsets;
        }
        Set<Long> partitionIds = new HashSet<>();
        // Includes system partitions such as the historical partition, which are tiered too.
        for (PartitionInfo partition : admin.listPartitionInfos(tablePath, true).get()) {
            partitionIds.add(partition.getPartitionId());
        }
        Map<TableBucket, Long> kept = new HashMap<>();
        Set<Long> dropped = new HashSet<>();
        for (Map.Entry<TableBucket, Long> e : offsets.entrySet()) {
            Long partitionId = e.getKey().getPartitionId();
            if (partitionId == null || partitionIds.contains(partitionId)) {
                kept.put(e.getKey(), e.getValue());
            } else {
                dropped.add(partitionId);
            }
        }
        if (!dropped.isEmpty()) {
            LOG.info(
                    "The dropped partitions {} of {} leave the lake snapshot's offsets.",
                    dropped,
                    tablePath);
        }
        return kept;
    }

    /**
     * The round's results without those of dropped partitions, whose data files are deleted.
     * Without their buckets the round cannot find the old versions of their rows, and committing
     * the new ones would leave both live.
     */
    List<TableBucketWriteResult<WriteResult>> withoutResultsOfDroppedPartitions(
            TablePath tablePath,
            TableInfo tableInfo,
            List<TableBucketWriteResult<WriteResult>> results)
            throws Exception {
        if (!tableInfo.isPartitioned()) {
            return results;
        }
        Set<Long> partitionIds = new HashSet<>();
        // Includes system partitions such as the historical partition, which are tiered too.
        for (PartitionInfo partition : admin.listPartitionInfos(tablePath, true).get()) {
            partitionIds.add(partition.getPartitionId());
        }
        List<TableBucketWriteResult<WriteResult>> kept = new ArrayList<>();
        List<WriteResult> droppedData = new ArrayList<>();
        Set<String> dropped = new TreeSet<>();
        for (TableBucketWriteResult<WriteResult> r : results) {
            Long partitionId = r.tableBucket().getPartitionId();
            if (partitionId == null || partitionIds.contains(partitionId)) {
                kept.add(r);
                continue;
            }
            dropped.add(
                    r.partitionName() == null ? String.valueOf(partitionId) : r.partitionName());
            if (r.writeResult() != null) {
                droppedData.add(r.writeResult());
            }
        }
        if (dropped.isEmpty()) {
            return results;
        }
        LOG.info(
                "Partitions {} of {} were dropped; the round commits none of their {}"
                        + " written buckets.",
                dropped,
                tablePath,
                droppedData.size());
        if (!droppedData.isEmpty()) {
            try (LakeCommitter<WriteResult, Committable> lakeCommitter =
                    lakeTieringFactory.createLakeCommitter(
                            new TieringCommitterInitContext(
                                    tablePath, tableInfo, lakeTieringConfig, flussConfig))) {
                lakeCommitter.abort(lakeCommitter.toCommittable(droppedData));
            } catch (Exception e) {
                LOG.warn(
                        "Could not delete the data files of the dropped partitions {} of {}.",
                        dropped,
                        tablePath,
                        e);
            }
        }
        return kept;
    }

    /** The lake's DV tiering; the enumerator already refused tables on a lake without it. */
    SupportsDeletionVectorTiering dvTiering(TablePath tablePath) {
        return DeletionVectorCapabilities.tiering(lakeTieringFactory, tablePath);
    }

    /**
     * Creates the lake committer of a round of a table with deletion vectors, and checks that it
     * takes deletes ({@link SupportsPositionDeleteCommit}).
     */
    LakeCommitter<WriteResult, Committable> createDvLakeCommitter(
            TablePath tablePath, TableInfo tableInfo) throws IOException {
        LakeCommitter<WriteResult, Committable> lakeCommitter =
                lakeTieringFactory.createLakeCommitter(
                        new TieringCommitterInitContext(
                                tablePath, tableInfo, lakeTieringConfig, flussConfig));
        try {
            // the tiering enumerator checked it before the table's first round wrote any data
            DeletionVectorCapabilities.positionDeleteCommit(lakeCommitter, tablePath);
        } catch (RuntimeException e) {
            IOUtils.closeQuietly(lakeCommitter, "lake committer");
            throw e;
        }
        return lakeCommitter;
    }

    /** Prepares the partition mark-done of a round; returns whether the state changed. */
    @SuppressWarnings("unchecked")
    boolean preparePartitionMarkDone(
            LakeCommitter<WriteResult, Committable> lakeCommitter, Committable committable)
            throws IOException {
        checkState(
                lakeCommitter instanceof PartitionMarkDoneCommitter,
                "Lake tiering factory %s declares partition mark-done support but its committer does not.",
                lakeTieringFactory.getClass().getName());
        return ((PartitionMarkDoneCommitter<WriteResult, Committable>) lakeCommitter)
                .preparePartitionMarkDone(committable);
    }

    /** The name of the split's partition, or null if the table is not partitioned. */
    @Nullable
    static String partitionName(LakeSplit split) {
        List<String> values = split.partition();
        return values == null || values.isEmpty()
                ? null
                : String.join(ResolvedPartitionSpec.PARTITION_SPEC_SEPARATOR, values);
    }
}
