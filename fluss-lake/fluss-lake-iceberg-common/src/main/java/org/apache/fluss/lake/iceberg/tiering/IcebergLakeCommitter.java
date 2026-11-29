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

package org.apache.fluss.lake.iceberg.tiering;

import org.apache.fluss.exception.LakeTableTieringStoppedException;
import org.apache.fluss.lake.committer.CommittedLakeSnapshot;
import org.apache.fluss.lake.committer.LakeBaseChangedException;
import org.apache.fluss.lake.committer.LakeCommitRejectedException;
import org.apache.fluss.lake.committer.LakeCommitResult;
import org.apache.fluss.lake.committer.LakeCommitter;
import org.apache.fluss.lake.committer.SupportsPositionDeleteCommit;
import org.apache.fluss.lake.dv.FormatVersions;
import org.apache.fluss.lake.iceberg.maintenance.RewriteDataFileResult;
import org.apache.fluss.lake.iceberg.utils.IcebergSnapshotLineage;
import org.apache.fluss.metadata.ResolvedPartitionSpec;
import org.apache.fluss.metadata.TablePath;

import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.ExpireSnapshots;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.ManageSnapshots;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.ManifestReader;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.RewriteFiles;
import org.apache.iceberg.RowDelta;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotRef;
import org.apache.iceberg.SnapshotSummary;
import org.apache.iceberg.SnapshotUpdate;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.TableUtil;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.events.CreateSnapshotEvent;
import org.apache.iceberg.events.Listener;
import org.apache.iceberg.events.Listeners;
import org.apache.iceberg.exceptions.CleanableFailure;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.WriteResult;
import org.apache.iceberg.relocated.com.google.common.collect.Iterables;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.ContentFileUtil;
import org.apache.iceberg.util.PropertyUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.apache.fluss.lake.iceberg.utils.IcebergConversions.toIceberg;
import static org.apache.fluss.lake.writer.LakeTieringFactory.FLUSS_LAKE_TIERING_COMMIT_USER;
import static org.apache.fluss.utils.Preconditions.checkArgument;

/** Implementation of {@link LakeCommitter} for Iceberg. */
public class IcebergLakeCommitter
        implements LakeCommitter<IcebergWriteResult, IcebergCommittable>,
                SupportsPositionDeleteCommit<IcebergWriteResult, IcebergCommittable> {

    private static final Logger LOG = LoggerFactory.getLogger(IcebergLakeCommitter.class);

    private static final String COMMITTER_USER = IcebergSnapshotLineage.COMMIT_USER_PROPERTY;

    private final Catalog icebergCatalog;
    private final Table icebergTable;
    private final boolean deletionVectors;
    private final boolean autoExpireSnapshots;
    private final IcebergCommitterState state;
    // the current snapshot at load, null if none; fences a round whose base is not in the lake
    @Nullable private final Long plannedSnapshotId;
    private static final ThreadLocal<Long> currentCommitSnapshotId = new ThreadLocal<>();

    static {
        Listeners.register(new IcebergSnapshotCreateListener(), CreateSnapshotEvent.class);
    }

    public IcebergLakeCommitter(IcebergCatalogProvider icebergCatalogProvider, TablePath tablePath)
            throws IOException {
        this(
                icebergCatalogProvider,
                tablePath,
                false,
                false,
                new IcebergCommitterState(IcebergCommitterState.DEFAULT_EXPIRE_INTERVAL_MS));
    }

    /**
     * Only a committer with {@code deletionVectors} tags the registered snapshot and deletes the
     * compaction files of an aborted round. {@code state} carries over to the next rounds.
     */
    IcebergLakeCommitter(
            IcebergCatalogProvider icebergCatalogProvider,
            TablePath tablePath,
            boolean deletionVectors,
            boolean autoExpireSnapshots,
            IcebergCommitterState state)
            throws IOException {
        this.icebergCatalog = icebergCatalogProvider.get();
        this.icebergTable = getTable(tablePath);
        this.deletionVectors = deletionVectors;
        this.autoExpireSnapshots = autoExpireSnapshots;
        this.state = state;
        Snapshot current = icebergTable.currentSnapshot();
        this.plannedSnapshotId = current == null ? null : current.snapshotId();
    }

    @Override
    public IcebergCommittable toCommittable(List<IcebergWriteResult> icebergWriteResults) {
        // Aggregate all write results into a single committable
        IcebergCommittable.Builder builder =
                IcebergCommittable.builder().addSpecs(icebergTable.specs());

        for (IcebergWriteResult result : icebergWriteResults) {
            WriteResult writeResult = result.getWriteResult();

            // Add data files
            for (DataFile dataFile : writeResult.dataFiles()) {
                builder.addDataFile(dataFile);
            }
            // Add delete files, and the previous ones they replace
            for (DeleteFile deleteFile : writeResult.deleteFiles()) {
                builder.addDeleteFile(deleteFile);
            }
            for (DeleteFile rewritten : writeResult.rewrittenDeleteFiles()) {
                builder.addRewrittenDeleteFile(rewritten);
            }

            RewriteDataFileResult rewriteDataFileResult = result.rewriteDataFileResult();
            if (rewriteDataFileResult != null) {
                builder.addRewriteDataFileResult(rewriteDataFileResult);
            }
        }

        return builder.build();
    }

    @Override
    public LakeCommitResult commit(IcebergCommittable committable, CommitContext context)
            throws IOException {
        Map<String, String> snapshotProperties = context.snapshotProperties();
        String base = snapshotProperties.get(FLUSS_LAKE_SNAP_BASE_PROPERTY);
        if (base != null) {
            return commitRound(
                    committable,
                    snapshotProperties,
                    Long.parseLong(base),
                    context.firstTieredPartitions());
        }
        try {
            // Refresh table to get latest metadata
            icebergTable.refresh();

            SnapshotUpdate<?> snapshotUpdate;
            if (committable.getDeleteFiles().isEmpty()) {
                // Simple append-only case: only data files, no delete files or compaction
                AppendFiles appendFiles = icebergTable.newAppend();
                committable.getDataFiles().forEach(appendFiles::appendFile);
                snapshotUpdate = appendFiles;
            } else {
                /*
                 Row delta validations are not needed for streaming changes that write equality
                 deletes. Equality deletes are applied to data in all previous sequence numbers,
                 so retries may push deletes further in the future, but do not affect correctness.
                 Position deletes committed to the table in this path are used only to delete rows
                 from data files that are being added in this commit. There is no way for data
                 files added along with the delete files to be concurrently removed, so there is
                 no need to validate the files referenced by the position delete files that are
                 being committed.
                */
                RowDelta rowDelta = icebergTable.newRowDelta();
                committable.getDataFiles().forEach(rowDelta::addRows);
                committable.getDeleteFiles().forEach(rowDelta::addDeletes);
                snapshotUpdate = rowDelta;
            }

            // commit written files
            long snapshotId = commit(snapshotUpdate, snapshotProperties);

            // There exists rewrite files, commit rewrite files
            List<RewriteDataFileResult> rewriteDataFileResults =
                    committable.rewriteDataFileResults();
            if (!rewriteDataFileResults.isEmpty()) {
                Long rewriteCommitSnapshotId =
                        commitRewrite(rewriteDataFileResults, snapshotProperties);
                if (rewriteCommitSnapshotId != null) {
                    snapshotId = rewriteCommitSnapshotId;
                }
            }
            // Iceberg does not provide cumulative table stats API yet; leave stats as -1 (unknown).
            return LakeCommitResult.committedIsReadable(snapshotId);
        } catch (Exception e) {
            throw new IOException("Failed to commit to Iceberg table.", e);
        }
    }

    /**
     * Commits a round of a table with deletion vectors in one commit fenced on its base (see {@link
     * SupportsPositionDeleteCommit}). Fails without attempting the commit if the table no longer
     * descends from the base, another engine changed its rows since, or two delete files name one
     * data file.
     */
    private LakeCommitResult commitRound(
            IcebergCommittable committable,
            Map<String, String> snapshotProperties,
            long baseSnapshotId,
            Set<ResolvedPartitionSpec> firstTieredPartitions)
            throws IOException {
        boolean commitAttempted = false;
        // the snapshot the commit is fenced on, null for a table without data
        Long fence = plannedSnapshotId;
        try {
            icebergTable.refresh();
            List<RewriteDataFileResult> rewrites = committable.rewriteDataFileResults();
            boolean baseExists =
                    baseSnapshotId > 0 && icebergTable.snapshot(baseSnapshotId) != null;
            if (baseExists) {
                fence = baseSnapshotId;
                // Nothing is committed on top of a table rolled back past the base, or whose rows
                // another engine changed since.
                IcebergSnapshotLineage.checkDescendsFrom(icebergTable, baseSnapshotId);
                Snapshot current = icebergTable.currentSnapshot();
                if (current != null
                        && !IcebergSnapshotLineage.historyReaches(
                                icebergTable, current, baseSnapshotId)) {
                    // Iceberg cannot validate the commit across a snapshot that expired since the
                    // base, and fails it as if its outcome were unknown. The next round moves the
                    // index to the current snapshot.
                    throw new LakeBaseChangedException(
                            String.format(
                                    "Cannot commit the round to Iceberg table %s: the history of"
                                            + " its current snapshot %d does not reach base snapshot %d; a snapshot"
                                            + " in between expired.",
                                    icebergTable.name(), current.snapshotId(), baseSnapshotId),
                            null);
                }
            } else if (baseSnapshotId > 0) {
                if (!committable.getDeleteFiles().isEmpty() || !rewrites.isEmpty()) {
                    // The deletes and the rewrite name files of the base; the next round moves
                    // the index to the current snapshot.
                    throw new LakeBaseChangedException(
                            String.format(
                                    "Cannot commit the round to Iceberg table %s: its deletes are"
                                            + " relative to base snapshot %d, which expired.",
                                    icebergTable.name(), baseSnapshotId),
                            null);
                }
            } else {
                // Nothing is registered yet, so the index has only what this tiering commits.
                // Rows another engine wrote before would stay live next to the round's.
                IcebergSnapshotLineage.checkNoExternalWrites(
                        icebergTable,
                        plannedSnapshotId == null
                                ? null
                                : icebergTable.snapshot(plannedSnapshotId));
            }
            checkOneDeleteFilePerDataFile(committable, baseSnapshotId);
            // The commit lands on the fence or on snapshots after it that changed no data file, so
            // the fence has every file of the earlier partitions.
            EarlierPartitionFiles earlier = earlierPartitionFiles(firstTieredPartitions, fence);
            // The deletes and the index change are relative to the fence (see IcebergBaseFence).
            // When the base is not in the lake, the fence is the planned snapshot, so a commit by
            // another tiering service since then fails the round. The commit also points
            // REGISTERED_TAG at its snapshot, which Fluss registers next.
            RowDelta rowDelta =
                    IcebergBaseFence.on(icebergTable, fence, REGISTERED_TAG).newRowDelta();
            committable.getDataFiles().forEach(rowDelta::addRows);
            Set<String> added = new HashSet<>();
            committable.getDataFiles().forEach(f -> added.add(f.location()));
            for (RewriteDataFileResult rewrite : rewrites) {
                checkArgument(
                        rewrite.snapshotId() == baseSnapshotId,
                        "The round's compaction read snapshot %s, not its base %s.",
                        rewrite.snapshotId(),
                        baseSnapshotId);
                rewrite.addedDataFiles().forEach(rowDelta::addRows);
                rewrite.addedDataFiles().forEach(f -> added.add(f.location()));
                rewrite.deletedDataFiles().forEach(rowDelta::removeRows);
                rewrite.deletedDeleteFiles().forEach(rowDelta::removeDeletes);
            }
            List<CharSequence> referenced = new ArrayList<>();
            for (DeleteFile deleteFile : committable.getDeleteFiles()) {
                rowDelta.addDeletes(deleteFile);
                String dataFile = ContentFileUtil.referencedDataFileLocation(deleteFile);
                if (dataFile != null && !added.contains(dataFile)) {
                    referenced.add(dataFile);
                }
            }
            committable.rewrittenDeleteFiles().forEach(rowDelta::removeDeletes);
            earlier.dataFiles.forEach(rowDelta::removeRows);
            earlier.deleteFiles.forEach(rowDelta::removeDeletes);
            List<DeleteFile> dangling = danglingPositionDeletes(baseSnapshotId);
            dangling.forEach(rowDelta::removeDeletes);
            if (baseExists) {
                // No data files may be added after the base; the index would not know their rows.
                rowDelta.validateFromSnapshot(baseSnapshotId)
                        .conflictDetectionFilter(Expressions.alwaysTrue())
                        .validateNoConflictingDataFiles();
                if (!rewrites.isEmpty()) {
                    // The rewrite's files must hold the rows of what it replaced, so no delete may
                    // have reached the replaced files since the base.
                    rowDelta.validateDeletedFiles().validateNoConflictingDeleteFiles();
                }
            }
            if (!referenced.isEmpty()) {
                rowDelta.validateDataFilesExist(referenced);
            }
            commitAttempted = true;
            long snapshotId = commit(rowDelta, snapshotProperties);
            LOG.info(
                    "Committed snapshot {} on base {}: {} data files, {} delete files ({}"
                            + " superseded, {} dangling position delete files removed), {}"
                            + " compacted buckets.",
                    snapshotId,
                    baseSnapshotId,
                    committable.getDataFiles().size(),
                    committable.getDeleteFiles().size(),
                    committable.rewrittenDeleteFiles().size(),
                    dangling.size(),
                    rewrites.size());
            if (!earlier.dataFiles.isEmpty()) {
                LOG.info(
                        "Snapshot {} of {} removed {} data files and {} position delete files of"
                                + " earlier partitions named {}, which the Fluss table dropped.",
                        snapshotId,
                        icebergTable.name(),
                        earlier.dataFiles.size(),
                        earlier.deleteFiles.size(),
                        firstTieredPartitions.stream()
                                .map(ResolvedPartitionSpec::getPartitionName)
                                .sorted()
                                .collect(Collectors.toList()));
            }
            expireSnapshots();
            return LakeCommitResult.unknownReadableSnapshot(snapshotId);
        } catch (LakeCommitRejectedException e) {
            throw e;
        } catch (Exception e) {
            // As Iceberg's SnapshotProducer with strict cleanup: the caller's abort deletes the
            // commit's files only if the commit definitely failed.
            if (!commitAttempted || e instanceof CleanableFailure) {
                String message =
                        "Committing the round to Iceberg table "
                                + icebergTable.name()
                                + " on base snapshot "
                                + baseSnapshotId
                                + " failed.";
                if (commitAttempted && movedPast(fence)) {
                    // Another engine committed since the base: the round is tiered again on the
                    // table's current snapshot.
                    throw new LakeBaseChangedException(message, e);
                }
                throw new LakeCommitRejectedException(message, e);
            }
            // On an unknown outcome the snapshot may still land and reference the files, so they
            // stay; orphan-file removal reclaims them if it never lands.
            if (e instanceof IOException) {
                throw (IOException) e;
            }
            throw new IOException("Committing the round to Iceberg failed.", e);
        }
    }

    /**
     * Fails if two delete files name one data file, which then holds rows of two buckets, like
     * after another engine changed the partitioning. Committing both would lose one bucket's
     * deletes, so tiering of the table stops until the file is rewritten.
     */
    private void checkOneDeleteFilePerDataFile(IcebergCommittable committable, long baseSnapshotId)
            throws LakeCommitRejectedException {
        Set<String> dataFiles = new HashSet<>();
        for (DeleteFile deleteFile : committable.getDeleteFiles()) {
            String dataFile = ContentFileUtil.referencedDataFileLocation(deleteFile);
            if (dataFile != null && !dataFiles.add(dataFile)) {
                LakeTableTieringStoppedException stopped =
                        LakeTableTieringStoppedException.of(
                                icebergTable.name(),
                                baseSnapshotId,
                                String.format(
                                        "two buckets of the round delete rows of data file %s,"
                                                + " which may hold rows of one bucket only",
                                        dataFile),
                                "rewrite the data file into the files of each bucket, e.g."
                                        + " with Spark's rewrite_data_files");
                // tiering resumes once the current snapshot changes, which may be after the base
                Snapshot current = icebergTable.currentSnapshot();
                stopped =
                        new LakeTableTieringStoppedException(
                                stopped.getMessage(), current == null ? -1L : current.snapshotId());
                // nothing is committed, so the round's files are deleted
                throw new LakeCommitRejectedException(stopped.getMessage(), stopped);
            }
        }
    }

    /**
     * The live data files of {@code snapshotId} in the given partitions, with the position deletes
     * naming them. They belong to a dropped Fluss partition of the same name, whose rows no
     * position index knows, so the round's commit removes them. A file is taken only if its own
     * spec has the partition's values: the scan predicate only narrows planning.
     */
    private EarlierPartitionFiles earlierPartitionFiles(
            Set<ResolvedPartitionSpec> partitions, @Nullable Long snapshotId) throws IOException {
        EarlierPartitionFiles files = new EarlierPartitionFiles();
        if (partitions.isEmpty() || snapshotId == null) {
            return files;
        }
        List<String> keys = partitions.iterator().next().getPartitionKeys();
        Set<List<String>> values = new HashSet<>();
        partitions.forEach(p -> values.add(p.getPartitionValues()));
        // a set of values per column keeps the predicate flat for any number of partitions
        Expression filter = Expressions.alwaysTrue();
        for (int i = 0; i < keys.size(); i++) {
            Set<String> column = new HashSet<>();
            for (List<String> partition : values) {
                column.add(partition.get(i));
            }
            filter = Expressions.and(filter, Expressions.in(keys.get(i), column));
        }
        try (CloseableIterable<FileScanTask> tasks =
                icebergTable
                        .newScan()
                        .useSnapshot(snapshotId)
                        .filter(filter)
                        .ignoreResiduals()
                        .planFiles()) {
            for (FileScanTask task : tasks) {
                DataFile dataFile = task.file();
                if (!values.contains(partitionValues(dataFile, keys))) {
                    continue;
                }
                files.dataFiles.add(dataFile);
                for (DeleteFile delete : task.deletes()) {
                    // a delete file of several data files stays, as after a compaction; it masks
                    // nothing once they are gone
                    if (dataFile.location()
                            .equals(ContentFileUtil.referencedDataFileLocation(delete))) {
                        files.deleteFiles.add(delete);
                    }
                }
            }
        }
        return files;
    }

    /**
     * The values of {@code keys} from the identity fields of the file's own spec, or null if the
     * spec lacks one.
     */
    @Nullable
    private List<String> partitionValues(DataFile file, List<String> keys) {
        List<PartitionField> fields = icebergTable.specs().get(file.specId()).fields();
        List<String> values = new ArrayList<>(keys.size());
        for (String key : keys) {
            Types.NestedField column = icebergTable.schema().findField(key);
            int position = -1;
            for (int i = 0; column != null && i < fields.size(); i++) {
                PartitionField field = fields.get(i);
                if (field.sourceId() == column.fieldId() && field.transform().isIdentity()) {
                    position = i;
                    break;
                }
            }
            if (position < 0) {
                return null;
            }
            values.add(String.valueOf(file.partition().get(position, Object.class)));
        }
        return values;
    }

    /** The files of earlier partitions that a round removes. */
    private static final class EarlierPartitionFiles {
        private final List<DataFile> dataFiles = new ArrayList<>();
        private final List<DeleteFile> deleteFiles = new ArrayList<>();
    }

    /** Whether the current snapshot differs from {@code fence}, or exists for a null fence. */
    private boolean movedPast(@Nullable Long fence) {
        try {
            icebergTable.refresh();
        } catch (RuntimeException e) {
            LOG.warn("Could not refresh {} after a rejected commit.", icebergTable, e);
            return false;
        }
        Snapshot current = icebergTable.currentSnapshot();
        return current == null ? fence != null : !Long.valueOf(current.snapshotId()).equals(fence);
    }

    /**
     * The file-scoped v2 position delete files of the base whose data file is gone from it. They
     * mask nothing but are planned with every scan. Only another engine's rewrite leaves them, so
     * only a v2 base with an external file removal since the last round is checked.
     */
    private List<DeleteFile> danglingPositionDeletes(long baseSnapshotId) throws IOException {
        Snapshot base = baseSnapshotId > 0 ? icebergTable.snapshot(baseSnapshotId) : null;
        if (base == null
                || TableUtil.formatVersion(icebergTable) >= 3
                || !externalFileRemovalSinceLastRound(base)) {
            return Collections.emptyList();
        }
        Set<String> liveDataFiles =
                new HashSet<>(
                        LiveFilesIndex.read(
                                state.liveFiles,
                                icebergTable,
                                baseSnapshotId,
                                LiveFilesIndex::locations));
        List<DeleteFile> dangling = new ArrayList<>();
        for (ManifestFile manifest : base.deleteManifests(icebergTable.io())) {
            try (ManifestReader<DeleteFile> reader =
                    ManifestFiles.readDeleteManifest(
                            manifest, icebergTable.io(), icebergTable.specs())) {
                for (DeleteFile deleteFile : reader) {
                    if (deleteFile.content() != FileContent.POSITION_DELETES
                            || deleteFile.format() == FileFormat.PUFFIN) {
                        continue;
                    }
                    String dataFile = ContentFileUtil.referencedDataFileLocation(deleteFile);
                    if (dataFile != null && !liveDataFiles.contains(dataFile)) {
                        dangling.add(deleteFile.copyWithoutStats());
                    }
                }
            }
        }
        return dangling;
    }

    /** Whether another engine removed data files after this tiering's last commit, to the base. */
    private boolean externalFileRemovalSinceLastRound(Snapshot base) {
        for (Snapshot s = base; s != null; ) {
            Map<String, String> summary = s.summary();
            String user = summary == null ? null : summary.get(COMMITTER_USER);
            if (FLUSS_LAKE_TIERING_COMMIT_USER.equals(user)) {
                return false;
            }
            if (summary != null
                    && Long.parseLong(summary.getOrDefault(SnapshotSummary.DELETED_FILES_PROP, "0"))
                            > 0) {
                return true;
            }
            s = s.parentId() == null ? null : icebergTable.snapshot(s.parentId());
        }
        return false;
    }

    /**
     * The tag of the latest lake snapshot Fluss registered, or is about to register. Expiry keeps a
     * tagged snapshot, and the lineage checks need it: otherwise a row another engine wrote and an
     * expiry hid would enter the index. So the tag has no maximum age.
     */
    public static final String REGISTERED_TAG = "fluss-registered";

    /**
     * Points {@link #REGISTERED_TAG} at {@code snapshotId} unless it is there or the snapshot is
     * gone, for a snapshot Fluss registered without committing it. Best effort: the next round
     * tries again.
     */
    private void tagRegistered(long snapshotId) {
        try {
            SnapshotRef tag = icebergTable.refs().get(REGISTERED_TAG);
            if ((tag != null && tag.snapshotId() == snapshotId)
                    || icebergTable.snapshot(snapshotId) == null) {
                return;
            }
            ManageSnapshots tags = icebergTable.manageSnapshots();
            if (tag == null) {
                tags.createTag(REGISTERED_TAG, snapshotId);
            } else {
                tags.replaceTag(REGISTERED_TAG, snapshotId);
            }
            tags.setMaxRefAgeMs(REGISTERED_TAG, Long.MAX_VALUE).commit();
        } catch (Exception e) {
            LOG.warn(
                    "Could not tag registered snapshot {} of {} as {}; the next round tries again.",
                    snapshotId,
                    icebergTable.name(),
                    REGISTERED_TAG,
                    e);
        }
    }

    /**
     * Expires old snapshots if the table expires them automatically, at most once per interval, and
     * deletes the files no remaining snapshot references. It keeps what the table's retention
     * keeps, as Iceberg's {@link ExpireSnapshots} does, and never a tagged snapshot. Best effort: a
     * failure never fails a commit.
     */
    private void expireSnapshots() {
        if (!autoExpireSnapshots) {
            return;
        }
        long now = System.currentTimeMillis();
        if (!state.expirationDue(icebergTable.location(), now)) {
            return;
        }
        try {
            icebergTable.refresh();
            long olderThan =
                    now
                            - PropertyUtil.propertyAsLong(
                                    icebergTable.properties(),
                                    TableProperties.MAX_SNAPSHOT_AGE_MS,
                                    TableProperties.MAX_SNAPSHOT_AGE_MS_DEFAULT);
            int retainLast =
                    PropertyUtil.propertyAsInt(
                            icebergTable.properties(),
                            TableProperties.MIN_SNAPSHOTS_TO_KEEP,
                            TableProperties.MIN_SNAPSHOTS_TO_KEEP_DEFAULT);
            int before = Iterables.size(icebergTable.snapshots());
            List<Snapshot> expired =
                    icebergTable
                            .expireSnapshots()
                            .expireOlderThan(olderThan)
                            .retainLast(Math.max(1, retainLast))
                            .apply();
            if (expired.isEmpty()) {
                return;
            }
            // Named snapshots make Iceberg delete only files no remaining snapshot uses; its
            // incremental clean-up would delete a Puffin file whose other deletion vectors are
            // live. Iceberg still expires by age on top of them.
            ExpireSnapshots expire =
                    icebergTable
                            .expireSnapshots()
                            .expireOlderThan(olderThan)
                            .retainLast(Math.max(1, retainLast))
                            .cleanExpiredFiles(true);
            for (Snapshot snapshot : expired) {
                expire.expireSnapshotId(snapshot.snapshotId());
            }
            expire.commit();
            icebergTable.refresh();
            LOG.info(
                    "Expired {} snapshots of {} older than {} (keeping the last {}); {} left.",
                    before - Iterables.size(icebergTable.snapshots()),
                    icebergTable.name(),
                    olderThan,
                    retainLast,
                    Iterables.size(icebergTable.snapshots()));
        } catch (Exception e) {
            LOG.warn("Could not expire the snapshots of {}.", icebergTable.name(), e);
        }
    }

    /** Commits a compaction's rewrite of a table without deletion vectors. */
    private Long commitRewrite(
            List<RewriteDataFileResult> rewriteDataFileResults,
            Map<String, String> snapshotProperties) {
        icebergTable.refresh();
        boolean commitAttempted = false;
        try {
            if (rewriteDataFileResults.stream()
                            .map(RewriteDataFileResult::snapshotId)
                            .distinct()
                            .count()
                    > 1) {
                throw new IllegalArgumentException(
                        "Rewrite data file results must have same snapshot id.");
            }
            RewriteFiles rewriteFiles = icebergTable.newRewrite();
            rewriteFiles.validateFromSnapshot(rewriteDataFileResults.get(0).snapshotId());
            for (RewriteDataFileResult rewriteDataFileResult : rewriteDataFileResults) {
                rewriteDataFileResult.addedDataFiles().forEach(rewriteFiles::addFile);
                rewriteDataFileResult.deletedDataFiles().forEach(rewriteFiles::deleteFile);
            }
            commitAttempted = true;
            return commit(rewriteFiles, snapshotProperties);
        } catch (Exception e) {
            List<String> rewriteAddedDataFiles =
                    rewriteDataFileResults.stream()
                            .flatMap(
                                    rewriteDataFileResult ->
                                            rewriteDataFileResult.addedDataFiles().stream())
                            .map(ContentFile::location)
                            .collect(Collectors.toList());
            // Like Iceberg's SnapshotProducer with strict cleanup (as REST catalogs require), only
            // clean up when the commit definitely failed. Otherwise (CommitStateUnknownException
            // on a REST 5xx/timeout in particular) the rewrite snapshot may be live and reference
            // these files, so deleting them would corrupt the table; at worst they are orphans.
            if (!commitAttempted || e instanceof CleanableFailure) {
                LOG.error(
                        "Failed to commit rewrite files to iceberg table {}, delete rewrite added files {}.",
                        icebergTable.name(),
                        rewriteAddedDataFiles,
                        e);
                CatalogUtil.deleteFiles(
                        icebergTable.io(), rewriteAddedDataFiles, "data file", true);
            } else {
                LOG.warn(
                        "Commit state of the rewrite of iceberg table {} (validated from snapshot {}) "
                                + "is unknown, keep rewrite added files {} as a committed snapshot "
                                + "may reference them.",
                        icebergTable.name(),
                        rewriteDataFileResults.get(0).snapshotId(),
                        rewriteAddedDataFiles,
                        e);
            }
            // The same as a rejected rewrite: the caller falls back to the data snapshot.
            return null;
        }
    }

    private long commit(SnapshotUpdate<?> snapshotUpdate, Map<String, String> snapshotProperties) {
        // add snapshot properties
        snapshotUpdate.set(COMMITTER_USER, FLUSS_LAKE_TIERING_COMMIT_USER);
        for (Map.Entry<String, String> entry : snapshotProperties.entrySet()) {
            snapshotUpdate.set(entry.getKey(), entry.getValue());
        }
        // do commit
        snapshotUpdate.commit();
        Long commitSnapshotId = currentCommitSnapshotId.get();
        currentCommitSnapshotId.remove();
        return commitSnapshotId;
    }

    @Override
    public void abort(IcebergCommittable committable) {
        List<String> dataFilesToDelete =
                committable.getDataFiles().stream()
                        .map(ContentFile::location)
                        .collect(Collectors.toList());
        CatalogUtil.deleteFiles(icebergTable.io(), dataFilesToDelete, "data file", true);

        // Several deletion vectors may share one Puffin file.
        List<String> deleteFilesToDelete =
                committable.getDeleteFiles().stream()
                        .map(ContentFile::location)
                        .distinct()
                        .collect(Collectors.toList());
        CatalogUtil.deleteFiles(icebergTable.io(), deleteFilesToDelete, "delete file", true);

        if (!deletionVectors) {
            return;
        }
        // The files a compaction wrote for the round; the files it replaced stay, as snapshots
        // reference them.
        List<String> rewriteFilesToDelete = new ArrayList<>();
        for (RewriteDataFileResult rewrite : committable.rewriteDataFileResults()) {
            rewrite.addedDataFiles().forEach(f -> rewriteFilesToDelete.add(f.location()));
        }
        CatalogUtil.deleteFiles(icebergTable.io(), rewriteFilesToDelete, "data file", true);
    }

    /**
     * A round of a table with deletion vectors is returned only while the table still descends from
     * it, else the lineage check throws. When nothing is missing, tags the registered snapshot,
     * which a snapshot Fluss registered without committing it lacks.
     */
    @Nullable
    @Override
    public CommittedLakeSnapshot getMissingLakeSnapshot(@Nullable Long latestLakeSnapshotIdOfFluss)
            throws IOException {
        CommittedLakeSnapshot missing = findMissingLakeSnapshot(latestLakeSnapshotIdOfFluss);
        if (missing != null
                && missing.getSnapshotProperties().containsKey(FLUSS_LAKE_SNAP_BASE_PROPERTY)) {
            IcebergSnapshotLineage.checkDescendsFrom(icebergTable, missing.getLakeSnapshotId());
        }
        if (deletionVectors && missing == null && latestLakeSnapshotIdOfFluss != null) {
            // a snapshot Fluss registered without committing it, like a re-indexed rewrite
            tagRegistered(latestLakeSnapshotIdOfFluss);
        }
        return missing;
    }

    @Nullable
    private CommittedLakeSnapshot findMissingLakeSnapshot(
            @Nullable Long latestLakeSnapshotIdOfFluss) throws IOException {
        Snapshot latestLakeSnapshot =
                getCommittedLatestSnapshotOfLake(FLUSS_LAKE_TIERING_COMMIT_USER);

        if (latestLakeSnapshot == null) {
            return null;
        }

        // Check if there's a gap between Fluss and Iceberg snapshots
        if (latestLakeSnapshotIdOfFluss != null) {
            Snapshot latestLakeSnapshotOfFluss = icebergTable.snapshot(latestLakeSnapshotIdOfFluss);
            if (latestLakeSnapshotOfFluss == null) {
                String base =
                        latestLakeSnapshot.summary() == null
                                ? null
                                : latestLakeSnapshot.summary().get(FLUSS_LAKE_SNAP_BASE_PROPERTY);
                if (base == null) {
                    throw new IllegalStateException(
                            "Referenced Fluss snapshot "
                                    + latestLakeSnapshotIdOfFluss
                                    + " not found in Iceberg table");
                }
                FormatVersions.checkSnapshotVersion(
                        latestLakeSnapshot.snapshotId(), latestLakeSnapshot.summary());
                // The registered snapshot expired, like another engine's rewrite whose tag was
                // rotated away. A round records its base, so the latest round is missing only if
                // its base is the registered snapshot; otherwise re-index the current snapshot.
                if (!base.equals(String.valueOf(latestLakeSnapshotIdOfFluss))) {
                    LOG.warn(
                            "Snapshot {} registered in Fluss expired from {}; the round re-indexes"
                                    + " the table's current snapshot.",
                            latestLakeSnapshotIdOfFluss,
                            icebergTable.name());
                    return null;
                }
                return new CommittedLakeSnapshot(
                        latestLakeSnapshot.snapshotId(), latestLakeSnapshot.summary());
            }
            // note: we need to use sequence number to compare,
            // we can't use snapshot id as the snapshot id is not ordered
            if (latestLakeSnapshot.sequenceNumber() <= latestLakeSnapshotOfFluss.sequenceNumber()) {
                return null;
            }
            if (isDerivedRound(latestLakeSnapshot)) {
                Snapshot inHistory =
                        missingDerivedRoundInHistory(
                                latestLakeSnapshot, latestLakeSnapshotOfFluss.snapshotId());
                if (inHistory != latestLakeSnapshot) {
                    if (inHistory == null) {
                        return null;
                    }
                    latestLakeSnapshot = inHistory;
                }
            }
        }

        // Reconstruct bucket offsets from snapshot properties
        Map<String, String> properties = latestLakeSnapshot.summary();
        if (properties == null) {
            throw new IOException(
                    "Failed to load committed lake snapshot properties from Iceberg.");
        }

        return new CommittedLakeSnapshot(latestLakeSnapshot.snapshotId(), properties);
    }

    /** Whether a round of a table with deletion vectors committed the snapshot. */
    private static boolean isDerivedRound(Snapshot snapshot) {
        Map<String, String> summary = snapshot.summary();
        return summary != null && summary.containsKey(FLUSS_LAKE_SNAP_BASE_PROPERTY);
    }

    /**
     * The round missing in Fluss since {@code registered}. That is {@code latest} if the current
     * snapshot descends from it, or does not descend from {@code registered} at all, which the
     * rollback check reports. Otherwise a rollback dropped {@code latest} before it was registered,
     * so the newest round since {@code registered} is returned, or null.
     */
    @Nullable
    private Snapshot missingDerivedRoundInHistory(Snapshot latest, long registered) {
        Snapshot newestRound = null;
        boolean descendsFromLatest = false;
        for (Snapshot s = icebergTable.currentSnapshot(); s != null; ) {
            if (s.snapshotId() == registered) {
                if (descendsFromLatest) {
                    return latest;
                }
                if (newestRound == null) {
                    LOG.warn(
                            "Lake snapshot {} of {}, committed by a round that was not"
                                    + " registered, is not in the history of the current"
                                    + " snapshot, which descends from the registered snapshot {};"
                                    + " the round is dropped.",
                            latest.snapshotId(),
                            icebergTable.name(),
                            registered);
                }
                return newestRound;
            }
            if (s.snapshotId() == latest.snapshotId()) {
                descendsFromLatest = true;
            }
            if (newestRound == null
                    && isDerivedRound(s)
                    && FLUSS_LAKE_TIERING_COMMIT_USER.equals(s.summary().get(COMMITTER_USER))) {
                newestRound = s;
            }
            s = s.parentId() == null ? null : icebergTable.snapshot(s.parentId());
        }
        // not a descendant of the registered snapshot: a rollback past it
        return latest;
    }

    @Override
    public void close() throws Exception {
        try {
            if (icebergCatalog != null && icebergCatalog instanceof AutoCloseable) {
                ((AutoCloseable) icebergCatalog).close();
            }
        } catch (Exception e) {
            throw new IOException("Failed to close IcebergLakeCommitter.", e);
        }
    }

    private Table getTable(TablePath tablePath) throws IOException {
        try {
            TableIdentifier tableId = toIceberg(tablePath);
            return icebergCatalog.loadTable(tableId);
        } catch (Exception e) {
            throw new IOException("Failed to get table " + tablePath + " in Iceberg.", e);
        }
    }

    @Nullable
    private Snapshot getCommittedLatestSnapshotOfLake(String commitUser) {
        icebergTable.refresh();

        // Find the latest snapshot committed by Fluss
        List<Snapshot> snapshots = (List<Snapshot>) icebergTable.snapshots();
        // snapshots() returns snapshots in chronological order (oldest to newest), Reverse to find
        // most recent snapshot committed by Fluss
        for (int i = snapshots.size() - 1; i >= 0; i--) {
            Snapshot snapshot = snapshots.get(i);
            Map<String, String> summary = snapshot.summary();
            if (summary != null && commitUser.equals(summary.get(COMMITTER_USER))) {
                return snapshot;
            }
        }
        return null;
    }

    /** A {@link Listener} to listen the iceberg create snapshot event. */
    public static class IcebergSnapshotCreateListener implements Listener<CreateSnapshotEvent> {
        @Override
        public void notify(CreateSnapshotEvent createSnapshotEvent) {
            currentCommitSnapshotId.set(createSnapshotEvent.snapshotId());
        }
    }
}
