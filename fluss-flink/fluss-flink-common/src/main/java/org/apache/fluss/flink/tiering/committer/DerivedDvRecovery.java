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

import org.apache.fluss.fs.FsPath;
import org.apache.fluss.lake.committer.CommittedLakeSnapshot;
import org.apache.fluss.lake.committer.LakeCommitter;
import org.apache.fluss.lake.dv.FormatVersions;
import org.apache.fluss.lake.dv.index.IndexRegistration;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.utils.IOUtils;
import org.apache.fluss.utils.json.TableBucketOffsets;

import org.slf4j.Logger;

import javax.annotation.Nullable;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.Collections;
import java.util.Map;

import static org.apache.fluss.flink.tiering.committer.DerivedDvContext.DERIVED_MANIFEST_PROPERTY;
import static org.apache.fluss.lake.committer.LakeCommitter.FLUSS_LAKE_SNAP_BASE_PROPERTY;
import static org.apache.fluss.lake.committer.LakeCommitter.FLUSS_LAKE_SNAP_BUCKET_OFFSET_PROPERTY;
import static org.apache.fluss.utils.Preconditions.checkState;

/**
 * Recovers from rounds that failed or were lost. A failed round deletes what it wrote only while no
 * lake snapshot can reference it ({@link #cleanUpFailedRound}). A crashed round's snapshot is
 * registered from the recovery manifest it records ({@link #checkFlussNotMissingLakeSnapshot})
 * before anything else is committed.
 */
final class DerivedDvRecovery<WriteResult, Committable> {

    private static final Logger LOG = DerivedDvContext.LOG;

    private final DerivedDvContext<WriteResult, Committable> context;

    private final DerivedDvRegistrations<WriteResult, Committable> registrations;

    DerivedDvRecovery(
            DerivedDvContext<WriteResult, Committable> context,
            DerivedDvRegistrations<WriteResult, Committable> registrations) {
        this.context = context;
        this.registrations = registrations;
    }

    /**
     * Deletes the files of a failed round, unless its lake commit was attempted and not surely
     * rejected: the snapshot may then exist, and the next round repairs it.
     */
    void cleanUpFailedRound(
            long tableId,
            TablePath tablePath,
            LakeCommitter<WriteResult, Committable> lakeCommitter,
            Committable committable,
            RoundFiles round) {
        if (round.phase().lakeMayReferenceFiles) {
            LOG.warn(
                    "The failed round of {} reached its lake commit; its files are kept,"
                            + " as a lake snapshot may reference them.",
                    tablePath);
            return;
        }
        try {
            lakeCommitter.abort(committable);
        } catch (Exception e) {
            LOG.warn("Could not delete the lake files of a failed round of {}.", tablePath, e);
        }
        discardAttempt(tableId, tablePath, round);
        LOG.info(
                "Deleted the files of the failed round of {} (offsets file {}, index"
                        + " change {}).",
                tablePath,
                round.offsetsFile,
                round.indexChangeId);
    }

    /** Deletes the offsets file and the index change of a failed round. */
    private void discardAttempt(long tableId, TablePath tablePath, RoundFiles round) {
        if (round.offsetsFile != null) {
            try {
                FsPath offsetsFile = new FsPath(round.offsetsFile);
                offsetsFile.getFileSystem().delete(offsetsFile, false);
            } catch (Exception e) {
                LOG.warn(
                        "Could not delete the offsets file {} of a failed round of {}.",
                        round.offsetsFile,
                        tablePath,
                        e);
            }
        }
        if (round.indexChangeId != null) {
            try {
                context.indexStore(tableId, tablePath).deleteChange(round.indexChangeId);
            } catch (Exception e) {
                LOG.warn(
                        "Could not delete the position index change {} of a failed round of {}.",
                        round.indexChangeId,
                        tablePath,
                        e);
            }
        }
    }

    /**
     * Registers a lake snapshot a previous attempt committed but did not register, and fails the
     * round so it runs again on top of it. The caller deletes the round's files.
     */
    void checkFlussNotMissingLakeSnapshot(
            TablePath tablePath,
            long tableId,
            LakeCommitter<WriteResult, Committable> lakeCommitter,
            @Nullable Long flussCurrentLakeSnapshot)
            throws Exception {
        CommittedLakeSnapshot missingCommittedSnapshot =
                unregisteredCommit(tablePath, tableId, lakeCommitter, flussCurrentLakeSnapshot);
        if (missingCommittedSnapshot == null) {
            return;
        }
        // Every round of a lake that takes deletes records its index change in the commit.
        Map<String, String> props = missingCommittedSnapshot.getSnapshotProperties();
        if (!props.containsKey(DERIVED_MANIFEST_PROPERTY)) {
            throw new IllegalStateException(
                    String.format(
                            "Lake snapshot %d of %s (table id %d), committed by Fluss after the"
                                    + " registered snapshot %s, records no index change.",
                            missingCommittedSnapshot.getLakeSnapshotId(),
                            tablePath,
                            tableId,
                            flussCurrentLakeSnapshot));
        }
        // The lake committer returns no snapshot the lake table was rolled back past: registering
        // it would only make the next round find the rollback again.
        repairSnapshot(
                tableId,
                tablePath,
                missingCommittedSnapshot,
                props.get(FLUSS_LAKE_SNAP_BUCKET_OFFSET_PROPERTY));
        throw new IllegalStateException(
                "Repaired a lake snapshot left unregistered by a previous attempt;"
                        + " this round is retried on top of it.");
    }

    /**
     * Registers a lake snapshot whose round crashed after the lake commit, from the recovery
     * manifest of its index change, which the round wrote before the commit.
     */
    private void repairSnapshot(
            long tableId, TablePath tablePath, CommittedLakeSnapshot missing, String offsetsPath)
            throws Exception {
        Map<String, String> props = missing.getSnapshotProperties();
        FormatVersions.checkSnapshotVersion(missing.getLakeSnapshotId(), props);
        String manifest = props.get(DERIVED_MANIFEST_PROPERTY);
        IndexRegistration registration =
                context.indexStore(tableId, tablePath)
                        .readRecoveryManifest(manifest)
                        .registration(manifest);
        // A round records its base with its index change.
        String baseProp = props.get(FLUSS_LAKE_SNAP_BASE_PROPERTY);
        checkState(
                String.valueOf(registration.baseSnapshotId()).equals(baseProp),
                "Lake snapshot %s of %s records base %s, but its index change %s applies to %s.",
                missing.getLakeSnapshotId(),
                tablePath,
                baseProp,
                manifest,
                registration.baseSnapshotId());
        // the leaders of all its buckets catch up to it, as after a round
        registrations.register(
                tableId,
                missing.getLakeSnapshotId(),
                offsetsPath,
                registration,
                context.withoutDroppedPartitions(tablePath, readOffsets(offsetsPath)),
                Collections.emptyMap());
        LOG.warn(
                "Repaired the unregistered lake snapshot {} of {} (index {}).",
                missing.getLakeSnapshotId(),
                tablePath,
                manifest);
        registrations.maybeTrim(tableId, tablePath, context.indexStore(tableId, tablePath));
    }

    /** The bucket offsets of the offsets file at {@code offsetsPath}. */
    private static Map<TableBucket, Long> readOffsets(String offsetsPath) throws IOException {
        FsPath path = new FsPath(offsetsPath);
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        IOUtils.copyBytes(path.getFileSystem().open(path), bytes, true);
        return TableBucketOffsets.fromJsonBytes(bytes.toByteArray()).getOffsets();
    }

    /**
     * The latest lake snapshot of this table that Fluss committed after {@code
     * flussCurrentLakeSnapshot} but did not register, or null if there is none.
     */
    @Nullable
    private CommittedLakeSnapshot unregisteredCommit(
            TablePath tablePath,
            long tableId,
            LakeCommitter<WriteResult, Committable> lakeCommitter,
            @Nullable Long flussCurrentLakeSnapshot)
            throws Exception {
        CommittedLakeSnapshot missingCommittedSnapshot =
                lakeCommitter.getMissingLakeSnapshot(flussCurrentLakeSnapshot);
        if (missingCommittedSnapshot == null) {
            return null;
        }
        String lakeSnapshotOffsetPath =
                missingCommittedSnapshot
                        .getSnapshotProperties()
                        .get(FLUSS_LAKE_SNAP_BUCKET_OFFSET_PROPERTY);
        if (lakeSnapshotOffsetPath == null) {
            throw new IllegalStateException(
                    String.format(
                            "Can't find %s field from snapshot property.",
                            FLUSS_LAKE_SNAP_BUCKET_OFFSET_PROPERTY));
        }
        // Offsets path: .../lake/{database}/{tableName}-{tableId}/metadata/{uuid}.offsets.
        String tableDirName = new FsPath(lakeSnapshotOffsetPath).getParent().getParent().getName();
        long snapshotTableId =
                Long.parseLong(tableDirName.substring(tableDirName.lastIndexOf('-') + 1));
        // A recreated Fluss table can reuse a lake table containing the old table's snapshots.
        if (snapshotTableId != tableId) {
            LOG.warn(
                    "Skipping recovery of lake snapshot {} for table {} (tableId={}) because "
                            + "offsets file {} belongs to tableId={}. Continuing the current table's commit.",
                    missingCommittedSnapshot.getLakeSnapshotId(),
                    tablePath,
                    tableId,
                    lakeSnapshotOffsetPath,
                    snapshotTableId);
            return null;
        }
        return missingCommittedSnapshot;
    }
}
