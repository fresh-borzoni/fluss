/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.fluss.lake.dv.index;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.lake.dv.FilePos;
import org.apache.fluss.lake.dv.RowPosSstIndex;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.utils.FlussPaths;

import javax.annotation.Nullable;

import java.io.Closeable;
import java.io.File;
import java.io.IOException;
import java.util.Collection;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Supplier;

/**
 * The remote copy of a primary-key table's position index: for each key, the data file and row
 * position of its live row in a lake snapshot.
 *
 * <p>A change turns one lake snapshot's index into the next and never changes once complete. Fluss
 * registers each lake snapshot with the change leading to it ({@link IndexRegistration}); those
 * registrations, oldest first, are the chain, and a snapshot's index is the chain applied up to it.
 * A checkpoint is one bucket's full index at a registration, so earlier registrations can be
 * dropped. The chain is linear since tiering is the single writer and the coordinator registers
 * snapshots one at a time on top of the latest.
 *
 * <p>Everything is found by name: a registration names its change's recovery manifest, and a
 * checkpoint lives under its registration's change. Only the maintenance methods list the store.
 * Reads throw instead of returning missing data as empty.
 */
@Internal
public interface PositionIndexStore {

    /**
     * Returns the store of the given table, writing its local temporary files under {@code
     * localTmpDir} (the JVM's temporary directory if null).
     */
    static PositionIndexStore forTable(
            String remoteDataDir, TablePath tablePath, long tableId, @Nullable File localTmpDir) {
        return new FlussPositionIndexStore(
                FlussPaths.remoteLakeTableSnapshotDir(remoteDataDir, tablePath, tableId),
                localTmpDir);
    }

    /**
     * Returns the remote data directory holding a table's position index: the table's own, which
     * dropping the table deletes, or the default one. Tiering and the tablet servers must resolve
     * it alike, so it does not depend on the order of a process's remote data directories.
     */
    static String remoteDataDirOf(TableInfo tableInfo, Supplier<String> defaultRemoteDataDir) {
        String own = tableInfo.getRemoteDataDir();
        return own != null ? own : defaultRemoteDataDir.get();
    }

    /** Returns the remote lake directory of a table, which holds its position index. */
    static FsPath lakeTableDirOf(TableInfo tableInfo, Supplier<String> defaultRemoteDataDir) {
        return FlussPaths.remoteLakeTableSnapshotDir(
                remoteDataDirOf(tableInfo, defaultRemoteDataDir),
                tableInfo.getTablePath(),
                tableInfo.getTableId());
    }

    /**
     * Returns the store of the table whose remote lake directory is {@code lakeTableDir}, writing
     * its local temporary files under {@code localTmpDir} (the JVM's temporary directory if null).
     */
    static PositionIndexStore forTable(FsPath lakeTableDir, @Nullable File localTmpDir) {
        return new FlussPositionIndexStore(lakeTableDir, localTmpDir);
    }

    // ------------------------------------------------------------------------------------------
    // Writing a change (tiering)
    // ------------------------------------------------------------------------------------------

    /**
     * Writes one bucket's part of change {@code changeId} from entries in strictly ascending
     * unsigned key order. A null position is a tombstone. The write is repeatable and invisible
     * until {@link #commitChange}.
     */
    BucketPart writeBucket(
            long changeId, TableBucket bucket, Iterator<Map.Entry<byte[], FilePos>> entries)
            throws IOException;

    /**
     * Opens a writer for a tiering writer's part of a bucket's change, staged under {@code
     * stagingId} ({@link StagedIndexPart}). Keys come in strictly ascending unsigned order, and
     * positions use the tiering writer's own file ids from 0. Unlike {@link #writeBucket}, deletes
     * are stored as readable entries; only {@link #publishStaged} reads a staged part. SST names
     * start with {@code namePrefix}, so attempts of a round write different files.
     *
     * @param localDir the local directory for the SSTs before they are stored, null for the store's
     *     temporary directory
     */
    StagedPartWriter stageBucket(
            long stagingId, TableBucket bucket, String namePrefix, @Nullable File localDir)
            throws IOException;

    /**
     * Publishes a part staged under {@code stagingId} as the bucket's part of change {@code
     * changeId}, with the file ids that {@code newIds} maps the part's ids to. The staged part is
     * kept, so a round that runs again publishes it again. It is deleted with its staging change
     * ({@link #deleteChange}).
     */
    BucketPart publishStaged(
            long stagingId,
            long changeId,
            TableBucket bucket,
            BucketPart staged,
            Map<Integer, Integer> newIds)
            throws IOException;

    /**
     * Stores the serialized lake splits that re-index split {@code split} of change {@code
     * changeId} reads, so the request and the split carry only the returned reference. The plan is
     * deleted once the change completes, or with the change.
     */
    String writeReindexPlan(
            long changeId, int split, int splitSerializerVersion, List<byte[]> lakeSplits)
            throws IOException;

    /** Reads the lake splits {@link #writeReindexPlan} stored at {@code reference}. */
    static ReindexPlan readReindexPlan(String reference) throws IOException {
        return IndexChangeWriter.readPlan(reference);
    }

    /**
     * Completes change {@code changeId} after checking that every bucket part is stored: writes its
     * manifests and, last, its recovery manifest. Returns the registration of the snapshot the
     * change leads to. Call it before the lake commit that references the change, which makes it
     * durable. Buckets left out, or with no SSTs, added or removed files, are untouched.
     *
     * @param baseSnapshotId the snapshot the change applies to, {@link
     *     IndexRegistration#EMPTY_LAKE} for the first
     * @param maxFileId the largest file id the index uses with this change ({@link
     *     IndexFileIds#max})
     */
    IndexRegistration commitChange(
            long changeId,
            long baseSnapshotId,
            long maxFileId,
            Map<TableBucket, BucketChange> buckets)
            throws IOException;

    /** Reads the recovery manifest at {@code manifest}; throws if it is gone. */
    RecoveryManifest readRecoveryManifest(String manifest) throws IOException;

    /**
     * Deletes what is stored of a change. The caller deletes only a change no registration names: a
     * staging change, or one whose lake commit surely failed.
     */
    void deleteChange(long changeId) throws IOException;

    // ------------------------------------------------------------------------------------------
    // Reading and checkpointing (tablet servers)
    // ------------------------------------------------------------------------------------------

    /**
     * Reads one bucket's part of a registered change into {@code localDir}. The part is empty only
     * if the change does not touch the bucket. Throws if any of it is gone.
     */
    BucketData readChange(ChainEntry entry, TableBucket bucket, File localDir) throws IOException;

    /**
     * The bucket's newest complete checkpoint at a registration of {@code chain} up to index {@code
     * upTo}, or null. It looks at the registrations from {@code upTo} back, one read each, and
     * lists nothing.
     */
    @Nullable
    Checkpoint latestCheckpoint(TableBucket bucket, List<ChainEntry> chain, int upTo)
            throws IOException;

    /** Reads a checkpoint into {@code localDir}; throws if any of it is gone. */
    BucketData readCheckpoint(Checkpoint checkpoint, TableBucket bucket, File localDir)
            throws IOException;

    /**
     * Stores the bucket's full index at the registration {@code entry} (a null SST for an empty
     * index) and the file ids it uses, unless another writer stored it already. It deletes no
     * checkpoint; the trim drops those newer ones make redundant.
     */
    void writeCheckpoint(
            ChainEntry entry,
            TableBucket bucket,
            @Nullable File localSst,
            Map<Integer, String> fileId2Name)
            throws IOException;

    // ------------------------------------------------------------------------------------------
    // Maintenance (the tiering committer, after a registration)
    // ------------------------------------------------------------------------------------------

    /**
     * Finds how much of {@code chain} no bucket with data needs, and deletes checkpoints made
     * redundant by newer ones. The caller drops the registrations before {@link
     * TrimResult#keepFrom} with its next registration, then deletes their changes ({@link
     * #deleteChanges}). A bucket holds the chain at its newest checkpoint, plus {@code keepExtra}
     * registrations before it. A bucket without a checkpoint, or long idle, gets one built from its
     * last checkpoint and the changes since, so idle buckets do not hold the chain. Only the trim
     * deletes checkpoints, and it lists them to find them.
     *
     * @param bucketsWithData the buckets with rows, as of the latest registration of {@code chain}
     * @param heldBeforeChain the buckets with rows tiered at the first snapshot of {@code chain},
     *     read only if the chain does not start at the empty lake: changes before it may hold their
     *     rows, so they are rebuilt only from a checkpoint
     * @param dropped the partitions the table dropped; their checkpoints are deleted
     * @param now the time before {@code chain} was read, which incomplete checkpoints and those of
     *     registrations not on {@code chain} age against, so one of a later registration is never
     *     old
     */
    TrimResult trim(
            List<ChainEntry> chain,
            Collection<TableBucket> bucketsWithData,
            BucketsWithData heldBeforeChain,
            int keepExtra,
            DroppedPartitions dropped,
            long now)
            throws IOException;

    /** Deletes the changes of registrations Fluss dropped. */
    void deleteChanges(Collection<ChainEntry> dropped) throws IOException;

    /**
     * Deletes the changes no registration of {@code chain} names, started at least {@code
     * minAgeMillis} before {@code now}, and returns how many. A change of a round whose lake commit
     * may still land is younger than that. {@code now} is the time before {@code chain} was read,
     * so the change of a later registration is never deleted. Call it only after a successful
     * registration, so it never races the registration of a crashed round's snapshot.
     */
    int deleteOrphanChanges(List<ChainEntry> chain, long minAgeMillis, long now) throws IOException;

    /** Buckets of the table, read when the trim asks. */
    @FunctionalInterface
    interface BucketsWithData {
        Collection<TableBucket> get() throws IOException;
    }

    /** What a trim found, and what holds the chain back. */
    final class TrimResult {
        /**
         * The first snapshot of the chain that stays, or null if the trim drops nothing; the
         * registrations before it may go.
         */
        @Nullable public final Long keepFrom;
        /** The registrations before {@link #keepFrom}. */
        public final List<ChainEntry> trimmed;
        /** The chain entries left. */
        public final int chainLength;
        /**
         * The buckets whose checkpoint the trim had to build but did not, since the build failed,
         * ran out of builds or time, or would not move the cut.
         */
        public final int holdingBuckets;
        /** The checkpoint builds that failed. */
        public final int failedBuilds;

        public TrimResult(
                @Nullable Long keepFrom,
                List<ChainEntry> trimmed,
                int chainLength,
                int holdingBuckets,
                int failedBuilds) {
            this.keepFrom = keepFrom;
            this.trimmed = trimmed;
            this.chainLength = chainLength;
            this.holdingBuckets = holdingBuckets;
            this.failedBuilds = failedBuilds;
        }
    }

    /**
     * Tells the trim which partitions the table dropped, by id, which is never reused. The trim
     * deletes their checkpoints.
     */
    @FunctionalInterface
    interface DroppedPartitions {
        /** No partition is dropped. */
        DroppedPartitions NONE = partitionId -> false;

        boolean isDropped(long partitionId) throws IOException;
    }

    // ------------------------------------------------------------------------------------------
    // Values
    // ------------------------------------------------------------------------------------------

    /**
     * A registered change from {@code parentSnapshotId} to {@code snapshotId}, by the path of its
     * recovery manifest, as Fluss registered the snapshot ({@link IndexRegistration}).
     */
    final class ChainEntry {
        public final long parentSnapshotId;
        public final long snapshotId;
        public final String manifest;

        public ChainEntry(long parentSnapshotId, long snapshotId, String manifest) {
            this.parentSnapshotId = parentSnapshotId;
            this.snapshotId = snapshotId;
            this.manifest = manifest;
        }

        @Override
        public boolean equals(Object o) {
            if (!(o instanceof ChainEntry)) {
                return false;
            }
            ChainEntry e = (ChainEntry) o;
            return parentSnapshotId == e.parentSnapshotId
                    && snapshotId == e.snapshotId
                    && manifest.equals(e.manifest);
        }

        @Override
        public int hashCode() {
            return Objects.hash(parentSnapshotId, snapshotId, manifest);
        }

        @Override
        public String toString() {
            return parentSnapshotId + "->" + snapshotId + " (" + manifest + ")";
        }
    }

    /** Writes a staged bucket part, as {@link #stageBucket} opens it. */
    interface StagedPartWriter extends Closeable {

        /** Adds a key at the position of its new row; keys in strictly ascending order. */
        void put(byte[] key, FilePos pos) throws IOException;

        /** Adds a deleted key; keys in strictly ascending order. */
        void delete(byte[] key) throws IOException;

        /** Stores what is left of the part and returns it. */
        BucketPart finish() throws IOException;

        /** Deletes what is local of an unfinished part; stored SSTs go with the staging change. */
        @Override
        void close();
    }

    /** One bucket's stored part of a change, as {@link #writeBucket} returns it. */
    final class BucketPart {
        public static final BucketPart NONE = new BucketPart(Collections.emptyList());

        public final List<RowPosSstIndex.SstFileEntry> files;

        public BucketPart(List<RowPosSstIndex.SstFileEntry> files) {
            this.files = files;
        }
    }

    /** What a change does to one bucket, as {@link #commitChange} takes it. */
    final class BucketChange {
        public final BucketPart part;
        public final Map<Integer, String> addedFiles;
        public final List<String> removedFiles;

        public BucketChange(
                BucketPart part, Map<Integer, String> addedFiles, List<String> removedFiles) {
            this.part = part;
            this.addedFiles = addedFiles;
            this.removedFiles = removedFiles;
        }
    }

    /** A bucket's change or checkpoint as a tablet server applies it. */
    final class BucketData {
        public static final BucketData EMPTY =
                new BucketData(
                        Collections.emptyList(), Collections.emptyMap(), Collections.emptyList());

        /** Local SSTs to ingest, in order. */
        public final List<String> localSsts;
        /** File ids the data uses (a change: the files it adds; a checkpoint: all). */
        public final Map<Integer, String> fileId2Name;
        /** Data files that left the snapshot; their ids are dropped. */
        public final List<String> removedFiles;

        public BucketData(
                List<String> localSsts,
                Map<Integer, String> fileId2Name,
                List<String> removedFiles) {
            this.localSsts = localSsts;
            this.fileId2Name = fileId2Name;
            this.removedFiles = removedFiles;
        }
    }

    /** The lake splits of a re-index split, as {@link #writeReindexPlan} stored them. */
    final class ReindexPlan {
        /** The version of the lake source's split serializer that serialized the splits. */
        public final int splitSerializerVersion;

        public final List<byte[]> lakeSplits;

        public ReindexPlan(int splitSerializerVersion, List<byte[]> lakeSplits) {
            this.splitSerializerVersion = splitSerializerVersion;
            this.lakeSplits = lakeSplits;
        }
    }

    /** A complete checkpoint: the bucket's index at chain entry {@code chainIndex}. */
    final class Checkpoint {
        public final int chainIndex;
        public final long snapshotId;
        // the change of the registration it is at, and the _DONE it was found by
        final long changeId;
        @Nullable final String done;

        public Checkpoint(int chainIndex, long snapshotId) {
            this(chainIndex, snapshotId, -1L, null);
        }

        Checkpoint(int chainIndex, long snapshotId, long changeId, @Nullable String done) {
            this.chainIndex = chainIndex;
            this.snapshotId = snapshotId;
            this.changeId = changeId;
            this.done = done;
        }

        @Override
        public String toString() {
            return "checkpoint@" + snapshotId + " (chain index " + chainIndex + ")";
        }
    }
}
