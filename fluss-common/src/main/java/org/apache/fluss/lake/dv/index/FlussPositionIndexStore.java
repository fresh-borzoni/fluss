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

import javax.annotation.Nullable;

import java.io.File;
import java.io.IOException;
import java.util.Collection;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

import static org.apache.fluss.lake.dv.index.IndexFiles.exists;

/**
 * The Fluss-native {@link PositionIndexStore}, under {@code rowPos/} of the table's remote lake
 * directory. It delegates to:
 *
 * <ul>
 *   <li>{@link IndexLayout}: the paths, names and format versions of every file;
 *   <li>{@link IndexChangeWriter}: the parts of a change, its completion and its deletion;
 *   <li>{@link IndexChangeReader}: reading a registered change;
 *   <li>{@link IndexCheckpoints}: a bucket's checkpoints;
 *   <li>{@link IndexTrimmer}: trimming the chain;
 *   <li>{@link OrphanChanges}: removing the changes no registration names.
 * </ul>
 *
 * <p>A tablet server's subclass caches the reads of complete metadata, which never changes; tests
 * override the package-private hooks.
 */
@Internal
public class FlussPositionIndexStore implements PositionIndexStore {

    // for tests; IndexLayout defines every name
    static final String CKPT_DIR = IndexLayout.CKPT_DIR;
    static final String CHANGE_STARTED = IndexLayout.CHANGE_STARTED;
    static final String CKPT_DONE = IndexLayout.CKPT_DONE;

    private final IndexLayout layout;
    private final IndexChangeWriter writer;
    private final IndexChangeReader reader;
    private final IndexCheckpoints checkpoints;
    private final IndexTrimmer trimmer;
    private final OrphanChanges orphans;

    public FlussPositionIndexStore(FsPath lakeTableDir) {
        this(lakeTableDir, null);
    }

    public FlussPositionIndexStore(FsPath lakeTableDir, @Nullable File localTmpDir) {
        this.layout = new IndexLayout(lakeTableDir);
        this.writer = new IndexChangeWriter(layout, this, localTmpDir);
        this.reader = new IndexChangeReader(layout, this);
        this.checkpoints = new IndexCheckpoints(layout, this);
        this.trimmer = new IndexTrimmer(layout, this, reader, checkpoints, localTmpDir);
        this.orphans = new OrphanChanges(layout, writer);
    }

    // ------------------------------------------------------------------------------------------
    // Writing
    // ------------------------------------------------------------------------------------------

    @Override
    public BucketPart writeBucket(
            long changeId, TableBucket bucket, Iterator<Map.Entry<byte[], FilePos>> entries)
            throws IOException {
        return writer.writeBucket(changeId, bucket, entries);
    }

    @Override
    public StagedPartWriter stageBucket(
            long stagingId, TableBucket bucket, String namePrefix, @Nullable File localDir)
            throws IOException {
        return writer.stageBucket(stagingId, bucket, namePrefix, localDir);
    }

    @Override
    public BucketPart publishStaged(
            long stagingId,
            long changeId,
            TableBucket bucket,
            BucketPart staged,
            Map<Integer, Integer> newIds)
            throws IOException {
        return writer.publishStaged(stagingId, changeId, bucket, staged, newIds);
    }

    @Override
    public String writeReindexPlan(
            long changeId, int split, int splitSerializerVersion, List<byte[]> lakeSplits)
            throws IOException {
        return writer.writeReindexPlan(changeId, split, splitSerializerVersion, lakeSplits);
    }

    @Override
    public IndexRegistration commitChange(
            long changeId,
            long baseSnapshotId,
            long maxFileId,
            Map<TableBucket, BucketChange> buckets)
            throws IOException {
        return writer.commitChange(changeId, baseSnapshotId, maxFileId, buckets);
    }

    @Override
    public RecoveryManifest readRecoveryManifest(String manifest) throws IOException {
        layout.changeIdOf(manifest);
        return recoveryManifest(manifest);
    }

    @Override
    public void deleteChange(long changeId) throws IOException {
        writer.deleteChange(changeId);
    }

    // ------------------------------------------------------------------------------------------
    // Reading
    // ------------------------------------------------------------------------------------------

    @Override
    public BucketData readChange(ChainEntry entry, TableBucket bucket, File localDir)
            throws IOException {
        return reader.readChange(entry, bucket, localDir);
    }

    @Override
    @Nullable
    public Checkpoint latestCheckpoint(TableBucket bucket, List<ChainEntry> chain, int upTo)
            throws IOException {
        return checkpoints.latestCheckpoint(bucket, chain, upTo);
    }

    @Override
    public BucketData readCheckpoint(Checkpoint checkpoint, TableBucket bucket, File localDir)
            throws IOException {
        return checkpoints.readCheckpoint(checkpoint, bucket, localDir);
    }

    @Override
    public void writeCheckpoint(
            ChainEntry entry,
            TableBucket bucket,
            @Nullable File localSst,
            Map<Integer, String> fileId2Name)
            throws IOException {
        checkpoints.writeCheckpoint(
                layout.changeIdOf(entry.manifest), bucket, localSst, fileId2Name);
    }

    // ------------------------------------------------------------------------------------------
    // Maintenance
    // ------------------------------------------------------------------------------------------

    @Override
    public TrimResult trim(
            List<ChainEntry> chain,
            Collection<TableBucket> bucketsWithData,
            BucketsWithData heldBeforeChain,
            int keepExtra,
            DroppedPartitions dropped,
            long now)
            throws IOException {
        return trimmer.trim(chain, bucketsWithData, heldBeforeChain, keepExtra, dropped, now);
    }

    @Override
    public void deleteChanges(Collection<ChainEntry> dropped) throws IOException {
        for (ChainEntry e : dropped) {
            writer.deleteChange(layout.changeIdOf(e.manifest));
        }
    }

    @Override
    public int deleteOrphanChanges(List<ChainEntry> chain, long minAgeMillis, long now)
            throws IOException {
        return orphans.deleteOrphanChanges(chain, minAgeMillis, now);
    }

    // ------------------------------------------------------------------------------------------
    // What subclasses override
    // ------------------------------------------------------------------------------------------

    /**
     * The recovery manifest at {@code manifest}, a path of this store; throws a {@link
     * java.io.FileNotFoundException} if it is gone. It never changes once written, so a reader may
     * cache it.
     */
    protected RecoveryManifest recoveryManifest(String manifest) throws IOException {
        return reader.readRecoveryManifest(manifest);
    }

    /**
     * The manifest of a complete change's part of a partition; throws if it is gone. It never
     * changes once written, so a reader may cache it.
     */
    protected RowPosSstIndex readManifest(long changeId, @Nullable Long partitionId)
            throws IOException {
        return reader.readManifest(changeId, partitionId);
    }

    /** Deletes a path of the store; tests override it to observe or fail deletes. */
    boolean deletePath(FsPath path, boolean recursive) throws IOException {
        return path.getFileSystem().delete(path, recursive);
    }

    /** Deletes a path, and fails if it is still there afterwards. */
    void deleteOrThrow(FsPath path, boolean recursive) throws IOException {
        if (!deletePath(path, recursive) && exists(path)) {
            throw new IOException("Could not delete " + path + ".");
        }
    }
}
