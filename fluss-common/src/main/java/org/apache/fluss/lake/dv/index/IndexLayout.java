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

import org.apache.fluss.fs.FsPath;
import org.apache.fluss.lake.dv.RowPosSstIndex;
import org.apache.fluss.metadata.TableBucket;

import javax.annotation.Nullable;

import static org.apache.fluss.lake.dv.index.IndexFiles.parseLong;

/**
 * The files of the {@link FlussPositionIndexStore} under {@code rowPos/} of the table's remote lake
 * directory, their names and their format versions; no other class knows these paths.
 *
 * <pre>
 * rowPos/{changeId}/_STARTED                            when the change was first written
 * rowPos/{changeId}/[{partitionId}/]rowpos.manifest     manifest per partition
 * rowPos/{changeId}/[{partitionId}/]{bucket}/sst_N.sst  key -> varint(fileId)||varint(pos)
 * rowPos/{changeId}/_plan/{split}                       lake splits a re-index split reads
 * rowPos/{changeId}/recovery.manifest                   written last, before the lake commit
 * rowPos/{stagingId}/[{partitionId}/]{bucket}/{prefix}sst_N.sst  a tiering writer's staged part:
 *                                                       key -> position, or empty if deleted
 * rowPos/_ckpt/[{partitionId}/]{bucket}/{changeId}/     the bucket's index at the registration of
 *                                                       change changeId: {attempt}.sst and
 *                                                       {attempt}.dict per writer attempt, and
 *                                                       _DONE, written last, naming the attempt
 * </pre>
 *
 * <p>A change is one attempt of a round, a compaction or a re-index. Its id is random, so a lake
 * snapshot id that a rollback reuses never names two changes.
 *
 * <p>Every format has a version ({@link org.apache.fluss.lake.dv.FormatVersions}). {@code _STARTED}
 * versions the SSTs of a change before it completes, which no manifest lists yet; a manifest
 * versions itself and the SSTs it lists; a checkpoint's {@code _DONE} the whole checkpoint.
 */
final class IndexLayout {

    static final String ROW_POS_DIR = "rowPos";
    static final String CKPT_DIR = ROW_POS_DIR + "/_ckpt";
    /** Written first into a change directory: its start time, by which orphans age. */
    static final String CHANGE_STARTED = "_STARTED";
    /** Written last into a checkpoint directory: the attempt's files and their sizes. */
    static final String CKPT_DONE = "_DONE";

    static final String CKPT_SST_SUFFIX = ".sst";
    static final String CKPT_DICT_SUFFIX = ".dict";

    // In _STARTED: versions the SSTs of a change before it completes. Staged SSTs hold FilePos
    // values, or empty ones for deletes.
    static final int CHANGE_VERSION = 1;
    // In a checkpoint's _DONE: versions the files it lists, the SST of FilePos values and the
    // file dictionary.
    static final int CHECKPOINT_VERSION = 3;

    // Lines of a checkpoint's _DONE: a file of the checkpoint and its size, and the end line,
    // without which a _DONE cut short by a crash reads as missing.
    static final String DONE_FILE = "file ";
    static final String DONE_END = "end";
    // the re-index plans of a change, one per re-index split, deleted once the change completes
    static final String REINDEX_PLAN_DIR = "_plan";
    static final int PLAN_FORMAT_VERSION = 1;

    final FsPath lakeTableDir;

    IndexLayout(FsPath lakeTableDir) {
        this.lakeTableDir = lakeTableDir;
    }

    /** A path under the table's remote lake directory, such as {@link #CKPT_DIR}. */
    FsPath path(String relative) {
        return new FsPath(lakeTableDir, relative);
    }

    FsPath changeDir(long changeId) {
        return new FsPath(lakeTableDir, ROW_POS_DIR + "/" + changeId);
    }

    FsPath changeDir(long changeId, @Nullable Long partitionId) {
        return partitionId == null
                ? changeDir(changeId)
                : new FsPath(changeDir(changeId), String.valueOf(partitionId));
    }

    FsPath manifestPath(long changeId, @Nullable Long partitionId) {
        return new FsPath(changeDir(changeId, partitionId), RowPosSstIndex.MANIFEST_FILE);
    }

    FsPath recoveryManifestPath(long changeId) {
        return new FsPath(changeDir(changeId), RecoveryManifest.FILE_NAME);
    }

    FsPath bucketDir(long changeId, TableBucket bucket) {
        return new FsPath(
                changeDir(changeId, bucket.getPartitionId()), String.valueOf(bucket.getBucket()));
    }

    /**
     * The change of a recovery manifest of this store, by its path. Throws for a path of another
     * table or of no recovery manifest, like the manifest of a dropped table that a recreated
     * table's lake table still references.
     */
    long changeIdOf(String manifest) {
        FsPath path = new FsPath(manifest);
        FsPath dir = path.getParent();
        Long changeId = dir == null ? null : parseLong(dir.getName());
        if (changeId == null
                || !RecoveryManifest.FILE_NAME.equals(path.getName())
                || !recoveryManifestPath(changeId).equals(path)) {
            throw new IllegalArgumentException(
                    String.format(
                            "%s is not a recovery manifest of the position index under %s.",
                            manifest, path(ROW_POS_DIR)));
        }
        return changeId;
    }

    /** The directory of a bucket's checkpoints. */
    FsPath checkpointsDir(TableBucket bucket) {
        Long pid = bucket.getPartitionId();
        return new FsPath(
                lakeTableDir, CKPT_DIR + (pid == null ? "" : "/" + pid) + "/" + bucket.getBucket());
    }

    /** The directory of a bucket's checkpoint at the registration of change {@code changeId}. */
    FsPath checkpointDir(TableBucket bucket, long changeId) {
        return new FsPath(checkpointsDir(bucket), String.valueOf(changeId));
    }

    static long partitionKey(TableBucket bucket) {
        return RecoveryManifest.partitionKey(bucket);
    }
}
