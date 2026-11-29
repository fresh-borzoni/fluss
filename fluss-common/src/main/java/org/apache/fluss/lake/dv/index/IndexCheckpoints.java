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

import org.apache.fluss.fs.FileStatus;
import org.apache.fluss.fs.FileSystem;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.lake.dv.FormatVersions;
import org.apache.fluss.lake.dv.index.PositionIndexStore.BucketData;
import org.apache.fluss.lake.dv.index.PositionIndexStore.ChainEntry;
import org.apache.fluss.lake.dv.index.PositionIndexStore.Checkpoint;
import org.apache.fluss.metadata.TableBucket;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.File;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.apache.fluss.lake.dv.index.IndexFiles.download;
import static org.apache.fluss.lake.dv.index.IndexFiles.lines;
import static org.apache.fluss.lake.dv.index.IndexFiles.parseInteger;
import static org.apache.fluss.lake.dv.index.IndexFiles.parseLong;
import static org.apache.fluss.lake.dv.index.IndexFiles.readDict;
import static org.apache.fluss.lake.dv.index.IndexFiles.readText;
import static org.apache.fluss.lake.dv.index.IndexFiles.upload;
import static org.apache.fluss.lake.dv.index.IndexFiles.writeBytes;
import static org.apache.fluss.lake.dv.index.IndexLayout.CHECKPOINT_VERSION;
import static org.apache.fluss.lake.dv.index.IndexLayout.CKPT_DICT_SUFFIX;
import static org.apache.fluss.lake.dv.index.IndexLayout.CKPT_DONE;
import static org.apache.fluss.lake.dv.index.IndexLayout.CKPT_SST_SUFFIX;
import static org.apache.fluss.lake.dv.index.IndexLayout.DONE_END;
import static org.apache.fluss.lake.dv.index.IndexLayout.DONE_FILE;

/**
 * The checkpoints of the {@link FlussPositionIndexStore}: one bucket's full index at a
 * registration. Tablet servers write them, and the trim writes them for buckets whose servers do
 * not.
 *
 * <p>A checkpoint lives in its registration's change directory. Each writer attempt writes its own
 * files, then {@code _DONE} naming them with their sizes. The first whole {@code _DONE} stays: a
 * later writer, like a new leader, publishes its own only where none is whole. A reader finds a
 * checkpoint by the {@code _DONE} of a registration it knows, so a rebuild lists nothing. Only the
 * trim deletes checkpoints, {@code _DONE} first, so a reader fails instead of reading part of one.
 */
final class IndexCheckpoints {

    private static final Logger LOG = LoggerFactory.getLogger(IndexCheckpoints.class);

    // A checkpoint directory without _DONE may still be uploading, and one of a registration not
    // on the chain may be newer than the trim's chain; either is deleted only once this old.
    static final long STALE_MILLIS = 6 * 60 * 60 * 1000L;

    private final IndexLayout layout;
    // the store's hooks: deletes
    private final FlussPositionIndexStore store;

    IndexCheckpoints(IndexLayout layout, FlussPositionIndexStore store) {
        this.layout = layout;
        this.store = store;
    }

    /** A checkpoint's {@code _DONE}: the files of the attempt it names, with their sizes. */
    static final class Done {
        final Map<String, Long> files;

        private Done(Map<String, Long> files) {
            this.files = files;
        }

        /**
         * Parses a {@code _DONE}. Returns null for a {@code _DONE} cut short, which a crashed
         * writer leaves on a file system without atomic writes, and throws for a newer version.
         */
        @Nullable
        static Done parse(Object source, String text) {
            String body = FormatVersions.withoutVersion(source, text, CHECKPOINT_VERSION);
            Map<String, Long> files = new HashMap<>();
            boolean end = false;
            for (String line : lines(body)) {
                if (line.startsWith(DONE_FILE)) {
                    String[] f = line.substring(DONE_FILE.length()).split(" ");
                    Long size = f.length == 2 ? parseLong(f[1]) : null;
                    if (size == null) {
                        return null; // cut short inside the record
                    }
                    files.put(f[0], size);
                } else if (line.equals(DONE_END)) {
                    end = true;
                }
            }
            return end ? new Done(files) : null;
        }

        @Nullable
        String fileWithSuffix(String suffix) {
            for (String name : files.keySet()) {
                if (name.endsWith(suffix)) {
                    return name;
                }
            }
            return null;
        }
    }

    /** See {@link PositionIndexStore#latestCheckpoint}. */
    @Nullable
    Checkpoint latestCheckpoint(TableBucket bucket, List<ChainEntry> chain, int upTo)
            throws IOException {
        for (int i = Math.min(upTo, chain.size() - 1); i >= 0; i--) {
            ChainEntry e = chain.get(i);
            long changeId = layout.changeIdOf(e.manifest);
            FsPath donePath = new FsPath(layout.checkpointDir(bucket, changeId), CKPT_DONE);
            String done = readText(donePath);
            Integer version = versionOf(done);
            if (version == null || version > CHECKPOINT_VERSION) {
                // none here, cut short, or of a newer version: an older one may do
                continue;
            }
            if (Done.parse(donePath, done) != null) {
                return new Checkpoint(i, e.snapshotId, changeId, done);
            }
        }
        return null;
    }

    /** See {@link PositionIndexStore#readCheckpoint}. */
    BucketData readCheckpoint(Checkpoint checkpoint, TableBucket bucket, File localDir)
            throws IOException {
        FsPath dir = layout.checkpointDir(bucket, checkpoint.changeId);
        FsPath donePath = new FsPath(dir, CKPT_DONE);
        String text = checkpoint.done != null ? checkpoint.done : readText(donePath);
        Done done = text == null ? null : Done.parse(donePath, text);
        String dictName = done == null ? null : done.fileWithSuffix(CKPT_DICT_SUFFIX);
        String dict = dictName == null ? null : readText(new FsPath(dir, dictName));
        if (dict == null) {
            throw new IOException("Index " + checkpoint + " of " + bucket + " is gone.");
        }
        checkSize(dir, dictName, done.files, dict.getBytes(StandardCharsets.UTF_8).length);
        List<String> local = Collections.emptyList();
        String sstName = done.fileWithSuffix(CKPT_SST_SUFFIX);
        if (sstName != null) {
            Files.createDirectories(localDir.toPath());
            File target = new File(localDir, sstName);
            download(new FsPath(dir, sstName), target); // throws if gone
            checkSize(dir, sstName, done.files, target.length());
            local = Collections.singletonList(target.getPath());
        }
        return new BucketData(local, readDict(dict), Collections.emptyList());
    }

    private static void checkSize(FsPath dir, String file, Map<String, Long> files, long size)
            throws IOException {
        Long listed = files.get(file);
        if (listed == null || listed != size) {
            throw new IOException(
                    String.format(
                            "%s/%s has %d bytes, but its _DONE lists %s.",
                            dir, file, size, listed));
        }
    }

    /** Writes a checkpoint of the registration of change {@code changeId}. */
    void writeCheckpoint(
            long changeId,
            TableBucket bucket,
            @Nullable File localSst,
            Map<Integer, String> fileId2Name)
            throws IOException {
        FsPath dir = layout.checkpointDir(bucket, changeId);
        FsPath donePath = new FsPath(dir, CKPT_DONE);
        String existing = readText(donePath);
        if (isWhole(dir, donePath, existing)) {
            // Another writer, like the previous leader, wrote it. Rewriting its _DONE in place
            // would leave none whole if this writer crashed meanwhile.
            return;
        }
        String attempt = UUID.randomUUID().toString().replace("-", "").substring(0, 16);
        StringBuilder done = new StringBuilder();
        if (localSst != null) {
            String sst = attempt + CKPT_SST_SUFFIX;
            upload(localSst, new FsPath(dir, sst));
            done.append(DONE_FILE).append(sst).append(' ').append(localSst.length()).append('\n');
        }
        StringBuilder sb = new StringBuilder();
        for (Map.Entry<Integer, String> e : fileId2Name.entrySet()) {
            sb.append(e.getKey()).append('\t').append(e.getValue()).append('\n');
        }
        byte[] dict = sb.toString().getBytes(StandardCharsets.UTF_8);
        String dictName = attempt + CKPT_DICT_SUFFIX;
        writeBytes(new FsPath(dir, dictName), dict);
        done.append(DONE_FILE).append(dictName).append(' ').append(dict.length).append('\n');
        done.append(DONE_END).append('\n');
        byte[] marker =
                FormatVersions.withVersion(CHECKPOINT_VERSION, done.toString())
                        .getBytes(StandardCharsets.UTF_8);
        // Only where there was none, so a racing writer that published first keeps its _DONE;
        // one cut short or naming files that are gone is replaced.
        try {
            writeBytes(
                    donePath,
                    marker,
                    existing == null
                            ? FileSystem.WriteMode.NO_OVERWRITE
                            : FileSystem.WriteMode.OVERWRITE);
        } catch (IOException e) {
            if (existing == null && isWhole(dir, donePath, readText(donePath))) {
                return;
            }
            throw e;
        }
    }

    /**
     * Whether {@code text} is a whole {@code _DONE} of a version this one reads, whose files are
     * all there with the sizes it lists.
     */
    private static boolean isWhole(FsPath dir, FsPath donePath, @Nullable String text)
            throws IOException {
        if (!isComplete(donePath, text)) {
            return false;
        }
        FileSystem fs = dir.getFileSystem();
        for (Map.Entry<String, Long> f : Done.parse(donePath, text).files.entrySet()) {
            try {
                if (fs.getFileStatus(new FsPath(dir, f.getKey())).getLen() != f.getValue()) {
                    return false;
                }
            } catch (FileNotFoundException e) {
                return false;
            }
        }
        return true;
    }

    /** Whether {@code text} is a whole {@code _DONE} of a version this one reads. */
    private static boolean isComplete(FsPath donePath, @Nullable String text) {
        Integer version = versionOf(text);
        return version != null
                && version <= CHECKPOINT_VERSION
                && Done.parse(donePath, text) != null;
    }

    // ---------------------------------------------------------------------------------------------
    // The trim's view: it lists the checkpoints.
    // ---------------------------------------------------------------------------------------------

    /** A checkpoint directory of a bucket, as listed. */
    static final class Listed {
        final FsPath dir;
        final long changeId;
        // _DONE is there, of a version this one reads, and every file it lists is there whole
        final boolean complete;
        // _DONE is of a newer version: neither used nor deleted
        final boolean foreign;
        // the latest modification of the directory or a file in it
        final long lastModified;

        Listed(FsPath dir, long changeId, boolean complete, boolean foreign, long lastModified) {
            this.dir = dir;
            this.changeId = changeId;
            this.complete = complete;
            this.foreign = foreign;
            this.lastModified = lastModified;
        }
    }

    /** Lists the bucket's checkpoint directories. */
    List<Listed> list(TableBucket bucket) throws IOException {
        FsPath bucketDir = layout.checkpointsDir(bucket);
        FileSystem fs = bucketDir.getFileSystem();
        if (!fs.exists(bucketDir)) {
            return Collections.emptyList();
        }
        List<Listed> out = new ArrayList<>();
        for (FileStatus st : fs.listStatus(bucketDir)) {
            Long changeId = parseLong(st.getPath().getName());
            if (changeId == null) {
                continue;
            }
            FsPath dir = st.getPath();
            Map<String, Long> sizes = new HashMap<>();
            long lastModified = st.getModificationTime();
            FileStatus[] children;
            try {
                children = fs.listStatus(dir);
            } catch (IOException e) {
                continue; // deleted meanwhile
            }
            for (FileStatus f : children) {
                sizes.put(f.getPath().getName(), f.getLen());
                lastModified = Math.max(lastModified, f.getModificationTime());
            }
            boolean complete = false;
            boolean foreign = false;
            if (sizes.containsKey(CKPT_DONE)) {
                FsPath donePath = new FsPath(dir, CKPT_DONE);
                String text = readText(donePath);
                Integer version = versionOf(text);
                foreign = version != null && version > CHECKPOINT_VERSION;
                if (version != null && version <= CHECKPOINT_VERSION) {
                    Done done = Done.parse(donePath, text);
                    complete = done != null && filesThere(done.files, sizes);
                }
            }
            out.add(new Listed(dir, changeId, complete, foreign, lastModified));
        }
        return out;
    }

    /** The version a text file's first line names, or null if it has none (or is gone). */
    @Nullable
    private static Integer versionOf(@Nullable String text) {
        if (text == null) {
            return null;
        }
        int end = text.indexOf('\n');
        String header = end < 0 ? text : text.substring(0, end);
        return header.length() > 1 && header.charAt(0) == 'v'
                ? parseInteger(header.substring(1))
                : null;
    }

    private static boolean filesThere(Map<String, Long> listed, Map<String, Long> sizes) {
        for (Map.Entry<String, Long> f : listed.entrySet()) {
            Long size = sizes.get(f.getKey());
            if (size == null || !size.equals(f.getValue())) {
                return false;
            }
        }
        return !listed.isEmpty();
    }

    /**
     * The newest complete checkpoint among {@code listed} whose change is on the chain at an index
     * {@code indexOf} gives, or null if none.
     */
    @Nullable
    static Checkpoint newest(
            List<Listed> listed, Map<Long, Integer> indexOf, List<ChainEntry> chain) {
        Listed best = null;
        int bestIndex = -1;
        for (Listed l : listed) {
            Integer idx = l.complete ? indexOf.get(l.changeId) : null;
            if (idx != null && idx > bestIndex) {
                best = l;
                bestIndex = idx;
            }
        }
        return best == null
                ? null
                : new Checkpoint(bestIndex, chain.get(bestIndex).snapshotId, best.changeId, null);
    }

    /**
     * Deletes the bucket's checkpoints the trim listed that the kept one makes redundant: complete
     * ones of registrations below the cut on the trim's chain, and, once {@link #STALE_MILLIS} old,
     * incomplete ones and complete ones of registrations not on it. Never the kept one, nor one of
     * a newer version. Returns how many it deleted.
     */
    int deleteLeftBehind(
            List<Listed> listed,
            Map<Long, Integer> indexOf,
            int cut,
            @Nullable Checkpoint kept,
            long now)
            throws IOException {
        int deleted = 0;
        for (Listed l : listed) {
            if (l.foreign || (kept != null && l.changeId == kept.changeId)) {
                continue;
            }
            Integer idx = indexOf.get(l.changeId);
            boolean stale = now - l.lastModified >= STALE_MILLIS;
            boolean drop = l.complete ? (idx != null ? idx < cut : stale) : stale;
            if (drop) {
                // _DONE first, so a reader fails instead of reading part of the checkpoint.
                store.deleteOrThrow(new FsPath(l.dir, CKPT_DONE), false);
                store.deleteOrThrow(l.dir, true);
                deleted++;
            }
        }
        return deleted;
    }

    /** The partitions with a directory under {@code _ckpt/}: those of a partitioned table. */
    List<Long> partitions() throws IOException {
        FsPath dir = layout.path(IndexLayout.CKPT_DIR);
        FileSystem fs = dir.getFileSystem();
        if (!fs.exists(dir)) {
            return Collections.emptyList();
        }
        List<Long> out = new ArrayList<>();
        for (FileStatus st : fs.listStatus(dir)) {
            Long partitionId = parseLong(st.getPath().getName());
            if (partitionId != null) {
                out.add(partitionId);
            }
        }
        return out;
    }

    /**
     * Deletes a dropped partition's checkpoints in one recursive delete; returns how many it held,
     * or 0 if its directory is still there. Deleting them one by one leaves a marker per emptied
     * directory on S3A, which some stores refuse to delete alone, so the partition would stay
     * listed for every later trim. No leader reads them any more, and a reader would find them
     * incomplete. A checkpoint written after the delete goes with a later trim.
     */
    int deletePartition(long partitionId) throws IOException {
        FsPath partitionDir =
                new FsPath(layout.path(IndexLayout.CKPT_DIR), String.valueOf(partitionId));
        FileSystem fs = partitionDir.getFileSystem();
        if (!fs.exists(partitionDir)) {
            return 0;
        }
        int deleted = 0;
        for (FileStatus bucket : fs.listStatus(partitionDir)) {
            if (parseInteger(bucket.getPath().getName()) == null) {
                continue;
            }
            try {
                for (FileStatus st : fs.listStatus(bucket.getPath())) {
                    if (parseLong(st.getPath().getName()) != null) {
                        deleted++;
                    }
                }
            } catch (IOException e) {
                // deleted meanwhile
            }
        }
        try {
            store.deleteOrThrow(partitionDir, true);
        } catch (IOException e) {
            // the partition stays dropped: a later trim deletes the rest
            LOG.info(
                    "Could not delete the position index checkpoint directory {} of a dropped"
                            + " partition; a later trim deletes it.",
                    partitionDir,
                    e);
            return 0;
        }
        return deleted;
    }
}
