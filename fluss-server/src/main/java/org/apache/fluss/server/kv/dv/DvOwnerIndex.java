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

package org.apache.fluss.server.kv.dv;

import org.apache.fluss.lake.dv.index.PositionIndexStore;
import org.apache.fluss.server.kv.dv.DerivedDvManager.RecoverySource;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

/**
 * The covered index's writes a bucket's {@link DvOwner} makes: the file dictionary batches of a
 * swap, a load's ingest, and checkpoints of the whole index. Exports run on the server's IO pool
 * through a retained version; the rest are owner steps or a load's job.
 *
 * <p>A new leader loads the newest checkpoint and every index change after it. A checkpoint is due
 * once the changes since the last one add up to its size, which bounds a rebuild to about twice the
 * index, or after {@link #MAX_CHANGES_BETWEEN_CHECKPOINTS} changes, which bounds the chain.
 */
final class DvOwnerIndex {

    private static final Logger LOG = LoggerFactory.getLogger(DvOwnerIndex.class);

    private final DvOwner o;

    DvOwnerIndex(DvOwner o) {
        this.o = o;
    }

    // most index changes between two checkpoints of the index
    static final int MAX_CHANGES_BETWEEN_CHECKPOINTS = 50;
    // volatile as tests set it
    volatile int maxChangesBetweenCheckpoints = MAX_CHANGES_BETWEEN_CHECKPOINTS;

    // the index changes applied and their bytes when the last checkpoint was taken, and its bytes
    long entriesAtCheckpoint = 0;
    long changeBytesAtCheckpoint = 0;
    long checkpointBytes = 0;
    // the full loads installed: each counts the index changes of its own history, so a checkpoint
    // of the index before a full load does not count for the one after it
    long fullLoads = 0;
    boolean checkpointing = false;
    // delays the start of checkpoints: the server's scheduler, or a test's
    volatile ScheduledExecutorService checkpointTimer;
    // checkpoints of the buckets that catch up to one snapshot together start apart
    static final long CHECKPOINT_JITTER_MS = 10_000;
    // volatile as tests set it
    volatile long checkpointJitterMs = CHECKPOINT_JITTER_MS;

    /**
     * Starts an export of the covered index once one is due ({@link #checkpointDue}), after a
     * random delay, so the buckets that catch up to one snapshot together do not export at once.
     */
    void maybeCheckpoint() {
        if (o.recoverySource == null || o.closed || checkpointing || o.coveredSnapshotId < 0) {
            return;
        }
        if (!checkpointDue(
                o.entriesApplied - entriesAtCheckpoint,
                o.indexChangeBytes - changeBytesAtCheckpoint,
                checkpointBytes,
                maxChangesBetweenCheckpoints)) {
            return;
        }
        checkpointing = true;
        long delayMs =
                checkpointJitterMs <= 0
                        ? 0
                        : ThreadLocalRandom.current().nextLong(checkpointJitterMs);
        try {
            checkpointTimer.schedule(this::startCheckpoint, delayMs, TimeUnit.MILLISECONDS);
        } catch (RejectedExecutionException e) {
            // e.g. the executor shuts down
            checkpointing = false;
            LOG.warn(
                    "The position index checkpoint at snapshot {} did not start ({}); it"
                            + " is tried again after the next index change.",
                    o.coveredSnapshotId,
                    e.toString());
        }
    }

    /**
     * Whether a checkpoint is due after {@code changes} index changes of {@code changeBytes} since
     * the last checkpoint, of {@code checkpointBytes}: once the changes add up to the checkpoint's
     * size, and after {@code maxChanges} at most. Empty changes count only towards the latter.
     */
    static boolean checkpointDue(
            long changes, long changeBytes, long checkpointBytes, int maxChanges) {
        return changes >= maxChanges || (changeBytes > 0 && changeBytes >= checkpointBytes);
    }

    /** The bytes of the SST files of index data, read before they are ingested. */
    static long bytesOf(List<PositionIndexStore.BucketData> data) {
        long bytes = 0;
        for (PositionIndexStore.BucketData d : data) {
            for (String sst : d.localSsts) {
                bytes += new File(sst).length();
            }
        }
        return bytes;
    }

    /**
     * Retains the covered version as the export starts, and runs the export. It takes the version
     * covered then, not when the checkpoint was due, so a bucket that advances more often than the
     * delay still checkpoints.
     */
    void startCheckpoint() {
        o.post(
                () -> {
                    RecoverySource src = o.recoverySource;
                    // The version holds a lease of the RocksDB until it is released, so a
                    // closing tablet waits for the export, which checks closed as it goes.
                    DvVersion view =
                            src == null || o.version.snapshotId < 0 ? null : o.retainForJob();
                    if (view == null) {
                        checkpointing = false;
                        return;
                    }
                    long changeBytes = o.indexChangeBytes;
                    long loads = fullLoads;
                    try {
                        // the export runs on the server's IO pool, after the delay a test may hold
                        o.runtime
                                .checkpoints()
                                .execute(() -> checkpoint(src, view, changeBytes, loads));
                    } catch (RejectedExecutionException e) {
                        view.release();
                        checkpointing = false;
                        LOG.warn(
                                "The position index checkpoint at snapshot {} did not start ({}).",
                                view.snapshotId,
                                e.toString());
                    }
                });
    }

    /**
     * Exports and uploads a checkpoint of the index of {@code view}, then releases it; {@code
     * changeBytes} are the bytes of the index changes the view applied, after {@code loads} full
     * loads.
     */
    void checkpoint(RecoverySource src, DvVersion view, long changeBytes, long loads) {
        long snapshotId = view.snapshotId;
        long applied = view.entriesApplied;
        long t0 = System.currentTimeMillis();
        File tmp = null;
        Throwable error = null;
        try {
            Map<Integer, String> dict;
            long n;
            try {
                if (o.closed) {
                    return;
                }
                // on the tablet's disk, which is sized for the index, not the JVM's temp dir
                tmp = Files.createTempFile(o.db.tmpDir().toPath(), "ckpt-", ".sst").toFile();
                tmp.delete();
                dict = view.files();
                // Leaves out entries of dropped files; a closing tablet stops the export.
                n =
                        o.db.rowPosIndex()
                                .exportTo(
                                        tmp.getPath(),
                                        view.snapshot(),
                                        dict::containsKey,
                                        () -> o.closed);
            } finally {
                // Released before the upload, which can take long on an object store and needs
                // only the exported file.
                view.release();
            }
            if (o.closed) {
                return;
            }
            long bytes = n > 0 ? tmp.length() : 0;
            src.uploadCheckpoint(snapshotId, n > 0 ? tmp.getPath() : null, dict);
            o.post(() -> checkpointed(applied, changeBytes, bytes, loads));
            o.metrics.checkpointed(System.currentTimeMillis() - t0);
            LOG.info(
                    "Checkpointed the position index at snapshot {} ({} entries, {} files)"
                            + " in {} ms.",
                    snapshotId,
                    n,
                    dict.size(),
                    System.currentTimeMillis() - t0);
        } catch (Throwable e) {
            if (!(e instanceof Exception)) {
                o.faults.jobError(e, "an index checkpoint");
                error = e;
            } else if (o.closed) {
                LOG.info(
                        "The position index checkpoint at snapshot {} stopped as the bucket"
                                + " closed.",
                        snapshotId);
            } else {
                LOG.warn(
                        "The position index checkpoint at snapshot {} failed; it is tried"
                                + " again after the next index change.",
                        snapshotId,
                        e);
            }
        } finally {
            if (tmp != null) {
                tmp.delete();
            }
            o.post(() -> checkpointEnded(applied, loads));
        }
        if (error != null) {
            // after the checkpoint is ended, as on every job's thread
            DvOwnerFaults.rethrowIfFatal(error);
        }
    }

    /**
     * A checkpoint of {@code bytes} at {@code applied} index changes of {@code changeBytes}, after
     * {@code loads} full loads.
     */
    private void checkpointed(long applied, long changeBytes, long bytes, long loads) {
        if (loads == fullLoads && applied >= entriesAtCheckpoint) {
            entriesAtCheckpoint = applied;
            changeBytesAtCheckpoint = changeBytes;
            checkpointBytes = bytes;
        }
    }

    /**
     * A checkpoint of the index at {@code exported} chain entries after {@code loads} full loads
     * ended, done or not. A newer version a switch or a full load covered meanwhile skipped its own
     * checkpoint, so it starts one now if it is due.
     */
    private void checkpointEnded(long exported, long loads) {
        checkpointing = false;
        if (loads != fullLoads || o.entriesApplied > exported) {
            maybeCheckpoint();
        }
    }

    /**
     * Removes files that left the lake snapshot from the dictionary in one write, so either all or
     * none are gone, and returns their ids. File ids are never reused; checkpoints leave out their
     * stale index entries. The caller drops their masks once its switch commits.
     */
    Set<Integer> dropFiles(List<String> fileNames) throws IOException {
        for (String name : fileNames) {
            o.testHooks.beforeFileDrop(name);
        }
        return new HashSet<>(o.db.fileDict().deleteAll(fileNames));
    }

    /**
     * Keeps in the dictionary only the files of the snapshot a full rebuild loaded from {@code
     * index}, a checkpoint and the changes after it, in one write: what the bucket covered before
     * may name files the snapshot no longer has.
     */
    void retainFilesOf(List<PositionIndexStore.BucketData> index) throws IOException {
        Set<Integer> keep = new HashSet<>();
        for (PositionIndexStore.BucketData d : index) {
            keep.addAll(d.fileId2Name.keySet());
            for (String name : d.removedFiles) {
                keep.remove(o.db.fileDict().getFileId(name));
            }
        }
        o.db.fileDict().retainOnly(keep);
    }

    /**
     * Whether a full load may ingest its checkpoint and changes in one call ({@link
     * #ingestInOrder}) rather than one by one. They differ only where a rewrite's filter keeps a
     * position in a file newer than every file the rewrite adds. Registration hands out growing
     * file ids, so that happens only if a rewrite's newest file is older than a file of an entry
     * before it, which this checks per bucket.
     */
    static boolean mergesInOrder(List<PositionIndexStore.BucketData> downloads) {
        int newestBefore = -1;
        for (PositionIndexStore.BucketData d : downloads) {
            int newest = -1;
            for (int id : d.fileId2Name.keySet()) {
                newest = Math.max(newest, id);
            }
            if (!d.removedFiles.isEmpty() && !d.localSsts.isEmpty() && newest < newestBefore) {
                return false;
            }
            newestBefore = Math.max(newestBefore, newest);
        }
        return true;
    }

    /**
     * Ingests what a full load downloaded in one call ({@link #mergesInOrder}): adds the files of
     * each download to the dictionary in order, as {@link #ingest} does, then ingests all their
     * SSTs at once, each over the ones before it where they name the same key.
     */
    void ingestInOrder(List<PositionIndexStore.BucketData> downloads) throws IOException {
        List<String> ssts = new ArrayList<>();
        for (PositionIndexStore.BucketData d : downloads) {
            for (Map.Entry<Integer, String> e : d.fileId2Name.entrySet()) {
                o.db.fileDict().put(e.getKey(), e.getValue());
            }
            ssts.addAll(d.localSsts);
        }
        if (!ssts.isEmpty()) {
            o.db.rowPosIndex().ingestExternalFile(ssts);
        }
    }

    /**
     * Ingests an index change or a checkpoint into the index and adds its files to the dictionary,
     * but does not drop the files it removed: readers of the covered snapshot still need them.
     * Returns the number of SSTs ingested.
     */
    int ingest(PositionIndexStore.BucketData change) throws IOException {
        Set<Integer> inputs = new HashSet<>();
        for (String name : change.removedFiles) {
            int id = o.db.fileDict().getFileId(name);
            if (id >= 0) {
                inputs.add(id);
            }
        }
        int newestAdded = -1;
        for (Map.Entry<Integer, String> e : change.fileId2Name.entrySet()) {
            o.db.fileDict().put(e.getKey(), e.getValue());
            newestAdded = Math.max(newestAdded, e.getKey());
        }
        if (!change.localSsts.isEmpty()) {
            if (change.removedFiles.isEmpty()) {
                o.db.rowPosIndex().ingestExternalFile(change.localSsts);
            } else {
                // File ids grow with every commit, so a file newer than all the rewrite added
                // comes from a later change. Any other current file may be a rewrite input.
                final int newest = newestAdded;
                long skipped =
                        o.db.rowPosIndex()
                                .ingestRewrite(
                                        change.localSsts,
                                        current ->
                                                current == null
                                                        || current.fileId() <= newest
                                                        || inputs.contains(current.fileId()),
                                        o.db.tmpDir());
                if (skipped > 0) {
                    LOG.warn(
                            "A rewrite of {} would move {} keys out of files that a later change"
                                    + " added; they keep their position. The position index changes were"
                                    + " applied out of order or twice.",
                            change.removedFiles,
                            skipped);
                }
            }
        }
        return change.localSsts.size();
    }
}
