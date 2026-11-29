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

import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.metrics.SimpleCounter;
import org.apache.fluss.server.kv.dv.DvRestoredChangeList.Reason;
import org.apache.fluss.server.kv.snapshot.CompletedSnapshot;
import org.apache.fluss.server.kv.snapshot.DvChangeListCheckpoints;
import org.apache.fluss.server.kv.snapshot.DvChangeListHandle;
import org.apache.fluss.server.kv.snapshot.KvFileHandleAndLocalPath;
import org.apache.fluss.server.kv.snapshot.KvSnapshotDataUploader;
import org.apache.fluss.server.kv.snapshot.KvSnapshotHandle;
import org.apache.fluss.server.kv.snapshot.PlaceholderKvFileHandler;
import org.apache.fluss.server.kv.snapshot.RocksIncrementalSnapshot;
import org.apache.fluss.server.kv.snapshot.SnapshotLocation;
import org.apache.fluss.shaded.guava32.com.google.common.util.concurrent.MoreExecutors;
import org.apache.fluss.utils.CloseableRegistry;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.File;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentNavigableMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;

/**
 * The owner's side of {@link DvChangeListCheckpoints}: saves the bucket's change list with each KV
 * snapshot at its offset X, as a native checkpoint of the change lists' RocksDB that {@link
 * RocksIncrementalSnapshot} uploads incrementally, like the KV's.
 *
 * <p>An owner step waits until every change below X is in the change list; the checkpoint may hold
 * changes past X, which a new leader drops. Before the upload, an owner step checks that no replay
 * wrote into the RocksDB meanwhile, which would put its half-built change list in the checkpoint. A
 * change list not uploaded within {@link #ATTACH_WAIT_MS} after the KV files is left out.
 *
 * <p>Owner-confined but for {@link Export}. One KV snapshot of a bucket runs at a time.
 */
final class DvOwnerChangeListExport implements DvChangeListCheckpoints {

    private static final Logger LOG = LoggerFactory.getLogger(DvOwnerChangeListExport.class);

    // how long the owner tries to apply the changes below the snapshot's offset
    static final long PREPARE_WAIT_MS = 5_000;
    // how long a KV snapshot waits for its change list after its KV files are uploaded
    static final long ATTACH_WAIT_MS = 60_000;
    // the owner looks again this often while changes below the offset are not applied
    private static final long PREPARE_RETRY_MS = 10;
    // the local checkpoints of the RocksDB, in the DV RocksDB's scratch directory
    private static final String CHECKPOINT_DIR = "change-list-checkpoints";

    private final DvOwner o;
    // tests make them small
    volatile long prepareWaitMs = PREPARE_WAIT_MS;
    volatile long attachWaitMs = ATTACH_WAIT_MS;
    // set before the bucket's KV snapshots start
    @Nullable private volatile RocksIncrementalSnapshot snapshots;
    // the KV snapshots whose outcome was not reported yet; any thread
    private final ConcurrentSkipListMap<Long, Export> pending = new ConcurrentSkipListMap<>();
    // the export whose jobs have not ended
    @Nullable private Export running;

    DvOwnerChangeListExport(DvOwner o) {
        this.o = o;
    }

    /**
     * Saves the change list with the bucket's KV snapshots from now on. {@code restored} is the KV
     * snapshot the leader restored, the latest committed one, or null: if the change lists' RocksDB
     * opened its change list, the first checkpoint reuses the files it still has. Any thread,
     * before the first KV snapshot.
     */
    DvChangeListCheckpoints start(@Nullable CompletedSnapshot restored) {
        DvChangeListStore store = o.db.changeListStore();
        // a late upload records its files while the snapshot completes: under the map's own lock
        Map<Long, Collection<KvFileHandleAndLocalPath>> uploaded =
                Collections.synchronizedMap(new HashMap<>());
        long lastCompleted = -1;
        if (restored != null) {
            lastCompleted = restored.getSnapshotID();
            DvChangeListHandle changeList = restored.getKvSnapshotHandle().getDvChangeList();
            // its files keep the names they were uploaded under in the RocksDB that opened them,
            // and a RocksDB never names another file the same
            if (changeList != null
                    && changeList.isSupported()
                    && store.restoredFrom() == lastCompleted) {
                uploaded.put(lastCompleted, changeList.sharedFiles());
            }
        }
        File dir = new File(o.db.tmpDir(), CHECKPOINT_DIR);
        if (!dir.isDirectory() && !dir.mkdirs()) {
            LOG.warn("Could not create {} for the deletion vector change lists.", dir);
        }
        // the uploaded bytes are counted by the change lists' own metric
        snapshots =
                new RocksIncrementalSnapshot(
                        uploaded,
                        store.db(),
                        store.resourceGuard(),
                        // the upload's job transfers the files itself: it holds a thread of the
                        // server's IO pool, and waiting for others of it may wait for itself
                        new KvSnapshotDataUploader(MoreExecutors.newDirectExecutorService()),
                        dir,
                        lastCompleted,
                        new SimpleCounter());
        return this;
    }

    @Override
    public Export prepare(long kvSnapshotId, long x, SnapshotLocation location) {
        Export export = new Export(kvSnapshotId, x, location);
        pending.put(kvSnapshotId, export);
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(prepareWaitMs);
        o.post(() -> prepareStep(export, deadline));
        return export;
    }

    @Override
    public void completed(long kvSnapshotId) {
        RocksIncrementalSnapshot s = snapshots;
        Export export = pending.remove(kvSnapshotId);
        // the earlier ones never get an outcome now
        ConcurrentNavigableMap<Long, Export> earlier = pending.headMap(kvSnapshotId);
        for (Export e : earlier.values()) {
            e.abandon();
        }
        earlier.clear();
        if (s == null) {
            return;
        }
        s.notifySnapshotComplete(kvSnapshotId);
        if (export != null && !export.abandon()) {
            // the snapshot holds no change list: none of the files its export may have uploaded is
            // built on
            s.notifySnapshotAbort(kvSnapshotId);
        }
    }

    @Override
    public void aborted(long kvSnapshotId) {
        Export export = pending.remove(kvSnapshotId);
        if (export != null) {
            export.abandon();
        }
        RocksIncrementalSnapshot s = snapshots;
        if (s != null) {
            s.notifySnapshotAbort(kvSnapshotId);
        }
    }

    /**
     * Abandons the exports without an outcome and releases the restored change list, as the bucket
     * closes; an owner step. Their uploads are stopped and deleted on the IO pool, as both call the
     * remote storage.
     */
    void close() {
        for (Export e : pending.values()) {
            Runnable cleanup = e.markAbandoned();
            if (cleanup != null) {
                try {
                    o.runtime.io().execute(cleanup);
                } catch (RejectedExecutionException rejected) {
                    cleanup.run();
                }
            }
        }
        pending.clear();
        if (o.recoverySource != null) {
            DvRestoredChangeList restored = o.recoverySource.restoredChangeList();
            if (restored != null) {
                restored.release(Reason.CLOSED);
            }
        }
    }

    // ---- owner steps ----------------------------------------------------------------------------

    private void prepareStep(Export export, long deadlineNanos) {
        String skip = skipReason(export);
        if (skip != null) {
            export.skip(skip);
            return;
        }
        DvChangeList list = o.maskState.tail;
        o.drain.drainHandOff();
        if (o.handedOffEnd < export.x || list.hasBelow(export.x)) {
            o.maskState.applyUpTo(o.highWatermark.getAsLong());
        }
        // The drain may have lost the change list (an overflow, a failed hand-off), and the apply
        // may have dropped it (a disk failure).
        if (o.maskState.tailMissing() || o.maskState.tail != list) {
            export.skip("missing");
            return;
        }
        if (o.handedOffEnd < export.x || list.hasBelow(export.x)) {
            if (System.nanoTime() >= deadlineNanos) {
                export.skip("not_applied");
                return;
            }
            try {
                o.runtime
                        .scheduler()
                        .schedule(
                                () -> o.post(() -> prepareStep(export, deadlineNanos)),
                                PREPARE_RETRY_MS,
                                TimeUnit.MILLISECONDS);
            } catch (RejectedExecutionException e) {
                export.skip("closed");
            }
            return;
        }
        export.list = list;
        export.validFrom = list.base;
        export.lakeSnapshotId = o.coveredSnapshotId;
        export.replays = o.rebuild.replaysStarted.get();
        export.planNanos = System.nanoTime() - export.preparedAtNanos;
        running = export;
        try {
            o.runtime.changeLists().execute(export::checkpoint);
        } catch (RejectedExecutionException e) {
            running = null;
            export.skip("closed");
        }
    }

    @Nullable
    private String skipReason(Export export) {
        if (o.closed || export.abandoned) {
            return "closed";
        }
        if (snapshots == null || o.recoverySource == null || o.maskState.tailMissing()) {
            return "missing";
        }
        if (export.x < o.snapshotStartOffset) {
            return "lake_ahead";
        }
        if (o.rebuild.replaying != null) {
            // its unfinished change list is in the RocksDB
            return "rebuilding";
        }
        if (running != null) {
            // the checkpoint of an earlier snapshot still uploads, and may be built on
            return "busy";
        }
        return null;
    }

    /**
     * The checkpoint of {@code export} is taken, or failed: uploads it if the change list it holds
     * is still the bucket's.
     */
    private void checked(
            Export export,
            @Nullable RocksIncrementalSnapshot.NativeRocksDBSnapshotResources taken,
            @Nullable Exception failure) {
        if (failure != null) {
            export.end(null, null, failure);
            return;
        }
        DvChangeList list = export.list;
        String skip = null;
        if (taken == null || o.closed || export.abandoned) {
            skip = "closed";
        } else if (o.maskState.tailMissing()
                || o.maskState.tail != list
                || o.rebuild.replaying != null
                || o.rebuild.replaysStarted.get() != export.replays) {
            skip = "changed";
        } else if (Math.max(list.base, list.retainedFrom()) > export.x) {
            skip = "lake_ahead";
        }
        if (skip != null) {
            if (taken != null) {
                taken.release();
            }
            export.end(null, skip, null);
            return;
        }
        // The trims removed the changes below this before the checkpoint's links, or after it:
        // the checkpoint holds every change of the list from here on.
        long from = Math.max(list.base, list.retainedFrom());
        try {
            o.runtime.changeLists().execute(() -> export.upload(taken, from));
        } catch (RejectedExecutionException e) {
            taken.release();
            export.end(null, "closed", null);
        }
    }

    /** The jobs of {@code export} ended. */
    private void ended(Export export) {
        if (running == export) {
            running = null;
        }
    }

    /** The change list of one KV snapshot. */
    final class Export implements DvChangeListCheckpoints.Checkpoint {
        final long kvSnapshotId;
        final long x;
        private final SnapshotLocation location;
        final long preparedAtNanos = System.nanoTime();
        // closed to stop the upload once the snapshot no longer takes the change list
        private final CloseableRegistry uploads = new CloseableRegistry();
        // set by the owner before the jobs start
        private DvChangeList list;
        private long validFrom;
        private long lakeSnapshotId;
        private long replays;
        // guarded by this
        private boolean done;
        @Nullable private DvChangeListHandle result;
        @Nullable private String skipped;
        @Nullable private Exception failure;
        private boolean attached;
        private boolean discarded;
        // the KV snapshot does not take the change list: what is uploaded is deleted
        private volatile boolean abandoned;
        private volatile long planNanos = -1;
        private volatile long checkpointNanos;
        private volatile long uploadNanos;
        private volatile long bytesNew;
        private volatile long filesNew;
        // when the jobs ended, for the latency from the prepare to the upload
        private volatile long endedAtNanos;

        Export(long kvSnapshotId, long x, SnapshotLocation location) {
            this.kvSnapshotId = kvSnapshotId;
            this.x = x;
            this.location = location;
        }

        /**
         * Takes the checkpoint, on the IO pool, holding a lease of the RocksDB while it does: a job
         * waiting for a thread holds none.
         */
        private void checkpoint() {
            RocksIncrementalSnapshot.NativeRocksDBSnapshotResources taken = null;
            Exception failure = null;
            long start = System.nanoTime();
            if (!abandoned && o.leases.tryAcquire()) {
                try {
                    taken = snapshots.syncPrepareResources(kvSnapshotId);
                } catch (Exception e) {
                    failure = e;
                } finally {
                    o.leases.release();
                }
            }
            checkpointNanos = System.nanoTime() - start;
            RocksIncrementalSnapshot.NativeRocksDBSnapshotResources t = taken;
            Exception f = failure;
            o.post(() -> checked(this, t, f));
        }

        /** Uploads the checkpoint, on the IO pool, then deletes its local links. */
        private void upload(
                RocksIncrementalSnapshot.NativeRocksDBSnapshotResources taken, long from) {
            DvChangeListHandle handle = null;
            Exception failure = null;
            long start = System.nanoTime();
            try {
                KvSnapshotHandle files =
                        snapshots
                                .asyncSnapshot(taken, kvSnapshotId, null, location)
                                .get(uploads)
                                .getKvSnapshotHandle();
                handle =
                        new DvChangeListHandle(
                                list.id,
                                from,
                                x,
                                validFrom,
                                lakeSnapshotId,
                                files.getSharedKvFileHandles(),
                                files.getPrivateFileHandles());
                bytesNew = files.getIncrementalSize();
                filesNew = newFiles(handle);
            } catch (Exception e) {
                failure = e;
            } finally {
                taken.release();
            }
            uploadNanos = System.nanoTime() - start;
            end(handle, null, failure);
        }

        /**
         * Ends the export with the uploaded change list, or why it has none. A change list the
         * snapshot no longer takes is deleted.
         */
        private void end(
                @Nullable DvChangeListHandle handle,
                @Nullable String skipReason,
                @Nullable Exception failure) {
            boolean discard;
            synchronized (this) {
                result = handle;
                skipped = skipReason;
                this.failure = failure;
                discard = abandoned && handle != null && !discarded;
                discarded |= discard;
            }
            if (discard) {
                discard(handle);
            }
            // the owner forgets the jobs before the snapshot sees them end
            o.post(() -> ended(this));
            synchronized (this) {
                done = true;
                endedAtNanos = System.nanoTime();
                notifyAll();
            }
        }

        /** Whether the export ended: uploaded, left out, or failed. */
        @VisibleForTesting
        synchronized boolean isDone() {
            return done;
        }

        /** The snapshot does not attach the change list: one skipped before any job started. */
        private void skip(String reason) {
            synchronized (this) {
                skipped = reason;
                done = true;
                endedAtNanos = System.nanoTime();
                notifyAll();
            }
        }

        /**
         * The snapshot no longer takes the change list: stops its upload, and deletes what it
         * uploaded. Returns whether the snapshot attached it already, which leaves it be.
         */
        boolean abandon() {
            Runnable cleanup = markAbandoned();
            if (cleanup == null) {
                return true;
            }
            cleanup.run();
            return false;
        }

        /**
         * Marks the change list as one the snapshot no longer takes, and returns what stops its
         * upload and deletes what it uploaded; null if the snapshot attached it already.
         */
        @Nullable
        Runnable markAbandoned() {
            DvChangeListHandle uploaded;
            synchronized (this) {
                if (attached) {
                    return null;
                }
                abandoned = true;
                boolean discard = result != null && !discarded;
                discarded |= discard;
                uploaded = discard ? result : null;
            }
            return () -> {
                try {
                    uploads.close();
                } catch (Exception e) {
                    LOG.debug("Could not stop the upload of a deletion vector change list.", e);
                }
                if (uploaded != null) {
                    discard(uploaded);
                }
            };
        }

        /** Deletes the files the change list uploaded: those of earlier ones are placeholders. */
        private void discard(DvChangeListHandle handle) {
            KvSnapshotHandle.create(handle.sharedFiles(), handle.privateFiles(), 0).discard();
            RocksIncrementalSnapshot s = snapshots;
            if (s != null) {
                s.notifySnapshotAbort(kvSnapshotId);
            }
        }

        @Nullable
        @Override
        public DvChangeListHandle attach() {
            long waitStart = System.nanoTime();
            long deadline = waitStart + TimeUnit.MILLISECONDS.toNanos(attachWaitMs);
            DvChangeListHandle part = null;
            String reason;
            Exception failed;
            try {
                synchronized (this) {
                    while (!done && System.nanoTime() < deadline) {
                        TimeUnit.NANOSECONDS.timedWait(
                                this, Math.max(1, deadline - System.nanoTime()));
                    }
                    if (!done) {
                        reason = "late";
                    } else if (result != null && !abandoned) {
                        attached = true;
                        part = result;
                        reason = "-";
                    } else {
                        reason = skipped != null ? skipped : abandoned ? "closed" : "failed";
                    }
                    failed = failure;
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                reason = "closed";
                failed = null;
            }
            if (part == null) {
                abandon();
                if (failed != null) {
                    LOG.warn(
                            "Could not save the deletion vector change list of {} with KV"
                                    + " snapshot {}.",
                            o.logName,
                            kvSnapshotId,
                            failed);
                }
                o.metrics.changeListCheckpointSkipped();
                log(null, waitStart, "skipped", reason);
                return null;
            }
            o.metrics.changeListCheckpointed(
                    (endedAtNanos - preparedAtNanos) / 1_000_000, bytesNew);
            log(part, waitStart, "attached", reason);
            return part;
        }

        private void log(
                @Nullable DvChangeListHandle part,
                long waitStart,
                String outcomeName,
                String reason) {
            LOG.info(
                    "Checkpointed the deletion vector change list of {} with KV snapshot {}:"
                            + " end={} from={} valid_from={} lake_snapshot={} list={} files={}"
                            + " files_new={} bytes_new={} bytes_total={} wait_ms={}"
                            + " checkpoint_ms={} upload_ms={} plan_ms={} outcome={} reason={}",
                    o.logName,
                    kvSnapshotId,
                    x,
                    part == null ? "-" : part.from(),
                    part == null ? "-" : part.validFrom(),
                    part == null ? "-" : part.lakeSnapshotId(),
                    part == null ? "-" : part.listId(),
                    part == null ? 0 : part.sharedFiles().size() + part.privateFiles().size(),
                    part == null ? 0 : filesNew,
                    part == null ? 0 : bytesNew,
                    part == null ? 0 : part.bytes(),
                    (System.nanoTime() - waitStart) / 1_000_000,
                    checkpointNanos / 1_000_000,
                    uploadNanos / 1_000_000,
                    planNanos < 0 ? -1 : planNanos / 1_000_000,
                    outcomeName,
                    reason);
        }
    }

    /** The files of {@code handle} its checkpoint uploaded: not those of earlier checkpoints. */
    private static long newFiles(DvChangeListHandle handle) {
        long n = handle.privateFiles().size();
        for (KvFileHandleAndLocalPath f : handle.sharedFiles()) {
            if (!(f.getKvFileHandle() instanceof PlaceholderKvFileHandler)) {
                n++;
            }
        }
        return n;
    }
}
