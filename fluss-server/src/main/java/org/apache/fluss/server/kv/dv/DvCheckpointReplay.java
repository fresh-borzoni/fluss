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

import org.apache.fluss.server.kv.dv.DerivedDvManager.RecoverySource;
import org.apache.fluss.server.kv.dv.DvChangeList.UnreadableChangeListException;
import org.apache.fluss.server.kv.dv.DvOwner.TailDiskException;
import org.apache.fluss.server.kv.dv.DvRestoredChangeList.Reason;
import org.apache.fluss.server.kv.snapshot.DvChangeListHandle;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.function.BooleanSupplier;

/**
 * Starts the replay of a full or tail load: from the change list the new leader restored, if the
 * load may use it ({@link DvRestoredChangeList#decide}), else from the readable offset o. With it,
 * the load adopts the changes in [o, X) ({@link DvChangeList#adopt}), X being the KV snapshot's
 * offset, and replays the log from X, reading superseded versions from the view of the KV at X. An
 * unreadable checkpoint is dropped and the load replays from o; it never fails for it.
 *
 * <p>The first change list a load installs releases the restored one.
 */
final class DvCheckpointReplay {

    private static final Logger LOG = LoggerFactory.getLogger(DvCheckpointReplay.class);

    private final DvOwner m;
    @Nullable private DvRestoredChangeList restored;
    private Reason reason = Reason.NONE;
    private long changes;
    private long adoptNanos;

    DvCheckpointReplay(DvOwner m) {
        this.m = m;
    }

    /**
     * Starts the load's replay of the change list from {@code readableOffset}, on its job thread;
     * null if the load stopped.
     */
    @Nullable
    DvReplay start(RecoverySource src, long readableOffset, BooleanSupplier stopped) {
        restored = src.restoredChangeList();
        DvReplay replay = restored == null ? null : fromCheckpoint(src, readableOffset, stopped);
        if (replay == null && !stopped.getAsBoolean()) {
            replay = DvReplay.start(m, src, readableOffset, stopped);
        }
        if (replay != null && restored != null) {
            boolean used = reason == Reason.USED;
            DvRestoredChangeList released = restored;
            replay.onInstall =
                    () -> {
                        released.release(Reason.RELEASED);
                        if (used) {
                            m.metrics.rebuiltFromCheckpoint();
                        }
                    };
        }
        return replay;
    }

    @Nullable
    private DvReplay fromCheckpoint(
            RecoverySource src, long readableOffset, BooleanSupplier stopped) {
        DvRestoredChangeList d = restored;
        reason =
                m.testHooks.ignoresRestoredChangeLists()
                                || m.rebuild.limiter.restoredChangeListsIgnored()
                        ? Reason.OFF
                        : d.decide(readableOffset, System.currentTimeMillis());
        if (reason != Reason.USED) {
            return null;
        }
        DvChangeListStore store = m.db.changeListStore();
        if (store.restoredFrom() != d.kvSnapshotId()) {
            // the leader could not download the checkpoint, or the RocksDB could not open it
            reason = store.restoreFailure() == null ? Reason.MISSING : Reason.CORRUPT;
            d.release(reason);
            return null;
        }
        // the view does not expire while this load reads it
        DvKvView view = d.beginUse(System.currentTimeMillis());
        if (view == null) {
            Reason released = d.releasedAs();
            reason = released == null ? Reason.RELEASED : released;
            return null;
        }
        Runnable endUse = () -> d.endUse(System.currentTimeMillis());
        try {
            view.open(m.db.sharedBlockCache());
        } catch (IOException e) {
            endUse.run();
            reason = Reason.VIEW_FAILED;
            LOG.warn(
                    "Could not open the view of the KV restored with KV snapshot {} for the"
                            + " deletion vectors of {}; the change list is replayed from the"
                            + " readable offset.",
                    d.kvSnapshotId(),
                    m.logName,
                    e);
            d.release(Reason.VIEW_FAILED);
            return null;
        }
        if (stopped.getAsBoolean()) {
            endUse.run();
            return null;
        }
        DvChangeListHandle part = d.changeList();
        long x = d.kvSnapshotOffset();
        DvChangeList list;
        // whatever becomes of this load, the RocksDB no longer holds the checkpoint as it was
        d.adopted();
        long start = System.nanoTime();
        m.leases.acquire();
        try {
            list =
                    DvChangeList.adopt(
                            store, part.listId(), readableOffset, x, m.testHooks, stopped);
        } catch (UnreadableChangeListException e) {
            endUse.run();
            reason = Reason.CORRUPT;
            LOG.warn(
                    "Could not read the change list saved with KV snapshot {} for the deletion"
                            + " vectors of {}; the change list is replayed from the readable"
                            + " offset.",
                    d.kvSnapshotId(),
                    m.logName,
                    e);
            d.release(reason);
            dropQuietly(store, part.listId());
            return null;
        } catch (IOException e) {
            endUse.run();
            // the change list's own disk, as when a replay writes it: the load fails
            throw new TailDiskException(e);
        } catch (RuntimeException e) {
            endUse.run();
            throw e;
        } finally {
            m.leases.release();
        }
        if (list == null) {
            // the bucket closes, or a fault stopped the load: no later load uses the trimmed list
            endUse.run();
            dropQuietly(store, part.listId());
            return null;
        }
        adoptNanos = System.nanoTime() - start;
        changes = list.changeCount();
        DvReplay r = DvReplay.resume(m, src, readableOffset, x, view, list, stopped);
        if (r == null) {
            endUse.run();
            dropQuietly(list);
            return null;
        }
        r.onFinish = endUse;
        // a view that fails mid-replay is not used again: the retry replays from o
        r.onBaseFailure = () -> d.release(Reason.VIEW_FAILED);
        return r;
    }

    private void dropQuietly(DvChangeListStore store, long listId) {
        if (!m.leases.tryAcquire()) {
            return; // the bucket closes
        }
        try {
            store.drop(listId);
        } catch (IOException e) {
            LOG.warn("Could not drop a restored deletion vector change list.", e);
        } finally {
            m.leases.release();
        }
    }

    private void dropQuietly(DvChangeList list) {
        if (!m.leases.tryAcquire()) {
            return; // the bucket closes
        }
        try {
            list.drop();
        } catch (IOException e) {
            LOG.warn("Could not drop a restored deletion vector change list.", e);
        } finally {
            m.leases.release();
        }
    }

    /** The checkpoint's fields of the rebuild's log line, for the installed replay {@code r}. */
    String logFields(DvReplay r) {
        DvRestoredChangeList d = restored;
        DvChangeListHandle part = d == null ? null : d.changeList();
        boolean hasPart = part != null && part.isSupported();
        boolean used = reason == Reason.USED;
        String fields =
                String.format(
                        "ckpt=%s ckpt_kv_snapshot=%s ckpt_from=%s ckpt_end=%s ckpt_changes=%d"
                                + " ckpt_files=%d ckpt_bytes=%d ckpt_load_ms=%d replay_from=%d"
                                + " view_reads=%d view_ms=%d kv_view_ms=%d kv_view_held_ms=%d",
                        reason.field,
                        d == null || d.kvSnapshotId() < 0 ? "-" : d.kvSnapshotId(),
                        hasPart ? part.from() : "-",
                        hasPart ? part.end() : "-",
                        changes,
                        used ? part.sharedFiles().size() + part.privateFiles().size() : 0,
                        used ? part.bytes() : 0,
                        adoptNanos / 1_000_000,
                        r.resumedAt,
                        r.baseReads,
                        r.baseNanos / 1_000_000,
                        d == null ? -1 : d.kvViewMs(),
                        d == null ? -1 : d.viewHeldMs());
        m.lastRebuildCheckpointFields = fields;
        return fields;
    }
}
