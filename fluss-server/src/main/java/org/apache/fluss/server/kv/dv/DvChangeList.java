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

package org.apache.fluss.server.kv.dv;

import org.roaringbitmap.longlong.Roaring64Bitmap;

import javax.annotation.Nullable;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.function.BooleanSupplier;

/**
 * The change list of the covered snapshot: the changes the high watermark has not passed, the
 * updates and deletes it passed, and the versions they superseded.
 *
 * <p>A change whose superseded version is in the change list masks that version in the log; one
 * whose superseded version is in the lake masks the key's lake row, looked up in the index. So
 * applying a change reads nothing.
 *
 * <p>The updates and deletes stay in log order in a RocksDB ({@link DvChangeListStore}) until a
 * newer lake snapshot holds them, so the heap does not grow however far tiering lags. Only the
 * queued changes and the superseded versions in the log stay on the heap.
 */
final class DvChangeList {

    /** An update or delete, with the version it supersedes. */
    static final class Pending {
        final long offset;
        // the superseded version, or -1 if it is before the replay's start
        final long previous;
        final byte[] key;

        Pending(long offset, long previous, byte[] key) {
            this.offset = offset;
            this.previous = previous;
            this.key = key;
        }
    }

    // pending changes per RocksDB write batch
    static final int WRITE_BATCH = 4096;

    final ArrayDeque<DvEntry> queue = new ArrayDeque<>();
    final Roaring64Bitmap deadVersions = new Roaring64Bitmap();
    // counts the changes of the dead versions, so a frontier build serializes them only on change
    long deadVersionChanges;
    private final DvChangeListStore store;
    private final DvTestHooks testHooks;
    // the id of the change list's changes in the store, unique per bucket
    final long id;
    // the readable offset the list was built from: a superseded version before it is -1, so a new
    // leader uses the list's checkpoint only from a readable offset at or after it
    final long base;
    private long pendingCount;
    private long storedBytes;
    private boolean dropped;
    // whether changes of the list were ever written: a list without any has nothing to drop
    private boolean written;
    // retainFrom removed the changes below it from disk
    private long retainedFrom = Long.MIN_VALUE;
    // runs of stored pending changes {last offset, changes, bytes}, to count what a trim removes
    private final ArrayDeque<long[]> storedRuns = new ArrayDeque<>();
    // estimated heap bytes of the queued changes
    private long queueBytes;
    // the record offset of the last change applied; changes arrive in log order
    private long lastApplied = -1;

    DvChangeList(DvChangeListStore store, long id, long base, DvTestHooks testHooks) {
        this.store = store;
        this.id = id;
        this.base = base;
        this.testHooks = testHooks;
    }

    /** The pending updates and deletes. */
    long changeCount() {
        return pendingCount;
    }

    /**
     * The record offset of the last change applied, or -1: every pending change is at or before it.
     */
    long lastApplied() {
        return lastApplied;
    }

    /** The bytes of the pending changes on disk, before compression. */
    long storedBytes() {
        return storedBytes;
    }

    /** Estimated heap bytes of the queued changes, without the bitmaps. */
    long heapBytes() {
        return queueBytes;
    }

    void enqueue(DvEntry e) {
        queue.add(e);
        queueBytes += queuedBytes(e.getKey());
    }

    void enqueueAll(List<DvEntry> entries) {
        for (DvEntry e : entries) {
            enqueue(e);
        }
    }

    /**
     * The offset of the first queued change below {@code hw} that needs its key looked up in the
     * lake once applied: an update or delete whose superseded version is before {@code
     * startOffset}. Returns {@code hw} if there is none. The queue is in log order.
     */
    long firstLakeChangeBelow(long hw, long startOffset) {
        for (DvEntry e : queue) {
            long offset = e.getRecordOffset();
            if (offset >= hw) {
                break;
            }
            if (offset < startOffset || offset <= lastApplied || e.isInsert()) {
                continue; // skipped when applied, or no superseded version
            }
            if (e.getPreviousVersionOffset() < startOffset) {
                return offset;
            }
        }
        return hw;
    }

    boolean hasBelow(long hw) {
        return !queue.isEmpty() && queue.peekFirst().getRecordOffset() < hw;
    }

    /**
     * Applies the queued changes below {@code hw}. A superseded version at or after {@code
     * startOffset} becomes dead; an earlier one is in the lake, and its key goes to {@code
     * newKeys}. A change at or before the last applied is skipped: a replay and the write path may
     * both deliver one written while the replay installs its change list.
     */
    void applyUpTo(long hw, long startOffset, @Nullable Collection<ByteBuffer> newKeys)
            throws IOException {
        applyUpTo(hw, startOffset, newKeys, Integer.MAX_VALUE);
    }

    /**
     * Applies at most {@code maxChanges} of the queued changes below {@code hw}, as {@link
     * #applyUpTo(long, long, Collection)} does. Returns whether changes below {@code hw} are still
     * queued.
     */
    boolean applyUpTo(
            long hw, long startOffset, @Nullable Collection<ByteBuffer> newKeys, int maxChanges)
            throws IOException {
        List<Pending> run = new ArrayList<>();
        long bytes = 0;
        int polled = 0;
        while (polled < maxChanges && hasBelow(hw)) {
            polled++;
            DvEntry e = queue.pollFirst();
            queueBytes -= queuedBytes(e.getKey());
            if (e.getRecordOffset() < startOffset || e.getRecordOffset() <= lastApplied) {
                continue; // in the covered snapshot, or applied already
            }
            lastApplied = e.getRecordOffset();
            if (e.isInsert()) {
                continue; // no superseded version
            }
            long previous = e.getPreviousVersionOffset();
            pendingCount++;
            run.add(new Pending(e.getRecordOffset(), previous, e.getKey()));
            bytes += DvChangeListStore.storedPendingBytes(e.getKey());
            if (run.size() >= WRITE_BATCH) {
                writeRun(run, bytes);
                run.clear();
                bytes = 0;
            }
            if (previous >= startOffset) {
                deadVersions.addLong(previous);
                deadVersionChanges++;
            } else if (newKeys != null) {
                newKeys.add(ByteBuffer.wrap(e.getKey()));
            }
        }
        if (!run.isEmpty()) {
            writeRun(run, bytes);
        }
        return hasBelow(hw);
    }

    /**
     * Adopts list {@code id} of the restored checkpoint from {@code startOffset}: keeps its changes
     * in [{@code startOffset}, {@code end}), removes the rest of the checkpoint, and reads the kept
     * ones once to count them. The caller holds a RocksDB lease. Returns null once {@code stopped},
     * asked between batches.
     */
    @Nullable
    static DvChangeList adopt(
            DvChangeListStore store,
            long id,
            long startOffset,
            long end,
            DvTestHooks testHooks,
            BooleanSupplier stopped)
            throws IOException {
        DvChangeList list = new DvChangeList(store, id, startOffset, testHooks);
        testHooks.beforeChangeListWrite();
        list.written = true;
        store.trimTo(id, startOffset, end);
        long[] run = new long[3];
        try (DvChangeListStore.PendingCursor cursor =
                store.pendingCursor(id, null, startOffset, end)) {
            DvChangeListStore.EntrySink sink =
                    (offset, superseded, key) -> {
                        list.lastApplied = offset;
                        long bytes = DvChangeListStore.storedPendingBytes(key);
                        list.pendingCount++;
                        list.storedBytes += bytes;
                        run[0] = offset;
                        run[1]++;
                        run[2] += bytes;
                        if (superseded >= startOffset) {
                            list.deadVersions.addLong(superseded);
                            list.deadVersionChanges++;
                        }
                    };
            while (cursor.next(WRITE_BATCH, sink)) {
                list.storedRuns.add(run.clone());
                Arrays.fill(run, 0);
                if (stopped.getAsBoolean()) {
                    return null;
                }
            }
        } catch (IOException e) {
            throw new UnreadableChangeListException(e);
        }
        return list;
    }

    /** The changes a checkpoint restored could not be read. */
    static final class UnreadableChangeListException extends IOException {
        private static final long serialVersionUID = 1L;

        UnreadableChangeListException(IOException cause) {
            super("The restored change list could not be read: " + cause.getMessage(), cause);
        }
    }

    private void writeRun(List<Pending> run, long bytes) throws IOException {
        testHooks.beforeChangeListWrite();
        written = true;
        store.writePending(id, run);
        storedRuns.add(new long[] {run.get(run.size() - 1).offset, run.size(), bytes});
        storedBytes += bytes;
    }

    /**
     * The updates and deletes at or after {@code offset}, applied or queued: what the change list
     * keeps once a switch to a snapshot readable from {@code offset} removes the rest. A stored run
     * partly below the offset counts whole.
     */
    long changesFrom(long offset) {
        long n = 0;
        for (long[] run : storedRuns) {
            if (run[0] >= offset) {
                n += run[1];
            }
        }
        for (DvEntry e : queue) {
            if (!e.isInsert() && e.getRecordOffset() >= offset) {
                n++;
            }
        }
        return n;
    }

    /** The offset below which {@link #retainFrom} removed the changes from disk. */
    long retainedFrom() {
        return retainedFrom;
    }

    /** Removes the change list's changes from disk; later calls do nothing. */
    void drop() throws IOException {
        if (!dropped) {
            dropped = true;
            if (written) {
                store.drop(id);
            }
        }
    }

    /**
     * Removes the pending changes before {@code offset}, which a newer lake snapshot holds, with
     * one range delete, and the superseded versions before it.
     */
    void retainFrom(long offset) throws IOException {
        testHooks.beforeChangeListWrite();
        retainedFrom = Math.max(retainedFrom, offset);
        if (written) {
            store.deletePendingBelow(id, offset);
        }
        // a run partly below the offset stays counted until a later trim
        while (!storedRuns.isEmpty() && storedRuns.peekFirst()[0] < offset) {
            long[] run = storedRuns.pollFirst();
            pendingCount -= run[1];
            storedBytes -= run[2];
        }
        if (offset > 0 && !deadVersions.isEmpty()) {
            // one range operation instead of a pass over every dead version
            Roaring64Bitmap below = new Roaring64Bitmap();
            below.addRange(0, offset);
            deadVersions.andNot(below);
            deadVersionChanges++;
        }
    }

    // 64-bit JVM with compressed oops: a DvEntry (32), its deque slot (8) and its key array
    static long queuedBytes(byte[] key) {
        return 40 + ((16 + key.length + 7) & ~7L);
    }
}
