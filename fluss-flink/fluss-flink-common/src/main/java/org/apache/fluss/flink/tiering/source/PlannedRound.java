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

package org.apache.fluss.flink.tiering.source;

import org.apache.fluss.client.tiering.TieringLogSplit;
import org.apache.fluss.lake.writer.RoundMaskMismatchException;
import org.apache.fluss.utils.ExceptionUtils;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;

/**
 * A bucket's planned round, as the tiering reader reads it. Its log mask is fetched in the
 * background, and the bucket subscribed once it came. The round completes only if read whole, every
 * offset once in increasing order; otherwise, or on a mask mismatch, it is read again.
 */
final class PlannedRound {

    // the most heap a mask takes per 64K offsets of its round, a container of 8 KB and its key
    private static final long MASK_BYTES_PER_CHUNK = 8 * 1024 + 128;

    private final TieringLogSplit split;
    private int attempt = 1;
    // the mask's fetch in this attempt, or null if not started
    @Nullable private CompletableFuture<RoundMask.Fetched> fetched;
    private boolean maskTaken;
    private boolean subscribed;
    @Nullable private RoundMask mask;
    // offsets of the round read in this pass, as records or as offsets without records
    private long covered;
    // the offset of the last record read in this pass, and whether one came twice or out of order
    private long lastRecordOffset;
    private boolean outOfOrder;
    // the offset the scanner consumed the round's log up to in this pass
    private long consumedUpTo;
    // the last time the round's mask fetch started or ended, or the scanner consumed more of it
    private long lastProgressMs;
    // the preparation of the round's delete files, or null if not started or handed over
    @Nullable private RoundDeletesPreparation<?> deletes;
    // whether the fetch of the round's deletes started, in any attempt
    private boolean deletesFetchStarted;

    PlannedRound(TieringLogSplit split, long nowMs) {
        this.split = split;
        this.lastProgressMs = nowMs;
        this.lastRecordOffset = split.getStartingOffset() - 1;
        this.consumedUpTo = split.getStartingOffset();
    }

    TieringLogSplit split() {
        return split;
    }

    boolean subscribed() {
        return subscribed;
    }

    void subscribed(boolean subscribed) {
        this.subscribed = subscribed;
    }

    /** Whether the round waits for the reader to start the fetch of its mask. */
    boolean waitsToFetch() {
        return fetched == null;
    }

    /** Starts the fetch of the round's mask. */
    void startFetch(CompletableFuture<RoundMask.Fetched> fetched, long nowMs) {
        this.fetched = fetched;
        this.lastProgressMs = nowMs;
    }

    /**
     * The heap the round's mask takes: what the fetched mask takes, or the most it may take while
     * it is fetched; nothing before the fetch starts or once the round is released.
     */
    long maskBytes() {
        if (fetched == null || (maskTaken && mask == null)) {
            return 0;
        }
        return mask != null ? mask.bytes() : maxMaskBytes(split);
    }

    /** The most heap the mask of a round takes: at most one bit per offset of the round. */
    static long maxMaskBytes(TieringLogSplit split) {
        long offsets = split.getStoppingOffset() - split.getStartingOffset();
        return (offsets / (1 << 16) + 2) * MASK_BYTES_PER_CHUNK;
    }

    /**
     * Takes the round's mask once it is fetched. Returns false while the fetch waits or runs and if
     * it failed ({@link #failure()}).
     *
     * @throws RoundMaskMismatchException if the fetched mask is not of the round
     */
    boolean tryTakeMask(long nowMs) throws IOException {
        if (maskTaken) {
            return true;
        }
        if (fetched == null || !fetched.isDone() || failure() != null) {
            return false;
        }
        RoundMask.Fetched mask;
        try {
            mask = fetched.get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted while taking a round's log mask", e);
        } catch (ExecutionException e) {
            // a mismatch: failure() is null for it
            throw (RoundMaskMismatchException) ExceptionUtils.stripExecutionException(e);
        }
        this.mask = new RoundMask(split.getTableBucket(), mask);
        maskTaken = true;
        lastProgressMs = nowMs;
        return true;
    }

    /** Why the fetch of the round's mask failed, other than a mismatch, or null. */
    @Nullable
    Throwable failure() {
        if (fetched == null || !fetched.isCompletedExceptionally()) {
            return null;
        }
        try {
            fetched.get();
            return null;
        } catch (Exception e) {
            Throwable cause = ExceptionUtils.stripExecutionException(e);
            return cause instanceof RoundMaskMismatchException ? null : cause;
        }
    }

    /** The fetch of the round's mask, or null if not started. */
    @Nullable
    CompletableFuture<RoundMask.Fetched> fetch() {
        return fetched;
    }

    /** Fetches the round's mask again, after a fetch that failed. */
    void fetchAgain(CompletableFuture<RoundMask.Fetched> fetched) {
        this.fetched = fetched;
    }

    /** The mask the round is read through, or null until it is taken. */
    @Nullable
    RoundMask mask() {
        return mask;
    }

    /** The attempt to read the round, from 1. */
    int attempt() {
        return attempt;
    }

    /** Counts a record of the round read, at {@code offset}. */
    void read(long offset, long nowMs) {
        if (offset <= lastRecordOffset) {
            outOfOrder = true;
        }
        lastRecordOffset = offset;
        covered++;
        lastProgressMs = nowMs;
    }

    /** Counts the offsets of the round in [from, to) of a batch without records. */
    void readWithoutRecords(long from, long to) {
        long lo = Math.max(from, split.getStartingOffset());
        long hi = Math.min(to, split.getStoppingOffset());
        if (lo < hi) {
            covered += hi - lo;
        }
    }

    /** The scanner consumed the round's log up to {@code offset}, records or not. */
    void consumed(long offset, long nowMs) {
        if (offset > consumedUpTo) {
            consumedUpTo = offset;
            lastProgressMs = nowMs;
        }
    }

    long lastProgressMs() {
        return lastProgressMs;
    }

    /** Why the round was not read whole, once the scanner consumed it to its end, or null. */
    @Nullable
    String notReadWhole() {
        long offsets = split.getStoppingOffset() - split.getStartingOffset();
        if (outOfOrder) {
            return "a record of it came twice or out of order";
        }
        if (covered != offsets) {
            return String.format("it read %d of its %d offsets", covered, offsets);
        }
        return null;
    }

    /**
     * Starts the round's next attempt and returns it. The deletes fetch goes on, as the deletes do
     * not depend on the attempt.
     */
    int attemptAgain(long nowMs) {
        if (fetched != null) {
            fetched.cancel(false);
        }
        fetched = null;
        maskTaken = false;
        subscribed = false;
        mask = null;
        covered = 0;
        lastRecordOffset = split.getStartingOffset() - 1;
        outOfOrder = false;
        consumedUpTo = split.getStartingOffset();
        lastProgressMs = nowMs;
        return ++attempt;
    }

    /** Starts the preparation of the round's delete files. */
    void startDeletes(RoundDeletesPreparation<?> deletes) {
        this.deletes = deletes;
        this.deletesFetchStarted = true;
    }

    /** Whether the fetch of the round's deletes started, in this attempt or an earlier one. */
    boolean deletesFetchStarted() {
        return deletesFetchStarted;
    }

    /** Hands the preparation of the round's delete files to its write result; null if none. */
    @Nullable
    @SuppressWarnings("unchecked")
    <WriteResult> RoundDeletesPreparation<WriteResult> takeDeletes() {
        RoundDeletesPreparation<WriteResult> taken = (RoundDeletesPreparation<WriteResult>) deletes;
        deletes = null;
        return taken;
    }

    /**
     * Drops the round's mask, and discards the preparation of its delete files unless handed over;
     * a running mask fetch is left to end on its own.
     */
    void release() {
        mask = null;
        maskTaken = true;
        if (fetched != null) {
            fetched.cancel(false);
        }
        if (deletes != null) {
            deletes.cancel();
            deletes = null;
        }
    }
}
