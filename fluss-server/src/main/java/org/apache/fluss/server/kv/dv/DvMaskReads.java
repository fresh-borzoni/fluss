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

import org.apache.fluss.exception.DeletionVectorsNotReadyException;
import org.apache.fluss.exception.StaleSnapshotException;

import javax.annotation.Nullable;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * The union reads of a bucket: pins of views, and fetches and releases of pinned ones. A pin the
 * published state ({@link DvState}) answers is answered on the request thread. Any other pin posts
 * itself to the bucket's owner and waits at most {@link #NOT_READY_WAIT_MS}; past that it is not
 * ready ({@link DeletionVectorsNotReadyException}) and the client retries. Rebuilds, replays and
 * lookups never run on the request thread.
 *
 * <ul>
 *   <li>A pin that waits gets masks up to at least its floor: the high watermark and the changes
 *       handed over when it came, and the highest cut served ({@link ServedCuts}). It does not wait
 *       for a switch to a newer snapshot: the covered one's masks up to the floor are as fresh.
 *   <li>A pin that does not wait is answered by {@link DvReadPolicy}. It never waits for lookups:
 *       with no masks as new as the highest cut served, it is not ready at once.
 * </ul>
 */
final class DvMaskReads {

    /** How long a union read waits for its bucket before it is answered as not ready. */
    static final long NOT_READY_WAIT_MS = 500;
    // a read that waits for the high watermark is evaluated again this often
    private static final long HW_RECHECK_MS = 20;

    private final DvOwner m;
    // owner-confined: the reads waiting for an answer
    private final List<MaskRead> waiting = new ArrayList<>();
    private boolean recheckScheduled;

    DvMaskReads(DvOwner m) {
        this.m = m;
    }

    /** A read waiting for its masks. */
    static final class MaskRead {
        final boolean waitForLatest;
        // the high watermark and the changes handed over when the read came, and the highest cut
        // served then: a read that waits gets no masks below it
        final long floor;
        final CompletableFuture<Answer> answer = new CompletableFuture<>();
        // the number of the replay the read waits for, or -1
        long replay = -1;
        // what the read waited for last, for its timing, and the answer if it waits too long
        volatile int waitingFor = -1;
        volatile String notReady = "Deletion vectors of the bucket are not ready.";
        // why a read that does not wait was answered as not ready at once, or null
        @Nullable volatile String notReadyCause;
        long applyNanos;
        long buildNanos;
        // time spent waiting for lake-position lookups; owner-confined until the answer
        // completes, the request thread reads it after
        long resolveWaitNanos;
        long lookupWaitStart = -1;

        MaskRead(boolean waitForLatest, long floor) {
            this.waitForLatest = waitForLatest;
            this.floor = floor;
        }
    }

    /** The answer to a read: its masks, their snapshot, and how they were found, for its timing. */
    static final class Answer {
        final DvSnapshot masks;
        final long snapshotId;
        @Nullable final String frontier;
        final long cutAgeNanos;
        final boolean cached;
        final long applyNanos;
        final long buildNanos;

        Answer(
                DvSnapshot masks,
                long snapshotId,
                @Nullable String frontier,
                long cutAgeNanos,
                boolean cached,
                long applyNanos,
                long buildNanos) {
            this.masks = masks;
            this.snapshotId = snapshotId;
            this.frontier = frontier;
            this.cutAgeNanos = cutAgeNanos;
            this.cached = cached;
            this.applyNanos = applyNanos;
            this.buildNanos = buildNanos;
        }
    }

    // ---- pins, fetches and releases, on the request thread -----------------------------------

    /**
     * Pins the view {@code pinId} of a union read for {@code bucket}; see {@link
     * DerivedDvManager#pin}.
     */
    DvPinnedCut pin(
            DerivedDvManager bucket, long pinId, boolean waitForLatest, @Nullable Long logFrom)
            throws IOException {
        DerivedDvPinnedCuts views = m.heapBudget.pinnedCuts();
        DvPinnedCut retried = views.pinned(bucket, pinId);
        if (retried != null) {
            return retried;
        }
        DvMaskRequestTiming timing = new DvMaskRequestTiming("pin", pinId);
        Throwable failure = null;
        try {
            // refused before building masks if the server pins its limit of views
            views.checkRoom(m.metrics);
            Answer a = read(timing, waitForLatest);
            if (logFrom != null) {
                // checked before the view is pinned, so a pin that asks for too much pins nothing
                DvPinnedCut.checkLogPageStart(
                        logFrom, a.masks.getSnapshotStartOffset(), a.masks.getLogEndOffset());
            }
            long pinStart = System.nanoTime();
            try {
                return views.pin(bucket, pinId, a.snapshotId, a.masks, m.metrics);
            } finally {
                timing.pinNanos = System.nanoTime() - pinStart;
            }
        } catch (Throwable t) {
            failure = t;
            throw t;
        } finally {
            timing.done(m.metrics, m.logName, () -> m.state.coveredSnapshotId, failure);
        }
    }

    /** The view {@code bucket} pinned under {@code pinId}; see {@link DerivedDvManager#pinned}. */
    DvPinnedCut pinned(DerivedDvManager bucket, long pinId) {
        DvPinnedCut view = m.heapBudget.pinnedCuts().pinned(bucket, pinId);
        if (view != null) {
            return view;
        }
        if (m.closed) {
            throw DerivedDvManager.closedError();
        }
        m.metrics.staleSnapshot();
        throw new StaleSnapshotException(
                String.format(
                        "The view %d of a union read is not kept by the leader of %s: it was"
                                + " released, expired, or pinned on another leader.",
                        pinId, m.logName));
    }

    /** Releases the view {@code bucket} pinned under {@code pinId}, if any. */
    void release(DerivedDvManager bucket, long pinId) {
        m.heapBudget.pinnedCuts().release(bucket, pinId);
    }

    /**
     * The masks of a pin, on the request thread. Only a pin that needs new masks, or must wait,
     * posts itself to the owner; the published state answers the others.
     */
    Answer read(DvMaskRequestTiming timing, boolean waitForLatest) throws IOException {
        long deadline = System.currentTimeMillis() + NOT_READY_WAIT_MS;
        DvState s = m.state;
        if (timing.coveredBefore == DvMaskRequestTiming.UNKNOWN) {
            timing.coveredBefore = s.coveredSnapshotId;
        }
        if (m.isClosed()) {
            throw DerivedDvManager.closedError();
        }
        long hw = m.highWatermark.getAsLong();
        long handedOver = m.handOff.appendedEnd();
        long floor = Math.max(handedOver >= 0 ? Math.min(hw, handedOver) : hw, m.servedCuts.get());
        MaskRead r = new MaskRead(waitForLatest, floor);
        Answer a;
        try {
            a = waitForLatest ? readyNow(s, r) : decideNow(s, r, hw);
            if (a == null) {
                a = ask(r, deadline, timing);
            }
        } finally {
            timing.notReadyCause = r.notReadyCause;
        }
        timing.applyNanos += a.applyNanos;
        timing.resolveWaitNanos += r.resolveWaitNanos;
        timing.buildNanos += a.buildNanos;
        timing.cached = a.cached;
        timing.frontier = a.frontier;
        timing.cutAgeNanos = a.cutAgeNanos;
        timing.snapshotId = a.snapshotId;
        timing.cut = a.masks.getLogEndOffset();
        timing.highWatermark = a.masks.getHighWatermark();
        return a;
    }

    /**
     * Serves a pin that waits from the published latest frontier if it reaches the pin's floor.
     * Null if it does not, or the cache is off.
     */
    @Nullable
    private Answer readyNow(DvState s, MaskRead r) {
        if (m.maskCacheNanos <= 0 || !DvReadPolicy.servesWaitingRead(s, r.floor)) {
            return null;
        }
        if (s.handOffFailuresTaken != m.handOff.failures()) {
            // a hand-off failed after the state was published: its frontier may be below that
            // write, which the owner answers once it dropped the change list
            return null;
        }
        m.frontiers.waitingReadCame(System.nanoTime());
        DvSnapshot masks = s.latest.masks;
        m.testHooks.beforeReadyServe();
        if (!m.servedCuts.tryServe(masks.getLogEndOffset())) {
            return null; // a read was served a higher cut meanwhile
        }
        return new Answer(masks, s.coveredSnapshotId, null, 0, true, 0, 0);
    }

    /**
     * Answers a pin that does not wait from the published state, as {@link DvReadPolicy} decides.
     * Null if the owner must build masks, or a higher cut was served meanwhile.
     */
    @Nullable
    private Answer decideNow(DvState s, MaskRead r, long hw) {
        long now = System.nanoTime();
        m.frontiers.readCame(now);
        long servedCut = m.servedCuts.get();
        DvReadPolicy.Answer answer = DvReadPolicy.noWait(s, servedCut, hw, now, m.maskCacheNanos);
        switch (answer.action) {
            case SERVE:
                DvSnapshot masks = answer.masks;
                if (!m.servedCuts.tryServe(masks.getLogEndOffset())) {
                    return null; // a read was served a higher cut meanwhile: the owner decides
                }
                start(s, answer, servedCut);
                if (masks.getLogEndOffset() < masks.getHighWatermark()) {
                    m.metrics.frontierServed();
                }
                return new Answer(
                        masks,
                        answer.snapshotId,
                        answer.frontier,
                        now - answer.builtAtNanos,
                        false,
                        0,
                        0);
            case NOT_READY:
                start(s, answer, servedCut);
                throw notReady(r, answer.notReadyCause, s.coveredSnapshotId);
            case CLOSED:
                throw DerivedDvManager.closedError();
            default:
                // BUILD: the owner answers
                return null;
        }
    }

    /**
     * Posts to the owner the recovery, replay or resolve an answer starts, and the drop of a kept
     * frontier below the served cut.
     */
    private void start(DvState s, DvReadPolicy.Answer a, long servedCut) {
        boolean dropKept = s.kept != null && s.kept.cut() < servedCut;
        if (!a.startRecovery && !a.startReplay && !a.startResolve && !dropKept) {
            return;
        }
        try {
            m.post(
                    () -> {
                        m.frontiers.dropKeptBelow(servedCut);
                        started(a);
                    });
        } catch (RejectedExecutionException e) {
            // the bucket closes: nothing to start
        }
    }

    /** Starts what a pin's answer asks to start; an owner step. */
    private void started(DvReadPolicy.Answer a) {
        if (m.isClosed()) {
            return;
        }
        if (a.startRecovery && !m.coversVersion()) {
            m.work.recoverIfIdle();
        }
        if (a.startReplay && m.coversVersion()) {
            m.rebuild.scheduleReplay(m.coveredSnapshotId);
        }
        if (a.startResolve) {
            m.maskState.scheduleResolve();
        }
    }

    /** The not-ready answer to a pin that does not wait, for {@code cause}. */
    private static DeletionVectorsNotReadyException notReady(
            MaskRead r, String cause, long coveredSnapshotId) {
        r.notReadyCause = cause;
        return new DeletionVectorsNotReadyException(
                String.format(
                        "Deletion vectors of the bucket cover lake snapshot %d and have no complete"
                                + " view to pin now (%s); retry later.",
                        coveredSnapshotId, cause));
    }

    /** Posts {@code r} to the owner and waits for its answer, at most until {@code deadline}. */
    private Answer ask(MaskRead r, long deadline, DvMaskRequestTiming timing) throws IOException {
        long waitStart = System.nanoTime();
        try {
            m.post(() -> arrive(r));
        } catch (RejectedExecutionException e) {
            throw DerivedDvManager.closedError();
        }
        try {
            try {
                return r.answer.get(
                        Math.max(1, deadline - System.currentTimeMillis()), TimeUnit.MILLISECONDS);
            } catch (ExecutionException e) {
                throw rethrow(e.getCause());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                r.answer.cancel(false);
                throw new InterruptedIOException("Interrupted while waiting for deletion vectors");
            } catch (TimeoutException e) {
                r.answer.completeExceptionally(new DeletionVectorsNotReadyException(r.notReady));
                return join(r);
            }
        } finally {
            if (r.waitingFor >= 0) {
                timing.waited(r.waitingFor, System.nanoTime() - waitStart);
            }
        }
    }

    private static Answer join(MaskRead r) throws IOException {
        try {
            return r.answer.get();
        } catch (ExecutionException e) {
            throw rethrow(e.getCause());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            r.answer.cancel(false);
            throw new InterruptedIOException("Interrupted while waiting for deletion vectors");
        }
    }

    private static IOException rethrow(Throwable cause) {
        if (cause instanceof RuntimeException) {
            throw (RuntimeException) cause;
        }
        if (cause instanceof Error) {
            throw (Error) cause;
        }
        if (cause instanceof IOException) {
            return (IOException) cause;
        }
        return new IOException(cause);
    }

    // ---- the owner ------------------------------------------------------------------------------

    /** A read came; an owner step. */
    private void arrive(MaskRead r) {
        m.drain.drainHandOff();
        if (!evaluate(r)) {
            waiting.add(r);
        }
    }

    /** Evaluates the waiting reads again, after a step that changed the state; an owner step. */
    void evaluateWaiting() {
        if (waiting.isEmpty()) {
            return;
        }
        m.drain.drainHandOff();
        for (Iterator<MaskRead> it = waiting.iterator(); it.hasNext(); ) {
            if (evaluate(it.next())) {
                it.remove();
            }
        }
    }

    /** Fails the waiting reads as the bucket closes; an owner step. */
    void closed() {
        for (MaskRead r : waiting) {
            r.answer.completeExceptionally(DerivedDvManager.closedError());
        }
        waiting.clear();
    }

    /** Answers {@code r} if it can be answered now; an owner step. */
    private boolean evaluate(MaskRead r) {
        if (r.answer.isDone()) {
            return true;
        }
        try {
            Answer a = r.waitForLatest ? waiting(r) : notWaiting(r);
            if (a == null) {
                return false;
            }
            endLookupWait(r);
            r.answer.complete(a);
        } catch (Exception e) {
            r.answer.completeExceptionally(e);
        }
        return true;
    }

    // what untilServable answers when the bucket can serve the read now
    private static final Answer SERVABLE =
            new Answer(
                    new DvSnapshot(Collections.emptyMap(), null, -1, -1), -1, null, 0, false, 0, 0);

    /** Keeps {@code r} waiting for the lake-position lookups pending; returns null. */
    @Nullable
    private Answer waitForLookups(MaskRead r) {
        if (r.lookupWaitStart < 0) {
            r.lookupWaitStart = System.nanoTime();
        }
        return waitFor(r, DvMaskRequestTiming.DERIVE, lookingUp());
    }

    /** Ends the wait of {@code r} for lookups, if it waits for them. */
    private static void endLookupWait(MaskRead r) {
        if (r.lookupWaitStart >= 0) {
            r.resolveWaitNanos += System.nanoTime() - r.lookupWaitStart;
            r.lookupWaitStart = -1;
        }
    }

    /** Keeps {@code r} waiting for {@code what}; returns null. */
    @Nullable
    private static Answer waitFor(MaskRead r, int what, String notReady) {
        r.waitingFor = what;
        r.notReady = notReady;
        return null;
    }

    /** One evaluation of a pin that waits; an owner step. Returns null to keep it waiting. */
    @Nullable
    private Answer waiting(MaskRead r) throws IOException {
        m.frontiers.waitingReadCame(System.nanoTime());
        Answer servable = untilServable(r);
        if (servable != SERVABLE) {
            return servable;
        }
        DvState state = m.buildState();
        long covered = m.coveredSnapshotId;
        if (m.maskCacheNanos > 0 && DvReadPolicy.servesWaitingRead(state, r.floor)) {
            DvSnapshot masks = state.latest.masks;
            if (m.servedCuts.tryServe(masks.getLogEndOffset())) {
                return new Answer(masks, covered, null, 0, true, r.applyNanos, r.buildNanos);
            }
        }
        if (m.inFlight > 0) {
            // a lookup runs; its positions reach the masks in a step
            return waitForLookups(r);
        }
        long hw = m.servableHighWatermark();
        r.applyNanos += m.maskState.applyUpTo(hw);
        if (m.maskState.tailFailure != null) {
            // the change list's disk failed while applying
            return waiting(r);
        }
        if (m.maskState.tail.hasBelow(hw)) {
            // a chunk a step, and none during a build
            return waitFor(r, DvMaskRequestTiming.DERIVE, lookingUp());
        }
        if (!m.maskState.unresolved.isEmpty()) {
            m.maskState.scheduleResolve(0);
            return waitForLookups(r);
        }
        endLookupWait(r);
        // The masks go no lower than the read's floor, nor than a cut served since it came: a
        // takeover handed out meanwhile may have raised it above the changes handed over.
        long floor = Math.max(r.floor, m.servedCuts.get());
        if (hw < floor) {
            return belowServedCut(r, floor, hw);
        }
        DvFrontier latest = m.frontiers.latest();
        if (latest != null && latest.cut() >= hw && m.servedCuts.tryServe(latest.cut())) {
            // built at this cut already, as by a build that took more than one step
            return new Answer(latest.masks, covered, null, 0, false, r.applyNanos, r.buildNanos);
        }
        long buildStart = System.nanoTime();
        DvSnapshot masks = m.maskState.buildMasks(hw);
        r.buildNanos += System.nanoTime() - buildStart;
        if (masks == null) {
            // the build goes on in the steps after this one
            return waitFor(r, DvMaskRequestTiming.DERIVE, lookingUp());
        }
        if (!m.servedCuts.tryServe(hw)) {
            // a cut above was served meanwhile: the read waits for masks up to it
            return belowServedCut(r, m.servedCuts.get(), hw);
        }
        return new Answer(masks, covered, null, 0, false, r.applyNanos, r.buildNanos);
    }

    /**
     * Keeps {@code r} waiting while the changes handed over end at {@code hw}, below {@code floor},
     * as right after a takeover.
     */
    @Nullable
    private Answer belowServedCut(MaskRead r, long floor, long hw) {
        scheduleRecheck();
        return waitFor(
                r,
                DvMaskRequestTiming.DERIVE,
                String.format(
                        "Deletion vectors of lake snapshot %d served masks up to offset %d;"
                                + " the changes are handed over up to offset %d.",
                        m.coveredSnapshotId, floor, hw));
    }

    /**
     * Whether the bucket can answer {@code r} now: returns {@link #SERVABLE} if it can, else keeps
     * the read waiting (null) or throws its answer. Starts the recovery or replay the read needs.
     * An owner step.
     */
    @Nullable
    private Answer untilServable(MaskRead r) throws IOException {
        if (m.closed) {
            throw DerivedDvManager.closedError();
        }
        if (m.recoverySource == null) {
            // A new leader that has not started recovering yet covers nothing so far, not even
            // the empty lake: its change list does not hold the log before its takeover.
            throw new DeletionVectorsNotReadyException(
                    "Deletion vectors of this bucket are not recovered yet.");
        }
        if (!m.coversVersion()) {
            // a new leader rebuilds; a recovery that failed is tried again
            m.work.recoverIfIdle();
            return waitFor(
                    r,
                    DvMaskRequestTiming.MOVE,
                    "Deletion vectors of this bucket are rebuilding and cover no lake snapshot"
                            + " yet.");
        }
        if (!r.waitForLatest) {
            return SERVABLE;
        }
        if (m.maskState.tailMissing()) {
            String corruptRowTtl = m.rowTtlGuard.corruption(m.snapshotStartOffset);
            if (corruptRowTtl != null) {
                // no replay serves masks until a round moves the readable offset on
                throw new DeletionVectorsNotReadyException(corruptRowTtl);
            }
            if (m.rebuild.overflowRetryPending()) {
                // the owner fell behind its writes: replayed after a backoff
                throw new DeletionVectorsNotReadyException(
                        String.format(
                                "Deletion vectors of lake snapshot %d fell behind the writes and"
                                        + " dropped their change list; it is replayed from offset"
                                        + " %d after a backoff.",
                                m.coveredSnapshotId, m.snapshotStartOffset));
            }
            if (m.rebuild.diskRetryPending()) {
                // the local disk failed: retried after a backoff
                throw new DeletionVectorsNotReadyException(
                        String.format(
                                "Deletion vectors of lake snapshot %d could not keep their"
                                        + " change list on disk (%s); it is replayed again.",
                                m.coveredSnapshotId, m.maskState.tailFailure.getCause()));
            }
            Exception lastReplayFailure = m.rebuild.lastReplayFailure;
            if (r.replay >= 0
                    && m.rebuild.lastFailedReplay >= r.replay
                    && lastReplayFailure != null) {
                if (DvOwner.isDiskFailure(lastReplayFailure)) {
                    throw new DeletionVectorsNotReadyException(
                            String.format(
                                    "Deletion vectors of lake snapshot %d could not keep their"
                                            + " change list on disk (%s); it is replayed again.",
                                    m.coveredSnapshotId, lastReplayFailure));
                }
                // the replay this read waited for failed
                throw new IOException(
                        String.format(
                                "The log of snapshot %d from offset %d is not replayed, so no deletion"
                                        + " vector masks are served",
                                m.coveredSnapshotId, m.snapshotStartOffset),
                        lastReplayFailure);
            }
            if (r.replay < 0) {
                r.replay = m.rebuild.scheduleReplay(m.coveredSnapshotId);
            }
            return waitFor(
                    r,
                    DvMaskRequestTiming.REPLAY,
                    String.format(
                            "Deletion vectors of lake snapshot %d are replaying the log from"
                                    + " offset %d.",
                            m.coveredSnapshotId, m.snapshotStartOffset));
        }
        if (m.maskState.fullResolvePending) {
            m.maskState.scheduleFullResolve();
            return waitFor(r, DvMaskRequestTiming.DERIVE, lookingUp());
        }
        if (m.maskState.targetedPending) {
            return waitFor(r, DvMaskRequestTiming.DERIVE, lookingUp());
        }
        return SERVABLE;
    }

    private String lookingUp() {
        return String.format(
                "Deletion vectors of lake snapshot %d are applying %d changes and looking up the"
                        + " lake positions of %d changed keys from offset %d.",
                m.coveredSnapshotId,
                m.maskState.tail.queue.size(),
                m.maskState.unresolved.size(),
                m.snapshotStartOffset);
    }

    /** One evaluation of a pin that does not wait; an owner step. Null keeps it waiting. */
    @Nullable
    private Answer notWaiting(MaskRead r) throws IOException {
        long now = System.nanoTime();
        m.frontiers.readCame(now);
        long servedCut = m.servedCuts.get();
        m.frontiers.dropKeptBelow(servedCut);
        long hw = m.highWatermark.getAsLong();
        DvState state = m.buildState();
        DvReadPolicy.Answer answer =
                DvReadPolicy.noWait(state, servedCut, hw, now, m.maskCacheNanos);
        started(answer);
        switch (answer.action) {
            case SERVE:
                DvSnapshot masks = answer.masks;
                if (!m.servedCuts.tryServe(masks.getLogEndOffset())) {
                    return notWaiting(r); // a read served a higher cut meanwhile
                }
                if (masks.getLogEndOffset() < masks.getHighWatermark()) {
                    m.metrics.frontierServed();
                }
                return new Answer(
                        masks,
                        answer.snapshotId,
                        answer.frontier,
                        now - answer.builtAtNanos,
                        false,
                        r.applyNanos,
                        r.buildNanos);
            case NOT_READY:
                throw notReady(r, answer.notReadyCause, m.coveredSnapshotId);
            case CLOSED:
                throw DerivedDvManager.closedError();
            case BUILD:
                Answer built = buildFrontier(r, servedCut);
                // or the build goes on in the steps after this one
                return built != null ? built : waitFor(r, DvMaskRequestTiming.DERIVE, lookingUp());
            default:
                throw new IllegalStateException("Unknown deletion vector read answer " + answer);
        }
    }

    /**
     * Builds the masks of a pin that does not wait up to the first queued change that needs a
     * lookup, or the high watermark if none does. Not ready if that cut is below the highest cut
     * served. Null if applying failed or the build takes more steps. An owner step.
     */
    @Nullable
    private Answer buildFrontier(MaskRead r, long servedCut) throws IOException {
        long covered = m.coveredSnapshotId;
        long hw = m.servableHighWatermark();
        long cut = hw;
        if (covered >= 0) {
            // the queue holds no change below the applied cut
            cut =
                    Math.max(
                            m.maskState.tail.firstLakeChangeBelow(hw, m.snapshotStartOffset),
                            m.maskState.appliedCut);
            cut = Math.max(Math.min(cut, hw), m.snapshotStartOffset);
        }
        if (cut < servedCut) {
            m.maskState.scheduleResolve(0);
            throw notReady(r, "lookups", covered);
        }
        DvFrontier latest = m.frontiers.latest();
        if (latest != null && latest.cut() >= cut && m.servedCuts.tryServe(latest.cut())) {
            // built at this cut already, as by a build that took more than one step
            return new Answer(
                    latest.at(hw), covered, "ready", 0, false, r.applyNanos, r.buildNanos);
        }
        r.applyNanos += m.maskState.applyUpTo(cut);
        if (m.maskState.tailFailure != null || m.maskState.tail.hasBelow(cut)) {
            return null;
        }
        long buildStart = System.nanoTime();
        DvSnapshot masks = m.maskState.buildMasks(cut);
        r.buildNanos += System.nanoTime() - buildStart;
        if (masks == null || !m.servedCuts.tryServe(cut)) {
            return null;
        }
        String frontier = cut < hw ? "partial" : null;
        if (frontier != null && masks.getLogEndOffset() < masks.getHighWatermark()) {
            m.metrics.frontierServed();
        }
        return new Answer(masks, covered, frontier, 0, false, r.applyNanos, r.buildNanos);
    }

    /** Evaluates the waiting reads again a moment later, as the high watermark moves. */
    private void scheduleRecheck() {
        if (recheckScheduled) {
            return;
        }
        recheckScheduled = true;
        try {
            m.runtime
                    .scheduler()
                    .schedule(
                            () -> m.post(() -> recheckScheduled = false),
                            HW_RECHECK_MS,
                            TimeUnit.MILLISECONDS);
        } catch (RejectedExecutionException e) {
            recheckScheduled = false;
        }
    }
}
