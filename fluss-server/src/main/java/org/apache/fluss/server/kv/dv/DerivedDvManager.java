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

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.exception.DeletionVectorsNotReadyException;
import org.apache.fluss.exception.InvalidRequestException;
import org.apache.fluss.exception.NotLeaderOrFollowerException;
import org.apache.fluss.exception.StaleSnapshotException;
import org.apache.fluss.lake.dv.index.PositionIndexStore;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.server.kv.RowTtlFilterClock;
import org.apache.fluss.server.kv.snapshot.CompletedSnapshot;
import org.apache.fluss.server.kv.snapshot.DvChangeListCheckpoints;
import org.apache.fluss.server.kv.snapshot.RowTtlFilterState;
import org.apache.fluss.utils.clock.Clock;

import javax.annotation.Nullable;

import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/**
 * Keeps the deletion vector state of a primary key bucket on its leader and derives the masks of
 * union reads from it.
 *
 * <p>The state covers one registered lake snapshot: its index, from primary key to the file and row
 * position of the key's live row ({@link DvVersion}), and the change list after its readable offset
 * ({@link DvChangeList}). Each change names the version it supersedes, the log offset its KV value
 * carries. A read's log mask is the versions in the change list a later change superseded; its lake
 * mask is the snapshot positions of the keys whose superseded version is in the snapshot. Both go
 * up to the high watermark. The change list lives in the bucket's RocksDB, so masks are served
 * however far tiering lags.
 *
 * <p>A {@link DvOwner} runs every transition. A new leader rebuilds the state from the published
 * chain and the log ({@link DvLoad.FullLoad}), then switches to newer snapshots by applying their
 * index changes ({@link DvLoad.SwitchLoad}). A tiering round on a snapshot the bucket moved past
 * gets a {@link StaleSnapshotException} and plans again.
 *
 * <p>Requests never catch up, rebuild or replay the log on their own thread: they start the work in
 * the background and, unless it is done within a short wait, get a {@link
 * DeletionVectorsNotReadyException} and retry.
 *
 * <p>A union read's planner pins one view per bucket ({@link #pin}), frozen in {@link
 * DerivedDvPinnedCuts}, so all its workers read the lake and the log as of one offset while the
 * bucket's masks move on.
 *
 * <p>Some names call a switch a move, and the change list the tail.
 */
@Internal
public class DerivedDvManager implements Closeable {

    // the bucket's state and the steps that change it
    private final DvOwner owner;
    // the heap of the row TTL filter's tracker, in the budget; null without row TTL
    @Nullable private volatile DerivedDvHeapBudget.Owner rowTtlHeap;
    // the deletes and log masks of tiering rounds, on the request thread
    private volatile DvRoundReads rounds;

    /**
     * Creates the manager of a bucket's state in {@code dvRocksDB}, which {@link #close} closes.
     * Its background work runs on the tablet server's {@code runtime}.
     */
    public DerivedDvManager(
            DvRocksDB dvRocksDB,
            LongSupplier highWatermark,
            DerivedDvMetrics metrics,
            DerivedDvHeapBudget heapBudget,
            DerivedDvRuntime runtime) {
        this(
                dvRocksDB,
                highWatermark,
                metrics,
                heapBudget,
                runtime,
                runtime.bucketState(),
                DvTestHooks.NONE);
    }

    /** As above, with the owner's steps run by {@code stateExecutor}, and {@code testHooks}. */
    @VisibleForTesting
    DerivedDvManager(
            DvRocksDB dvRocksDB,
            LongSupplier highWatermark,
            DerivedDvMetrics metrics,
            DerivedDvHeapBudget heapBudget,
            DerivedDvRuntime runtime,
            Executor stateExecutor,
            DvTestHooks testHooks) {
        runtime.bucketCreated();
        this.owner =
                new DvOwner(
                        dvRocksDB,
                        highWatermark,
                        metrics,
                        heapBudget,
                        runtime,
                        stateExecutor,
                        testHooks);
        this.rounds = new DvRoundReads(owner);
    }

    /** The most keys one lookup of lake positions takes. */
    @VisibleForTesting static final int RESOLVE_CHUNK = DvOwner.RESOLVE_CHUNK;

    @VisibleForTesting
    DvState state() {
        return owner.state;
    }

    @VisibleForTesting
    int leasesHeld() {
        return owner.leases.held();
    }

    @VisibleForTesting
    DvRocksDB db() {
        return owner.db;
    }

    /** Frees what the tablet server's heap budget may ask this bucket to free. */
    @VisibleForTesting
    boolean shedForBudget() {
        return owner.shedForBudget();
    }

    /**
     * Marks the table as one with row TTL; before the first recovery. Its cleanup removes values
     * without a change in the log, so a replayed insert supersedes the key's last version, like the
     * write path's insert (see {@code KvWriteProcessor}). The bucket caps {@code filterClock} so no
     * version expires before it is tiered ({@link DvRowTtlGuard}).
     */
    public void useRowTtl(Duration ttl, RowTtlFilterClock filterClock) {
        filterClock.setLogName(owner.logName);
        // the tracker frees nothing on request: its slices are bounded
        DerivedDvHeapBudget.Owner tracker = () -> false;
        rowTtlHeap = tracker;
        filterClock.setHeapListener(bytes -> owner.heapBudget.update(tracker, bytes, 0));
        owner.useRowTtl(ttl.toMillis(), filterClock);
    }

    /** As {@link #useRowTtl(Duration, RowTtlFilterClock)}, with a filter of its own. */
    @VisibleForTesting
    public void useRowTtl(Duration ttl, Clock clock) {
        useRowTtl(ttl, new RowTtlFilterClock(clock, ttl.toMillis()));
    }

    /**
     * As {@link #useRowTtl(Duration, Clock)} for the replay, without the guard for expired
     * versions.
     */
    @VisibleForTesting
    void useRowTtl() {
        owner.useRowTtl(-1, null);
    }

    /** The time of the KV's TTL filter, or null without row TTL. */
    @Nullable
    public RowTtlFilterClock rowTtlFilterClock() {
        return owner.rowTtlGuard.filterClock();
    }

    /**
     * Starts the TTL filter of a KV restored from a snapshot at {@code snapshotOffset} from what
     * the snapshot saved of it, or from nothing, which is corruption ({@link
     * DvRowTtlGuard#restored}). Before the bucket's recovery.
     */
    public void restoredRowTtlFilter(long snapshotOffset, @Nullable RowTtlFilterState saved) {
        owner.rowTtlGuard.restored(snapshotOffset, saved);
    }

    /** Names the bucket in the lines that log mask requests, moves and rebuilds. */
    public void setLogContext(TablePath tablePath, TableBucket bucket) {
        Long partitionId = bucket.getPartitionId();
        owner.setLogName(
                "table="
                        + tablePath
                        + " partition="
                        + (partitionId == null ? "-" : partitionId)
                        + " bucket="
                        + bucket.getBucket());
        RowTtlFilterClock filterClock = owner.rowTtlGuard.filterClock();
        if (filterClock != null) {
            filterClock.setLogName(owner.logName);
        }
    }

    /** How the bucket is named in log lines. */
    public String logName() {
        return owner.logName;
    }

    /**
     * The change-list checkpoint's fields of the last rebuild's log line, empty before the first
     * rebuild installed its change list.
     */
    @VisibleForTesting
    public String lastRebuildCheckpointFields() {
        return owner.lastRebuildCheckpointFields;
    }

    /** Checkpoints the index after at most {@code changes} index changes. */
    @VisibleForTesting
    void setMaxIndexChangesBetweenCheckpoints(int changes) {
        owner.index.maxChangesBetweenCheckpoints = changes;
    }

    /** How long a KV snapshot waits for the change list below its offset. */
    @VisibleForTesting
    void setChangeListPrepareWaitMillis(long millis) {
        owner.changeListExport.prepareWaitMs = millis;
    }

    /** How long a KV snapshot waits for its change list after its KV files. */
    @VisibleForTesting
    void setChangeListAttachWaitMillis(long millis) {
        owner.changeListExport.attachWaitMs = millis;
    }

    /**
     * The pool of the async phase of the bucket's KV snapshots, which waits for the change list
     * ({@link #changeListCheckpoints}); separate, so KV snapshots of other tables never wait on it.
     */
    public ExecutorService kvSnapshotWorker() {
        return owner.runtime.kvSnapshots();
    }

    /**
     * Saves the bucket's change list with its KV snapshots from now on ({@link
     * DvOwnerChangeListExport}). {@code restored} is the KV snapshot the leader restored, or null:
     * the first change list reuses the files of its change list that the bucket still has.
     */
    public DvChangeListCheckpoints changeListCheckpoints(@Nullable CompletedSnapshot restored) {
        return owner.changeListExport.start(restored);
    }

    /**
     * Hands over the key changes of a KV batch whose changelog was appended; {@code entries} may be
     * empty. The owner applies them once the high watermark passes them.
     *
     * @param entries the batch's changes, which the hand-off keeps: the caller does not change the
     *     list afterwards
     * @param logEnd the log end offset after the batch, or -1 if not known
     */
    public void handleChangelogSynced(List<DvEntry> entries, long logEnd) {
        owner.drain.handOver(entries, logEnd);
    }

    /**
     * Drops the change list after the write path failed to hand over an appended batch's changes;
     * it is replayed from the log before masks are served again.
     */
    public void handOffFailed(Throwable cause) {
        owner.drain.handOffFailed(cause);
    }

    /** Durable data the derived state is rebuilt and advanced from. */
    public interface RecoverySource {
        /**
         * {snapshotId, readable offset of this bucket} of the latest readable snapshot, or null.
         */
        @Nullable
        long[] readableSnapshot() throws Exception;

        /**
         * Returns this bucket's readable offset in a lake snapshot, where its log tail starts, or
         * null if the snapshot is not registered as readable. A lake snapshot is readable at its
         * tiered offsets.
         */
        @Nullable
        Long snapshotOffset(long snapshotId) throws Exception;

        /**
         * Returns the registered position-index changes in commit order, as the registrations of
         * the snapshot a plan read have them.
         */
        List<PositionIndexStore.ChainEntry> chain() throws Exception;

        /** Downloads this bucket's index part of a change into fresh files; throws if gone. */
        PositionIndexStore.BucketData readChange(PositionIndexStore.ChainEntry entry)
                throws Exception;

        /**
         * Replays the log from {@code fromOffset} to {@code toOffset} or the log end, whichever
         * comes first, in whole record batches of (key, record offset, version or -1). Returns the
         * offset after the last replayed batch, where a later replay continues.
         */
        long replayLog(long fromOffset, long toOffset, ChangeConsumer consumer) throws Exception;

        /** The current end offset of the local log. */
        long logEndOffset();

        /**
         * This bucket's newest complete checkpoint at or before chain index upTo, or null; found
         * without listing the store.
         */
        @Nullable
        PositionIndexStore.Checkpoint latestCheckpoint(
                List<PositionIndexStore.ChainEntry> chain, int upTo) throws Exception;

        /** Downloads a checkpoint: its SST (none for an empty index) and file ids. */
        PositionIndexStore.BucketData readCheckpoint(PositionIndexStore.Checkpoint cp)
                throws Exception;

        /** Publishes this bucket's full index covering {@code snapshotId}. */
        void uploadCheckpoint(
                long snapshotId, @Nullable String localSst, Map<Integer, String> fileDict)
                throws Exception;

        /** The change list the new leader restored with its KV snapshot, or null. */
        @Nullable
        default DvRestoredChangeList restoredChangeList() {
            return null;
        }
    }

    /** Receives one replayed change. */
    public interface ChangeConsumer {
        /**
         * Receives one replayed change; {@code insert} is set if the change inserted the key, which
         * had no live version before it.
         */
        void accept(byte[] key, long recordOffset, long versionOffset, boolean insert);
    }

    /**
     * Rebuilds a new leader's derived state in the background; {@code limiter} bounds the buckets
     * that rebuild at once. Union reads and tiering rounds are answered as not ready until it is
     * done. Returns once the bucket took the leadership over.
     */
    public void recoverInBackground(RecoverySource src, DerivedDvRebuildLimiter limiter) {
        expireRestoredView(src);
        owner.work.recover(src, limiter);
    }

    /**
     * Releases the restored KV's view once no load used it for a while, to free its disk. The check
     * re-arms until the view is gone; on shutdown it is dropped and the bucket's close releases it.
     */
    private void expireRestoredView(RecoverySource src) {
        DvRestoredChangeList restored = src.restoredChangeList();
        if (restored != null) {
            scheduleViewExpiry(restored, DvRestoredChangeList.VIEW_MAX_AGE_MS);
        }
    }

    private void scheduleViewExpiry(DvRestoredChangeList restored, long delayMs) {
        try {
            owner.runtime.executeAfter(
                    delayMs,
                    owner.runtime.changeLists(),
                    () -> {
                        long now = System.currentTimeMillis();
                        restored.expireIfDue(now);
                        long next = restored.nextExpiryCheckMs(now);
                        if (next >= 0 && !owner.closed) {
                            scheduleViewExpiry(restored, next);
                        }
                    },
                    () -> {
                        // the server shuts down; the bucket's close releases the view
                    });
        } catch (RejectedExecutionException e) {
            // the server shuts down; the bucket's close releases the view
        }
    }

    /**
     * Rebuilds the derived state on a new leader and waits for it: applies the published chain up
     * to the readable snapshot and replays the log from the snapshot's readable offset. With
     * nothing readable, covers the empty lake and replays the log in the background.
     */
    public void recover(RecoverySource src) throws Exception {
        await(owner.work.recover(src));
    }

    /** Waits for an owner's work, rethrowing its failure. */
    private static boolean await(CompletableFuture<Boolean> done) throws Exception {
        try {
            return done.get();
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof Exception) {
                throw (Exception) cause;
            }
            if (cause instanceof Error) {
                throw (Error) cause;
            }
            throw e;
        }
    }

    /**
     * Stops background work and closes the DV RocksDB once no job holds a lease ({@link
     * DvDbLeases}). If a job outlives the wait, the last one closes it, so it never closes under an
     * iterator or snapshot. {@link #dbClosed} completes then: the RocksDB shares the tablet
     * server's block cache and write buffer manager, which must outlive it.
     */
    @Override
    public void close() {
        owner.faults.close(this);
        DerivedDvHeapBudget.Owner heap = rowTtlHeap;
        if (heap != null) {
            owner.heapBudget.remove(heap);
        }
    }

    /**
     * Completes once the DV RocksDB is closed, by {@link #close} or by the last background user
     * after it.
     */
    public CompletableFuture<Void> dbClosed() {
        return owner.leases.dbClosed();
    }

    /**
     * The error for a request to a bucket whose leader closed while the request waited or read: a
     * new leader serves the bucket, which the client looks up.
     */
    static NotLeaderOrFollowerException closedError() {
        return new NotLeaderOrFollowerException(
                "The deletion vectors of the bucket closed, as this server is no longer its"
                        + " leader.");
    }

    /** Starts a background catch-up to a newly registered snapshot. */
    public void advanceAsync(long snapshotId) {
        owner.post(() -> owner.registered(snapshotId));
    }

    /**
     * Advances to {@code snapshotId} from the published index chain if it is newer than the covered
     * one, and waits for it. Returns whether {@code snapshotId} is covered now.
     */
    public boolean ensureCovered(long snapshotId) throws Exception {
        return await(owner.work.reach(snapshotId, -1));
    }

    /**
     * Pins the view {@code pinId} of a union read: the masks of a lake snapshot from its readable
     * offset up to a log offset, frozen, which the read's workers fetch ({@link #pinned}) while the
     * bucket's masks move on. Pins of the same masks share them; a retry's pin under a kept id gets
     * that view again.
     *
     * <p>If {@code waitForLatest}, the view is of the covered snapshot up to the high watermark, or
     * the highest cut served if higher, and the pin waits a short while for lookups. Otherwise it
     * is the newest complete view, without a wait: the last masks built with no lookup pending, the
     * lake snapshot alone right after a switch, or the masks kept from the snapshot before.
     *
     * @param logFrom where the log mask page the pin asks for starts, null if it asks for none
     * @throws DeletionVectorsNotReadyException while the bucket rebuilds, replays its change list
     *     or looks up lake positions for longer than the pin waits, or if the views pinned on this
     *     tablet server take their share of its memory
     * @throws InvalidRequestException if a new view would not hold {@code logFrom}; nothing is
     *     pinned then
     */
    public DvPinnedCut pin(long pinId, boolean waitForLatest, @Nullable Long logFrom)
            throws IOException {
        return owner.maskReads.pin(this, pinId, waitForLatest, logFrom);
    }

    /**
     * Returns and renews the view {@code pinId} a union read pinned on this bucket. It never pins
     * one.
     *
     * @throws StaleSnapshotException if the bucket does not keep the view: it was released or
     *     expired, or pinned on another leader
     */
    public DvPinnedCut pinned(long pinId) {
        return owner.maskReads.pinned(this, pinId);
    }

    /** Releases the view {@code pinId} a union read pinned on this bucket, if it keeps it. */
    public void release(long pinId) {
        owner.maskReads.release(this, pinId);
    }

    /** How long this tablet server keeps a view after the last request that named it, in ms. */
    public long viewIdleTimeoutMillis() {
        return owner.heapBudget.pinnedCuts().idleTimeoutMillis();
    }

    /** The cuts union reads pinned on this bucket. */
    @VisibleForTesting
    public int pinnedCutCount() {
        return owner.heapBudget.pinnedCuts().count(this);
    }

    /** Whether the bucket's leader closed. */
    boolean isClosed() {
        return owner.isClosed();
    }

    /** The cut of the ready masks kept from the mask state before, or -1. */
    @VisibleForTesting
    long previousReadyCut() {
        DvFrontier kept = owner.frontiers.kept();
        return kept == null ? -1 : kept.cut();
    }

    /**
     * A part of the deletes of a tiering round on {@code snapshotId} ending at {@code endOffset},
     * from {@code fromOffset}, or the readable offset if null: per lake file, the positions of the
     * rows whose keys changed in the log since the readable offset. The next part starts at {@link
     * DvRoundDeletes#nextOffset}. A newer registered snapshot is caught up to meanwhile.
     *
     * @throws DeletionVectorsNotReadyException while the bucket switches to the snapshot, replays
     *     its change list, or has not applied the changes below the round's end
     * @throws StaleSnapshotException if the bucket does not cover {@code snapshotId} and will not
     */
    public DvRoundDeletes roundDeletes(long snapshotId, @Nullable Long fromOffset, long endOffset)
            throws IOException, StaleSnapshotException {
        return rounds.deletes(snapshotId, fromOffset, endOffset);
    }

    /**
     * A part of the log mask of a tiering round on {@code snapshotId} ending at {@code endOffset},
     * from {@code fromOffset}, or the readable offset if null: the offsets whose versions a change
     * below the round's end supersedes, as far as the part's changes name them. The next part
     * starts at {@link DvRoundMask#nextOffset}. Waits and fails as {@link #roundDeletes}.
     */
    public DvRoundMask roundMask(long snapshotId, @Nullable Long fromOffset, long endOffset)
            throws IOException, StaleSnapshotException {
        return rounds.mask(snapshotId, fromOffset, endOffset);
    }

    /**
     * Makes a part of a round's deletes look up at most {@code lakeKeys} keys, a part of a round
     * read at most {@code changes} changes, and a part of a round's mask stop at about {@code
     * maskBytes} serialized bytes.
     */
    @VisibleForTesting
    void setRoundPartSize(int lakeKeys, int changes, int maskBytes) {
        rounds = new DvRoundReads(owner, lakeKeys, changes, maskBytes);
    }

    /**
     * Makes a part of a round's deletes look up at most {@code lakeKeys} keys and read at most
     * {@code changes} changes.
     */
    @VisibleForTesting
    void setRoundDeletePartSize(int lakeKeys, int changes) {
        setRoundPartSize(lakeKeys, changes, DvRoundReads.PART_MASK_BYTES);
    }

    /** Returns the lake snapshot this bucket covers, or -1 for the empty lake. */
    public long getReadableSnapshotId() {
        return owner.state.coveredSnapshotId;
    }

    /**
     * Returns the first log offset this bucket's state needs, which log retention keeps: the
     * covered snapshot's readable offset, or an earlier one a pinned cut or the kept masks still
     * read; 0 for the empty lake and until a rebuild covers a snapshot. Reads only volatile fields
     * and the published state, so the remote log task never waits for the owner.
     */
    public long logRetainOffset() {
        return owner.logRetainOffset(this);
    }

    /** Raises the highest cut served to union reads, as a takeover does. */
    @VisibleForTesting
    void raiseServedCut(long cut) {
        owner.servedCuts.raise(cut);
    }

    @VisibleForTesting
    void setCheckpointJitterMillis(long millis) {
        owner.index.checkpointJitterMs = millis;
    }

    /** Delays the start of checkpoints on {@code timer} instead of the server's scheduler. */
    @VisibleForTesting
    void useCheckpointTimer(ScheduledExecutorService timer) {
        owner.index.checkpointTimer = timer;
    }

    /** Whether lake positions are looked up, or keys wait for a lookup. */
    @VisibleForTesting
    boolean resolving() {
        boolean[] resolving = new boolean[1];
        onOwner(() -> resolving[0] = owner.inFlight > 0 || !owner.maskState.unresolved.isEmpty());
        return resolving[0];
    }

    @VisibleForTesting
    DvTestHooks testHooks() {
        return owner.testHooks;
    }

    /** How long {@link #close} waits for the background users of the RocksDB. */
    @VisibleForTesting
    void setCloseWaitMillis(long millis) {
        owner.closeWaitMs = millis;
    }

    /** Makes replays keep their map of last versions on disk from the start. */
    @VisibleForTesting
    void setSpillReplayVersions(boolean spill) {
        owner.rebuild.spillReplayVersions = spill;
    }

    /** When off, a move looks up every lake key again instead of the keys it changed. */
    @VisibleForTesting
    void setTargetedMoves(boolean targeted) {
        owner.targetedSwitches = targeted;
    }

    /** The keys looked up in the index for masks so far. */
    @VisibleForTesting
    long lookedUpKeys() {
        return owner.lookedUpKeys.get();
    }

    /** {moves that kept the masks, moves whose derivation failed and looked up every key}. */
    @VisibleForTesting
    long[] targetedMoves() {
        return new long[] {owner.targetedCount.get(), owner.targetedFallbacks.get()};
    }

    /**
     * Whether the latest index holds changes the covered version does not: a load ingests them, or
     * failed to.
     */
    @VisibleForTesting
    boolean indexAhead() {
        boolean[] ahead = new boolean[1];
        onOwner(() -> ahead[0] = owner.latestIndex.ingesting() || owner.latestIndex.isDirty());
        return ahead[0];
    }

    /** How often the ready masks are rebuilt at most as lookups drain. */
    @VisibleForTesting
    void setReadyRefreshMillis(long millis) {
        owner.readyRefreshNanos = TimeUnit.MILLISECONDS.toNanos(millis);
    }

    @VisibleForTesting
    void setMaskCacheMillis(long millis) {
        owner.maskCacheNanos = TimeUnit.MILLISECONDS.toNanos(millis);
    }

    /** The changes waiting for the high watermark, including a replay's (from its thread). */
    @VisibleForTesting
    int queuedChanges() {
        int[] queued = new int[1];
        onOwner(
                () -> {
                    owner.drain.drainHandOff();
                    queued[0] = owner.queuedNow();
                });
        return queued[0];
    }

    /** The heap bytes of the bucket last reported to the budget. */
    @VisibleForTesting
    long tailMemoryBytes() {
        long[] reported = new long[1];
        onOwner(
                () -> {
                    owner.drain.drainHandOff();
                    owner.maskState.reportTail(false);
                    reported[0] = owner.maskState.reportedMemory;
                });
        return reported[0];
    }

    /**
     * Sets the hand-off's bounds: writes wait for the owner past {@code threshold} queued changes,
     * at most {@code waitMs}; the replay after an overflow backs off from {@code retryInitialMs} to
     * {@code retryMaxMs}, and waits while the owner's steps wait over {@code behindMs}.
     */
    @VisibleForTesting
    void setHandOffBounds(
            long threshold, long waitMs, long retryInitialMs, long retryMaxMs, long behindMs) {
        owner.drain.handOffThreshold = threshold;
        owner.drain.handOffWaitMs = waitMs;
        owner.drain.behindNanos = TimeUnit.MILLISECONDS.toNanos(behindMs);
        owner.rebuild.overflowRetryInitialMs = retryInitialMs;
        owner.rebuild.overflowRetryMaxMs = retryMaxMs;
    }

    /** {replays put off as the owner was behind, the backoff of the next overflow in ms}. */
    @VisibleForTesting
    long[] overflowRetries() {
        long[] seen = new long[2];
        onOwner(
                () -> {
                    seen[0] = owner.rebuild.overflowRetriesPutOff;
                    seen[1] = owner.rebuild.nextOverflowBackoffMs();
                });
        return seen;
    }

    /**
     * Makes the owner's steps apply at most {@code applyChunk} changes and serialize about {@code
     * buildChunkBytes} of masks, so applies and frontier builds take many steps.
     */
    @VisibleForTesting
    void setStepChunks(int applyChunk, long buildChunkBytes) {
        onOwner(
                () -> {
                    owner.maskState.applyChunk = applyChunk;
                    owner.maskState.buildChunkBytes = buildChunkBytes;
                });
    }

    /**
     * Drains the hand-off, applies the changes the high watermark passed and reports the bucket's
     * heap, as its background work does next; waits for the owner to do so.
     */
    @VisibleForTesting
    void settle() {
        onOwner(
                () -> {
                    owner.drain.drainHandOff();
                    owner.maskState.applyAll(owner.highWatermark.getAsLong());
                    owner.maskState.reportTail(true);
                });
    }

    /** Runs {@code step} on the owner and waits for it. */
    @VisibleForTesting
    void onOwner(Runnable step) {
        CompletableFuture<Void> done = new CompletableFuture<>();
        owner.post(
                () -> {
                    try {
                        step.run();
                        done.complete(null);
                    } catch (Throwable t) {
                        done.completeExceptionally(t);
                    }
                });
        try {
            done.get(60, TimeUnit.SECONDS);
        } catch (Exception e) {
            throw new IllegalStateException(
                    "A test step of the deletion vector owner did not run", e);
        }
    }

    /** Takes a lease of the RocksDB, which a close then waits for until {@link #releaseDb}. */
    @VisibleForTesting
    void holdDb() {
        owner.leases.acquire();
    }

    /** Ends a use of the RocksDB that {@link #holdDb} started. */
    @VisibleForTesting
    void releaseDb() {
        owner.leases.release();
    }

    /**
     * The changes of the installed change list from {@code from} on, in offset order, once the
     * changes below the high watermark are applied: offset, superseded version and key. Null if the
     * change list is missing.
     */
    @VisibleForTesting
    @Nullable
    List<DvChangeList.Pending> changeListFrom(long from) {
        List<DvChangeList.Pending> changes = new ArrayList<>();
        boolean[] present = new boolean[1];
        onOwner(
                () -> {
                    owner.drain.drainHandOff();
                    owner.maskState.applyUpTo(owner.highWatermark.getAsLong());
                    if (owner.maskState.tailMissing()) {
                        return;
                    }
                    present[0] = true;
                    try (DvChangeListStore.PendingCursor cursor =
                            owner.db
                                    .changeListStore()
                                    .pendingCursor(
                                            owner.maskState.tail.id, null, from, Long.MAX_VALUE)) {
                        while (cursor.next(
                                1024,
                                (offset, superseded, key) ->
                                        changes.add(
                                                new DvChangeList.Pending(
                                                        offset, superseded, key)))) {
                            // reads them all
                        }
                    } catch (IOException e) {
                        throw new UncheckedIOException(e);
                    }
                });
        return present[0] ? changes : null;
    }

    /** What a test sees of the bucket's state, read at one point. */
    @VisibleForTesting
    DvInspection inspect() {
        DvInspection[] seen = new DvInspection[1];
        onOwner(
                () -> {
                    owner.drain.drainHandOff();
                    seen[0] = owner.inspectNow();
                });
        return seen[0];
    }
}
