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
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.exception.DeletionVectorsNotReadyException;
import org.apache.fluss.exception.StaleSnapshotException;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;
import javax.annotation.concurrent.GuardedBy;
import javax.annotation.concurrent.ThreadSafe;

import java.io.IOException;
import java.time.Duration;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

import static org.apache.fluss.utils.Preconditions.checkArgument;

/**
 * The views union reads pinned on a tablet server's buckets. A read's planner pins one view per
 * bucket under a pin id it generates, and the read's workers fetch their parts by that id. A view
 * pins a cut ({@link DvPinnedCut}): the frozen masks of one lake snapshot up to one log offset.
 * Pins of the same masks share one cut.
 *
 * <p>A pin lives until its planner releases it. For a planner that crashed it is also a lease,
 * renewed by every fetch and dropped by a sweep once idle for the pinned-cut idle timeout.
 *
 * <p>A reader never gets another view's masks under its pin id: a retried pin gets the view the
 * first attempt pinned and a fetch never pins. A release is final: a pin in flight when its planner
 * released the id pins nothing for the idle timeout.
 *
 * <p>Pins take at most half of the server's deletion vector memory ({@link DerivedDvHeapBudget}). A
 * live pin is never dropped for memory: a pin over the limit is refused as not ready, unless the
 * server has no pin, so a read can always start.
 */
@Internal
@ThreadSafe
public final class DerivedDvPinnedCuts implements DerivedDvHeapBudget.Owner {

    private static final Logger LOG = LoggerFactory.getLogger(DerivedDvPinnedCuts.class);

    /** The share of the server's deletion vector memory pinned views may take. */
    static final double MEMORY_SHARE = 0.5;

    // the heap of a pin: its map entry, key and value
    static final long PIN_BYTES = 112;

    private static final long MIN_SWEEP_NANOS = TimeUnit.MILLISECONDS.toNanos(100);
    private static final long MAX_SWEEP_NANOS = TimeUnit.MINUTES.toNanos(1);

    private final DerivedDvHeapBudget budget;
    private final long limitBytes;
    private final long idleNanos;
    private final LongSupplier nanoClock;
    // the server's thread that drops idle pins; scheduled only while there are pins
    private final ScheduledExecutorService expirer;

    // in access order: the pin renewed least recently first
    @GuardedBy("this")
    private final LinkedHashMap<PinKey, Pin> pins = new LinkedHashMap<>(16, 0.75f, true);

    @GuardedBy("this")
    private final Map<CutKey, Cut> cuts = new HashMap<>();

    // the pin ids released within the idle timeout, oldest first, with their release times
    @GuardedBy("this")
    private final LinkedHashMap<PinKey, Long> released = new LinkedHashMap<>();

    @GuardedBy("this")
    private final Map<DerivedDvManager, OwnerCuts> cutsByOwner = new HashMap<>();

    // the lowest snapshot start offset of each owner's cuts, read without the lock by log retention
    private final Map<DerivedDvManager, Long> minStartOffsets = new ConcurrentHashMap<>();

    @GuardedBy("this")
    private long bytes;

    @GuardedBy("this")
    private boolean sweepScheduled;

    @GuardedBy("this")
    private long lastWarnNanos = Long.MIN_VALUE;

    DerivedDvPinnedCuts(
            DerivedDvHeapBudget budget,
            Duration idleTimeout,
            LongSupplier nanoClock,
            ScheduledExecutorService expirer) {
        checkArgument(
                !idleTimeout.isNegative() && !idleTimeout.isZero(),
                "%s must be positive, but is %s",
                ConfigOptions.KV_DELETION_VECTORS_PINNED_CUT_IDLE_TIMEOUT.key(),
                idleTimeout);
        this.budget = budget;
        this.limitBytes = Math.max(1L, (long) (budget.limitBytes() * MEMORY_SHARE));
        this.idleNanos = idleTimeout.toNanos();
        this.nanoClock = nanoClock;
        this.expirer = expirer;
    }

    /** How long a pin lives after the last request that named it. */
    long idleTimeoutMillis() {
        return TimeUnit.NANOSECONDS.toMillis(idleNanos);
    }

    /**
     * Returns and renews the view {@code owner} pinned under {@code pinId}; null if there is none:
     * never pinned, released, expired, or dropped as the leader closed.
     */
    @Nullable
    synchronized DvPinnedCut pinned(DerivedDvManager owner, long pinId) {
        PinKey key = new PinKey(owner, pinId);
        Pin pin = pins.get(key);
        if (pin == null) {
            return null;
        }
        long now = nanoClock.getAsLong();
        if (now - pin.lastAccessNanos >= idleNanos) {
            remove(key, pin, true);
            report();
            return null;
        }
        pin.lastAccessNanos = now;
        return pin.cut.cut;
    }

    /**
     * Pins {@code masks} of {@code owner}'s snapshot {@code snapshotId} under {@code pinId} and
     * returns the view. A retried pin gets the view pinned already, and {@code masks} are dropped.
     *
     * @throws DeletionVectorsNotReadyException if the pin would take more than this server's share
     *     of its deletion vector memory
     */
    DvPinnedCut pin(
            DerivedDvManager owner,
            long pinId,
            long snapshotId,
            DvSnapshot masks,
            DerivedDvMetrics metrics)
            throws IOException {
        CutKey cutKey =
                new CutKey(
                        owner, snapshotId, masks.getSnapshotStartOffset(), masks.getLogEndOffset());
        synchronized (this) {
            DvPinnedCut pinnedAlready = pinnedAlready(owner, pinId, cutKey, metrics);
            if (pinnedAlready != null) {
                return pinnedAlready;
            }
        }
        // outside the lock: it reads the whole log mask
        DvPinnedCut frozen = DvPinnedCut.freeze(snapshotId, masks);
        synchronized (this) {
            DvPinnedCut pinnedAlready = pinnedAlready(owner, pinId, cutKey, metrics);
            if (pinnedAlready != null) {
                return pinnedAlready;
            }
            admit(frozen.bytes() + PIN_BYTES, metrics);
            Cut cut = new Cut(cutKey, frozen, metrics);
            cuts.put(cutKey, cut);
            addToOwner(cut);
            bytes += frozen.bytes();
            metrics.pinnedCutAdded(frozen.bytes());
            addPin(new PinKey(owner, pinId), cut);
            return frozen;
        }
    }

    /**
     * The view of an existing pin under {@code pinId}, renewed, or a new pin of the existing cut of
     * {@code cutKey}; null if there is neither.
     */
    @GuardedBy("this")
    @Nullable
    private DvPinnedCut pinnedAlready(
            DerivedDvManager owner, long pinId, CutKey cutKey, DerivedDvMetrics metrics) {
        if (owner.isClosed()) {
            // its pins were dropped, and one added now would never be dropped
            throw DerivedDvManager.closedError();
        }
        DvPinnedCut retried = pinned(owner, pinId);
        if (retried != null) {
            return retried;
        }
        forgetReleasedBefore(nanoClock.getAsLong() - idleNanos);
        if (released.containsKey(new PinKey(owner, pinId))) {
            throw new StaleSnapshotException(
                    String.format(
                            "The view %d of a union read was released on the leader of %s.",
                            pinId, owner.logName()));
        }
        Cut cut = cuts.get(cutKey);
        if (cut == null) {
            return null;
        }
        admit(PIN_BYTES, metrics);
        addPin(new PinKey(owner, pinId), cut);
        return cut.cut;
    }

    /**
     * Refuses a new pin now if the pins take their share of the server's memory already, before its
     * masks are built.
     *
     * @throws DeletionVectorsNotReadyException if they do
     */
    synchronized void checkRoom(DerivedDvMetrics metrics) {
        admit(PIN_BYTES, metrics);
    }

    /**
     * Refuses a pin of {@code added} bytes if the pins would take more than their share of the
     * server's memory, unless the server has no pin, so a read can always start.
     */
    @GuardedBy("this")
    private void admit(long added, DerivedDvMetrics metrics) {
        if (pins.isEmpty() || bytes + added <= limitBytes) {
            return;
        }
        metrics.pinnedCutRejected();
        long now = nanoClock.getAsLong();
        if (lastWarnNanos == Long.MIN_VALUE || now - lastWarnNanos > MAX_SWEEP_NANOS) {
            lastWarnNanos = now;
            LOG.warn(
                    "Refused to pin a view of a union read of {} bytes, as the {} views pinned on"
                            + " this server take {} bytes of at most {}, half of {}; new views"
                            + " are refused with a retriable error until running reads release"
                            + " theirs.",
                    added,
                    pins.size(),
                    bytes,
                    limitBytes,
                    ConfigOptions.KV_DELETION_VECTORS_HEAP_MEMORY.key());
        }
        throw new DeletionVectorsNotReadyException(
                String.format(
                        "The views union reads pinned on this tablet server take %d of at most %d"
                                + " bytes; retry once running reads released theirs.",
                        bytes, limitBytes));
    }

    @GuardedBy("this")
    private void addPin(PinKey key, Cut cut) {
        pins.put(key, new Pin(cut, nanoClock.getAsLong()));
        cut.pins++;
        bytes += PIN_BYTES;
        cut.metrics.pinnedViewsChanged(1, PIN_BYTES);
        report();
        scheduleSweep();
    }

    /**
     * Releases the view {@code owner} pinned under {@code pinId}. Returns false if there is none,
     * as for a release that was retried.
     */
    synchronized boolean release(DerivedDvManager owner, long pinId) {
        PinKey key = new PinKey(owner, pinId);
        long now = nanoClock.getAsLong();
        forgetReleasedBefore(now - idleNanos);
        if (!owner.isClosed()) {
            released.remove(key);
            released.put(key, now);
        }
        Pin pin = pins.get(key);
        if (pin == null) {
            return false;
        }
        remove(key, pin, false);
        report();
        return true;
    }

    @GuardedBy("this")
    private void forgetReleasedBefore(long nanos) {
        Iterator<Long> it = released.values().iterator();
        while (it.hasNext() && it.next() - nanos <= 0) {
            it.remove();
        }
    }

    /**
     * The lowest snapshot start offset of {@code owner}'s cuts, where the oldest log a view's reads
     * read starts; {@link Long#MAX_VALUE} without cuts. Takes no lock.
     */
    long minStartOffset(DerivedDvManager owner) {
        return minStartOffsets.getOrDefault(owner, Long.MAX_VALUE);
    }

    @GuardedBy("this")
    private void addToOwner(Cut cut) {
        DerivedDvManager owner = cut.key.owner;
        OwnerCuts owned = cutsByOwner.computeIfAbsent(owner, o -> new OwnerCuts());
        owned.add(cut);
        minStartOffsets.put(owner, owned.minStartOffset());
    }

    @GuardedBy("this")
    private void removeFromOwner(Cut cut) {
        DerivedDvManager owner = cut.key.owner;
        OwnerCuts owned = cutsByOwner.get(owner);
        owned.remove(cut);
        if (owned.isEmpty()) {
            cutsByOwner.remove(owner);
            minStartOffsets.remove(owner);
        } else {
            minStartOffsets.put(owner, owned.minStartOffset());
        }
    }

    /** The cuts pinned for {@code owner}. */
    @VisibleForTesting
    synchronized int count(DerivedDvManager owner) {
        OwnerCuts owned = cutsByOwner.get(owner);
        return owned == null ? 0 : owned.cuts.size();
    }

    /** Drops the pins of {@code owner}, as its bucket's leader closes. */
    synchronized void dropAll(DerivedDvManager owner) {
        released.keySet().removeIf(key -> key.owner == owner);
        if (!cutsByOwner.containsKey(owner)) {
            return;
        }
        for (Iterator<Map.Entry<PinKey, Pin>> it = pins.entrySet().iterator(); it.hasNext(); ) {
            Map.Entry<PinKey, Pin> e = it.next();
            if (e.getKey().owner == owner) {
                it.remove();
                unpinned(e.getValue(), false);
            }
        }
        report();
    }

    /** Drops the pins no request named within the idle timeout. */
    @VisibleForTesting
    synchronized void expireIdle() {
        long now = nanoClock.getAsLong();
        Iterator<Map.Entry<PinKey, Pin>> it = pins.entrySet().iterator();
        boolean expired = false;
        while (it.hasNext()) {
            Pin pin = it.next().getValue();
            if (now - pin.lastAccessNanos < idleNanos) {
                break; // the rest were renewed later
            }
            it.remove();
            unpinned(pin, true);
            expired = true;
        }
        if (expired) {
            report();
        }
    }

    /** The number of views pinned on this server. */
    public synchronized int pinCount() {
        return pins.size();
    }

    /** The number of cuts the views pinned on this server share. */
    public synchronized int size() {
        return cuts.size();
    }

    /** The estimated heap bytes of the pinned views. */
    public synchronized long bytes() {
        return bytes;
    }

    /** The bytes beyond which a new view is refused. */
    public long limitBytes() {
        return limitBytes;
    }

    /** Pinned views are not freed for the budget; new ones are refused beyond their share. */
    @Override
    public boolean free() {
        return false;
    }

    @GuardedBy("this")
    private void remove(PinKey key, Pin pin, boolean expired) {
        pins.remove(key);
        unpinned(pin, expired);
    }

    /** Drops a pin the caller removed from {@link #pins}, and its cut with its last pin. */
    @GuardedBy("this")
    private void unpinned(Pin pin, boolean expired) {
        Cut cut = pin.cut;
        bytes -= PIN_BYTES;
        cut.metrics.pinnedViewsChanged(-1, PIN_BYTES);
        if (expired) {
            cut.metrics.pinnedCutExpired();
        }
        if (--cut.pins > 0) {
            return;
        }
        cuts.remove(cut.key);
        removeFromOwner(cut);
        bytes -= cut.cut.bytes();
        cut.metrics.pinnedCutRemoved(cut.cut.bytes());
    }

    @GuardedBy("this")
    private void report() {
        // never calls back
        budget.update(this, bytes, 0);
    }

    @GuardedBy("this")
    private void scheduleSweep() {
        if (sweepScheduled || pins.isEmpty()) {
            return;
        }
        long delay = Math.max(MIN_SWEEP_NANOS, Math.min(MAX_SWEEP_NANOS, idleNanos / 4));
        try {
            expirer.schedule(this::sweep, delay, TimeUnit.NANOSECONDS);
            sweepScheduled = true;
        } catch (RejectedExecutionException e) {
            // idle pins expire on their next request instead
            LOG.warn(
                    "No sweep of idle pinned deletion vector views was scheduled ({}).",
                    e.toString());
        }
    }

    private synchronized void sweep() {
        sweepScheduled = false;
        expireIdle();
        scheduleSweep();
    }

    /** A pin of a bucket leader, by the manager's identity. */
    private static final class PinKey {
        final DerivedDvManager owner;
        final long pinId;

        PinKey(DerivedDvManager owner, long pinId) {
            this.owner = owner;
            this.pinId = pinId;
        }

        @Override
        public boolean equals(Object o) {
            if (!(o instanceof PinKey)) {
                return false;
            }
            PinKey k = (PinKey) o;
            return owner == k.owner && pinId == k.pinId;
        }

        @Override
        public int hashCode() {
            return 31 * System.identityHashCode(owner) + Long.hashCode(pinId);
        }
    }

    /** The masks of a bucket leader's snapshot from one start up to one cut, by identity. */
    private static final class CutKey {
        final DerivedDvManager owner;
        final long snapshotId;
        final long startOffset;
        final long cut;

        CutKey(DerivedDvManager owner, long snapshotId, long startOffset, long cut) {
            this.owner = owner;
            this.snapshotId = snapshotId;
            this.startOffset = startOffset;
            this.cut = cut;
        }

        @Override
        public boolean equals(Object o) {
            if (!(o instanceof CutKey)) {
                return false;
            }
            CutKey k = (CutKey) o;
            return owner == k.owner
                    && snapshotId == k.snapshotId
                    && startOffset == k.startOffset
                    && cut == k.cut;
        }

        @Override
        public int hashCode() {
            int h = System.identityHashCode(owner);
            h = 31 * h + Long.hashCode(snapshotId);
            h = 31 * h + Long.hashCode(startOffset);
            return 31 * h + Long.hashCode(cut);
        }
    }

    /**
     * The cuts of one bucket leader. Finding their lowest start offset needs no scan of the
     * server's cuts.
     */
    private static final class OwnerCuts {
        final Set<CutKey> cuts = new HashSet<>();
        // the number of cuts by their snapshot start offset
        final TreeMap<Long, Integer> startOffsets = new TreeMap<>();

        void add(Cut cut) {
            cuts.add(cut.key);
            startOffsets.merge(cut.cut.snapshotStartOffset(), 1, Integer::sum);
        }

        void remove(Cut cut) {
            cuts.remove(cut.key);
            startOffsets.computeIfPresent(
                    cut.cut.snapshotStartOffset(), (offset, n) -> n == 1 ? null : n - 1);
        }

        boolean isEmpty() {
            return cuts.isEmpty();
        }

        long minStartOffset() {
            return startOffsets.firstKey();
        }
    }

    /** A cut and the number of its pins. */
    private static final class Cut {
        final CutKey key;
        final DvPinnedCut cut;
        // the first pinning bucket's, which all report to the server's metrics
        final DerivedDvMetrics metrics;
        int pins;

        Cut(CutKey key, DvPinnedCut cut, DerivedDvMetrics metrics) {
            this.key = key;
            this.cut = cut;
            this.metrics = metrics;
        }
    }

    /** A pin of a cut, and when a request last named it. */
    private static final class Pin {
        final Cut cut;
        long lastAccessNanos;

        Pin(Cut cut, long lastAccessNanos) {
            this.cut = cut;
            this.lastAccessNanos = lastAccessNanos;
        }
    }
}
