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

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.Collections;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

/**
 * The hand-off of a bucket's key changes from its write path to its owner. One producer, as the KV
 * lock serializes a bucket's writes, and one consumer, the owner.
 *
 * <p>A batch is queued before {@link #queuedEnd} moves past it, and the owner reads {@link
 * #queuedEnd} before it polls, so masks never go past the changes drained.
 *
 * <p>Past a limit of queued changes the write path waits for the owner, for a bounded time ({@link
 * #awaitDrain}). Then the hand-off overflows: it drops batches ({@link #dropping}), and the owner
 * drops the change list, whose replay reads them from the log. It takes batches again once that
 * replay enters its final pass ({@link #resume}).
 */
final class DvHandOff {

    private static final Logger LOG = LoggerFactory.getLogger(DvHandOff.class);

    /** The changes of one appended batch, or a failure to hand them over. */
    static final class Batch {
        final List<DvEntry> entries;
        // the write path failed to hand the batch's changes over
        @Nullable final Throwable failure;

        private Batch(List<DvEntry> entries, @Nullable Throwable failure) {
            this.entries = entries;
            this.failure = failure;
        }
    }

    private final ConcurrentLinkedQueue<Batch> queue = new ConcurrentLinkedQueue<>();
    // the changes queued, for the write path's backstop
    private final AtomicLong queuedEntries = new AtomicLong();
    // the log end after the last batch handed over, dropped or not, or -1; reads take their floor
    // from it
    private volatile long appendedEnd = -1;
    // the log end after the last batch queued; dropped batches do not move it
    private volatile long queuedEnd = -1;
    // a drain is posted to the owner and has not started yet
    private final AtomicBoolean drainPosted = new AtomicBoolean();
    // the write path waits for a drain
    private volatile boolean writerWaiting;
    // set by the write path on overflow, cleared by the owner once its replay takes batches again
    private volatile boolean dropping;
    // the hand-off overflowed and the owner has not acted on it yet
    private final AtomicBoolean overflowed = new AtomicBoolean();
    // Hand-off failures the write path counted, and those the owner took. A published state that
    // has not taken them all answers no read on the request thread: its frontier may be below a
    // write whose hand-off failed.
    private final AtomicLong failures = new AtomicLong();
    private volatile long failuresTaken;
    private final Runnable postDrain;

    DvHandOff(Runnable postDrain) {
        this.postDrain = postDrain;
    }

    /**
     * Queues the changes of an appended batch, which moved the log end to {@code logEnd}. Returns
     * false if the batch was dropped, as the hand-off overflowed: the replay reads it from the log.
     */
    boolean add(List<DvEntry> entries, long logEnd) {
        if (dropping) {
            if (logEnd > appendedEnd) {
                appendedEnd = logEnd;
            }
            return entries.isEmpty();
        }
        if (!entries.isEmpty()) {
            queue.add(new Batch(entries, null));
            queuedEntries.addAndGet(entries.size());
        }
        if (logEnd > queuedEnd) {
            queuedEnd = logEnd;
        }
        if (logEnd > appendedEnd) {
            appendedEnd = logEnd;
        }
        signal();
        return true;
    }

    /** Queues a failure to hand a batch over: the owner drops the change list. */
    void fail(Throwable cause) {
        failures.incrementAndGet();
        queue.add(new Batch(Collections.emptyList(), cause));
        signal();
    }

    private void signal() {
        if (drainPosted.compareAndSet(false, true)) {
            postDrain.run();
        }
    }

    /**
     * Drains the queue into {@code sink}, an owner step. Returns the log end below which every
     * batch is drained now, or -1 if none was ever queued.
     */
    long drain(Consumer<Batch> sink) {
        drainPosted.set(false);
        // read before polling: every batch below it is queued by now
        long end = queuedEnd;
        Batch b;
        while ((b = queue.poll()) != null) {
            if (b.failure != null) {
                failuresTaken++;
            }
            queuedEntries.addAndGet(-b.entries.size());
            sink.accept(b);
        }
        if (writerWaiting) {
            synchronized (this) {
                notifyAll();
            }
        }
        return end;
    }

    /**
     * Waits on the write path, at most {@code waitMs}, until the owner drained the queue to {@code
     * limit} changes: writes slow down rather than the heap grow. Never fails the write; past the
     * wait the hand-off overflows. Returns whether it overflowed.
     */
    boolean awaitDrain(
            long limit,
            long waitMs,
            BooleanSupplier closed,
            DerivedDvMetrics metrics,
            String logName) {
        long start = System.currentTimeMillis();
        boolean warned = false;
        boolean interrupted = false;
        boolean overflow = false;
        synchronized (this) {
            writerWaiting = true;
            try {
                while (queuedEntries.get() > limit && !closed.getAsBoolean()) {
                    long left = start + waitMs - System.currentTimeMillis();
                    if (left <= 0) {
                        overflow = true;
                        break;
                    }
                    try {
                        wait(Math.min(100, left));
                    } catch (InterruptedException e) {
                        interrupted = true;
                    }
                    if (!warned && System.currentTimeMillis() - start > 1_000) {
                        warned = true;
                        metrics.handOffStalled();
                        LOG.warn(
                                "The deletion vectors of {} have more than {} changes handed over and"
                                        + " not taken yet; writes wait for them.",
                                logName,
                                limit);
                    }
                }
            } finally {
                writerWaiting = false;
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
        if (overflow) {
            overflow(logName);
        }
        return overflow;
    }

    /**
     * Overflows the hand-off, on the write path: batches are dropped, and the owner is signalled to
     * release the queued ones and drop the change list.
     */
    private void overflow(String logName) {
        if (dropping) {
            return;
        }
        dropping = true;
        overflowed.set(true);
        LOG.warn(
                "The deletion vectors of {} did not take {} queued changes within the"
                        + " hand-off wait; the change list is dropped and replayed from the log,"
                        + " and changes are not handed over until then.",
                logName,
                queuedEntries.get());
        signal();
    }

    /** Whether the hand-off overflowed since the owner last asked; an owner step. */
    boolean takeOverflow() {
        return overflowed.getAndSet(false);
    }

    /**
     * Releases the queued batches after an overflow; an owner step. Returns how many batches of
     * changes it released. A queued failure goes too: the change list is dropped anyway.
     */
    int release() {
        int released = 0;
        Batch b;
        while ((b = queue.poll()) != null) {
            if (b.failure != null) {
                failuresTaken++;
            }
            queuedEntries.addAndGet(-b.entries.size());
            if (b.failure == null) {
                released++;
            }
        }
        return released;
    }

    /** The failures to hand a batch over the write path counted. */
    long failures() {
        return failures.get();
    }

    /** The failures the owner took from the queue; an owner step reads it to publish it. */
    long failuresTaken() {
        return failuresTaken;
    }

    /** Whether batches are dropped, as the hand-off overflowed. */
    boolean dropping() {
        return dropping;
    }

    /**
     * Takes batches again, as a replay enters its final pass; an owner step. A batch dropped before
     * is in the log before the replay's final read, so the replay has it.
     */
    void resume() {
        dropping = false;
    }

    /** The log end after the last batch handed over, dropped or not, or -1. */
    long appendedEnd() {
        return appendedEnd;
    }

    long queuedEntries() {
        return queuedEntries.get();
    }
}
