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

package org.apache.fluss.client.table.scanner.batch.dv;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.client.table.scanner.batch.dv.DvBucketPart.ReadMode;
import org.apache.fluss.client.table.scanner.batch.dv.DvBucketPartReader.ReadStats;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.utils.ExceptionUtils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.apache.fluss.client.table.scanner.batch.dv.DvPartState.CLOSED;
import static org.apache.fluss.client.table.scanner.batch.dv.DvPartState.DERIVING;
import static org.apache.fluss.client.table.scanner.batch.dv.DvPartState.DONE;
import static org.apache.fluss.client.table.scanner.batch.dv.DvPartState.FAILED;
import static org.apache.fluss.client.table.scanner.batch.dv.DvPartState.FETCHING;
import static org.apache.fluss.client.table.scanner.batch.dv.DvPartState.READING_LAKE;
import static org.apache.fluss.client.table.scanner.batch.dv.DvPartState.READING_LOG;
import static org.apache.fluss.client.table.scanner.batch.dv.DvPartState.READY;
import static org.apache.fluss.client.table.scanner.batch.dv.DvPartState.RESUMING;
import static org.apache.fluss.utils.Preconditions.checkNotNull;

/**
 * The read of one {@link DvBucketPart} as a state machine: its {@link DvPartState}, what the state
 * works on, and {@link #apply}, the only place the state changes. {@link DvPartResolver} performs
 * the action of each resolving state and {@link DvBucketPartReader} that of each reading state;
 * each action ends in a {@link DvPartEvent} applied here.
 *
 * <p>The part reads the view (S, o, h) its planner pinned: lake snapshot S, the log from o up to h.
 * Guards: <i>started</i> is a part restored after it emitted rows; <i>whole</i> a part that reads
 * all of its bucket; <i>returned</i> a part whose reader returned rows.
 *
 * <pre>
 * From          Event                                    To
 * FETCHING      MASKS                                    READY, masked
 * FETCHING      VIEW_LOST, LEADER_LOST, not started      DERIVING (S, o, h) from the keys
 * FETCHING      VIEW_LOST, LEADER_LOST, started          FAILED: cannot resume
 * FETCHING      PARTITION_DROPPED, whole, not started    READY, lake only
 * FETCHING      PARTITION_DROPPED otherwise              FAILED
 * FETCHING      NOT_READY, ROLLED_BACK, INTERRUPTED,     FAILED
 *               ERROR
 * DERIVING      DERIVED                                  READY, folded
 * DERIVING      any failure                              FAILED
 * RESUMING      MASKS (the kept ones, checked)           READY
 * RESUMING      any failure                              FAILED
 * READY         POLL                                     READING_LAKE
 * READING_LAKE  LAKE_END                                 READING_LOG if the part reads its
 *                                                          log, else DONE
 * READING_LOG   LOG_END                                  DONE
 * READING_LOG   PARTITION_DROPPED, whole, not returned,  DONE, without rows
 *               not started
 * READING_LOG   PARTITION_DROPPED otherwise              FAILED
 * READY, READING_*  ROLLED_BACK, INTERRUPTED, ERROR      FAILED
 * any           CLOSE                                    CLOSED, a no-op if CLOSED
 * </pre>
 *
 * <p>Any other pair is a bug and fails with an {@link IllegalStateException}. A part starts, also
 * when restored, in the state its stored form names ({@link #initial()}):
 *
 * <pre>
 * Stored part                       Initial state
 * MASKED or FOLDED with kept masks  RESUMING
 * MASKED                            FETCHING the masks of its view again
 * FOLDED                            DERIVING the masks of its view again
 * LAKE_ONLY                         READY
 * </pre>
 *
 * <p>A part has all its masks before it returns rows, so a view that the leader drops later does
 * not affect it. A part whose view is lost derives the masks the leader would have served, since
 * the other parts of its bucket read with that view.
 */
@Internal
final class DvPartMachine {

    private static final Logger LOG = LoggerFactory.getLogger(DvPartMachine.class);

    private final DvBucketPart part;
    private final TablePath tablePath;
    private final ReadStats stats;
    // the states the part went through, for tests and messages
    private final List<DvPartState> history = new ArrayList<>();

    private DvPartState state;
    // DERIVING a lost view: why the leader no longer serves it
    @Nullable private Throwable lostView;

    // READY on: how the part is read, and with which masks
    @Nullable private DvBucketPart resolved;
    @Nullable private DvBucketMasks masks;
    private boolean returnedRows;
    @Nullable private Throwable failure;

    DvPartMachine(DvBucketPart part, TablePath tablePath, ReadStats stats) {
        this.part = part;
        this.tablePath = tablePath;
        this.stats = stats;
        this.state = initial();
        history.add(state);
    }

    /** The state a part starts in, also when restored; see the class javadoc. */
    private DvPartState initial() {
        ReadMode mode = part.getReadMode();
        DvBucketMaskState kept = part.getMaskState();
        if (mode == ReadMode.LAKE_ONLY) {
            // a lake-only read depends on the snapshot and its files only
            resolved = part;
            return READY;
        }
        if (kept != null) {
            stats.derived = mode == ReadMode.FOLDED;
            return RESUMING;
        }
        // the masks of the same view again: fetched, or derived as when it started
        return mode == ReadMode.FOLDED ? DERIVING : FETCHING;
    }

    /** Applies {@code event} to the part's state: the only place the state changes. */
    void apply(DvPartEvent event) {
        if (event.kind == DvPartEvent.Kind.CLOSE) {
            if (state != CLOSED) {
                enter(CLOSED);
            }
            return;
        }
        switch (state) {
            case FETCHING:
                onFetching(event);
                return;
            case DERIVING:
                onDeriving(event);
                return;
            case RESUMING:
                onResuming(event);
                return;
            case READY:
            case READING_LAKE:
            case READING_LOG:
                onReading(event);
                return;
            default:
                throw unexpected(event);
        }
    }

    private void onFetching(DvPartEvent event) {
        switch (event.kind) {
            case MASKS:
                ready(part.withMaskState(checkNotNull(event.masks)));
                return;
            case VIEW_LOST:
            case LEADER_LOST:
                String why = whyOf(event.failure);
                if (part.isStarted()) {
                    fail(
                            cannotResume(
                                    String.format("its leader no longer serves them (%s)", why),
                                    event.failure));
                    return;
                }
                LOG.warn(
                        "The view {} of {} up to log offset {} is no longer served ({});"
                                + " deriving its masks from the keys of its lake files and the"
                                + " log.",
                        part.getPinId(),
                        part.describe(),
                        part.getMaskLogEndOffset(),
                        why);
                lostView = event.failure;
                enter(DERIVING);
                return;
            case PARTITION_DROPPED:
                if (part.getFileGroup() == DvBucketPart.WHOLE_BUCKET && !part.isStarted()) {
                    lakeOnly();
                } else {
                    partitionDropped();
                }
                return;
            case NOT_READY:
            case ROLLED_BACK:
            case INTERRUPTED:
            case ERROR:
                fail(event.failure);
                return;
            default:
                throw unexpected(event);
        }
    }

    private void onDeriving(DvPartEvent event) {
        switch (event.kind) {
            case DERIVED:
                stats.derived = true;
                ready(part.readAs(ReadMode.FOLDED).withMaskState(checkNotNull(event.masks)));
                return;
            case ROLLED_BACK:
            case INTERRUPTED:
            case ERROR:
                Throwable derivation = checkNotNull(event.failure);
                if (lostView == null) {
                    fail(derivation);
                    return;
                }
                derivation.addSuppressed(lostView);
                fail(
                        new IllegalStateException(
                                String.format(
                                        "The view %d of bucket %s of %s, lake snapshot %d up to"
                                                + " log offset %d, is no longer served (%s), and"
                                                + " %s could not derive its masks. Other splits"
                                                + " of the bucket read with that view, so it"
                                                + " cannot read with another one. Run the read"
                                                + " again.",
                                        part.getPinId(),
                                        part.getTableBucket(),
                                        tablePath,
                                        part.getSnapshotId(),
                                        part.getMaskLogEndOffset(),
                                        whyOf(lostView),
                                        part.describe()),
                                derivation));
                return;
            default:
                throw unexpected(event);
        }
    }

    private void onResuming(DvPartEvent event) {
        switch (event.kind) {
            case MASKS:
                // reads with the masks it kept, of the view it was read with
                ready(part);
                return;
            case ROLLED_BACK:
            case INTERRUPTED:
            case ERROR:
                fail(event.failure);
                return;
            default:
                throw unexpected(event);
        }
    }

    private void onReading(DvPartEvent event) {
        DvBucketPart current = checkNotNull(resolved);
        switch (event.kind) {
            case POLL:
                if (state != READY) {
                    throw unexpected(event);
                }
                enter(READING_LAKE);
                return;
            case LAKE_END:
                if (state != READING_LAKE) {
                    throw unexpected(event);
                }
                boolean readsLog =
                        current.getReadMode() != ReadMode.LAKE_ONLY && current.readsLog();
                enter(readsLog ? READING_LOG : DONE);
                return;
            case LOG_END:
                if (state != READING_LOG) {
                    throw unexpected(event);
                }
                enter(DONE);
                return;
            case PARTITION_DROPPED:
                if (state != READING_LOG) {
                    throw unexpected(event);
                }
                if (!returnedRows
                        && !part.isStarted()
                        && part.getFileGroup() == DvBucketPart.WHOLE_BUCKET) {
                    LOG.warn(
                            "The partition of {} was dropped before its log was read; the part"
                                    + " ends without rows.",
                            part.describe());
                    enter(DONE);
                    return;
                }
                partitionDropped();
                return;
            case ROLLED_BACK:
            case INTERRUPTED:
            case ERROR:
                fail(event.failure);
                return;
            default:
                throw unexpected(event);
        }
    }

    /** Fails the part: its rows, or other parts of its bucket, were masked by the dropped log. */
    private void partitionDropped() {
        fail(
                new IllegalStateException(
                        String.format(
                                "Partition '%s' of %s was dropped while a union read was reading"
                                        + " the log of its bucket %d. The rows read of the bucket"
                                        + " were masked by changes in that log, which is gone, so"
                                        + " the read cannot complete exactly. Run the read again:"
                                        + " it reads the partition's lake data only.",
                                part.getPartitionName(),
                                tablePath,
                                part.getTableBucket().getBucket())));
    }

    /** A whole-bucket part of a dropped partition: nothing changes its lake files, so no masks. */
    private void lakeOnly() {
        LOG.info("The partition of {} was dropped; reading its lake files only.", part.describe());
        ready(part.readAs(ReadMode.LAKE_ONLY));
    }

    private void ready(DvBucketPart resolved) {
        this.resolved = resolved;
        DvBucketMaskState state = resolved.getMaskState();
        this.masks =
                state == null || resolved.getReadMode() == ReadMode.LAKE_ONLY
                        ? null
                        : DvBucketMasks.fromState(state);
        enter(READY);
    }

    private void fail(@Nullable Throwable failure) {
        this.failure = checkNotNull(failure);
        enter(FAILED);
    }

    private void enter(DvPartState next) {
        state = next;
        history.add(next);
    }

    private IllegalStateException unexpected(DvPartEvent event) {
        return new IllegalStateException(
                String.format(
                        "%s has no transition from %s on %s (states %s).",
                        part.describe(), state, event, history));
    }

    private IllegalStateException cannotResume(String why, @Nullable Throwable cause) {
        return new IllegalStateException(
                String.format(
                        "Cannot resume the union read of %s bucket %s exactly: rows were emitted"
                                + " with the deletion vector masks of lake snapshot %d up to log"
                                + " offset %d, but %s. Masks of another view would emit rows"
                                + " twice or lose them; run the bounded read again without its"
                                + " state.",
                        tablePath,
                        part.getTableBucket(),
                        part.getSnapshotId(),
                        part.getMaskLogEndOffset(),
                        why),
                cause);
    }

    @Nullable
    private static String whyOf(@Nullable Throwable failure) {
        return failure == null
                ? null
                : ExceptionUtils.stripExecutionException(failure).getMessage();
    }

    // ------------------------------------------------------------------------------------------
    // What the states work on, for the actions of DvPartResolver and DvBucketPartReader.

    DvPartState state() {
        return state;
    }

    /** The states the part went through, from its initial one. */
    List<DvPartState> history() {
        return Collections.unmodifiableList(history);
    }

    DvBucketPart part() {
        return part;
    }

    @Nullable
    DvBucketPart resolved() {
        return resolved;
    }

    @Nullable
    DvBucketMasks masks() {
        return masks;
    }

    @Nullable
    Throwable failure() {
        return failure;
    }

    /** Records that the part's reader returned rows. */
    void returnedRows() {
        returnedRows = true;
    }
}
