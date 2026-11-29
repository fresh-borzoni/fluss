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

import org.apache.fluss.client.table.scanner.batch.IndexedRowIterator;
import org.apache.fluss.client.table.scanner.batch.LogRowIterator;
import org.apache.fluss.client.table.scanner.batch.dv.DvBucketPart.ReadMode;
import org.apache.fluss.exception.DeletionVectorsNotReadyException;
import org.apache.fluss.exception.InvalidRequestException;
import org.apache.fluss.exception.LakeTableRolledBackException;
import org.apache.fluss.exception.NotLeaderOrFollowerException;
import org.apache.fluss.exception.PartitionNotExistException;
import org.apache.fluss.lake.source.LakeSplit;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.utils.CloseableIterator;
import org.apache.fluss.utils.ExceptionUtils;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nullable;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.stream.Stream;

import static org.apache.fluss.client.table.scanner.batch.dv.DvPartState.CLOSED;
import static org.apache.fluss.client.table.scanner.batch.dv.DvPartState.DERIVING;
import static org.apache.fluss.client.table.scanner.batch.dv.DvPartState.DONE;
import static org.apache.fluss.client.table.scanner.batch.dv.DvPartState.FAILED;
import static org.apache.fluss.client.table.scanner.batch.dv.DvPartState.FETCHING;
import static org.apache.fluss.client.table.scanner.batch.dv.DvPartState.READING_LAKE;
import static org.apache.fluss.client.table.scanner.batch.dv.DvPartState.READING_LOG;
import static org.apache.fluss.client.table.scanner.batch.dv.DvPartState.READY;
import static org.apache.fluss.client.table.scanner.batch.dv.DvPartState.RESUMING;
import static org.apache.fluss.client.table.scanner.batch.dv.DvTestBucket.PIN_ID;
import static org.apache.fluss.client.table.scanner.batch.dv.DvTestBucket.SNAPSHOT;
import static org.apache.fluss.client.table.scanner.batch.dv.DvTestBucket.TABLE_ID;
import static org.apache.fluss.client.table.scanner.batch.dv.DvTestBucket.rowString;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for {@link DvPartMachine}: each answer of a fake leader in each state of a part, and a
 * close and a restore in every state, against the transition table in its javadoc.
 */
class DvPartMachineTest {

    // the leader's high watermark when the planner pinned the view: the view's log end
    private static final long CUT = 107L;
    // the rows of the standard bucket as of log end 107, after offset 106 updated key 0
    private static final List<String> AT_107 =
            Arrays.asList("0=late", "1=b", "2=a", "3=a", "5=a", "6=b");
    // the live rows of the standard bucket's first and second lake file as of log end 107
    private static final List<String> FIRST_FILE_AT_107 = Collections.singletonList("2=a");
    private static final List<String> SECOND_FILE_AT_107 = Arrays.asList("3=a", "5=a");
    // the rows of the standard bucket's lake files, unmasked
    private static final List<String> LAKE_ROWS =
            Arrays.asList("0=a", "1=a", "2=a", "3=a", "4=a", "5=a");

    private final DvTestBucket bucket = new DvTestBucket();
    private final DvTestBucket.MaskServer server = bucket.server;
    private final DvTestBucket.FileLakeSource lake = bucket.lake;
    private final DvTestBucket.Context context = bucket.context;

    @BeforeEach
    void setUp() {
        bucket.standardBucket();
        bucket.pinAtTheHighWatermark();
        // the planner pins the view of the parts
        assertThat(server.pin(PIN_ID).getLogEndOffset()).isEqualTo(CUT);
    }

    // ------------------------------------------------------------------------------------------
    // Each answer in each state

    /** An answer of the bucket's leader to a fetch of the part's masks. */
    enum Answer {
        MASKS,
        VIEW_LOST,
        NOT_READY,
        LEADER_LOST,
        PARTITION_DROPPED,
        ROLLED_BACK,
        INTERRUPTED,
        ERROR
    }

    /** A part that fetches its masks, and the index of its state in its history. */
    enum Where {
        /** A part of all of the bucket. */
        WHOLE,
        /** A part of the bucket's first lake file. */
        FILES,
        /** A part of both lake files, restored at the second after it emitted rows. */
        STARTED
    }

    static Stream<Arguments> answersInStates() {
        return Arrays.stream(Where.values())
                .flatMap(w -> Arrays.stream(Answer.values()).map(a -> Arguments.of(w, a)));
    }

    /** The state an answer moves a part to, as the machine's transition table has it. */
    private static DvPartState expectedNext(Where where, Answer answer) {
        switch (answer) {
            case MASKS:
                return READY;
            case VIEW_LOST:
            case LEADER_LOST:
                return where == Where.STARTED ? FAILED : DERIVING;
            case PARTITION_DROPPED:
                return where == Where.WHOLE ? READY : FAILED;
            default:
                return FAILED;
        }
    }

    @ParameterizedTest(name = "{0} x {1}")
    @MethodSource("answersInStates")
    void testEachAnswerInEachState(Where where, Answer answer) {
        DvBucketPart part = partOf(where);
        answer(answer);

        Outcome outcome = read(part);

        DvPartState next = expectedNext(where, answer);
        assertThat(outcome.history.get(0)).isEqualTo(FETCHING);
        assertThat(outcome.history.get(1)).as("states %s", outcome.history).isEqualTo(next);
        assertThat(outcome.history).last().isEqualTo(CLOSED);
        if (next == FAILED) {
            assertThat(outcome.failure).isNotNull();
            assertThat(outcome.history).containsSubsequence(FAILED, CLOSED);
            return;
        }
        assertThat(outcome.failure).isNull();
        assertThat(outcome.history).endsWith(DONE, CLOSED);
        assertThat(outcome.rows)
                .containsExactlyInAnyOrderElementsOf(expectedRows(where, outcome.resolved));
        if (next == DERIVING) {
            // the masks of the view, derived from the keys
            assertThat(outcome.resolved.getReadMode()).isEqualTo(ReadMode.FOLDED);
            assertThat(outcome.resolved.getMaskLogEndOffset()).isEqualTo(CUT);
            assertThat(outcome.resolved.getMaskState().getLogStartOffset()).isEqualTo(100L);
        }
    }

    /** A part fails if it cannot derive the masks of its lost view, naming the view. */
    @Test
    void testFailureWhileDerivingFailsThePart() {
        DvBucketPart part = bucket.part(lake.plans.get(SNAPSHOT).subList(0, 1), 0);
        server.lose(PIN_ID);
        context.keyReadFailure = new IllegalStateException("lake file gone");

        Outcome outcome = read(part);

        assertThat(outcome.history).containsExactly(FETCHING, DERIVING, FAILED, CLOSED);
        assertThat(outcome.failure)
                .hasMessageContaining("The view " + PIN_ID)
                .hasMessageContaining("could not derive its masks")
                .hasStackTraceContaining("lake file gone");
    }

    /** A restored part checks the masks it kept are of its view. */
    @Test
    void testResumingChecksTheKeptMasks() throws Exception {
        DvBucketPart resolved = read(bucket.bucketPart()).resolved;
        DvBucketPart started = checkpoint(resolved, 1, -1L);

        // its masks
        assertThat(read(started).history).startsWith(RESUMING, READY).endsWith(DONE, CLOSED);
        // masks of another view
        DvBucketMaskState otherView =
                new DvBucketMaskState(100L, 106L, Collections.emptyMap(), null);
        Outcome another = read(started.withMaskState(otherView));
        assertThat(another.history).containsExactly(RESUMING, FAILED, CLOSED);
        assertThat(another.failure).hasMessageContaining("of another view");
    }

    /** The reading states, and how a dropped partition ends the log of a part. */
    @Test
    void testReadingStates() {
        assertThat(read(bucket.bucketPart()).history)
                .containsExactly(FETCHING, READY, READING_LAKE, READING_LOG, DONE, CLOSED);

        answer(Answer.PARTITION_DROPPED);
        assertThat(read(bucket.bucketPart()).history)
                .containsExactly(FETCHING, READY, READING_LAKE, DONE, CLOSED);
    }

    /**
     * A part whose partition is dropped before its log is read ends without rows if it reads its
     * whole bucket and returned none, and fails if it is the log part of a split bucket.
     */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testPartitionDroppedWhileReadingTheLog(boolean whole) {
        TableBucket partitioned = new TableBucket(TABLE_ID, 7L, 0);
        bucket.log.bucket = partitioned;
        bucket.log.subscribeFails = true;
        context.partitionDropped = true;
        server.pin(partitioned, PIN_ID);
        DvBucketPart part =
                DvBucketPart.ofView(
                        partitioned,
                        "p",
                        PIN_ID,
                        SNAPSHOT,
                        100L,
                        CUT,
                        null,
                        whole ? DvBucketPart.WHOLE_BUCKET : DvBucketPart.BUCKET_LOG);

        Outcome outcome = read(part);

        assertThat(outcome.rows).isEmpty();
        assertThat(outcome.history).containsSubsequence(READING_LOG, whole ? DONE : FAILED);
    }

    /**
     * A part that reads its whole bucket, restored while it read its log, fails when the partition
     * was dropped since its checkpoint, although it returned nothing since: the rows it emitted
     * before were masked by versions in that log.
     */
    @Test
    void testPartitionDroppedSinceARestoredPartReadItsLogFails() throws Exception {
        Checkpoint checkpoint = checkpointIn(READING_LOG);
        assertThat(checkpoint.rows).isNotEmpty();
        bucket.log.subscribeFails = true;

        Outcome outcome = read(checkpoint.part);

        assertThat(outcome.rows).isEmpty();
        assertThat(outcome.history).containsSubsequence(RESUMING, READING_LOG, FAILED);
        assertThat(outcome.failure)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("was dropped while a union read was reading the log");
    }

    /**
     * A view whose fetches answer for another view fails the part: a leader never pins another view
     * under the pin id, and masks of another view would not fit what the part reads.
     */
    @Test
    void testAnAnswerOfAnotherViewFailsThePart() {
        server.answers.add(DvTestBucket.masks(SNAPSHOT + 1, 100, CUT));

        Outcome outcome = read(bucket.bucketPart());

        assertThat(outcome.history).containsExactly(FETCHING, FAILED, CLOSED);
        assertThat(outcome.failure)
                .hasMessageContaining("not the pinned view (snapshot 5, log from 100 up to 107)");
    }

    // ------------------------------------------------------------------------------------------
    // Close and restore in every state

    /** A part closed in any state asks its leader nothing more. */
    @ParameterizedTest
    @EnumSource(DvPartState.class)
    void testCloseInEveryState(DvPartState state) throws Exception {
        DvBucketPartReader reader = readerIn(state);
        assertThat(reader.state()).isEqualTo(state);
        int requests = server.requests().size();

        reader.close();

        assertThat(reader.state()).isEqualTo(CLOSED);
        assertThat(server.requests()).hasSize(requests);
        assertThatThrownBy(() -> reader.pollBatch(Duration.ofMillis(10)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("closed");
    }

    /**
     * An engine restores a part from the split state it checkpointed in any state, and reads it on:
     * the rows it emitted before and those it emits after are the bucket's rows, each once.
     */
    @ParameterizedTest
    @EnumSource(DvPartState.class)
    void testRestoreInEveryState(DvPartState state) throws Exception {
        Checkpoint checkpoint = checkpointIn(state);
        if (checkpoint == null) {
            // a part read to the end is not restored
            assertThat(state).isEqualTo(DONE);
            return;
        }

        DvBucketPartReader restored = new DvBucketPartReader(checkpoint.part, context);
        assertThat(restored.state()).isEqualTo(restoredState(state));
        Outcome outcome = read(restored);

        assertThat(outcome.failure).isNull();
        List<String> rows = new ArrayList<>(checkpoint.rows);
        rows.addAll(outcome.rows);
        assertThat(rows).containsExactlyInAnyOrderElementsOf(checkpoint.expected);
    }

    /** The state a part restored from its checkpoint in {@code state} starts in. */
    private static DvPartState restoredState(DvPartState state) {
        switch (state) {
            case DERIVING:
            case RESUMING:
                return state;
            case READING_LAKE:
            case READING_LOG:
            case CLOSED:
                // started, with the masks it kept
                return RESUMING;
            default:
                // nothing emitted: the part as assigned, or as resolved without its masks
                return FETCHING;
        }
    }

    /** A part starts in the state its stored form names, as the machine's javadoc has it. */
    @Test
    void testInitialStateOfAStoredPart() throws Exception {
        DvBucketPart masked = read(bucket.bucketPart()).resolved;
        DvBucketPart part = bucket.bucketPart();
        server.lose(PIN_ID);
        DvBucketPart folded = read(part).resolved;
        answer(Answer.PARTITION_DROPPED);
        DvBucketPart lakeOnly = read(bucket.bucketPart()).resolved;
        assertThat(folded.getReadMode()).isEqualTo(ReadMode.FOLDED);
        assertThat(lakeOnly.getReadMode()).isEqualTo(ReadMode.LAKE_ONLY);

        assertThat(initialState(bucket.bucketPart())).isEqualTo(FETCHING);
        assertThat(initialState(masked.withMaskState(null))).isEqualTo(FETCHING);
        assertThat(initialState(checkpoint(masked, 1, -1L))).isEqualTo(RESUMING);
        assertThat(initialState(checkpoint(masked, 1, -1L).withMaskState(null)))
                .isEqualTo(FETCHING);
        assertThat(initialState(folded.withMaskState(null))).isEqualTo(DERIVING);
        assertThat(initialState(checkpoint(folded, 2, 103L))).isEqualTo(RESUMING);
        assertThat(initialState(lakeOnly)).isEqualTo(READY);
        assertThat(initialState(lakeOnly.atPosition(1, 0, -1L))).isEqualTo(READY);
    }

    private DvPartState initialState(DvBucketPart part) throws Exception {
        try (DvBucketPartReader reader = new DvBucketPartReader(part, context)) {
            return reader.state();
        }
    }

    // ------------------------------------------------------------------------------------------

    /** A reader of the standard bucket brought to {@code state}. */
    private DvBucketPartReader readerIn(DvPartState state) throws Exception {
        DvBucketPartReader reader;
        switch (state) {
            case FETCHING:
                return new DvBucketPartReader(bucket.bucketPart(), context);
            case DERIVING:
                reader = new DvBucketPartReader(bucket.part(lake.plans.get(SNAPSHOT), 0), context);
                server.lose(PIN_ID);
                reader.step();
                return reader;
            case RESUMING:
                DvBucketPart resolved = read(bucket.bucketPart()).resolved;
                server.clearRequests();
                return new DvBucketPartReader(checkpoint(resolved, 1, -1L), context);
            case FAILED:
                answer(Answer.ROLLED_BACK);
                reader = new DvBucketPartReader(bucket.bucketPart(), context);
                assertThatThrownBy(reader::resolve)
                        .satisfies(
                                e ->
                                        assertThat(
                                                        ExceptionUtils.findThrowable(
                                                                e,
                                                                LakeTableRolledBackException.class))
                                                .isPresent());
                return reader;
            case CLOSED:
                reader = new DvBucketPartReader(bucket.bucketPart(), context);
                reader.resolve();
                reader.close();
                return reader;
            default:
                reader = new DvBucketPartReader(bucket.bucketPart(), context);
                reader.resolve();
                while (reader.state() != state) {
                    CloseableIterator<InternalRow> batch = reader.pollBatch(Duration.ofMillis(10));
                    if (batch != null) {
                        drain(batch, new ArrayList<>());
                    }
                }
                return reader;
        }
    }

    /**
     * What an engine checkpointed of a part, the rows it emitted before, and those the part returns
     * over its whole read.
     */
    private static final class Checkpoint {
        final DvBucketPart part;
        final List<String> rows;
        final List<String> expected;

        Checkpoint(DvBucketPart part, List<String> rows) {
            this(part, rows, AT_107);
        }

        Checkpoint(DvBucketPart part, List<String> rows, List<String> expected) {
            this.part = part;
            this.rows = rows;
            this.expected = expected;
        }
    }

    /**
     * What an engine checkpoints of a part of the standard bucket in {@code state}, as Flink's
     * DvBucketSplitState does: the part as assigned until it resolved, then as resolved, then with
     * its position and the masks it still needs. Null once the part was read to the end.
     */
    @Nullable
    private Checkpoint checkpointIn(DvPartState state) throws Exception {
        List<LakeSplit> files = lake.plans.get(SNAPSHOT);
        switch (state) {
            case FETCHING:
            case FAILED:
                // nothing resolved yet: the part as assigned
                readerIn(state).close();
                server.answers.clear();
                server.failures.clear();
                return new Checkpoint(bucket.bucketPart(), Collections.emptyList());
            case DERIVING:
                // derived when it started, then restored before it emitted rows
                return new Checkpoint(
                        bucket.part(files.subList(0, 1), 0).readAs(ReadMode.FOLDED),
                        Collections.emptyList(),
                        FIRST_FILE_AT_107);
            case READY:
                DvBucketPartReader ready = readerIn(READY);
                DvBucketPart resolved = ready.resolve();
                ready.close();
                return new Checkpoint(checkpoint(resolved, 0, -1L), Collections.emptyList());
            case DONE:
                return null;
            default:
                // RESUMING, READING_LAKE, CLOSED: after the first lake file; READING_LOG: after
                // the first log row
                return readUntil(state == READING_LOG);
        }
    }

    /**
     * Reads the standard bucket's part as an engine does up to the end of its first lake file, or
     * its first log row, and returns the checkpoint the engine takes there. RESUMING restores it.
     */
    private Checkpoint readUntil(boolean firstLogRow) throws Exception {
        List<String> rows = new ArrayList<>();
        try (DvBucketPartReader reader = new DvBucketPartReader(bucket.bucketPart(), context)) {
            DvBucketPart resolved = reader.resolve();
            while (true) {
                CloseableIterator<InternalRow> batch = reader.pollBatch(Duration.ofMillis(10));
                assertThat(batch).isNotNull();
                if (batch instanceof IndexedRowIterator && !(batch instanceof LogRowIterator)) {
                    int index = ((IndexedRowIterator) batch).getCurrentLakeSplitIndex();
                    drain(batch, rows);
                    if (!firstLogRow) {
                        return new Checkpoint(checkpoint(resolved, index + 1, -1L), rows);
                    }
                    continue;
                }
                LogRowIterator logRows = (LogRowIterator) batch;
                if (logRows.hasNext()) {
                    rows.add(rowString(logRows.next()));
                    long next = logRows.currentLogOffset() + 1;
                    batch.close();
                    return new Checkpoint(
                            checkpoint(resolved, resolved.lakeSplitCount(), next), rows);
                }
                batch.close();
            }
        }
    }

    /** The part an engine checkpoints at a position, with the masks it still needs. */
    private static DvBucketPart checkpoint(
            DvBucketPart resolved, int lakeSplitIndex, long nextLogOffset) {
        DvBucketPart split = resolved.atPosition(lakeSplitIndex, 0, nextLogOffset);
        DvBucketMaskState masks = split.getMaskState();
        if (masks == null) {
            return split;
        }
        if (!split.isStarted()) {
            // nothing emitted yet: a restore fetches masks again
            return split.withMaskState(null);
        }
        int fromLakeSplit = nextLogOffset >= 0 ? split.lakeSplitCount() : lakeSplitIndex;
        return split.withMaskState(
                masks.withoutLakeSplitsBefore(fromLakeSplit, split.getLakeSplits()));
    }

    private DvBucketPart partOf(Where where) {
        List<LakeSplit> files = lake.plans.get(SNAPSHOT);
        switch (where) {
            case WHOLE:
                return bucket.bucketPart();
            case FILES:
                return bucket.part(files.subList(0, 1), 0);
            default:
                return bucket.part(files, 0).atPosition(1, 0, -1L);
        }
    }

    /** The rows a part read to its end returns. */
    private static List<String> expectedRows(Where where, DvBucketPart resolved) {
        if (resolved.getReadMode() == ReadMode.LAKE_ONLY) {
            return LAKE_ROWS;
        }
        switch (where) {
            case FILES:
                return FIRST_FILE_AT_107;
            case STARTED:
                // the first lake file was read before
                return SECOND_FILE_AT_107;
            default:
                return AT_107;
        }
    }

    /** Gives {@code answer} to the part's fetch, and to every retry of it the fetch makes. */
    private void answer(Answer answer) {
        server.failures.clear();
        for (int i = 0; i < attemptsOf(answer); i++) {
            switch (answer) {
                case MASKS:
                    return;
                case VIEW_LOST:
                    server.lose(PIN_ID);
                    return;
                case NOT_READY:
                    server.failures.add(new DeletionVectorsNotReadyException("recovering"));
                    break;
                case LEADER_LOST:
                    server.failures.add(new NotLeaderOrFollowerException("no leader"));
                    break;
                case PARTITION_DROPPED:
                    server.failures.add(new PartitionNotExistException("dropped"));
                    break;
                case ROLLED_BACK:
                    server.failures.add(new LakeTableRolledBackException("rolled back"));
                    break;
                case INTERRUPTED:
                    // the fetch waits, and the engine cancels the read meanwhile
                    context.interruptSleeps = true;
                    server.failures.add(new DeletionVectorsNotReadyException("rebuilding"));
                    break;
                default:
                    server.failures.add(new InvalidRequestException("bad"));
            }
        }
    }

    /** The requests a mask fetch sends before it gives up on {@code answer}. */
    private static int attemptsOf(Answer answer) {
        if (answer == Answer.LEADER_LOST) {
            return DvMaskFetcher.MAX_LEADER_RETRIES + 1;
        }
        if (answer != Answer.NOT_READY) {
            return 1;
        }
        int attempts = 1;
        long waitedMs = 0;
        long backoffMs = DvMaskFetcher.INITIAL_BACKOFF_MS;
        while (waitedMs < DvMaskFetcher.MAX_NOT_READY_WAIT_MS) {
            waitedMs += backoffMs;
            backoffMs = Math.min(backoffMs * 2, DvMaskFetcher.MAX_NOT_READY_BACKOFF_MS);
            attempts++;
        }
        return attempts;
    }

    /** What a reader read of a part to its end, how it resolved it, and its states. */
    private static final class Outcome {
        final List<String> rows = new ArrayList<>();
        @Nullable DvBucketPart resolved;
        @Nullable Exception failure;
        List<DvPartState> history;
    }

    private Outcome read(DvBucketPart part) {
        return read(new DvBucketPartReader(part, context));
    }

    private Outcome read(DvBucketPartReader reader) {
        Outcome outcome = new Outcome();
        try {
            outcome.resolved = reader.resolve();
            CloseableIterator<InternalRow> batch;
            while ((batch = reader.pollBatch(Duration.ofMillis(10))) != null) {
                drain(batch, outcome.rows);
            }
        } catch (Exception e) {
            outcome.failure = e;
        } finally {
            // a reader interrupted while it fetched masks interrupts its thread again
            Thread.interrupted();
            try {
                reader.close();
            } catch (Exception e) {
                outcome.failure = outcome.failure == null ? e : outcome.failure;
            }
        }
        outcome.history = new ArrayList<>(reader.history());
        return outcome;
    }

    private static void drain(CloseableIterator<InternalRow> batch, List<String> rows) {
        while (batch.hasNext()) {
            rows.add(rowString(batch.next()));
        }
        batch.close();
    }
}
