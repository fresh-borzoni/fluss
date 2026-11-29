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
import org.apache.fluss.exception.NotLeaderOrFollowerException;
import org.apache.fluss.lake.writer.RoundMaskMismatchException;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.ChangeType;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.roaringbitmap.longlong.Roaring64Bitmap;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link PlannedRound}. */
class PlannedRoundTest {

    private static final TablePath TABLE = TablePath.of("db", "t");
    private static final TableBucket BUCKET = new TableBucket(1L, 0);

    // 0 +I k1, 1 +I k2, 2 -U k1, 3 +U k1, 4 -D k2, 5 +I k3, 6 -U k3, 7 +U k3, 8 +I k4
    private static final ChangeType[] ROUND = {
        ChangeType.INSERT,
        ChangeType.INSERT,
        ChangeType.UPDATE_BEFORE,
        ChangeType.UPDATE_AFTER,
        ChangeType.DELETE,
        ChangeType.INSERT,
        ChangeType.UPDATE_BEFORE,
        ChangeType.UPDATE_AFTER,
        ChangeType.INSERT
    };

    @Test
    void testARoundReadWholeCompletes() throws Exception {
        assertThat(read(offsets())).isEqualTo("written [3, 4, 7, 8]");
    }

    /**
     * A record of the round the reader did not get keeps the round from completing, also one the
     * leader's count of changes does not see: a -U, or the +I of a key the round leaves live.
     */
    @ParameterizedTest
    @ValueSource(longs = {0, 2, 3, 4, 6, 8})
    void testARoundThatMissesARecordDoesNotComplete(long missing) throws Exception {
        List<Long> offsets = offsets();
        offsets.remove(Long.valueOf(missing));
        assertThat(read(offsets)).isEqualTo("not read whole: it read 8 of its 9 offsets");
    }

    /**
     * A record the reader got twice keeps the round from completing, also a +I the leader's count
     * of changes does not see, which the masked writer got twice.
     */
    @ParameterizedTest
    @ValueSource(longs = {1, 3, 4, 8})
    void testARoundThatGetsARecordTwiceDoesNotComplete(long twice) throws Exception {
        List<Long> offsets = offsets();
        offsets.add(offsets.indexOf(twice) + 1, twice);
        assertThat(read(offsets))
                .isEqualTo("not read whole: a record of it came twice or out of order");
    }

    @Test
    void testARoundReadOutOfOrderDoesNotComplete() throws Exception {
        List<Long> offsets = offsets();
        Collections.swap(offsets, 5, 6);
        assertThat(read(offsets))
                .isEqualTo("not read whole: a record of it came twice or out of order");
    }

    /** The offsets of batches without records count as read, those of the round only. */
    @Test
    void testOffsetsWithoutRecordsCountWithinTheRound() throws Exception {
        PlannedRound round = roundWithMask(split(10, 20), new Roaring64Bitmap());
        for (long offset = 10; offset < 15; offset++) {
            round.read(offset, 0);
        }
        round.readWithoutRecords(5, 10);
        assertThat(round.notReadWhole()).isEqualTo("it read 5 of its 10 offsets");
        round.readWithoutRecords(15, 18);
        round.readWithoutRecords(18, 25);
        assertThat(round.notReadWhole()).isNull();
    }

    /** The next attempt drops the previous mask and waits to fetch it again. */
    @Test
    void testARoundReadAgainCountsItsOffsetsAfresh() throws Exception {
        PlannedRound round = maskedRound();
        round.subscribed(true);
        for (long offset = 0; offset < 5; offset++) {
            round.read(offset, 0);
        }
        assertThat(round.attempt()).isEqualTo(1);
        CompletableFuture<RoundMask.Fetched> firstFetch = round.fetch();

        assertThat(round.attemptAgain(0)).isEqualTo(2);
        assertThat(round.attempt()).isEqualTo(2);
        assertThat(round.mask()).isNull();
        assertThat(round.subscribed()).isFalse();
        assertThat(round.waitsToFetch()).isTrue();
        assertThat(round.fetch()).isNull();
        assertThat(firstFetch).isDone();

        takeMask(round, offsetsOf(0, 1, 5));
        for (long offset = 0; offset < ROUND.length; offset++) {
            round.read(offset, 0);
        }
        assertThat(round.notReadWhole()).isNull();
    }

    /**
     * A fetched mask that is not of its round is a mismatch, which the round's next attempt
     * settles, not a failure of the fetch; any other failure of the fetch is one.
     */
    @Test
    void testAMaskNotOfItsRoundIsAMismatch() throws Exception {
        PlannedRound round = new PlannedRound(split(0, ROUND.length), 0);
        round.startFetch(failed(new RoundMaskMismatchException("of leader epochs 3 and 4")), 0);
        assertThat(round.failure()).isNull();
        assertThatThrownBy(() -> round.tryTakeMask(0))
                .isInstanceOf(RoundMaskMismatchException.class)
                .hasMessage("of leader epochs 3 and 4");
        assertThat(round.mask()).isNull();

        round.attemptAgain(0);
        NotLeaderOrFollowerException moved = new NotLeaderOrFollowerException("moved");
        round.startFetch(failed(moved), 0);
        assertThat(round.failure()).isSameAs(moved);
        assertThat(round.tryTakeMask(0)).isFalse();
    }

    /**
     * The fetch of a round's deletes goes on across its attempts, as they do not depend on how the
     * round is read: the next attempt neither stops it nor starts another.
     */
    @Test
    void testTheDeletesFetchOutlivesAnAttempt() throws Exception {
        PlannedRound round = maskedRound();
        assertThat(round.deletesFetchStarted()).isFalse();
        RoundDeletesPreparation<Object> deletes =
                RoundDeletesPreparation.failed(
                        BUCKET, new IllegalStateException("x"), new RoundDeletesMemory(1024));
        round.startDeletes(deletes);
        round.attemptAgain(0);
        assertThat(round.deletesFetchStarted()).isTrue();
        assertThat(deletes.canceled()).isFalse();
        assertThat(round.<Object>takeDeletes()).isSameAs(deletes);
    }

    /**
     * While its mask is fetched a round holds the most heap a mask may take, then what the mask
     * takes, and none once its next attempt waits or it is released.
     */
    @Test
    void testTheHeapOfARoundsMask() throws Exception {
        TieringLogSplit split = split(0, ROUND.length);
        PlannedRound round = new PlannedRound(split, 0);
        assertThat(round.waitsToFetch()).isTrue();
        assertThat(round.maskBytes()).isZero();
        assertThat(round.tryTakeMask(0)).isFalse();

        CompletableFuture<RoundMask.Fetched> fetched = new CompletableFuture<>();
        round.startFetch(fetched, 0);
        assertThat(round.waitsToFetch()).isFalse();
        assertThat(round.maskBytes()).isEqualTo(PlannedRound.maxMaskBytes(split));
        assertThat(round.tryTakeMask(0)).isFalse();

        fetched.complete(new RoundMask.Fetched(offsetsOf(0, 1, 5), 3L, false));
        assertThat(round.tryTakeMask(0)).isTrue();
        assertThat(round.maskBytes()).isEqualTo(round.mask().bytes()).isPositive();
        round.attemptAgain(0);
        assertThat(round.maskBytes()).isZero();

        takeMask(round, offsetsOf(0, 1, 5));
        round.release();
        assertThat(round.maskBytes()).isZero();
    }

    /** Masks of every density take at most the heap the reader holds for them before the fetch. */
    @ParameterizedTest
    @ValueSource(ints = {1, 2, 3, 16, 17, 4096, 70_000, 0})
    void testAMaskTakesAtMostTheHeapHeldForIt(int every) {
        long start = 12_345;
        long end = start + 1_000_003;
        Roaring64Bitmap offsets = new Roaring64Bitmap();
        Random random = new Random(every);
        for (long offset = start; offset < end; offset++) {
            if (every > 0 ? (offset - start) % every == 0 : random.nextInt(3) == 0) {
                offsets.addLong(offset);
            }
        }
        RoundMask mask = new RoundMask(BUCKET, new RoundMask.Fetched(offsets, null, false));
        assertThat(mask.bytes()).isLessThanOrEqualTo(PlannedRound.maxMaskBytes(split(start, end)));
    }

    @Test
    void testReleaseDiscardsThePreparationUnlessHandedOver() {
        RoundDeletesMemory memory = new RoundDeletesMemory(1024);
        PlannedRound dropped = new PlannedRound(split(0, 10), 0);
        dropped.startDeletes(
                RoundDeletesPreparation.failed(
                        new TableBucket(1L, 0), new IllegalStateException("x"), memory));
        dropped.release();
        assertThat(dropped.takeDeletes()).isNull();

        PlannedRound completed = new PlannedRound(split(0, 10), 0);
        RoundDeletesPreparation<Object> handedOver =
                RoundDeletesPreparation.failed(
                        new TableBucket(1L, 0), new IllegalStateException("y"), memory);
        completed.startDeletes(handedOver);
        assertThat(completed.<Object>takeDeletes()).isSameAs(handedOver);
        completed.release();
        assertThat(completed.takeDeletes()).isNull();
    }

    /**
     * Reads the round's records at the given offsets as the reader does, and says how the round
     * ends: written through its mask, or why not.
     */
    private static String read(List<Long> offsets) throws Exception {
        PlannedRound round = maskedRound();
        RoundMask mask = round.mask();
        List<Long> written = new ArrayList<>();
        for (long offset : offsets) {
            round.read(offset, 0);
            if (mask.pass(offset, ROUND[(int) offset])) {
                written.add(offset);
            }
        }
        String notReadWhole = round.notReadWhole();
        if (notReadWhole != null) {
            return "not read whole: " + notReadWhole;
        }
        mask.finish();
        return "written " + written;
    }

    /** The round, through its leader's mask: k1 at 0, k2 at 1 and k3 at 5 are superseded. */
    private static PlannedRound maskedRound() throws Exception {
        return roundWithMask(split(0, ROUND.length), offsetsOf(0, 1, 5));
    }

    private static PlannedRound roundWithMask(TieringLogSplit split, Roaring64Bitmap offsets)
            throws Exception {
        PlannedRound round = new PlannedRound(split, 0);
        takeMask(round, offsets);
        return round;
    }

    /** Fetches the round's mask of {@code offsets} and takes it. */
    private static void takeMask(PlannedRound round, Roaring64Bitmap offsets) throws Exception {
        round.startFetch(
                CompletableFuture.completedFuture(
                        new RoundMask.Fetched(offsets, (long) offsets.getIntCardinality(), false)),
                0);
        assertThat(round.tryTakeMask(0)).isTrue();
        assertThat(round.mask()).isNotNull();
    }

    private static CompletableFuture<RoundMask.Fetched> failed(Exception failure) {
        CompletableFuture<RoundMask.Fetched> failed = new CompletableFuture<>();
        failed.completeExceptionally(failure);
        return failed;
    }

    private static List<Long> offsets() {
        List<Long> offsets = new ArrayList<>();
        for (long offset = 0; offset < ROUND.length; offset++) {
            offsets.add(offset);
        }
        return offsets;
    }

    private static Roaring64Bitmap offsetsOf(long... offsets) {
        Roaring64Bitmap bitmap = new Roaring64Bitmap();
        for (long offset : offsets) {
            bitmap.addLong(offset);
        }
        return bitmap;
    }

    private static TieringLogSplit split(long start, long end) {
        return TieringLogSplit.plannedRound(TABLE, BUCKET, null, start, end, 1L, false);
    }
}
