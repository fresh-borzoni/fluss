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

import org.apache.fluss.server.kv.dv.DvReadPolicy.Action;
import org.apache.fluss.server.kv.dv.DvReadPolicy.Answer;

import org.junit.jupiter.api.Test;

import javax.annotation.Nullable;

import java.util.Collections;
import java.util.Random;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests of {@link DvReadPolicy}: the answers to pins that do not wait, the newest complete view or
 * not ready, as a function of the state.
 */
class DvReadPolicyTest {

    private static final long NOW = TimeUnit.SECONDS.toNanos(1_000);
    private static final long REUSE = TimeUnit.MILLISECONDS.toNanos(100);

    @Test
    void testClosedAndUnrecoveredBucketsServeNothing() {
        assertThat(answer(state().kind(DvState.Kind.CLOSED), -1).action).isEqualTo(Action.CLOSED);
        Answer unrecovered = answer(state().kind(DvState.Kind.UNRECOVERED).covered(-1), -1);
        assertThat(unrecovered.action).isEqualTo(Action.NOT_READY);
        assertThat(unrecovered.notReadyCause).isEqualTo("takeover");
    }

    @Test
    void testBucketWithNothingCompleteToServeIsNotReady() {
        Answer rebuild =
                answer(state().kind(DvState.Kind.REBUILDING).covered(-1).covers(false), -1);
        assertThat(rebuild.action).isEqualTo(Action.NOT_READY);
        assertThat(rebuild.notReadyCause).isEqualTo("rebuild");
        assertThat(rebuild.startRecovery).isTrue();

        Answer replay = answer(state().present(false), -1);
        assertThat(replay.action).isEqualTo(Action.NOT_READY);
        assertThat(replay.notReadyCause).isEqualTo("replay");
        assertThat(replay.startReplay).isTrue();
        assertThat(replay.startRecovery).isFalse();
        // after a disk failure the replay waits for its backoff
        assertThat(answer(state().present(false).diskRetry(true), -1).startReplay).isFalse();

        Answer lookups = answer(state().drained(false).rebuiltLookups(true), 12);
        assertThat(lookups.action).isEqualTo(Action.NOT_READY);
        assertThat(lookups.notReadyCause).isEqualTo("lookups");
        // a rebuild's lookups run without a nudge
        assertThat(lookups.startResolve).isFalse();
    }

    @Test
    void testPendingLookupsServeTheLatestFrontierOrTheLakeAlone() {
        DvFrontier latest = frontier(100, 14, NOW - TimeUnit.SECONDS.toNanos(5));
        Answer ready = answer(state().drained(false).latest(latest), 14);
        assertThat(ready.action).isEqualTo(Action.SERVE);
        assertThat(ready.snapshotId).isEqualTo(100L);
        assertThat(ready.frontier).isEqualTo("ready");
        assertThat(ready.masks.getLogEndOffset()).isEqualTo(14L);
        assertThat(ready.masks.getHighWatermark()).isEqualTo(20L);
        assertThat(ready.startResolve).isTrue();

        // no frontier as new as the served cut: the lake alone, if its readable offset reaches it
        Answer lake = answer(state().drained(false).latest(latest).readable(16), 15);
        assertThat(lake.action).isEqualTo(Action.SERVE);
        assertThat(lake.snapshotId).isEqualTo(100L);
        assertThat(lake.frontier).isEqualTo("lake");
        assertThat(lake.masks.getLogEndOffset()).isEqualTo(16L);
        assertThat(lake.masks.getLakeDvEntries()).isEmpty();

        // else the pin is not ready at once, and the lookups are nudged
        Answer notReady = answer(state().drained(false).latest(latest), 15);
        assertThat(notReady.action).isEqualTo(Action.NOT_READY);
        assertThat(notReady.notReadyCause).isEqualTo("lookups");
        assertThat(notReady.startResolve).isTrue();
    }

    @Test
    void testDrainedLookupsReuseTheLatestFrontierOnlyForAMoment() {
        DvFrontier fresh = frontier(100, 14, NOW - REUSE / 2);
        Answer reused = answer(state().latest(fresh), 14);
        assertThat(reused.action).isEqualTo(Action.SERVE);
        assertThat(reused.startResolve).isFalse();

        DvFrontier old = frontier(100, 14, NOW - 2 * REUSE);
        assertThat(answer(state().latest(old), 14).action).isEqualTo(Action.BUILD);
        assertThat(answer(state(), 14).action).isEqualTo(Action.BUILD);
    }

    /**
     * Across a switch from 100 to 101, the frontier of 100 is the newest complete view until 101
     * has a frontier of its own; the pin gets the snapshot of the frontier it is served.
     */
    @Test
    void testKeptFrontierServesTheSnapshotBeforeUntilTheCoveredOneHasItsOwn() {
        DvFrontier kept = frontier(100, 14, NOW);
        DvState deriving = state().covered(101).readable(12).drained(false).kept(kept).build();
        Answer previous = answer(deriving, 14);
        assertThat(previous.action).isEqualTo(Action.SERVE);
        assertThat(previous.snapshotId).isEqualTo(100L);
        assertThat(previous.frontier).isEqualTo("previous");
        assertThat(previous.masks.getLogEndOffset()).isEqualTo(14L);
        assertThat(previous.masks.getSnapshotStartOffset()).isEqualTo(10L);

        // so does a replay of 101's change list
        Answer replaying = answer(state().covered(101).readable(12).present(false).kept(kept), 14);
        assertThat(replaying.action).isEqualTo(Action.SERVE);
        assertThat(replaying.snapshotId).isEqualTo(100L);

        // a kept frontier below the served cut serves nothing: 101's masks are not complete
        assertThat(answer(deriving, 15).action).isEqualTo(Action.NOT_READY);
        // nor once the covered state has a frontier of its own
        DvState own =
                state().covered(101)
                        .readable(12)
                        .drained(false)
                        .kept(kept)
                        .latest(frontier(101, 15, NOW))
                        .build();
        Answer covered = answer(own, 14);
        assertThat(covered.snapshotId).isEqualTo(101L);
        assertThat(covered.masks.getLogEndOffset()).isEqualTo(15L);
    }

    @Test
    void testWaitingPinTakesTheLatestFrontierOnlyUpToItsFloor() {
        DvState s = state().latest(frontier(100, 14, 0)).build();
        assertThat(DvReadPolicy.servesWaitingRead(s, 14)).isTrue();
        assertThat(DvReadPolicy.servesWaitingRead(s, 15)).isFalse();
        assertThat(DvReadPolicy.servesWaitingRead(state().build(), 0)).isFalse();
        assertThat(
                        DvReadPolicy.servesWaitingRead(
                                state().latest(frontier(100, 14, 0)).covers(false).build(), 0))
                .isFalse();
    }

    /** No answer, in any state, serves masks below the served cut or goes back in time. */
    @Test
    void testServedMasksAreNeverBelowTheServedCut() {
        Random random = new Random(42);
        for (int i = 0; i < 20_000; i++) {
            long servedCut = random.nextInt(30);
            long covered = 100 + random.nextInt(3) - 1;
            Builder b =
                    state().covered(random.nextInt(8) == 0 ? -1 : covered)
                            .covers(random.nextInt(8) != 0)
                            .readable(random.nextInt(30))
                            .present(random.nextInt(5) != 0)
                            .drained(random.nextBoolean())
                            .rebuiltLookups(random.nextBoolean());
            if (random.nextBoolean()) {
                b.latest(frontier(covered, random.nextInt(30), NOW - random.nextInt(200_000_000)));
            }
            if (random.nextBoolean()) {
                b.kept(frontier(covered - 1, random.nextInt(30), NOW));
            }
            DvState s = b.build();
            Answer a = answer(s, servedCut);
            if (a.action == Action.SERVE) {
                assertThat(a.masks.getLogEndOffset())
                        .as("%s %s", s, a)
                        .isGreaterThanOrEqualTo(servedCut);
                assertThat(a.snapshotId).as("%s %s", s, a).isIn(covered, covered - 1, -1L);
            }
        }
    }

    // ------------------------------------------------------------------------------------------

    private Answer answer(Builder b, long servedCut) {
        return answer(b.build(), servedCut);
    }

    private Answer answer(DvState s, long servedCut) {
        return DvReadPolicy.noWait(s, servedCut, 20, NOW, REUSE);
    }

    private static DvFrontier frontier(long snapshotId, long cut, long builtAtNanos) {
        long start = snapshotId == 100 ? 10 : 12;
        DvSnapshot masks =
                new DvSnapshot(Collections.emptyMap(), null, Math.max(cut, start), start, cut);
        return new DvFrontier(snapshotId, masks, builtAtNanos);
    }

    /** A bucket covering snapshot 100 from offset 10, its masks exact, nothing kept. */
    private static Builder state() {
        return new Builder();
    }

    private static final class Builder {
        private DvState.Kind kind = DvState.Kind.COVERING;
        private long covered = 100;
        private boolean covers = true;
        private long readable = 10;
        private boolean present = true;
        private boolean diskRetry;
        private boolean drained = true;
        private boolean rebuiltLookups;
        @Nullable private DvFrontier latest;
        @Nullable private DvFrontier kept;

        Builder kind(DvState.Kind kind) {
            this.kind = kind;
            return this;
        }

        Builder covered(long covered) {
            this.covered = covered;
            return this;
        }

        Builder covers(boolean covers) {
            this.covers = covers;
            return this;
        }

        Builder readable(long readable) {
            this.readable = readable;
            return this;
        }

        Builder present(boolean present) {
            this.present = present;
            return this;
        }

        Builder diskRetry(boolean diskRetry) {
            this.diskRetry = diskRetry;
            return this;
        }

        Builder drained(boolean drained) {
            this.drained = drained;
            return this;
        }

        Builder rebuiltLookups(boolean rebuiltLookups) {
            this.rebuiltLookups = rebuiltLookups;
            return this;
        }

        Builder latest(DvFrontier latest) {
            this.latest = latest;
            return this;
        }

        Builder kept(DvFrontier kept) {
            this.kept = kept;
            return this;
        }

        DvState build() {
            return new DvState(
                    kind,
                    null,
                    covered,
                    readable,
                    present,
                    diskRetry,
                    drained,
                    rebuiltLookups,
                    latest,
                    kept,
                    covers,
                    0);
        }
    }
}
