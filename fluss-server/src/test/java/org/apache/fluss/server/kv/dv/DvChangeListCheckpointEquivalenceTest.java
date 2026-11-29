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
import org.apache.fluss.server.kv.dv.DvChangeListWorkload.Entry;
import org.apache.fluss.server.kv.dv.DvChangeListWorkload.Kind;
import org.apache.fluss.server.kv.dv.DvChangeListWorkload.Model;
import org.apache.fluss.server.kv.dv.DvChangeListWorkload.Record;
import org.apache.fluss.server.kv.snapshot.DvChangeListHandle;
import org.apache.fluss.server.kv.snapshot.RowTtlFilterState;
import org.apache.fluss.utils.clock.ManualClock;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

import static org.apache.fluss.testutils.common.CommonTestUtils.retry;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A change list rebuilt from a checkpoint at a KV snapshot's offset X and a replay from X equals a
 * full replay from the readable offset and the write path's, on the {@link DvChangeListWorkload}
 * model and on the change lists the owner installs.
 *
 * <p>With row TTL this holds while no version at or after the readable offset o has expired. The
 * leader's cap keeps that true for every o at or above P, the highest readable offset it capped its
 * filter for; below P the checkpoint may differ.
 */
class DvChangeListCheckpointEquivalenceTest extends DvCheckpointTestBase {

    // the row TTL of the workloads, in batches of a second
    private static final int TTL_STEPS = 4;

    @Test
    void testInsertBeforeXUpdatedAfterX() {
        // k1 is inserted in [o, X) and updated after X: the update supersedes a log version that a
        // change list at X alone does not know
        DvChangeListWorkload w = new DvChangeListWorkload();
        w.upsert("k0").endBatch(); // 0
        long o = w.end();
        w.upsert("k1").endBatch(); // 1
        long x = w.end();
        w.upsert("k1").endBatch(); // 2, 3
        List<Entry> checkpoint = Model.writePath(w, o);

        List<Entry> rebuilt = Model.fromCheckpoint(w, checkpoint, x, o);

        assertThat(rebuilt).containsExactly(new Entry(3, "k1", 1));
        assertThat(rebuilt).isEqualTo(Model.fullReplay(w, o));
        assertThat(rebuilt).isEqualTo(Model.writePath(w, o));
    }

    @Test
    void testDeleteBeforeXReinsertAfterX() {
        DvChangeListWorkload w = new DvChangeListWorkload();
        w.upsert("k1").endBatch(); // 0, tiered
        long o = w.end();
        w.delete("k1").endBatch(); // 1 supersedes the lake row
        long x = w.end();
        w.upsert("k1").endBatch(); // 2, an insert: supersedes nothing
        w.upsert("k1").endBatch(); // 3, 4 supersedes 2
        List<Entry> checkpoint = Model.writePath(w, o);

        List<Entry> rebuilt = Model.fromCheckpoint(w, checkpoint, x, o);

        assertThat(rebuilt).containsExactly(new Entry(1, "k1", -1), new Entry(4, "k1", 2));
        assertThat(rebuilt).isEqualTo(Model.fullReplay(w, o));
    }

    @Test
    void testLakeRowUpdatedOnlyAfterX() {
        DvChangeListWorkload w = new DvChangeListWorkload();
        w.upsert("k1").upsert("k2").endBatch(); // 0, 1, tiered
        long o = w.end();
        w.upsert("k2").endBatch(); // 2, 3
        long x = w.end();
        w.upsert("k1").endBatch(); // 4, 5: k1's version at X, 0, is below o, so -1

        assertThat(Model.fromCheckpoint(w, Model.writePath(w, o), x, o))
                .containsExactly(new Entry(3, "k2", -1), new Entry(5, "k1", -1))
                .isEqualTo(Model.fullReplay(w, o));
    }

    @Test
    void testRandomWorkloads() {
        Random random = new Random(20261114L);
        int checked = 0;
        for (int run = 0; run < 300; run++) {
            DvChangeListWorkload w =
                    DvChangeListWorkload.random(
                            random, 1 + random.nextInt(40), 1 + random.nextInt(60), 8);
            List<Long> boundaries = new ArrayList<>(w.kvAt.keySet());
            for (int pick = 0; pick < 20; pick++) {
                // the old leader covered exported <= o; the KV snapshot is at x >= o
                long[] three = sortedPicks(random, boundaries);
                long exported = three[0];
                long o = three[1];
                long x = three[2];
                List<Entry> expected = Model.fullReplay(w, o);
                assertThat(Model.writePath(w, o)).isEqualTo(expected);
                // the old leader's change list came from its write path ...
                assertThat(Model.fromCheckpoint(w, Model.writePath(w, exported), x, o))
                        .as("run %d: exported %d, o %d, x %d", run, exported, o, x)
                        .isEqualTo(expected);
                // ... or from a replay from its readable offset, naming earlier versions -1
                assertThat(Model.fromCheckpoint(w, replayed(w, exported), x, o))
                        .as("run %d: replayed from %d, o %d, x %d", run, exported, o, x)
                        .isEqualTo(expected);
                checked++;
            }
        }
        assertThat(checked).isEqualTo(6000);
    }

    @Test
    void testOwnersChangeListsAreTheModels() throws Exception {
        Random random = new Random(20261115L);
        int fromCheckpoint = 0;
        for (int run = 0; run < 30; run++) {
            DvChangeListWorkload w =
                    DvChangeListWorkload.random(
                            random, 1 + random.nextInt(30), 2 + random.nextInt(40), 6);
            List<Long> boundaries = new ArrayList<>(w.kvAt.keySet());
            long[] three = sortedPicks(random, boundaries);
            long exported = three[0];
            long o = three[1];
            long x = three[2];
            boolean spill = run % 2 == 1;
            String at = String.format("run %d: exported %d, o %d, x %d", run, exported, o, x);

            Leader live = liveLeader(w, exported);
            DvChangeListHandle part = export(live, 1, x);
            Leader rebuilt = leader("rebuilt", w, o, w.end(), kvSnapshot(x, part));
            rebuilt.manager.setSpillReplayVersions(spill);
            rebuilt.src.restored = restored(part, x, view(w.kvAt.get(x)));
            rebuilt.manager.recover(rebuilt.src);
            Leader full = leader("full", w, o, w.end());
            full.manager.setSpillReplayVersions(spill);
            full.manager.recover(full.src);

            List<Entry> expected = Model.fullReplay(w, o);
            assertThat(changeList(live, o)).as(at).isEqualTo(Model.writePath(w, o));
            assertThat(changeList(full, o)).as(at).isEqualTo(expected);
            assertThat(rebuilt.manager.lastRebuildCheckpointFields())
                    .as(at)
                    .contains("ckpt=used", "replay_from=" + x);
            assertThat(changeList(rebuilt, o))
                    .as(at)
                    .isEqualTo(Model.fromCheckpoint(w, Model.writePath(w, exported), x, o))
                    .isEqualTo(expected);
            fromCheckpoint++;
            closeAll();
        }
        assertThat(fromCheckpoint).isEqualTo(30);
    }

    @Test
    void testRandomWorkloadsWithRowTtl() {
        Random random = new Random(20261116L);
        int safe = 0;
        int unsafe = 0;
        int differing = 0;
        for (int run = 0; run < 300; run++) {
            DvChangeListWorkload w =
                    DvChangeListWorkload.randomWithRowTtl(
                            random, 1 + random.nextInt(20), 2 + random.nextInt(40), 6, TTL_STEPS);
            List<Long> boundaries = new ArrayList<>(w.kvAt.keySet());
            for (int pick = 0; pick < 20; pick++) {
                long[] three = sortedPicks(random, boundaries);
                long exported = three[0];
                long o = three[1];
                long x = three[2];
                String at = String.format("run %d: exported %d, o %d, x %d", run, exported, o, x);
                List<Entry> expected = Model.fullReplay(w, o);
                List<Entry> fromWritePath =
                        Model.fromCheckpoint(w, Model.writePath(w, exported), x, o);
                if (w.safeFrom(o)) {
                    safe++;
                    assertThat(Model.writePath(w, o)).as(at).isEqualTo(expected);
                    assertThat(fromWritePath).as(at).isEqualTo(expected);
                    assertThat(Model.fromCheckpoint(w, replayed(w, exported), x, o))
                            .as(at)
                            .isEqualTo(expected);
                } else {
                    unsafe++;
                    // without the cap: a version at or after o expired, so a TTL passed since the
                    // first write at or after o
                    assertThat(w.now())
                            .as(at)
                            .isGreaterThanOrEqualTo(w.firstWriteTime(o) + w.ttlMs);
                    if (!fromWritePath.equals(expected)) {
                        differing++;
                    }
                }
            }
        }
        assertThat(safe).isGreaterThan(500);
        assertThat(unsafe).isGreaterThan(500);
        // without the guard, some of the unsafe ones would be wrong
        assertThat(differing).isPositive();
    }

    /**
     * With the leader's cap no version at or after P expires before it is tiered, so for every o >=
     * P the write path, a checkpoint at any X >= o and a full replay agree.
     */
    @Test
    void testRandomWorkloadsWithCappedRowTtl() {
        Random random = new Random(20261115L);
        int picks = 0;
        int lostBelowP = 0;
        int expired = 0;
        for (int run = 0; run < 300; run++) {
            DvChangeListWorkload w =
                    DvChangeListWorkload.randomWithCappedRowTtl(
                            random,
                            1 + random.nextInt(20),
                            2 + random.nextInt(40),
                            6,
                            TTL_STEPS,
                            false);
            expired += w.expiredVersions.size();
            long p = w.cappedFrom();
            List<Long> boundaries = new ArrayList<>(w.kvAt.keySet());
            for (int pick = 0; pick < 20; pick++) {
                long[] three = sortedPicks(random, boundaries);
                long exported = three[0];
                long o = three[1];
                long x = three[2];
                String at =
                        String.format(
                                "run %d: exported %d, o %d, x %d, P %d", run, exported, o, x, p);
                if (o < p) {
                    if (!w.safeFrom(o)) {
                        lostBelowP++;
                    }
                    continue;
                }
                picks++;
                List<Entry> expected = Model.fullReplay(w, o);
                assertThat(w.safeFrom(o)).as(at).isTrue();
                assertThat(Model.writePath(w, o)).as(at).isEqualTo(expected);
                assertThat(Model.fromCheckpoint(w, Model.writePath(w, exported), x, o))
                        .as(at)
                        .isEqualTo(expected);
                assertThat(Model.fromCheckpoint(w, replayed(w, exported), x, o))
                        .as(at)
                        .isEqualTo(expected);
            }
        }
        assertThat(picks).isGreaterThan(1000);
        // the workloads do expire versions, some of them after o, below P
        assertThat(expired).isGreaterThan(1000);
        assertThat(lostBelowP).isPositive();
    }

    /**
     * As {@link #testRandomWorkloadsWithCappedRowTtl}, with late, backfilled and never-expiring
     * writes by event time.
     */
    @Test
    void testRandomWorkloadsWithCappedEventTimeRowTtl() {
        Random random = new Random(20261116L);
        int picks = 0;
        int lostBelowP = 0;
        int expired = 0;
        for (int run = 0; run < 300; run++) {
            DvChangeListWorkload w =
                    DvChangeListWorkload.randomWithCappedRowTtl(
                            random,
                            1 + random.nextInt(20),
                            2 + random.nextInt(40),
                            6,
                            TTL_STEPS,
                            true);
            expired += w.expiredVersions.size();
            long p = w.cappedFrom();
            List<Long> boundaries = new ArrayList<>(w.kvAt.keySet());
            for (int pick = 0; pick < 20; pick++) {
                long[] three = sortedPicks(random, boundaries);
                long exported = three[0];
                long o = three[1];
                long x = three[2];
                String at =
                        String.format(
                                "run %d: exported %d, o %d, x %d, P %d", run, exported, o, x, p);
                if (o < p) {
                    if (!w.safeFrom(o)) {
                        lostBelowP++;
                    }
                    continue;
                }
                picks++;
                List<Entry> expected = Model.fullReplay(w, o);
                assertThat(w.safeFrom(o)).as(at).isTrue();
                assertThat(Model.writePath(w, o)).as(at).isEqualTo(expected);
                assertThat(Model.fromCheckpoint(w, Model.writePath(w, exported), x, o))
                        .as(at)
                        .isEqualTo(expected);
                assertThat(Model.fromCheckpoint(w, replayed(w, exported), x, o))
                        .as(at)
                        .isEqualTo(expected);
            }
        }
        assertThat(picks).isGreaterThan(1000);
        assertThat(expired).isGreaterThan(500);
        assertThat(lostBelowP).isPositive();
    }

    @Test
    void testOwnersChangeListsWithRowTtl() throws Exception {
        Random random = new Random(20261117L);
        int safe = 0;
        int unsafe = 0;
        for (int run = 0; run < 40; run++) {
            DvChangeListWorkload w =
                    DvChangeListWorkload.randomWithRowTtl(
                            random, 1 + random.nextInt(20), 4 + random.nextInt(30), 6, TTL_STEPS);
            List<Long> boundaries = new ArrayList<>(w.kvAt.keySet());
            long[] three = sortedPicks(random, boundaries);
            long exported = three[0];
            long o = three[1];
            long x = three[2];
            if (o >= w.end()) {
                continue;
            }
            String at = String.format("run %d: exported %d, o %d, x %d", run, exported, o, x);

            Leader live = leader("live", w, exported, exported);
            live.manager.useRowTtl();
            live.manager.recover(live.src);
            handOverAsWritten(live, w, exported);
            DvChangeListHandle part = export(live, 1, x);
            Leader rebuilt = leader("rebuilt", w, o, w.end(), kvSnapshot(x, part));
            rebuilt.manager.useRowTtl(Duration.ofMillis(w.ttlMs), new ManualClock(w.now()));
            // The KV snapshot saves P = o with the filter's state when no version after o expired.
            // Otherwise it holds none: the bucket's TTL state is corrupt below X.
            boolean safeAtO = w.safeFrom(o) || o >= x;
            rebuilt.manager.restoredRowTtlFilter(
                    x, safeAtO ? new RowTtlFilterState(o, o, Collections.emptyList()) : null);
            rebuilt.src.restored = restored(part, x, view(w.kvAt.get(x)));
            rebuilt.manager.recover(rebuilt.src);
            Leader full = leader("full", w, o, w.end());
            full.manager.useRowTtl();
            full.manager.recover(full.src);

            assertThat(changeList(live, o)).as(at).isEqualTo(Model.writePath(w, o));
            List<Entry> expected = Model.fullReplay(w, o);
            assertThat(changeList(full, o)).as(at).isEqualTo(expected);
            if (safeAtO) {
                safe++;
                retry(
                        Duration.ofMinutes(1),
                        () ->
                                assertThat(rebuilt.manager.lastRebuildCheckpointFields())
                                        .as(at)
                                        .contains("ckpt=used", "replay_from=" + x));
                assertThat(changeList(rebuilt, o)).as(at).isEqualTo(expected);
            } else {
                // a version after o may be lost: once the bucket covers the snapshot, it serves no
                // masks
                unsafe++;
                retry(
                        Duration.ofMinutes(1),
                        () ->
                                assertThatThrownBy(() -> rebuilt.manager.pin(1, true, null))
                                        .as(at)
                                        .isInstanceOf(DeletionVectorsNotReadyException.class)
                                        .hasMessageContaining("corrupt"));
            }
            closeAll();
        }
        assertThat(safe).isGreaterThan(5);
        assertThat(unsafe).isGreaterThan(5);
    }

    /**
     * Hands every change from {@code from} over as a row TTL table's write path does: an insert as
     * a change of an unknown version, looked up in the lake.
     */
    private static void handOverAsWritten(Leader l, DvChangeListWorkload w, long from) {
        Map<Long, Long> superseded = new HashMap<>();
        for (Entry e : w.handedOver) {
            superseded.put(e.offset, e.superseded);
        }
        for (Record r : w.log) {
            if (r.offset >= from && r.kind != Kind.UPDATE_BEFORE) {
                l.src.log.add(change(r));
                DvTestManagers.handOver(
                        l.manager,
                        Collections.singletonList(
                                new DvEntry(
                                        r.keyBytes(),
                                        r.offset,
                                        r.version(),
                                        false,
                                        superseded.getOrDefault(r.offset, -1L))));
            }
        }
        l.hw.set(w.end());
    }

    @Test
    void testCheckpointBelowItsValidFromIsWrong() {
        // why a load needs o >= valid-from: a replay from 2 names k1's version 1 only as -1
        DvChangeListWorkload w = new DvChangeListWorkload();
        w.upsert("k0").endBatch(); // 0
        long o = w.end();
        w.upsert("k1").endBatch(); // 1
        long validFrom = w.end();
        w.upsert("k1").endBatch(); // 2, 3 supersedes 1
        long x = w.end();
        w.upsert("k9").endBatch();

        assertThat(Model.fromCheckpoint(w, replayed(w, validFrom), x, o))
                .isNotEqualTo(Model.fullReplay(w, o));
    }

    private static List<Entry> replayed(DvChangeListWorkload w, long from) {
        return Model.replay(w, from, w.end(), Collections.emptyMap());
    }

    private static long[] sortedPicks(Random random, List<Long> boundaries) {
        long[] picks = new long[3];
        for (int i = 0; i < 3; i++) {
            picks[i] = boundaries.get(random.nextInt(boundaries.size()));
        }
        java.util.Arrays.sort(picks);
        return picks;
    }
}
