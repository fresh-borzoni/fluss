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

import org.apache.fluss.server.kv.snapshot.DvChangeListCheckpoints;
import org.apache.fluss.server.kv.snapshot.DvChangeListHandle;
import org.apache.fluss.server.kv.snapshot.KvFileHandleAndLocalPath;
import org.apache.fluss.server.kv.snapshot.PlaceholderKvFileHandler;
import org.apache.fluss.server.kv.snapshot.RowTtlFilterState;
import org.apache.fluss.utils.clock.ManualClock;

import org.junit.jupiter.api.Test;
import org.roaringbitmap.longlong.Roaring64Bitmap;

import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.apache.fluss.testutils.common.CommonTestUtils.retry;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Change-list checkpoints on the bucket's owner: a new leader that keeps a checkpoint's changes in
 * [o, X) and replays the log from X serves the masks of a full replay from o. Also each reason it
 * replays without the checkpoint, and how checkpoints reuse files.
 */
class DvChangeListCheckpointTest extends DvCheckpointTestBase {

    // ---- the checkpoint gives the full replay's masks -------------------------------------------

    @Test
    void testInsertBeforeXUpdatedAfterX() throws Exception {
        DvChangeListWorkload w = new DvChangeListWorkload();
        w.upsert("k0").upsert("k1").endBatch(); // 0, 1: tiered
        long o = w.end();
        w.upsert("k2").endBatch(); // 2
        w.upsert("k1").endBatch(); // 3, 4 supersedes the lake row of k1
        long x = w.end();
        w.upsert("k2").endBatch(); // 5, 6 supersedes 2, a log version only the KV at X names
        w.upsert("k0").endBatch(); // 7, 8 supersedes the lake row of k0, named from the KV at X

        Leader b = rebuildFromCheckpoint(w, o, x);

        assertThat(b.manager.lastRebuildCheckpointFields())
                .contains("ckpt=used", "ckpt_end=" + x, "ckpt_changes=1", "replay_from=" + x)
                .contains("view_reads=2");
        assertThat(b.src.replayedFrom).startsWith(x);
        // k2@2 is superseded in the log; k1's and k0's lake rows are masked
        String masks = masks(b);
        assertThat(masks).contains("log=[2]").contains(F1 + "=[0, 1]");
        assertThat(masks).isEqualTo(masks(fullReplay(w, o)));
    }

    @Test
    void testRandomWorkloads() throws Exception {
        Random random = new Random(20261114L);
        for (int run = 0; run < 25; run++) {
            DvChangeListWorkload w =
                    DvChangeListWorkload.random(
                            random, 1 + random.nextInt(30), 2 + random.nextInt(40), 6);
            List<Long> boundaries = new ArrayList<>(w.kvAt.keySet());
            long a = boundaries.get(random.nextInt(boundaries.size()));
            long b = boundaries.get(random.nextInt(boundaries.size()));
            long o = Math.min(a, b);
            long x = Math.max(a, b);

            Leader live = liveLeader(w, o);
            DvChangeListHandle part = export(live, 1, x);
            Leader rebuilt = rebuild(w, o, x, part);
            Leader full = fullReplay(w, o);

            assertThat(rebuilt.manager.lastRebuildCheckpointFields())
                    .as("run %d, o %d, x %d", run, o, x)
                    .contains("ckpt=used", "replay_from=" + x);
            assertThat(masks(rebuilt)).as("run %d, o %d, x %d", run, o, x).isEqualTo(masks(full));
            assertThat(masks(full)).isEqualTo(masks(live));
            closeAll();
        }
    }

    @Test
    void testReadableOffsetInsideTheExportedRange() throws Exception {
        // the old leader covered an older snapshot than the new leader's readable one, which is
        // still before X: the checkpoint is used from the readable offset on
        Random random = new Random(424242L);
        int checked = 0;
        for (int run = 0; run < 30; run++) {
            DvChangeListWorkload w =
                    DvChangeListWorkload.random(
                            random, 1 + random.nextInt(25), 6 + random.nextInt(40), 6);
            List<Long> boundaries = new ArrayList<>(w.kvAt.keySet());
            long[] picks = new long[3];
            for (int i = 0; i < 3; i++) {
                picks[i] = boundaries.get(random.nextInt(boundaries.size()));
            }
            Arrays.sort(picks);
            long exported = picks[0];
            long o = picks[1];
            long x = picks[2];
            if (!(exported < o && o < x)) {
                continue;
            }
            Leader live = liveLeader(w, exported);
            DvChangeListHandle part = export(live, 1, x);
            Leader rebuilt = rebuild(w, o, x, part);
            Leader full = fullReplay(w, o);

            assertThat(part.from()).isEqualTo(exported);
            assertThat(rebuilt.manager.lastRebuildCheckpointFields())
                    .as("run %d", run)
                    .contains("ckpt=used", "replay_from=" + x);
            assertThat(masks(rebuilt))
                    .as("run %d: exported %d, o %d, x %d", run, exported, o, x)
                    .isEqualTo(masks(full));
            checked++;
            closeAll();
        }
        assertThat(checked).isGreaterThan(5);
    }

    @Test
    void testOwnerAheadOfXIsTrimmedToX() throws Exception {
        // the live leader applied every change to the log end before the snapshot at X: its
        // checkpoint holds changes after X, which the new leader does not keep
        DvChangeListWorkload w = DvChangeListWorkload.random(new Random(21), 10, 30, 5);
        List<Long> b = new ArrayList<>(w.kvAt.keySet());
        long o = b.get(b.size() / 4);
        long x = b.get(b.size() / 2);
        Leader live = liveLeader(w, o);
        assertThat(changeList(live, o)).hasSize((int) count(w, o, w.end()));

        DvChangeListHandle part = export(live, 1, x);
        Leader rebuilt = rebuild(w, o, x, part);

        assertThat(part.end()).isEqualTo(x);
        assertThat(rebuilt.manager.lastRebuildCheckpointFields())
                .contains("ckpt=used", "ckpt_changes=" + count(w, o, x), "replay_from=" + x);
        assertThat(rebuilt.src.replayedFrom).startsWith(x);
        assertThat(masks(rebuilt)).isEqualTo(masks(fullReplay(w, o)));
    }

    @Test
    void testOwnerBehindXCatchesUpWithinTheWait() throws Exception {
        // the high watermark is below X when the snapshot is taken: the owner applies the changes
        // below X once it passes them, and only then takes the checkpoint
        DvChangeListWorkload w = DvChangeListWorkload.random(new Random(22), 10, 30, 5);
        List<Long> b = new ArrayList<>(w.kvAt.keySet());
        long o = b.get(b.size() / 4);
        long x = b.get(b.size() / 2);
        Leader live = leader("live", w, o, o);
        live.manager.recover(live.src);
        handOverFrom(live, w, o, false);

        DvChangeListCheckpoints.Checkpoint checkpoint = live.checkpoints.prepare(1, x, location());
        // the owner's steps run in order: the prepare's first step found changes below X it could
        // not apply, and looks again later
        live.manager.inspect();
        assertThat(((DvOwnerChangeListExport.Export) checkpoint).isDone()).isFalse();
        live.hw.set(w.end());
        DvChangeListHandle part = checkpoint.attach();
        live.checkpoints.completed(1);

        assertThat(part).isNotNull();
        assertThat(part.from()).isEqualTo(o);
        assertThat(masks(rebuild(w, o, x, part))).isEqualTo(masks(fullReplay(w, o)));
    }

    @Test
    void testSpilledReplayMapWithACheckpoint() throws Exception {
        // the replay's map of versions on disk: a key the view names as absent at X is kept
        // apart from a key the replay has not seen
        Random random = new Random(20261114L);
        for (int run = 0; run < 25; run++) {
            DvChangeListWorkload w =
                    DvChangeListWorkload.random(
                            random, 1 + random.nextInt(30), 2 + random.nextInt(40), 6);
            List<Long> boundaries = new ArrayList<>(w.kvAt.keySet());
            long a = boundaries.get(random.nextInt(boundaries.size()));
            long c = boundaries.get(random.nextInt(boundaries.size()));
            long o = Math.min(a, c);
            long x = Math.max(a, c);

            Leader live = liveLeader(w, o);
            DvChangeListHandle part = export(live, 1, x);
            Leader rebuilt = leader("rebuilt-spill", w, o, w.end(), kvSnapshot(x, part));
            rebuilt.manager.setSpillReplayVersions(true);
            rebuilt.src.restored = restored(part, x, view(w.kvAt.get(x)));
            rebuilt.manager.recover(rebuilt.src);
            Leader full = leader("full-spill", w, o, w.end());
            full.manager.setSpillReplayVersions(true);
            full.manager.recover(full.src);

            assertThat(rebuilt.manager.lastRebuildCheckpointFields())
                    .as("run %d", run)
                    .contains("ckpt=used");
            assertThat(masks(rebuilt)).as("run %d, o %d, x %d", run, o, x).isEqualTo(masks(full));
            assertThat(masks(full)).isEqualTo(masks(live));
            closeAll();
        }
    }

    @Test
    void testEmptyLakeReplaysFromX() throws Exception {
        // nothing readable yet: the change list is the whole log, from 0
        DvChangeListWorkload w = DvChangeListWorkload.random(new Random(7), 8, 12, 5);
        List<Long> boundaries = new ArrayList<>(w.kvAt.keySet());
        long x = boundaries.get(boundaries.size() / 2);

        Leader live = leader("live", w, -1, 0);
        live.manager.recover(live.src);
        // the empty lake's change list is replayed in the background
        emptyLakeMasks(live);
        handOverFrom(live, w, 0);
        DvChangeListHandle part = export(live, 1, x);
        Leader rebuilt = leader("rebuilt", w, -1, w.end(), kvSnapshot(x, part));
        rebuilt.src.restored = restored(part, x, view(w.kvAt.get(x)));
        rebuilt.manager.recover(rebuilt.src);
        Leader full = leader("full", w, -1, w.end());
        full.manager.recover(full.src);

        assertThat(part.from()).isZero();
        assertThat(part.validFrom()).isZero();
        assertThat(emptyLakeMasks(rebuilt)).isEqualTo(emptyLakeMasks(full));
        assertThat(rebuilt.manager.lastRebuildCheckpointFields())
                .contains("ckpt=used", "replay_from=" + x);
        assertThat(rebuilt.src.replayedFrom).startsWith(x);
    }

    @Test
    void testRestoredChangeListWithoutChangesKeepsItsId() throws Exception {
        // only inserts between o and X: the checkpoint's change list holds no change, and its
        // RocksDB no key. A later rebuild of the new leader must not reuse the restored list's id.
        DvChangeListWorkload w = new DvChangeListWorkload();
        for (int i = 0; i < 10; i++) {
            w.upsert("k" + i);
        }
        w.endBatch();
        long o = w.end();
        for (int i = 0; i < 5; i++) {
            w.upsert("n" + i);
        }
        w.endBatch();
        long x = w.end();
        for (int i = 0; i < 10; i++) {
            w.upsert("k" + i);
        }
        w.endBatch();
        long o2 = w.end();
        // more changes than a replay applies in one batch, so the replay writes some before its
        // swap
        for (int round = 0; round < 1_000; round++) {
            for (int i = 0; i < 5; i++) {
                w.upsert("k" + i);
            }
            w.endBatch();
        }

        Leader live = leader("live", w, o, o);
        live.manager.recover(live.src);
        handOverFrom(live, w, o, false);
        live.hw.set(x);
        DvChangeListHandle part = export(live, 1, x);
        assertThat(part).isNotNull();
        Leader rebuilt = rebuild(w, o, x, part);
        assertThat(rebuilt.manager.lastRebuildCheckpointFields()).contains("ckpt=used");
        assertThat(masks(rebuilt)).isEqualTo(masks(fullReplay(w, o)));

        // the registrations up to the covered snapshot are trimmed and the lake reaches o2: the
        // new leader rebuilds its change list from o2 while the restored one serves
        rebuilt.src.chain.clear();
        publishLake(rebuilt, w, o2, SNAPSHOT_2, 2, F2);
        Leader full = leader("full", w, -1, w.end());
        publishLake(full, w, o2, SNAPSHOT_2, 2, F2);
        full.manager.recover(full.src);

        assertThat(describe(read(rebuilt, SNAPSHOT_2))).isEqualTo(describe(read(full, SNAPSHOT_2)));
    }

    @Test
    void testCheckpointWhileAFullRebuildDownloadsTheIndexKeepsTheCoveredChangeList()
            throws Exception {
        // the registrations up to the covered snapshot are trimmed: the bucket rebuilds fully to
        // o2, and a KV snapshot comes while the rebuild downloads the index, before its replay
        DvChangeListWorkload w = DvChangeListWorkload.random(new Random(31), 10, 30, 5);
        List<Long> b = new ArrayList<>(w.kvAt.keySet());
        long o = b.get(b.size() / 4);
        long o2 = b.get(b.size() / 2);
        long x = b.get(3 * b.size() / 4);
        Leader live = liveLeader(w, o);
        masks(live);
        CountDownLatch gate = new CountDownLatch(1);
        live.src.changeGate = gate;
        live.src.chain.clear();
        publishLake(live, w, o2, SNAPSHOT_2, 2, F2);
        CompletableFuture<String> switched =
                CompletableFuture.supplyAsync(
                        () -> {
                            try {
                                return describe(read(live, SNAPSHOT_2));
                            } catch (Exception e) {
                                throw new CompletionException(e);
                            }
                        });
        assertThat(live.src.changeEntered.await(30, TimeUnit.SECONDS)).isTrue();
        DvChangeListHandle part;
        try {
            part = export(live, 1, x);
        } finally {
            gate.countDown();
        }

        assertThat(part).isNotNull();
        Leader full = leader("full", w, -1, w.end());
        publishLake(full, w, o2, SNAPSHOT_2, 2, F2);
        full.manager.recover(full.src);
        assertThat(switched.get(60, TimeUnit.SECONDS)).isEqualTo(describe(read(full, SNAPSHOT_2)));
        Leader restored = leader("restored", w, -1, w.end(), kvSnapshot(x, part));
        publishLake(restored, w, o2, SNAPSHOT_2, 2, F2);
        restored.src.restored = restored(part, x, view(w.kvAt.get(x)));
        restored.manager.recover(restored.src);
        assertThat(restored.manager.lastRebuildCheckpointFields())
                .contains("ckpt=used", "replay_from=" + x);
        assertThat(describe(read(restored, SNAPSHOT_2)))
                .isEqualTo(describe(read(full, SNAPSHOT_2)));
    }

    // ---- every reason the new leader replays without it -----------------------------------------

    @Test
    void testCorruptCheckpointFallsBackToTheFullReplay() throws Exception {
        Fixture f = fixture();
        File sst = localFile(f.part.sharedFiles().get(0));
        byte[] bytes = Files.readAllBytes(sst.toPath());
        bytes[bytes.length / 3] ^= 0x10;
        Files.write(sst.toPath(), bytes);

        Leader b = rebuild(f.w, f.o, f.x, f.part);

        assertFallsBack(f, b, "corrupt");
        // the change lists' RocksDB opened empty instead
        assertThat(b.db.changeListStore().restoredFrom()).isEqualTo(-1);
        assertThat(b.db.changeListStore().restoreFailure()).isNotNull();
    }

    @Test
    void testMissingCheckpointFallsBackToTheFullReplay() throws Exception {
        // the remote storage lost a file
        Fixture f = fixture();
        Files.delete(localFile(f.part.sharedFiles().get(0)).toPath());

        assertFallsBack(f, rebuild(f.w, f.o, f.x, f.part), "missing");
    }

    @Test
    void testLakeAheadOfTheKvSnapshot() throws Exception {
        Fixture f = fixture();
        long ahead = f.w.end();

        Leader b = leader("ahead", f.w, ahead, f.w.end(), kvSnapshot(f.x, f.part));
        b.src.restored = restored(f.part, f.x, view(f.w.kvAt.get(f.x)));
        b.manager.recover(b.src);

        assertThat(b.manager.lastRebuildCheckpointFields()).contains("ckpt=lake_ahead");
        assertThat(b.src.replayedFrom).startsWith(ahead);
        assertThat(masks(b)).isEqualTo(masks(fullReplay(f.w, ahead)));
        // the restored change list the load did not keep leaves the RocksDB
        retry(
                Duration.ofMinutes(1),
                () -> assertThat(b.db.changeListStore().hasDeletedRanges()).isFalse());
    }

    @Test
    void testReadableOffsetBelowTheCheckpoint() throws Exception {
        // the old leader covered a later snapshot than the one the new leader finds readable
        Fixture f = fixture();
        assertThat(f.o).isPositive();

        Leader b = leader("below", f.w, 0, f.w.end(), kvSnapshot(f.x, f.part));
        b.src.restored = restored(f.part, f.x, view(f.w.kvAt.get(f.x)));
        b.manager.recover(b.src);

        assertThat(b.manager.lastRebuildCheckpointFields()).contains("ckpt=range");
        assertThat(masks(b)).isEqualTo(masks(fullReplay(f.w, 0)));
    }

    @Test
    void testNoViewOrIgnored() throws Exception {
        Fixture f = fixture();

        Leader noView = leader("noview", f.w, f.o, f.w.end(), kvSnapshot(f.x, f.part));
        noView.src.restored =
                DvRestoredChangeList.restored("b", RESTORED_KV_SNAPSHOT, f.x, f.part, null, -1);
        noView.manager.recover(noView.src);
        assertFallsBack(f, noView, "kv_view");

        Leader ignored = leader("ignored", f.w, f.o, f.w.end(), kvSnapshot(f.x, f.part));
        DvTestManagers.hooks(ignored.manager).setRestoredChangeListsIgnored(true);
        ignored.src.restored = restored(f.part, f.x, view(f.w.kvAt.get(f.x)));
        ignored.manager.recover(ignored.src);
        assertFallsBack(f, ignored, "off");
    }

    @Test
    void testViewThatCannotOpenFallsBackAtOnce() throws Exception {
        Fixture f = fixture();
        Leader b = leader("badview", f.w, f.o, f.w.end(), kvSnapshot(f.x, f.part));
        // a view whose RocksDB does not open, as when its files went away
        DvKvView bad =
                DvKvView.of(
                        dir.resolve("no-such-view"),
                        0,
                        System.currentTimeMillis(),
                        v -> ByteBuffer.wrap(v).getLong());
        b.src.restored =
                DvRestoredChangeList.restored("b", RESTORED_KV_SNAPSHOT, f.x, f.part, bad, 1);
        b.manager.recover(b.src);

        // the same load replays from o: no load retries the view
        assertFallsBack(f, b, "view_failed");
        assertThat(b.src.replayedFrom).containsExactly(f.o);
        assertThat(b.src.restored.releasedAs()).isEqualTo(DvRestoredChangeList.Reason.VIEW_FAILED);
    }

    @Test
    void testViewDoesNotExpireUnderTheLoadThatUsesIt() throws Exception {
        Fixture f = fixture();
        Leader b = leader("expiring", f.w, f.o, f.w.end(), kvSnapshot(f.x, f.part));
        DvRestoredChangeList restored = restored(f.part, f.x, view(f.w.kvAt.get(f.x)));
        b.src.restored = restored;
        CountDownLatch gate = new CountDownLatch(1);
        b.src.gateAfterChanges = 1;
        b.src.replayGate = gate;
        CompletableFuture<Void> recovered =
                CompletableFuture.runAsync(
                        () -> {
                            try {
                                b.manager.recover(b.src);
                            } catch (Exception e) {
                                throw new CompletionException(e);
                            }
                        });
        assertThat(b.src.replayPaused.await(30, TimeUnit.SECONDS)).isTrue();
        assertThat(b.src.replayedFrom).containsExactly(f.x);

        // the view's max age passes while the load replays from X with it: it stays
        assertThat(
                        restored.expireIfDue(
                                System.currentTimeMillis() + DvRestoredChangeList.VIEW_MAX_AGE_MS))
                .isFalse();
        gate.countDown();
        recovered.get(60, TimeUnit.SECONDS);

        assertThat(masks(b)).isEqualTo(masks(fullReplay(f.w, f.o)));
        assertThat(b.manager.lastRebuildCheckpointFields()).contains("ckpt=used");
        assertThat(b.src.replayedFrom).containsExactly(f.x);
    }

    @Test
    void testFaultDuringTheAdoptionDropsTheRestoredChangeList() throws Exception {
        Fixture f = fixture();
        assertThat(count(f.w, f.o, f.x)).isPositive();
        Leader b = leader("faulted", f.w, f.o, f.w.end(), kvSnapshot(f.x, f.part));
        b.src.restored = restored(f.part, f.x, view(f.w.kvAt.get(f.x)));
        TestingDvHooks hooks = DvTestManagers.hooks(b.manager);
        // a step of the owner fails as the load starts adopting the restored change list
        hooks.setBeforeNextChangeListWrite(
                () -> {
                    hooks.setFaultInNextDrain(
                            () -> {
                                throw new IllegalStateException("injected");
                            });
                    DvTestManagers.handOver(b.manager, Collections.emptyList());
                    // runs after the failed step, which cancelled the load
                    b.manager.inspect();
                });
        CompletableFuture<Void> recovered =
                CompletableFuture.runAsync(
                        () -> {
                            try {
                                b.manager.recover(b.src);
                            } catch (Exception e) {
                                throw new CompletionException(e);
                            }
                        });

        // a read retries the load, which replays from o
        assertThat(masks(b)).isEqualTo(masks(fullReplay(f.w, f.o)));
        assertThat(b.manager.lastRebuildCheckpointFields())
                .contains("ckpt=released", "replay_from=" + f.o);
        assertThat(recovered).failsWithin(60, TimeUnit.SECONDS);
        assertThat(storedChanges(b, f.part.listId())).isZero();
    }

    /** The changes of change list {@code listId} in the RocksDB of {@code l}. */
    private static long storedChanges(Leader l, long listId) throws Exception {
        l.manager.inspect();
        try (DvChangeListStore.PendingCursor cursor =
                l.db.changeListStore().pendingCursor(listId, null, 0, Long.MAX_VALUE)) {
            long n = 0;
            int read;
            while ((read = cursor.nextLogVersions(10_000, Long.MAX_VALUE, new Roaring64Bitmap()))
                    > 0) {
                n += read;
            }
            return n;
        }
    }

    @Test
    void testDiskFailureWhileLoadingTheCheckpointUndoesItsReplay() throws Exception {
        Fixture f = fixture();
        DerivedDvMetrics metrics = DerivedDvMetrics.noop();
        Leader b = new Leader("disk", metrics, kvSnapshot(f.x, f.part));
        seed(b, f.w, f.o, f.w.end());
        b.src.restored = restored(f.part, f.x, view(f.w.kvAt.get(f.x)));
        TestingDvHooks hooks = DvTestManagers.hooks(b.manager);
        hooks.failChangeListWrites(new IOException("the change list's disk failed"));
        CompletableFuture<Void> recovered =
                CompletableFuture.runAsync(
                        () -> {
                            try {
                                b.manager.recover(b.src);
                            } catch (Exception e) {
                                throw new CompletionException(e);
                            }
                        });
        // the load fails while it keeps the checkpoint's changes; a read retries it
        retry(Duration.ofMinutes(1), () -> assertThat(hooks.changeListWritesFailed()).isPositive());
        hooks.failChangeListWrites(null);

        assertThat(masks(b)).isEqualTo(masks(fullReplay(f.w, f.o)));
        // the recovery reports the failed load; reads retried it
        assertThat(recovered).failsWithin(60, TimeUnit.SECONDS);
        // the failed load's replay was finished: no backlog stays behind
        retry(Duration.ofMinutes(1), () -> assertThat(metrics.replayBacklog()).isZero());
    }

    @Test
    void testRowTtlTableSavesAndUsesTheCheckpoint() throws Exception {
        // nothing expires here; DvChangeListCheckpointEquivalenceTest covers expirations
        DvChangeListWorkload w = DvChangeListWorkload.random(new Random(3), 10, 20, 5);
        List<Long> boundaries = new ArrayList<>(w.kvAt.keySet());
        long o = boundaries.get(boundaries.size() / 3);
        long x = boundaries.get(2 * boundaries.size() / 3);
        Leader live = leader("ttl-live", w, o, o);
        live.manager.useRowTtl();
        live.manager.recover(live.src);
        handOverFrom(live, w, o);
        DvChangeListHandle part = export(live, 1, x);
        assertThat(part).isNotNull();

        // the new leader's filter: the old leader saved P = o with the KV snapshot
        Leader ttl = leader("ttl", w, o, w.end(), kvSnapshot(x, part));
        ttl.manager.useRowTtl(Duration.ofMinutes(10), new ManualClock(w.now()));
        ttl.manager.restoredRowTtlFilter(x, new RowTtlFilterState(o, o, new ArrayList<>()));
        ttl.src.restored = restored(part, x, view(w.kvAt.get(x)));
        ttl.manager.recover(ttl.src);
        Leader full = leader("ttl-full", w, o, w.end());
        full.manager.useRowTtl();
        full.manager.recover(full.src);

        assertThat(ttl.manager.lastRebuildCheckpointFields())
                .contains("ckpt=used", "replay_from=" + x);
        assertThat(ttl.src.replayedFrom).startsWith(x);
        // the bucket is safe once it covers the snapshot: reads get masks
        retry(
                Duration.ofMinutes(1),
                () -> assertThat(ttl.manager.rowTtlFilterClock().safe(o)).isTrue());
        assertThat(masks(ttl)).isEqualTo(masks(full));
    }

    // ---- saving: what each KV snapshot holds ----------------------------------------------------

    @Test
    void testFilesAreReusedFromSnapshotToSnapshot() throws Exception {
        DvChangeListWorkload w = DvChangeListWorkload.random(new Random(11), 10, 30, 5);
        List<Long> b = new ArrayList<>(w.kvAt.keySet());
        long o = b.get(b.size() / 5);
        long x1 = b.get(2 * b.size() / 5);
        long x2 = b.get(3 * b.size() / 5);
        long x3 = b.get(4 * b.size() / 5);
        Leader live = leader("live", w, o, o);
        live.manager.recover(live.src);
        handOverFrom(live, w, o, false);

        live.hw.set(x1);
        DvChangeListHandle p1 = export(live, 1, x1);
        live.hw.set(x2);
        DvChangeListHandle p2 = export(live, 2, x2);
        // a failed snapshot: the next one still builds on the last committed one
        live.hw.set(x3);
        DvChangeListHandle lost = live.checkpoints.prepare(3, x3, location()).attach();
        live.checkpoints.aborted(3);
        live.manager.inspect();
        DvChangeListHandle p3 = export(live, 4, x3);

        assertThat(p1.from()).isEqualTo(o);
        assertThat(newFiles(p1)).isEqualTo(p1.sharedFiles().size());
        // each checkpoint uploads only the files the one before lacks
        assertThat(sharedPaths(p2)).containsAll(sharedPaths(p1));
        assertThat(sharedPaths(p3)).containsAll(sharedPaths(p2));
        assertThat(newFiles(p3)).isLessThan(p3.sharedFiles().size());
        // what only the failed one uploaded is deleted, and not built on
        List<String> lostOnly = new ArrayList<>(sharedPaths(lost));
        lostOnly.removeAll(sharedPaths(p2));
        assertThat(lostOnly).isNotEmpty();
        assertThat(sharedPaths(p3)).doesNotContainAnyElementsOf(lostOnly);
        // what the last one saved restores to the full replay's masks
        assertThat(masks(rebuild(w, o, x3, p3))).isEqualTo(masks(fullReplay(w, o)));
    }

    @Test
    void testChangesNotAppliedInTimeAreLeftOut() throws Exception {
        DvChangeListWorkload w = DvChangeListWorkload.random(new Random(12), 10, 30, 5);
        List<Long> b = new ArrayList<>(w.kvAt.keySet());
        long o = b.get(b.size() / 4);
        Leader live = leader("live", w, o, o);
        live.manager.recover(live.src);
        // handed over, but the high watermark stays at o: nothing after it is applied
        handOverFrom(live, w, o, false);
        live.manager.setChangeListPrepareWaitMillis(50);

        assertThat(export(live, 1, w.end())).isNull();

        live.hw.set(w.end());
        live.manager.setChangeListPrepareWaitMillis(5_000);
        DvChangeListHandle next = export(live, 2, w.end());
        assertThat(next.from()).isEqualTo(o);
        assertThat(masks(rebuild(w, o, w.end(), next))).isEqualTo(masks(fullReplay(w, o)));
    }

    @Test
    void testSnapshotWithoutAChangeListMakesTheNextOneWhole() throws Exception {
        DvChangeListWorkload w = DvChangeListWorkload.random(new Random(13), 10, 30, 5);
        List<Long> b = new ArrayList<>(w.kvAt.keySet());
        long o = b.get(b.size() / 4);
        assertThat(o).isPositive();
        Leader live = liveLeader(w, o);
        DvChangeListHandle first = export(live, 1, b.get(b.size() / 2));
        assertThat(first).isNotNull();

        // snapshot 2, whose offset the lake passed, is committed without a change list: it may
        // subsume snapshot 1, whose files the next change list then cannot reference
        assertThat(export(live, 2, o - 1)).isNull();
        DvChangeListHandle next = export(live, 3, w.end());

        assertThat(next).isNotNull();
        assertThat(newFiles(next)).isEqualTo(next.sharedFiles().size());
    }

    @Test
    void testNewLeaderReusesTheRestoredFiles() throws Exception {
        Fixture f = fixture();
        Leader b = rebuild(f.w, f.o, f.x, f.part);
        assertThat(b.manager.lastRebuildCheckpointFields()).contains("ckpt=used");

        DvChangeListHandle next = export(b, 11, f.w.end());

        // the restored KV snapshot is the last one the bucket committed: no subsumption can
        // delete its files before this change list references them
        assertThat(sharedPaths(next)).containsAll(sharedPaths(f.part));
        assertThat(next.from()).isEqualTo(f.o);
        assertThat(masks(rebuild(f.w, f.o, f.w.end(), next)))
                .isEqualTo(masks(fullReplay(f.w, f.o)));
    }

    @Test
    void testNewLeaderThatCommitsBeforeItsInstallSavesTheChangeListWhole() throws Exception {
        Fixture f = fixture();
        Leader b = leader("early", f.w, f.o, f.w.end(), kvSnapshot(f.x, f.part));
        b.src.restored = restored(f.part, f.x, view(f.w.kvAt.get(f.x)));
        // the new leader commits a KV snapshot before its change list is installed: the restored
        // snapshot may be subsumed by it, whatever number the coordinator retains
        assertThat(b.checkpoints.prepare(10, f.w.end(), location()).attach()).isNull();
        b.checkpoints.completed(10);
        b.manager.recover(b.src);

        DvChangeListHandle next = export(b, 11, f.w.end());

        assertThat(b.manager.lastRebuildCheckpointFields()).contains("ckpt=used");
        assertThat(sharedPaths(next)).doesNotContainAnyElementsOf(sharedPaths(f.part));
        assertThat(newFiles(next)).isEqualTo(next.sharedFiles().size());
        assertThat(next.from()).isEqualTo(f.o);
    }

    @Test
    void testReplayInProgressIsNotCheckpointed() throws Exception {
        // a replay writes its unfinished change list into the RocksDB: no checkpoint carries it
        Fixture f = fixture();
        Leader b = leader("replaying", f.w, f.o, f.w.end());
        CountDownLatch gate = new CountDownLatch(1);
        b.src.gateAfterChanges = 1;
        b.src.replayGate = gate;
        CompletableFuture<Void> recovered =
                CompletableFuture.runAsync(
                        () -> {
                            try {
                                b.manager.recover(b.src);
                            } catch (Exception e) {
                                throw new CompletionException(e);
                            }
                        });
        assertThat(b.src.replayPaused.await(30, TimeUnit.SECONDS)).isTrue();
        try {
            assertThat(export(b, 1, f.o)).isNull();
        } finally {
            gate.countDown();
        }
        recovered.get(60, TimeUnit.SECONDS);
        assertThat(export(b, 2, f.w.end())).isNotNull();
    }

    @Test
    void testCloseReleasesAPreparedChangeList() throws Exception {
        Fixture f = fixture();
        DvChangeListCheckpoints.Checkpoint prepared =
                f.live.checkpoints.prepare(9, f.w.end(), location());

        f.live.manager.close();

        assertThat(f.live.manager.dbClosed()).succeedsWithin(java.time.Duration.ofSeconds(30));
        assertThat(prepared.attach()).isNull();
    }

    /** The files of {@code part} its checkpoint uploaded: not those of an earlier one. */
    private static long newFiles(DvChangeListHandle part) {
        long n = 0;
        for (KvFileHandleAndLocalPath file : part.sharedFiles()) {
            if (!(file.getKvFileHandle() instanceof PlaceholderKvFileHandler)) {
                n++;
            }
        }
        return n;
    }
}
