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

import org.apache.fluss.config.Configuration;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.server.kv.KvSnapshotResource;
import org.apache.fluss.server.kv.snapshot.DvChangeListCheckpoints;
import org.apache.fluss.server.kv.snapshot.DvChangeListHandle;
import org.apache.fluss.server.kv.snapshot.KvFileHandleAndLocalPath;
import org.apache.fluss.server.kv.snapshot.PlaceholderKvFileHandler;
import org.apache.fluss.utils.concurrent.ExecutorThreadFactory;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.apache.fluss.testutils.common.CommonTestUtils.retry;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests for saving the change list with a KV snapshot when the list is lost before its checkpoint,
 * the bucket closes under the jobs, or the upload is late for its snapshot.
 */
class DvChangeListExportTest extends DvCheckpointTestBase {

    // ---- the change list the step saves -------------------------------------------------------

    @Test
    void testChangeListLostInThePrepareStepsDrainIsLeftOut() throws Exception {
        DvChangeListWorkload w = DvChangeListWorkload.random(new Random(5), 12, 30, 5);
        List<Long> b = new ArrayList<>(w.kvAt.keySet());
        long o = b.get(b.size() / 3);
        long x = b.get(2 * b.size() / 3);
        Leader live = liveLeader(w, o);
        live.manager.inspect();
        TestingDvHooks hooks = DvTestManagers.hooks(live.manager);
        AtomicInteger fired = new AtomicInteger();
        Runnable[] fault = new Runnable[1];
        fault[0] =
                () -> {
                    if (inPrepareStep()) {
                        // the write path fails to hand a batch over right after the KV snapshot
                        // posted its step: the step's own drain loses the change list
                        fired.incrementAndGet();
                        live.manager.handOffFailed(new IOException("the hand-off failed"));
                    } else {
                        hooks.setFaultInNextDrain(fault[0]);
                    }
                };
        hooks.setFaultInNextDrain(fault[0]);

        DvChangeListHandle part = export(live, 1, x);

        assertThat(fired.get()).isEqualTo(1);
        assertThat(count(w, o, x)).isPositive();
        // no change list rather than an incomplete one, which a new leader would use
        assertThat(part).isNull();
    }

    @Test
    void testDiskFailureInThePrepareStepsApplyIsLeftOut() throws Exception {
        DvChangeListWorkload w = DvChangeListWorkload.random(new Random(5), 12, 30, 5);
        List<Long> b = new ArrayList<>(w.kvAt.keySet());
        long o = b.get(b.size() / 3);
        long x = b.get(2 * b.size() / 3);
        Leader live = leader("live", w, o, o);
        live.manager.recover(live.src);
        // handed over, but the high watermark stays at o: nothing after it is applied yet
        handOverFast(live, w, o);
        live.manager.inspect();
        TestingDvHooks hooks = DvTestManagers.hooks(live.manager);
        hooks.failChangeListWrites(new IOException("the DV disk is full"));
        live.hw.set(w.end());

        // the step applies the changes below X, which fails and drops the change list
        DvChangeListHandle part = export(live, 1, x);
        hooks.failChangeListWrites(null);

        assertThat(count(w, o, x)).isPositive();
        assertThat(part).isNull();
    }

    // ---- the jobs ------------------------------------------------------------------------------

    @Test
    void testJobWaitingForAThreadHoldsNoLease() throws Exception {
        DvChangeListWorkload w = DvChangeListWorkload.random(new Random(17), 10, 30, 5);
        List<Long> b = new ArrayList<>(w.kvAt.keySet());
        long o = b.get(b.size() / 3);
        long x = b.get(2 * b.size() / 3);
        Leader live = liveLeader(w, o);
        live.manager.inspect();
        int held = live.manager.leasesHeld();
        DvChangeListCheckpoints.Checkpoint queued;
        CountDownLatch busy = new CountDownLatch(1);
        try {
            occupyTheChangeListLane(busy);
            queued = live.checkpoints.prepare(1, x, location());
            // the owner's step ran, and the checkpoint's job waits for a thread
            live.manager.inspect();
            assertThat(live.manager.leasesHeld()).isEqualTo(held);
            // so the bucket's close closes the RocksDB at once
            live.manager.close();
            assertThat(live.manager.dbClosed()).succeedsWithin(Duration.ofSeconds(30));
        } finally {
            busy.countDown();
        }
        // the job starts after the close: it takes nothing and saves nothing
        assertThat(queued.attach()).isNull();
        assertThat(live.manager.leasesHeld()).isZero();
    }

    @Test
    void testUploadOnTheServersOnlyIoThreadEnds() throws Exception {
        // server.io-pool.size = 1: the change list's jobs and the KV snapshots' file transfers
        // share the one thread
        ExecutorService io =
                Executors.newFixedThreadPool(1, new ExecutorThreadFactory("tablet-server-io"));
        DerivedDvRuntime runtime = new DerivedDvRuntime(new Configuration(), io);
        try {
            DvChangeListWorkload w = DvChangeListWorkload.random(new Random(19), 10, 30, 5);
            List<Long> b = new ArrayList<>(w.kvAt.keySet());
            long o = b.get(b.size() / 3);
            long x = b.get(2 * b.size() / 3);
            Leader live = new Leader("live", DerivedDvMetrics.noop(), null, runtime);
            seed(live, w, o, o);
            live.manager.recover(live.src);
            handOverFrom(live, w, o);
            live.manager.setChangeListAttachWaitMillis(10_000);

            DvChangeListHandle part = live.checkpoints.prepare(1, x, location()).attach();

            assertThat(part).isNotNull();
            live.checkpoints.completed(1);
            // the IO thread is free for the server's other work
            assertThat(CompletableFuture.runAsync(() -> {}, io))
                    .succeedsWithin(Duration.ofSeconds(30));
        } finally {
            closeAll();
            runtime.shutdown();
            io.shutdownNow();
        }
    }

    @Test
    void testChangeListLostBeforeItsCheckpointIsLeftOut() throws Exception {
        DvChangeListWorkload w = DvChangeListWorkload.random(new Random(18), 10, 30, 5);
        List<Long> b = new ArrayList<>(w.kvAt.keySet());
        long o = b.get(b.size() / 3);
        long x = b.get(2 * b.size() / 3);
        Leader live = liveLeader(w, o);
        live.manager.inspect();
        int held = live.manager.leasesHeld();
        DvChangeListCheckpoints.Checkpoint queued;
        CountDownLatch busy = new CountDownLatch(1);
        try {
            occupyTheChangeListLane(busy);
            queued = live.checkpoints.prepare(1, x, location());
            live.manager.inspect();
            // the change list the step saw is lost while the checkpoint waits for a thread
            live.manager.handOffFailed(new IOException("the hand-off failed"));
            live.manager.inspect();
        } finally {
            busy.countDown();
        }

        // the checkpoint is used only if the change list it holds is still the bucket's
        assertThat(queued.attach()).isNull();
        assertThat(live.manager.leasesHeld()).isEqualTo(held);
    }

    @Test
    void testCloseDuringTheUploadDeletesWhatItUploaded() throws Exception {
        DvChangeListWorkload w = DvChangeListWorkload.random(new Random(9), 10, 30, 5);
        List<Long> b = new ArrayList<>(w.kvAt.keySet());
        long o = b.get(b.size() / 3);
        Leader live = liveLeader(w, o);
        List<String> before = sharedFiles();
        BlockingFs fs = new BlockingFs();
        DvChangeListCheckpoints.Checkpoint checkpoint =
                live.checkpoints.prepare(1, w.end(), location(fs));
        assertThat(fs.entered.await(30, TimeUnit.SECONDS)).isTrue();

        // the upload reads hard links of the checkpoint, and holds no lease of the RocksDB
        DvTestManagers.setCloseWaitMillis(live.manager, 200);
        live.manager.close();
        assertThat(live.manager.dbClosed()).succeedsWithin(Duration.ofSeconds(30));
        fs.release.countDown();

        assertThat(checkpoint.attach()).isNull();
        live.checkpoints.aborted(1);
        retry(Duration.ofMinutes(1), () -> assertThat(sharedFiles()).isEqualTo(before));
    }

    @Test
    void testClosesDuringUploadsLeaveTheOwnersFree() throws Exception {
        // the object store answers the deletes of the uploads the closes stop slowly: the buckets'
        // owners do not wait for it
        CountDownLatch deletes = new CountDownLatch(1);
        BlockingFs fs =
                new BlockingFs() {
                    @Override
                    public boolean delete(FsPath f, boolean recursive) throws IOException {
                        try {
                            deletes.await(60, TimeUnit.SECONDS);
                        } catch (InterruptedException e) {
                            throw new IOException(e);
                        }
                        return super.delete(f, recursive);
                    }
                };
        DvChangeListWorkload w = DvChangeListWorkload.random(new Random(9), 10, 30, 5);
        List<Long> b = new ArrayList<>(w.kvAt.keySet());
        long o = b.get(b.size() / 3);
        List<Leader> closing = new ArrayList<>();
        List<CompletableFuture<Void>> closed = new ArrayList<>();
        try {
            for (int i = 0; i < DerivedDvRuntime.STATE_THREADS; i++) {
                Leader l = liveLeader(w, o);
                l.checkpoints.prepare(1, w.end(), location(fs));
                closing.add(l);
            }
            assertThat(fs.entered.await(30, TimeUnit.SECONDS)).isTrue();
            Leader other = liveLeader(w, o);
            for (Leader l : closing) {
                closed.add(CompletableFuture.runAsync(l.manager::close));
            }

            // another bucket's owner steps still run
            assertThat(CompletableFuture.runAsync(other.manager::inspect))
                    .succeedsWithin(Duration.ofSeconds(10));
        } finally {
            fs.release.countDown();
            deletes.countDown();
            for (CompletableFuture<Void> c : closed) {
                c.get(60, TimeUnit.SECONDS);
            }
        }
    }

    /**
     * A KV snapshot waits for its change list on the deletion vectors' worker, so a KV snapshot of
     * a table without deletion vectors is not delayed.
     */
    @Test
    void testPlainSnapshotIsNotDelayedByAChangeListAttach() throws Exception {
        ExecutorService io = Executors.newFixedThreadPool(10);
        KvSnapshotResource resource = KvSnapshotResource.create(1, new Configuration(), io);
        try {
            DvChangeListWorkload w = DvChangeListWorkload.random(new Random(9), 10, 30, 5);
            List<Long> b = new ArrayList<>(w.kvAt.keySet());
            Leader live = liveLeader(w, b.get(b.size() / 3));
            BlockingFs fs = new BlockingFs();
            DvChangeListCheckpoints.Checkpoint checkpoint =
                    live.checkpoints.prepare(1, w.end(), location(fs));
            assertThat(fs.entered.await(30, TimeUnit.SECONDS)).isTrue();

            // the bucket's KV files are uploaded; it waits for its change list
            Future<DvChangeListHandle> attached =
                    live.manager.kvSnapshotWorker().submit(checkpoint::attach);
            Future<?> plain = resource.getAsyncOperationsThreadPool().submit(() -> {});

            plain.get(30, TimeUnit.SECONDS);
            assertThat(attached).isNotDone();
            fs.release.countDown();
            assertThat(attached.get(60, TimeUnit.SECONDS)).isNotNull();
            live.checkpoints.completed(1);
        } finally {
            resource.close();
            io.shutdownNow();
        }
    }

    // ---- a change list late for its snapshot ------------------------------------------------

    @Test
    void testLateChangeListIsDeletedAndNotBuiltOn() throws Exception {
        DvChangeListWorkload w = DvChangeListWorkload.random(new Random(14), 10, 30, 5);
        List<Long> b = new ArrayList<>(w.kvAt.keySet());
        long o = b.get(b.size() / 4);
        long x1 = b.get(b.size() / 2);
        long x2 = b.get(3 * b.size() / 4);
        Leader live = liveLeader(w, o);
        DvChangeListHandle p1 = export(live, 1, x1);
        List<String> before = sharedFiles();

        // snapshot 2's KV files are uploaded while its change list still uploads
        BlockingFs fs = new BlockingFs();
        live.manager.setChangeListAttachWaitMillis(100);
        DvChangeListCheckpoints.Checkpoint late = live.checkpoints.prepare(2, x2, location(fs));
        assertThat(fs.entered.await(30, TimeUnit.SECONDS)).isTrue();
        assertThat(late.attach()).isNull();
        // the snapshot commits without it; the next snapshot does not wait for it either
        live.checkpoints.completed(2);
        assertThat(export(live, 3, w.end())).isNull();

        fs.release.countDown();
        retry(
                Duration.ofMinutes(1),
                () -> assertThat(((DvOwnerChangeListExport.Export) late).isDone()).isTrue());
        live.manager.inspect();
        // what it uploaded is deleted: no snapshot references it
        retry(Duration.ofMinutes(1), () -> assertThat(sharedFiles()).isEqualTo(before));
        live.manager.setChangeListAttachWaitMillis(DvOwnerChangeListExport.ATTACH_WAIT_MS);
        DvChangeListHandle p4 = export(live, 4, w.end());

        // snapshot 2 may subsume snapshot 1: nothing of either is built on
        assertThat(sharedPaths(p4)).doesNotContainAnyElementsOf(sharedPaths(p1));
        for (KvFileHandleAndLocalPath f : p4.sharedFiles()) {
            assertThat(f.getKvFileHandle()).isNotInstanceOf(PlaceholderKvFileHandler.class);
        }
        assertThat(masks(rebuild(w, o, w.end(), p4))).isEqualTo(masks(fullReplay(w, o)));
    }

    @Test
    void testLateChangeListOfAFailedSnapshotIsDeleted() throws Exception {
        DvChangeListWorkload w = DvChangeListWorkload.random(new Random(15), 10, 30, 5);
        List<Long> b = new ArrayList<>(w.kvAt.keySet());
        long o = b.get(b.size() / 3);
        long x = b.get(2 * b.size() / 3);
        Leader live = liveLeader(w, o);
        List<String> before = sharedFiles();

        BlockingFs fs = new BlockingFs();
        live.manager.setChangeListAttachWaitMillis(100);
        DvChangeListCheckpoints.Checkpoint late = live.checkpoints.prepare(1, x, location(fs));
        assertThat(fs.entered.await(30, TimeUnit.SECONDS)).isTrue();
        assertThat(late.attach()).isNull();
        live.checkpoints.aborted(1);
        fs.release.countDown();
        retry(
                Duration.ofMinutes(1),
                () -> assertThat(((DvOwnerChangeListExport.Export) late).isDone()).isTrue());
        live.manager.inspect();

        retry(Duration.ofMinutes(1), () -> assertThat(sharedFiles()).isEqualTo(before));
        live.manager.setChangeListAttachWaitMillis(DvOwnerChangeListExport.ATTACH_WAIT_MS);
        DvChangeListHandle next = export(live, 2, x);
        assertThat(next).isNotNull();
        assertThat(masks(rebuild(w, o, x, next))).isEqualTo(masks(fullReplay(w, o)));
    }

    /** Keeps every thread of the change lists' lane busy until {@code busy} counts down. */
    private static void occupyTheChangeListLane(CountDownLatch busy) throws Exception {
        CountDownLatch running = new CountDownLatch(DerivedDvRuntime.CHANGE_LIST_THREADS);
        for (int i = 0; i < DerivedDvRuntime.CHANGE_LIST_THREADS; i++) {
            DvTestManagers.executors()
                    .changeLists()
                    .execute(
                            () -> {
                                running.countDown();
                                try {
                                    busy.await(60, TimeUnit.SECONDS);
                                } catch (InterruptedException e) {
                                    Thread.currentThread().interrupt();
                                }
                            });
        }
        assertThat(running.await(30, TimeUnit.SECONDS)).isTrue();
    }

    private static boolean inPrepareStep() {
        for (StackTraceElement e : Thread.currentThread().getStackTrace()) {
            if (e.getMethodName().equals("prepareStep")) {
                return true;
            }
        }
        return false;
    }
}
