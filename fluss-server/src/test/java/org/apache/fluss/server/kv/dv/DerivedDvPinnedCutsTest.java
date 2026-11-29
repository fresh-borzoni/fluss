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
import org.apache.fluss.exception.NotLeaderOrFollowerException;
import org.apache.fluss.exception.RetriableException;
import org.apache.fluss.exception.StaleSnapshotException;
import org.apache.fluss.server.kv.dv.DerivedDvManagerTest.FakeSource;
import org.apache.fluss.server.kv.dv.DerivedDvManagerTest.Index;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;

import static org.apache.fluss.server.kv.dv.DerivedDvManagerTest.lakeMasks;
import static org.apache.fluss.server.kv.dv.DerivedDvManagerTest.offsets;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for the views union reads pin ({@link DerivedDvPinnedCuts}, {@link DvPinnedCut}). */
class DerivedDvPinnedCutsTest {

    private static final String F1 = "s3://lake/t/data/f1.parquet";
    private static final String F2 = "s3://lake/t/data/f2.parquet";
    private static final Duration IDLE = Duration.ofMinutes(30);
    // how long a test waits for a bucket that is not ready yet
    private static final Duration WAIT = Duration.ofMinutes(1);

    @TempDir Path tempDir;

    private final AtomicLong highWatermark = new AtomicLong();
    private final AtomicLong clock = new AtomicLong();
    private final List<DerivedDvManager> managers = new ArrayList<>();
    // recovered buckets, which the write path hands its changes to
    private final List<DerivedDvManager> live = new ArrayList<>();
    private final Random random = new Random(42);
    // {offset, key, version} of every write
    private final List<long[]> changes = new ArrayList<>();
    private FakeSource src;
    private DerivedDvHeapBudget budget;
    private DerivedDvMetrics metrics;
    private DerivedDvManager manager;
    private long logEnd;
    private int nextFile = 3;

    @BeforeEach
    void setUp() throws IOException {
        src = new FakeSource(Files.createDirectories(tempDir.resolve("remote")));
        budget =
                new DerivedDvHeapBudget(
                        Long.MAX_VALUE, IDLE, clock::get, DvTestManagers.executors());
        metrics = DerivedDvMetrics.noop();
        manager = newManager("bucket", budget, metrics);
    }

    @AfterEach
    void tearDown() {
        for (DerivedDvManager m : managers) {
            m.close();
        }
    }

    /** Releasing a view again, as a retried release does, changes nothing. */
    @Test
    void testReleasedViewFreesItsMemory() throws Exception {
        DerivedDvPinnedCuts views = budget.pinnedCuts();
        long before = budget.totalBytes();
        DvPinnedCut view = views.pin(manager, 1, 7, masksUpTo(10), metrics);
        long pinned = view.bytes() + DerivedDvPinnedCuts.PIN_BYTES;
        assertThat(views.bytes()).isEqualTo(pinned);
        assertThat(budget.totalBytes() - before).isEqualTo(pinned);
        assertThat(metrics.pinnedCuts()).isEqualTo(1);
        assertThat(metrics.pinnedViews()).isEqualTo(1);
        assertThat(metrics.pinnedCutBytes()).isEqualTo(pinned);

        assertThat(views.release(manager, 1)).isTrue();
        assertThat(views.release(manager, 1)).isFalse();
        assertThat(views.size()).isZero();
        assertThat(views.pinCount()).isZero();
        assertThat(views.bytes()).isZero();
        assertThat(budget.totalBytes()).isEqualTo(before);
        assertThat(metrics.pinnedCuts()).isZero();
        assertThat(metrics.pinnedViews()).isZero();
        assertThat(metrics.pinnedCutBytes()).isZero();
        assertThat(metrics.pinnedCutExpirations()).isZero();
        assertThat(views.pinned(manager, 1)).isNull();
    }

    /**
     * A view whose planner crashed is dropped once no request named it within the idle timeout;
     * every fetch renews it.
     */
    @Test
    void testIdleViewExpiresAndFreesItsMemory() throws Exception {
        DerivedDvPinnedCuts views = budget.pinnedCuts();
        long before = budget.totalBytes();
        DvPinnedCut view = views.pin(manager, 1, 7, masksUpTo(10), metrics);
        for (int i = 0; i < 3; i++) {
            clock.addAndGet(IDLE.toNanos() - 1);
            views.expireIdle();
            assertThat(views.pinned(manager, 1)).isSameAs(view);
        }

        clock.addAndGet(IDLE.toNanos());
        views.expireIdle();
        assertThat(views.size()).isZero();
        assertThat(views.bytes()).isZero();
        assertThat(budget.totalBytes()).isEqualTo(before);
        assertThat(metrics.pinnedCutExpirations()).isEqualTo(1);
        assertThat(views.pinned(manager, 1)).isNull();
    }

    /**
     * A retried pin gets the view its first attempt pinned, also once the masks moved on; the masks
     * the retry brought are dropped.
     */
    @Test
    void testRetriedPinGetsTheSameView() throws Exception {
        DerivedDvPinnedCuts views = budget.pinnedCuts();
        DvPinnedCut first = views.pin(manager, 7, 100, masks(10, 20), metrics);
        DvPinnedCut retried = views.pin(manager, 7, 200, masks(20, 30), metrics);
        assertThat(retried).isSameAs(first);
        assertThat(retried.snapshotId()).isEqualTo(100L);
        assertThat(retried.logEndOffset()).isEqualTo(20L);
        assertThat(views.size()).isEqualTo(1);
        assertThat(views.pinCount()).isEqualTo(1);
    }

    /**
     * A pin still in flight when its planner released the id pins nothing, since the planner would
     * never release it; the id is free again after the idle timeout.
     */
    @Test
    void testPinAfterItsReleasePinsNothing() throws Exception {
        DerivedDvPinnedCuts views = budget.pinnedCuts();
        assertThat(views.release(manager, 7)).isFalse();
        assertThatThrownBy(() -> views.pin(manager, 7, 100, masks(10, 20), metrics))
                .isInstanceOf(StaleSnapshotException.class)
                .hasMessageContaining("was released");
        assertThat(views.pinCount()).isZero();

        views.pin(manager, 8, 100, masks(10, 20), metrics);
        assertThat(views.release(manager, 8)).isTrue();
        assertThatThrownBy(() -> views.pin(manager, 8, 100, masks(10, 20), metrics))
                .isInstanceOf(StaleSnapshotException.class);
        assertThat(views.size()).isZero();

        clock.addAndGet(IDLE.toNanos());
        assertThat(views.pin(manager, 7, 100, masks(10, 20), metrics).snapshotId()).isEqualTo(100L);
        assertThat(views.pinCount()).isEqualTo(1);
    }

    /** A dashboard that reads an unchanged bucket again and again keeps one cut. */
    @Test
    void testPinsOfTheSameMasksShareACut() throws Exception {
        DerivedDvPinnedCuts views = budget.pinnedCuts();
        DvSnapshot masks = masksUpTo(10);
        DvPinnedCut first = views.pin(manager, 1, 7, masks, metrics);
        long bytesOfOne = views.bytes();
        for (long id = 2; id <= 1_000; id++) {
            assertThat(views.pin(manager, id, 7, masks, metrics)).isSameAs(first);
            assertThat(views.release(manager, id - 1)).isTrue();
        }
        assertThat(views.size()).isEqualTo(1);
        assertThat(views.pinCount()).isEqualTo(1);
        assertThat(views.bytes()).isEqualTo(bytesOfOne);

        // the same snapshot from another start is other masks
        DvPinnedCut other = views.pin(manager, 2_000, 7, masks(5, 10), metrics);
        assertThat(other).isNotSameAs(first);
        assertThat(views.size()).isEqualTo(2);
        views.release(manager, 1_000);
        views.release(manager, 2_000);
        assertThat(views.size()).isZero();
        assertThat(views.bytes()).isZero();
    }

    /** Log retention keeps a bucket's log from the lowest snapshot start offset of its views. */
    @Test
    void testLowestStartOffsetFollowsTheViewsOfEachBucket() throws Exception {
        DerivedDvPinnedCuts views = budget.pinnedCuts();
        DerivedDvManager other = newManager("other", budget, metrics);
        assertThat(views.minStartOffset(manager)).isEqualTo(Long.MAX_VALUE);

        views.pin(manager, 1, 7, masks(10, 20), metrics);
        views.pin(manager, 2, 7, masks(10, 21), metrics);
        clock.addAndGet(IDLE.toNanos() / 2);
        views.pin(manager, 3, 8, masks(30, 40), metrics);
        views.pin(other, 1, 7, masks(5, 20), metrics);
        assertThat(views.minStartOffset(manager)).isEqualTo(10L);
        assertThat(views.minStartOffset(other)).isEqualTo(5L);

        // another view starts at 10 too
        views.release(manager, 1);
        assertThat(views.minStartOffset(manager)).isEqualTo(10L);

        clock.addAndGet(IDLE.toNanos() / 2);
        views.expireIdle();
        assertThat(views.count(manager)).isEqualTo(1);
        assertThat(views.minStartOffset(manager)).isEqualTo(30L);

        views.dropAll(manager);
        assertThat(views.count(manager)).isZero();
        assertThat(views.minStartOffset(manager)).isEqualTo(Long.MAX_VALUE);
        assertThat(views.minStartOffset(other)).isEqualTo(5L);
    }

    /**
     * Parts of a pinned view fetched while writes continue and the bucket switches equal those of a
     * bucket that never moved past the view.
     */
    @Test
    void testWorkersReadThePinnedViewWhileTheBucketMovesOn() throws Exception {
        recoverAtSnapshot100(manager);
        write(190);
        highWatermark.set(logEnd);
        long hw = logEnd;

        DvPinnedCut view = pin(manager, 1);
        assertThat(view.snapshotId()).isEqualTo(100L);
        assertThat(view.snapshotStartOffset()).isEqualTo(10L);
        assertThat(view.logEndOffset()).isEqualTo(hw);
        DvSnapshot reference = referenceMasks(100, hw);
        assertThat(lakeMasks(reference)).isNotEmpty();
        assertThat(offsets(reference.getLogDvBitmap())).isNotEmpty();
        assertThat(describe(view.toDvSnapshot())).isEqualTo(describe(reference));
        DvPinnedCut referenceView = DvPinnedCut.freeze(100, reference);

        AtomicBoolean stop = new AtomicBoolean();
        AtomicInteger reads = new AtomicInteger();
        List<Throwable> failures = new CopyOnWriteArrayList<>();
        ExecutorService workers = Executors.newFixedThreadPool(4);
        List<CompletableFuture<Void>> running = new ArrayList<>();
        for (int w = 0; w < 4; w++) {
            Random parts = new Random(w);
            running.add(
                    CompletableFuture.runAsync(
                            () -> {
                                try {
                                    while (!stop.get()) {
                                        readParts(parts, hw, referenceView);
                                        reads.incrementAndGet();
                                    }
                                } catch (Throwable t) {
                                    failures.add(t);
                                }
                            },
                            workers));
        }
        try {
            // the bucket moves on: writes, two switches that patch the masks
            write(150);
            highWatermark.set(logEnd);
            tier(manager, 200, 150);
            write(100);
            highWatermark.set(logEnd);
            DvPinnedCut later = pin(manager, 2);
            assertThat(later.snapshotId()).isEqualTo(200L);
            assertThat(later.snapshotStartOffset()).isEqualTo(150L);
            assertThat(later.logEndOffset()).isEqualTo(logEnd);
            tier(manager, 300, 300);
            write(50);
            highWatermark.set(logEnd);
            waitUntil(() -> reads.get() > 200 || !failures.isEmpty());
        } finally {
            stop.set(true);
            for (CompletableFuture<Void> r : running) {
                r.get(60, TimeUnit.SECONDS);
            }
            workers.shutdownNow();
        }
        assertThat(failures).isEmpty();
        assertThat(manager.getReadableSnapshotId()).isEqualTo(300L);
        // the bucket's own masks moved on
        assertThat(describe(unionRead(manager, 300))).isNotEqualTo(describe(reference));
        // and the view still serves the masks of the high watermark it was pinned at
        assertThat(describe(manager.pinned(1).toDvSnapshot())).isEqualTo(describe(reference));
    }

    /** One worker's parts: the masks of some lake files and of the log from some offset. */
    private void readParts(Random parts, long hw, DvPinnedCut reference) throws Exception {
        DvPinnedCut view = manager.pinned(1);
        assertThat(view.snapshotId()).isEqualTo(100L);
        assertThat(view.logEndOffset()).isEqualTo(hw);
        assertThat(view.snapshotStartOffset()).isEqualTo(10L);
        List<String> files =
                parts.nextBoolean()
                        ? Arrays.asList("f1.parquet")
                        : Arrays.asList("f1.parquet", "f2.parquet");
        assertThat(toSets(view.lakeMasksOf(files))).isEqualTo(toSets(reference.lakeMasksOf(files)));
        long from = 10 + parts.nextInt((int) (hw - 10) + 1);
        int maxBytes = parts.nextBoolean() ? 1 : 1 << 20;
        DvPinnedCut.LogPage page = view.logPage(from, maxBytes);
        DvPinnedCut.LogPage expected = reference.logPage(from, maxBytes);
        assertThat(page.to()).isEqualTo(expected.to());
        assertThat(offsets(page.bitmap())).isEqualTo(offsets(expected.bitmap()));
    }

    /**
     * A fetch never pins a view: one of a pin id the bucket never pinned, released, or let expire
     * fails as stale, also while the bucket sits at the very masks the view had.
     */
    @Test
    void testFetchNeverPinsAView() throws Exception {
        recoverAtSnapshot100(manager);
        write(50);
        highWatermark.set(logEnd);
        assertThatThrownBy(() -> manager.pinned(1)).isInstanceOf(StaleSnapshotException.class);
        assertThat(manager.pinnedCutCount()).isZero();

        pin(manager, 1);
        manager.release(1);
        assertThatThrownBy(() -> manager.pinned(1))
                .isInstanceOf(StaleSnapshotException.class)
                .hasMessageContaining("The view 1 of a union read is not kept");

        pin(manager, 2);
        clock.addAndGet(IDLE.toNanos());
        assertThatThrownBy(() -> manager.pinned(2)).isInstanceOf(StaleSnapshotException.class);
        assertThat(manager.pinnedCutCount()).isZero();
        assertThat(metrics.pinnedCutExpirations()).isEqualTo(1);
    }

    /**
     * A pin over the views' memory share is not ready, without dropping a live view; on a server
     * without views it always fits, so a read can always start.
     */
    @Test
    void testPinOverTheViewsShareIsRefusedUntilViewsAreReleased() throws Exception {
        // the size of one bucket's view, from a bucket of its own
        DerivedDvManager probe = newManager("probe", budget, DerivedDvMetrics.noop());
        recoverAtSnapshot100(probe);
        write(50);
        highWatermark.set(logEnd);
        long viewBytes = pin(probe, 1).bytes() + DerivedDvPinnedCuts.PIN_BYTES;

        // room for two views of three buckets
        DerivedDvMetrics serverMetrics = DerivedDvMetrics.noop();
        DerivedDvHeapBudget small =
                new DerivedDvHeapBudget(
                        (long) (5 * viewBytes / 2 / DerivedDvPinnedCuts.MEMORY_SHARE),
                        IDLE,
                        clock::get,
                        DvTestManagers.executors());
        List<DerivedDvManager> buckets = new ArrayList<>();
        for (int b = 0; b < 3; b++) {
            DerivedDvManager m = newManager("bucket-" + b, small, serverMetrics);
            recover(m);
            buckets.add(m);
        }
        DvPinnedCut first = pin(buckets.get(0), 1);
        DvPinnedCut second = pin(buckets.get(1), 1);
        assertThatThrownBy(() -> buckets.get(2).pin(1, true, null))
                .isInstanceOf(DeletionVectorsNotReadyException.class)
                .hasMessageContaining("retry once running reads released theirs");
        assertThat(serverMetrics.pinnedCutRejections()).isEqualTo(1);
        assertThat(small.pinnedCuts().size()).isEqualTo(2);
        assertThat(small.pinnedCuts().bytes()).isLessThanOrEqualTo(small.pinnedCuts().limitBytes());
        // the live views stay
        assertThat(buckets.get(0).pinned(1)).isSameAs(first);
        assertThat(buckets.get(1).pinned(1)).isSameAs(second);

        buckets.get(0).release(1);
        DvPinnedCut third = pin(buckets.get(2), 1);
        assertThat(buckets.get(2).pinned(1)).isSameAs(third);

        // a view larger than the share is pinned on a server without views
        DerivedDvHeapBudget tiny =
                new DerivedDvHeapBudget(1, IDLE, clock::get, DvTestManagers.executors());
        DerivedDvManager alone = newManager("tiny-0", tiny, DerivedDvMetrics.noop());
        DerivedDvManager refused = newManager("tiny-1", tiny, DerivedDvMetrics.noop());
        recover(alone);
        recover(refused);
        DvPinnedCut kept = pin(alone, 1);
        assertThatThrownBy(() -> refused.pin(1, true, null))
                .isInstanceOf(DeletionVectorsNotReadyException.class);
        assertThat(tiny.pinnedCuts().size()).isEqualTo(1);
        assertThat(alone.pinned(1)).isSameAs(kept);
    }

    /**
     * The views of a bucket go with its leader. The new leader keeps none: a fetch of a pin id the
     * old leader pinned fails as stale there, and never gets another view under that id.
     */
    @Test
    void testClosingTheBucketDropsItsViews() throws Exception {
        DerivedDvManager other = newManager("other", budget, metrics);
        recoverAtSnapshot100(manager);
        recover(other);
        write(20);
        highWatermark.set(logEnd);
        pin(manager, 1);
        DvPinnedCut kept = pin(other, 1);
        assertThat(budget.pinnedCuts().size()).isEqualTo(2);

        manager.close();
        assertThat(budget.pinnedCuts().size()).isEqualTo(1);
        assertThat(budget.pinnedCuts().bytes())
                .isEqualTo(kept.bytes() + DerivedDvPinnedCuts.PIN_BYTES);
        assertThat(metrics.pinnedCuts()).isEqualTo(1);
        assertThatThrownBy(() -> manager.pinned(1))
                .isInstanceOf(NotLeaderOrFollowerException.class);
        assertThatThrownBy(() -> manager.pin(2, true, null))
                .isInstanceOf(NotLeaderOrFollowerException.class);
        assertThat(other.pinned(1)).isSameAs(kept);

        // the bucket's new leader
        DerivedDvManager newLeader = newManager("new-leader", budget, metrics);
        recover(newLeader);
        assertThatThrownBy(() -> newLeader.pinned(1)).isInstanceOf(StaleSnapshotException.class);
        assertThat(newLeader.pinnedCutCount()).isZero();

        // the other bucket's leader closes too
        other.close();
        newLeader.close();
        assertThat(budget.pinnedCuts().size()).isZero();
        assertThat(budget.pinnedCuts().bytes()).isZero();
        assertThat(metrics.pinnedCuts()).isZero();
        assertThat(metrics.pinnedCutBytes()).isZero();
    }

    // ------------------------------------------------------------------------------------------

    /** Snapshot 100 tiers [0, 10): k0..k19 are rows of F1, k20..k39 of F2. */
    private void recoverAtSnapshot100(DerivedDvManager m) throws Exception {
        if (src.readable == null) {
            Index initial = new Index();
            for (int i = 0; i < 40; i++) {
                initial.put("k" + i, i < 20 ? 1 : 2, i % 20);
            }
            Map<Integer, String> files = new HashMap<>();
            files.put(1, F1);
            files.put(2, F2);
            src.publish(100, 1, 10, files, initial.build());
            src.readable = new long[] {100, 10};
            logEnd = 10;
            highWatermark.set(10);
        }
        recover(m);
    }

    private void recover(DerivedDvManager m) throws Exception {
        m.recover(src);
        live.add(m);
    }

    /**
     * Writes {@code n} changes of random keys, some of them deletes, and hands them to the buckets
     * as the write path does.
     */
    private void write(int n) {
        for (int i = 0; i < n; i++) {
            int k = random.nextInt(60);
            long offset = logEnd++;
            long version = random.nextInt(6) == 0 ? -1 : offset;
            src.append("k" + k, offset, version);
            changes.add(new long[] {offset, k, version});
            // names the version it supersedes, as the KV value's tag does
            List<DvEntry> entry = Collections.singletonList(src.written("k" + k, offset, version));
            for (DerivedDvManager m : live) {
                if (!m.isClosed()) {
                    DvTestManagers.handOver(m, entry);
                }
            }
        }
    }

    /** Registers snapshot {@code snapshotId} tiering up to {@code upTo} and advances to it. */
    private void tier(DerivedDvManager m, long snapshotId, long upTo) throws Exception {
        long from = src.readable[1];
        Map<Long, long[]> last = new TreeMap<>();
        for (long[] c : changes) {
            if (c[0] >= from && c[0] < upTo) {
                last.put(c[1], c);
            }
        }
        Index change = new Index();
        int position = 0;
        for (long[] c : last.values()) {
            if (c[2] < 0) {
                change.delete("k" + c[1]);
            } else {
                change.put("k" + c[1], nextFile, position++);
            }
        }
        src.publish(
                snapshotId,
                nextFile,
                upTo,
                Collections.singletonMap(nextFile, "s3://lake/t/data/f" + nextFile + ".parquet"),
                change.build());
        src.readable = new long[] {snapshotId, upTo};
        nextFile++;
        assertThat(m.ensureCovered(snapshotId)).isTrue();
    }

    /** The masks of a bucket that recovers at {@code snapshotId} and stays at {@code hw}. */
    private DvSnapshot referenceMasks(long snapshotId, long hw) throws Exception {
        AtomicLong fixed = new AtomicLong(hw);
        DerivedDvManager reference =
                new DerivedDvManager(
                        DvRocksDB.open(tempDir.resolve("reference").toString()),
                        fixed::get,
                        DerivedDvMetrics.noop(),
                        new DerivedDvHeapBudget(Long.MAX_VALUE, DvTestManagers.executors()),
                        DvTestManagers.executors());
        try {
            reference.setMaskCacheMillis(0);
            reference.recover(src);
            return unionRead(reference, snapshotId);
        } finally {
            reference.close();
        }
    }

    private DerivedDvManager newManager(
            String dir, DerivedDvHeapBudget budget, DerivedDvMetrics metrics) throws IOException {
        DerivedDvManager m =
                new DerivedDvManager(
                        DvRocksDB.open(tempDir.resolve(dir).toString()),
                        highWatermark::get,
                        metrics,
                        budget,
                        DvTestManagers.executors());
        m.setMaskCacheMillis(0);
        m.setCheckpointJitterMillis(0);
        managers.add(m);
        return m;
    }

    /** Pins a view under {@code pinId}, retried while the bucket is not ready, as clients retry. */
    private static DvPinnedCut pin(DerivedDvManager m, long pinId) throws Exception {
        long deadline = System.currentTimeMillis() + WAIT.toMillis();
        while (true) {
            try {
                return m.pin(pinId, true, null);
            } catch (RetriableException e) {
                if (System.currentTimeMillis() > deadline) {
                    throw e;
                }
                Thread.sleep(10);
            }
        }
    }

    private static DvSnapshot unionRead(DerivedDvManager m, long snapshotId) throws Exception {
        long deadline = System.currentTimeMillis() + WAIT.toMillis();
        while (true) {
            try {
                return DvTestReads.unionRead(m, snapshotId);
            } catch (RetriableException e) {
                if (System.currentTimeMillis() > deadline) {
                    throw e;
                }
                Thread.sleep(10);
            }
        }
    }

    /** The masks of an empty lake and log up to {@code cut}. */
    private static DvSnapshot masksUpTo(long cut) {
        return masks(0, cut);
    }

    /** The masks of an empty lake whose snapshot starts at {@code start}, up to {@code cut}. */
    private static DvSnapshot masks(long start, long cut) {
        return new DvSnapshot(Collections.emptyMap(), null, cut, start);
    }

    private static String describe(DvSnapshot s) throws IOException {
        Map<String, Object> d = new TreeMap<>();
        d.put("lake", new TreeMap<>(lakeMasks(s)));
        d.put("log", offsets(s.getLogDvBitmap()));
        d.put("end", s.getLogEndOffset());
        d.put("start", s.getSnapshotStartOffset());
        return d.toString();
    }

    private static Map<String, Object> toSets(Map<String, byte[]> masks) throws IOException {
        Map<String, Object> out = new TreeMap<>();
        for (Map.Entry<String, byte[]> e : masks.entrySet()) {
            out.put(e.getKey(), offsets(e.getValue()));
        }
        return out;
    }

    private static void waitUntil(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.currentTimeMillis() + WAIT.toMillis();
        while (!condition.getAsBoolean() && System.currentTimeMillis() < deadline) {
            Thread.sleep(10);
        }
        assertThat(condition.getAsBoolean()).isTrue();
    }
}
