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

import org.apache.fluss.client.admin.DvAdmin;
import org.apache.fluss.client.metadata.LakeIndexHistory;
import org.apache.fluss.client.metadata.LakeSnapshot;
import org.apache.fluss.client.table.scanner.batch.dv.DvBucketPart.ReadMode;
import org.apache.fluss.client.table.scanner.batch.dv.DvTestBucket.FileSplit;
import org.apache.fluss.exception.DeletionVectorsNotReadyException;
import org.apache.fluss.exception.InvalidTableException;
import org.apache.fluss.exception.PartitionNotExistException;
import org.apache.fluss.exception.TimeoutException;
import org.apache.fluss.lake.source.LakeSource;
import org.apache.fluss.lake.source.LakeSplit;
import org.apache.fluss.lake.source.SupportsFileChangePlanning;
import org.apache.fluss.lake.source.TestingPlainLakeSource;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.rpc.messages.GetDvSnapshotRequest;
import org.apache.fluss.rpc.messages.GetDvSnapshotResponse;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static org.apache.fluss.client.table.scanner.batch.dv.DvTestBucket.BUCKET;
import static org.apache.fluss.client.table.scanner.batch.dv.DvTestBucket.SNAPSHOT;
import static org.apache.fluss.client.table.scanner.batch.dv.DvTestBucket.TABLE_ID;
import static org.apache.fluss.client.table.scanner.batch.dv.DvTestBucket.TABLE_PATH;
import static org.apache.fluss.testutils.common.CommonTestUtils.waitUntil;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link DvBucketPlanner}. */
class DvBucketPlannerTest {

    // how long a test waits for the planning thread
    private static final Duration PLANNING_TIMEOUT = Duration.ofSeconds(10);
    private static final TableBucket OTHER = new TableBucket(TABLE_ID, 1);

    private final DvTestBucket bucket = new DvTestBucket();
    private final DvTestBucket.MaskServer server = bucket.server;
    private final DvTestBucket.FileLakeSource lake = bucket.lake;
    private final List<Long> sleeps = new CopyOnWriteArrayList<>();

    /** A lake source without deletion vectors is refused when the planner is created. */
    @Test
    void testLakeWithoutDeletionVectorsIsRefused() {
        LakeSource<LakeSplit> plain = new TestingPlainLakeSource();
        assertThatThrownBy(() -> new DvBucketPlanner(server, TABLE_PATH, plain))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining(SupportsFileChangePlanning.class.getName())
                .hasMessageContaining(TABLE_PATH.toString());
    }

    /**
     * Planning pins one view of the bucket and splits the bucket into one part per lake split and
     * one for its log, all of which read that view: its snapshot, readable offset and log end.
     */
    @Test
    void testBucketIsSplitPerLakeSplitOverOneView() throws Exception {
        bucket.standardBucket();
        DvBucketPlanner.Plan plan = planner().plan(buckets(BUCKET));

        assertThat(plan.parts())
                .extracting(DvBucketPart::getFileGroup)
                .containsExactly(0, 1, DvBucketPart.BUCKET_LOG);
        assertThat(plan.parts())
                .allSatisfy(
                        part -> {
                            assertThat(part.getReadMode()).isEqualTo(ReadMode.MASKED);
                            assertThat(part.getPinId()).isEqualTo(plan.views().pinId());
                            assertThat(part.getSnapshotId()).isEqualTo(SNAPSHOT);
                            assertThat(part.getSnapshotLogOffset()).isEqualTo(100L);
                            assertThat(part.getMaskLogEndOffset()).isEqualTo(106L);
                        });
        assertThat(plan.parts().get(0).getLakeSplits())
                .extracting(Object::toString)
                .containsExactly("f0.parquet");
        assertThat(plan.parts().get(2).getLakeSplits()).isNull();
        // planning sends nothing but the pin, which waits for the latest writes
        assertThat(bucket.pins()).singleElement().matches(pin -> !pin.hasWaitForLatest());
        assertThat(server.requests()).isEqualTo(bucket.pins());
        assertThat(server.views()).containsExactly(plan.views().pinId());

        plan.views().release();
        assertThat(server.views()).isEmpty();
    }

    /**
     * Each bucket is planned on the snapshot of its own view, which its leader picked. Each
     * snapshot is planned once, and not at all if the caller planned it already.
     */
    @Test
    void testBucketsArePlannedOnTheSnapshotsOfTheirViews() throws Exception {
        bucket.standardBucket();
        TableBucket third = new TableBucket(TABLE_ID, 2);
        lake.plan(
                SNAPSHOT + 1,
                new FileSplit(1, "g0.parquet", new int[] {0}, "a"),
                new FileSplit(1, "g1.parquet", new int[] {1}, "a"),
                new FileSplit(2, "h0.parquet", new int[] {2}, "a"));
        server.answer =
                request ->
                        request.getBucketId() == 0
                                ? DvTestBucket.masks(SNAPSHOT, 100, 106)
                                : DvTestBucket.masks(SNAPSHOT + 1, 103, 107);

        DvBucketPlanner.Plan plan =
                planner()
                        .withPlannedSnapshot(SNAPSHOT, lake.plans.get(SNAPSHOT))
                        .plan(buckets(BUCKET, OTHER, third));

        Map<TableBucket, List<DvBucketPart>> parts =
                plan.parts().stream().collect(Collectors.groupingBy(DvBucketPart::getTableBucket));
        assertThat(parts.get(BUCKET)).allMatch(part -> part.getSnapshotId() == SNAPSHOT);
        assertThat(parts.get(OTHER))
                .extracting(DvBucketPart::getFileGroup)
                .containsExactly(0, 1, DvBucketPart.BUCKET_LOG);
        assertThat(parts.get(third))
                .singleElement()
                .matches(part -> part.getFileGroup() == DvBucketPart.WHOLE_BUCKET);
        // the other buckets' leaders cover the next snapshot, readable from 103
        for (TableBucket b : java.util.Arrays.asList(OTHER, third)) {
            assertThat(parts.get(b))
                    .allSatisfy(
                            part -> {
                                assertThat(part.getSnapshotId()).isEqualTo(SNAPSHOT + 1);
                                assertThat(part.getSnapshotLogOffset()).isEqualTo(103L);
                                assertThat(part.getMaskLogEndOffset()).isEqualTo(107L);
                            });
        }
        assertThat(lake.planned).containsExactly(SNAPSHOT + 1);
        assertThat(bucket.pins()).hasSize(3);
        plan.views().release();
    }

    /**
     * A bucket with at most one lake split is read by one part; one with neither lake files nor log
     * in its view has none; one with lake files and no log after its snapshot has no log part.
     */
    @Test
    void testSmallBucketsAreReadByOnePartOrNone() throws Exception {
        bucket.standardBucket();
        lake.plan(SNAPSHOT + 1, new FileSplit(1, "g0.parquet", new int[] {0}, "a"));
        server.answer =
                request -> {
                    switch (request.getBucketId()) {
                        case 0:
                            // nothing after the snapshot's readable offset
                            return DvTestBucket.masks(SNAPSHOT, 100, 100);
                        case 1:
                            return DvTestBucket.masks(SNAPSHOT + 1, 100, 106);
                        case 2:
                            // the empty lake with an empty log
                            return DvTestBucket.masks(-1, 0, 0);
                        default:
                            // the empty lake
                            return DvTestBucket.masks(-1, 0, 7);
                    }
                };

        List<DvBucketPart> parts =
                planner()
                        .plan(
                                buckets(
                                        BUCKET,
                                        OTHER,
                                        new TableBucket(TABLE_ID, 2),
                                        new TableBucket(TABLE_ID, 3)))
                        .parts();

        assertThat(parts)
                .extracting(part -> part.getTableBucket().getBucket() + ":" + part.getFileGroup())
                .containsExactly("0:0", "0:1", "1:-1", "3:-1");
        assertThat(parts.get(2).getLakeSplits())
                .extracting(Object::toString)
                .containsExactly("g0.parquet");
        assertThat(parts.get(3).getLakeSplits()).isNull();
        assertThat(parts.get(3).getSnapshotId()).isEqualTo(-1L);
    }

    /**
     * A bucket whose partition was dropped before its view was pinned is read from its lake files
     * in the coordinator's readable snapshot, unmasked.
     */
    @Test
    void testBucketOfADroppedPartitionReadsItsLakeFilesOnly() throws Exception {
        bucket.standardBucket();
        server.readable = new LakeSnapshot(SNAPSHOT, Collections.emptyMap());
        server.answer =
                request -> {
                    if (request.getBucketId() == 1) {
                        throw new CompletionException(new PartitionNotExistException("dropped"));
                    }
                    return DvTestBucket.masks(SNAPSHOT, 100, 106);
                };
        lake.plan(
                SNAPSHOT,
                lake.plans.get(SNAPSHOT).get(0),
                lake.plans.get(SNAPSHOT).get(1),
                new FileSplit(1, "h0.parquet", new int[] {7}, "a"));

        DvBucketPlanner.Plan plan = planner().plan(buckets(BUCKET, OTHER));

        assertThat(plan.parts())
                .filteredOn(part -> part.getTableBucket().equals(OTHER))
                .singleElement()
                .satisfies(
                        part -> {
                            assertThat(part.getReadMode()).isEqualTo(ReadMode.LAKE_ONLY);
                            assertThat(part.getLakeSplits())
                                    .extracting(Object::toString)
                                    .containsExactly("h0.parquet");
                        });
        assertThat(plan.views().buckets()).containsExactly(BUCKET);
        plan.views().release();
    }

    /**
     * A pin that does not wait is answered as not ready at once while the leader rebuilds: the
     * planning fails retriably without a wait, and releases the views it pinned.
     */
    @Test
    void testNoWaitPinThatIsNotReadyFailsThePlanAtOnce() throws Exception {
        bucket.standardBucket();
        server.answer =
                request -> {
                    if (request.getBucketId() == 1) {
                        throw new CompletionException(
                                new DeletionVectorsNotReadyException("rebuilding"));
                    }
                    return DvTestBucket.masks(SNAPSHOT, 100, 106);
                };

        assertThatThrownBy(() -> planner().withWaitForLatest(false).plan(buckets(BUCKET, OTHER)))
                .hasRootCauseInstanceOf(DeletionVectorsNotReadyException.class);
        assertThat(sleeps).isEmpty();
        assertThat(bucket.pins()).allMatch(pin -> pin.hasWaitForLatest() && !pin.isWaitForLatest());
        assertThat(server.views()).isEmpty();
        assertThat(releases()).containsExactlyInAnyOrder(0, 1);
    }

    /** A pin that fails ends the planning, which releases every view it pinned for. */
    @Test
    void testFailedPlanningReleasesTheViewsPinned() throws Exception {
        bucket.standardBucket();
        server.answer =
                request -> {
                    if (request.getBucketId() == 1) {
                        throw new CompletionException(
                                new InvalidTableException("no deletion vectors"));
                    }
                    return DvTestBucket.masks(SNAPSHOT, 100, 106);
                };

        assertThatThrownBy(() -> planner().plan(buckets(BUCKET, OTHER)))
                .hasRootCauseInstanceOf(InvalidTableException.class);
        assertThat(server.views()).isEmpty();
        assertThat(releases()).containsExactlyInAnyOrder(0, 1);
    }

    /**
     * Planning interrupted while it pins fails at once, interrupts the pins still in flight, and
     * sends the releases of all views without waiting for them.
     */
    @Test
    void testInterruptedPlanningStopsItsPins() throws Exception {
        bucket.standardBucket();
        CountDownLatch slowPinInterrupted = new CountDownLatch(1);
        CompletableFuture<GetDvSnapshotResponse> slowPin =
                new CompletableFuture<GetDvSnapshotResponse>() {
                    @Override
                    public GetDvSnapshotResponse get(long timeout, TimeUnit unit)
                            throws InterruptedException, ExecutionException,
                                    java.util.concurrent.TimeoutException {
                        try {
                            return super.get(timeout, unit);
                        } catch (InterruptedException e) {
                            slowPinInterrupted.countDown();
                            throw e;
                        }
                    }
                };
        CountDownLatch slowPinSent = new CountDownLatch(1);
        List<GetDvSnapshotRequest> requests = new CopyOnWriteArrayList<>();
        DvAdmin admin =
                new DvAdmin() {
                    @Override
                    public CompletableFuture<GetDvSnapshotResponse> getDvSnapshot(
                            TablePath tablePath, GetDvSnapshotRequest request) {
                        requests.add(request);
                        if (request.getBucketId() == 1 && request.hasPin()) {
                            slowPinSent.countDown();
                            return slowPin;
                        }
                        return CompletableFuture.completedFuture(
                                DvTestBucket.masks(SNAPSHOT, 100, 106));
                    }

                    @Override
                    public CompletableFuture<LakeIndexHistory> lakeIndexHistory(
                            TablePath tablePath) {
                        throw new UnsupportedOperationException();
                    }

                    @Override
                    public CompletableFuture<LakeSnapshot> readableLakeSnapshot(
                            TablePath tablePath) {
                        throw new UnsupportedOperationException();
                    }
                };
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread planning =
                new Thread(
                        () -> {
                            try {
                                new DvBucketPlanner(admin, TABLE_PATH, lake)
                                        .plan(buckets(BUCKET, OTHER));
                            } catch (Throwable t) {
                                failure.set(t);
                            }
                        });
        planning.start();
        assertThat(slowPinSent.await(PLANNING_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).isTrue();
        waitUntil(
                () -> requests.stream().anyMatch(r -> r.getBucketId() == 0),
                PLANNING_TIMEOUT,
                "bucket 0 is pinned");

        planning.interrupt();
        planning.join(PLANNING_TIMEOUT.toMillis());

        assertThat(planning.isAlive()).isFalse();
        assertThat(failure.get()).isInstanceOf(InterruptedException.class);
        assertThat(slowPinInterrupted.await(PLANNING_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
                .isTrue();
        // a pin per bucket, then their releases
        assertThat(requests)
                .filteredOn(GetDvSnapshotRequest::hasPin)
                .extracting(GetDvSnapshotRequest::getBucketId)
                .containsExactlyInAnyOrder(0, 1);
        assertThat(requests)
                .filteredOn(GetDvSnapshotRequest::hasRelease)
                .extracting(GetDvSnapshotRequest::getBucketId)
                .containsExactlyInAnyOrder(0, 1);
    }

    /**
     * A pin its leader does not answer is abandoned after the request timeout and sent again; a
     * retry of a pin the leader took gets the same view. Once the retries run out the planning
     * fails and sends the release without waiting for it.
     */
    @Test
    void testUnansweredPinIsRetriedThenFailsThePlan() throws Exception {
        bucket.standardBucket();
        List<CompletableFuture<?>> abandoned = new CopyOnWriteArrayList<>();
        List<GetDvSnapshotRequest> sent = new CopyOnWriteArrayList<>();
        DvAdmin admin =
                new DvAdmin() {
                    @Override
                    public CompletableFuture<GetDvSnapshotResponse> getDvSnapshot(
                            TablePath tablePath, GetDvSnapshotRequest request) {
                        sent.add(request);
                        return new CompletableFuture<>();
                    }

                    @Override
                    public CompletableFuture<LakeIndexHistory> lakeIndexHistory(
                            TablePath tablePath) {
                        throw new UnsupportedOperationException();
                    }

                    @Override
                    public CompletableFuture<LakeSnapshot> readableLakeSnapshot(
                            TablePath tablePath) {
                        throw new UnsupportedOperationException();
                    }

                    @Override
                    public void abandon(CompletableFuture<?> answer) {
                        abandoned.add(answer);
                    }
                };
        DvBucketPlanner planner =
                new DvBucketPlanner(admin, TABLE_PATH, lake)
                        .withRequestTimeout(Duration.ofMillis(50))
                        .withSleeper(sleeps::add);

        CompletableFuture<DvBucketPlanner.Plan> planned =
                CompletableFuture.supplyAsync(
                        () -> {
                            try {
                                return planner.plan(buckets(BUCKET));
                            } catch (Exception e) {
                                throw new CompletionException(e);
                            }
                        });

        assertThat(planned)
                .failsWithin(PLANNING_TIMEOUT)
                .withThrowableOfType(ExecutionException.class)
                .withRootCauseInstanceOf(TimeoutException.class);
        // every pin abandoned
        assertThat(abandoned).hasSize(DvMaskFetcher.MAX_LEADER_RETRIES + 1);
        assertThat(sent).filteredOn(r -> r.hasRelease() && r.isRelease()).hasSize(1);
        assertThat(sleeps).hasSize(DvMaskFetcher.MAX_LEADER_RETRIES);
    }

    /**
     * A bucket with nothing tiered in its view's snapshot, as one of a partition dropped and
     * created again, reads its whole log only: the lake files under its partition name and bucket
     * are of the dropped partition, which its leader's index does not know.
     */
    @Test
    void testBucketWithNothingTieredReadsItsLogOnly() throws Exception {
        bucket.standardBucket();
        server.answer = request -> DvTestBucket.masks(SNAPSHOT, 0, 6);

        DvBucketPlanner.Plan plan = planner().plan(buckets(BUCKET));

        assertThat(plan.parts())
                .singleElement()
                .satisfies(
                        part -> {
                            assertThat(part.getFileGroup()).isEqualTo(DvBucketPart.WHOLE_BUCKET);
                            assertThat(part.getLakeSplits()).isNull();
                            assertThat(part.getSnapshotLogOffset()).isEqualTo(0L);
                            assertThat(part.getMaskLogEndOffset()).isEqualTo(6L);
                        });
        plan.views().release();
    }

    /** A lake split of a non-partitioned table may name its partition as null. */
    @Test
    void testSplitsWithoutPartitionAreOfTheNonPartitionedTable() throws Exception {
        bucket.standardBucket();
        List<LakeSplit> splits = new ArrayList<>();
        for (LakeSplit split : lake.plans.get(SNAPSHOT)) {
            splits.add(new NoPartitionSplit(split));
        }

        DvBucketPlanner.Plan plan =
                planner().withPlannedSnapshot(SNAPSHOT, splits).plan(buckets(BUCKET));

        assertThat(plan.parts())
                .extracting(DvBucketPart::getFileGroup)
                .containsExactly(0, 1, DvBucketPart.BUCKET_LOG);
        assertThat(lake.planned).isEmpty();
        plan.views().release();
    }

    // ------------------------------------------------------------------------------------------

    /** A split that names no partition with null. */
    private static final class NoPartitionSplit implements LakeSplit {
        private final LakeSplit split;

        private NoPartitionSplit(LakeSplit split) {
            this.split = split;
        }

        @Override
        public int bucket() {
            return split.bucket();
        }

        @Override
        public List<String> partition() {
            return null;
        }

        @Override
        public List<String> fileNames() {
            return split.fileNames();
        }
    }

    private DvBucketPlanner planner() {
        return new DvBucketPlanner(server, TABLE_PATH, lake).withSleeper(sleeps::add);
    }

    /** The buckets of a non-partitioned table. */
    private static Map<TableBucket, String> buckets(TableBucket... buckets) {
        Map<TableBucket, String> out = new LinkedHashMap<>();
        for (TableBucket b : buckets) {
            out.put(b, null);
        }
        return out;
    }

    /** The buckets the leader got releases of. */
    private List<Integer> releases() {
        List<Integer> out = new ArrayList<>();
        for (GetDvSnapshotRequest request : server.requests()) {
            if (request.hasRelease() && request.isRelease()) {
                out.add(request.getBucketId());
            }
        }
        return out;
    }
}
