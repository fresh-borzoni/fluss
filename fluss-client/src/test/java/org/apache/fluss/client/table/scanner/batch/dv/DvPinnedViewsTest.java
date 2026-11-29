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
import org.apache.fluss.exception.DeletionVectorsNotReadyException;
import org.apache.fluss.exception.NotLeaderOrFollowerException;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.rpc.messages.GetDvSnapshotRequest;
import org.apache.fluss.rpc.messages.GetDvSnapshotResponse;
import org.apache.fluss.utils.concurrent.FutureUtils;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.function.Function;

import static org.apache.fluss.client.table.scanner.batch.dv.DvTestBucket.SNAPSHOT;
import static org.apache.fluss.client.table.scanner.batch.dv.DvTestBucket.TABLE_ID;
import static org.apache.fluss.client.table.scanner.batch.dv.DvTestBucket.TABLE_PATH;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests of {@link DvPinnedViews}: the planner's renewals and releases of its views. */
class DvPinnedViewsTest {

    private static final long PIN_ID = 9L;
    private static final List<TableBucket> BUCKETS =
            Arrays.asList(new TableBucket(TABLE_ID, 0), new TableBucket(TABLE_ID, 1));

    private final DvTestBucket.MaskServer server = new DvTestBucket.MaskServer();
    private final List<Long> sleeps = new ArrayList<>();

    /**
     * A renewal is an empty fetch of every view, which pins nothing. A view the leader lost, as on
     * a leader change, is not renewed again. The planner renews at a third of the idle timeout the
     * leaders named.
     */
    @Test
    void testRenewalFetchesEveryViewAndDropsLostOnes() throws Exception {
        server.answer = request -> DvTestBucket.masks(SNAPSHOT, 100, 106);
        DvPinnedViews views = pin();
        assertThat(views.renewIntervalMs()).isEqualTo(DvTestBucket.MaskServer.IDLE_TIMEOUT_MS / 3);
        server.clearRequests();

        views.renew();
        assertThat(server.requests())
                .hasSize(2)
                .allSatisfy(
                        request -> {
                            assertThat(request.getPinId()).isEqualTo(PIN_ID);
                            assertThat(request.hasPin()).isFalse();
                            assertThat(request.getLakeDvFileNamesCount()).isZero();
                            assertThat(request.hasLogDvFromOffset()).isFalse();
                        });

        // a renewal follows a leader that moved
        server.failures.add(new NotLeaderOrFollowerException("moved"));
        views.renew();
        assertThat(views.buckets()).containsExactlyInAnyOrderElementsOf(BUCKETS);
        assertThat(sleeps).hasSize(1);

        // the new leaders keep no view, and pin none on a renewal
        server.lose(PIN_ID);
        views.renew();
        assertThat(views.buckets()).isEmpty();
        assertThat(server.views()).isEmpty();
        server.clearRequests();
        views.renew();
        assertThat(server.requests()).isEmpty();
    }

    /** A release frees every view once; releasing again, or renewing after, sends nothing. */
    @Test
    void testReleaseIsOnce() throws Exception {
        server.answer = request -> DvTestBucket.masks(SNAPSHOT, 100, 106);
        DvPinnedViews views = pin();
        assertThat(server.views()).containsExactly(PIN_ID);
        server.clearRequests();

        views.release();
        assertThat(server.views()).isEmpty();
        assertThat(server.requests())
                .extracting(GetDvSnapshotRequest::getBucketId)
                .containsExactlyInAnyOrder(0, 1);
        assertThat(server.requests()).allMatch(GetDvSnapshotRequest::isRelease);

        server.clearRequests();
        views.release();
        views.renew();
        assertThat(server.requests()).isEmpty();
    }

    /**
     * A pin answered without a view, as a leader that tells the read to read the bucket by key
     * would answer, fails the planning, and the views the other buckets pinned are released.
     */
    @Test
    void testAPinAnsweredWithoutAViewReleasesTheOtherViews() {
        server.answer =
                request ->
                        request.getBucketId() == 0
                                ? DvTestBucket.masks(SNAPSHOT, 100, 106)
                                : new GetDvSnapshotResponse();

        assertThatThrownBy(this::pin)
                .isInstanceOf(IOException.class)
                .hasMessageContaining("without naming the view's snapshot");
        assertThat(server.views()).isEmpty();
        assertThat(server.requests())
                .filteredOn(r -> r.hasRelease() && r.isRelease())
                .extracting(GetDvSnapshotRequest::getBucketId)
                .containsExactlyInAnyOrder(0, 1);
    }

    /**
     * A pin that fails fails the planning at once, also while the leader of a bucket before it
     * answers neither its pin nor its release: the releases are sent, and not waited for.
     */
    @Test
    void testFailedPinFailsThePlanningWithoutWaitingForTheOthers() {
        Leaders leaders =
                new Leaders(
                        request ->
                                request.getBucketId() == 0
                                        ? new CompletableFuture<>()
                                        : isPin(request)
                                                ? FutureUtils.completedExceptionally(
                                                        new DeletionVectorsNotReadyException(
                                                                "rebuilding"))
                                                : null);

        assertThat(pinWithin(leaders))
                .failsWithin(Duration.ofSeconds(10))
                .withThrowableOfType(ExecutionException.class)
                .withRootCauseInstanceOf(DeletionVectorsNotReadyException.class);
        assertThat(leaders.sent())
                .filteredOn(r -> r.hasRelease() && r.isRelease())
                .extracting(GetDvSnapshotRequest::getBucketId)
                .containsExactlyInAnyOrder(0, 1);
    }

    /**
     * A pin answered without a view fails the planning as the answer comes, also while the pin of a
     * bucket before it waits for an answer.
     */
    @Test
    void testPinAnsweredWithoutAViewFailsThePlanningAtOnce() {
        Leaders leaders =
                new Leaders(
                        request ->
                                !isPin(request)
                                        ? null
                                        : request.getBucketId() == 0
                                                ? new CompletableFuture<>()
                                                : CompletableFuture.completedFuture(
                                                        new GetDvSnapshotResponse()));

        assertThat(pinWithin(leaders))
                .failsWithin(Duration.ofSeconds(10))
                .withThrowableOfType(ExecutionException.class)
                .withRootCauseInstanceOf(IOException.class)
                .withMessageContaining("without naming the view's snapshot");
        assertThat(leaders.sent())
                .filteredOn(r -> r.hasRelease() && r.isRelease())
                .extracting(GetDvSnapshotRequest::getBucketId)
                .containsExactlyInAnyOrder(0, 1);
    }

    private static boolean isPin(GetDvSnapshotRequest request) {
        return request.hasPin() && request.isPin();
    }

    /** Pins without waiting, on another thread, with a minute's request timeout. */
    private CompletableFuture<DvPinnedViews> pinWithin(DvAdmin admin) {
        return CompletableFuture.supplyAsync(
                () -> {
                    try {
                        return DvPinnedViews.pin(
                                admin, TABLE_PATH, PIN_ID, BUCKETS, false, 60_000L, sleeps::add);
                    } catch (Exception e) {
                        throw new CompletionException(e);
                    }
                });
    }

    /**
     * Leaders that answer each request as {@code script} says, or as {@link #server} does if it
     * says null. A future that never completes is a leader that does not answer.
     */
    private final class Leaders implements DvAdmin {
        private final Function<GetDvSnapshotRequest, CompletableFuture<GetDvSnapshotResponse>>
                script;
        private final List<GetDvSnapshotRequest> sent = new CopyOnWriteArrayList<>();

        private Leaders(
                Function<GetDvSnapshotRequest, CompletableFuture<GetDvSnapshotResponse>> script) {
            this.script = script;
            server.answer = request -> DvTestBucket.masks(SNAPSHOT, 100, 106);
        }

        @Override
        public CompletableFuture<GetDvSnapshotResponse> getDvSnapshot(
                TablePath tablePath, GetDvSnapshotRequest request) {
            sent.add(request);
            CompletableFuture<GetDvSnapshotResponse> answer = script.apply(request);
            return answer != null ? answer : server.getDvSnapshot(tablePath, request);
        }

        @Override
        public CompletableFuture<LakeIndexHistory> lakeIndexHistory(TablePath tablePath) {
            throw new UnsupportedOperationException();
        }

        @Override
        public CompletableFuture<LakeSnapshot> readableLakeSnapshot(TablePath tablePath) {
            throw new UnsupportedOperationException();
        }

        List<GetDvSnapshotRequest> sent() {
            return new ArrayList<>(sent);
        }
    }

    private DvPinnedViews pin() throws Exception {
        return DvPinnedViews.pin(server, TABLE_PATH, PIN_ID, BUCKETS, true, 30_000L, sleeps::add);
    }
}
