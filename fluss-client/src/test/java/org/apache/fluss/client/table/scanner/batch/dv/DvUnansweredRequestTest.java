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

import org.apache.fluss.client.admin.FlussAdmin;
import org.apache.fluss.client.metadata.MetadataUpdater;
import org.apache.fluss.client.utils.TestingRpcClient;
import org.apache.fluss.cluster.BucketLocation;
import org.apache.fluss.cluster.Cluster;
import org.apache.fluss.cluster.ServerNode;
import org.apache.fluss.cluster.ServerType;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.TimeoutException;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.rpc.messages.ApiMessage;
import org.apache.fluss.rpc.messages.GetDvSnapshotRequest;
import org.apache.fluss.rpc.protocol.ApiKeys;
import org.apache.fluss.utils.ExceptionUtils;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

import static org.apache.fluss.client.table.scanner.batch.dv.DvTestBucket.SNAPSHOT;
import static org.apache.fluss.client.table.scanner.batch.dv.DvTestBucket.TABLE_ID;
import static org.apache.fluss.client.table.scanner.batch.dv.DvTestBucket.TABLE_PATH;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * A union read whose request a server never answers, like one queued on a channel the server
 * stopped reading. Since the RPC layer bounds no request, each attempt must end within the request
 * timeout and drop the connection to that server; the next attempt then connects again.
 */
class DvUnansweredRequestTest {

    private static final ServerNode COORDINATOR =
            new ServerNode(0, "localhost", 90, ServerType.COORDINATOR);
    private static final ServerNode LEADER =
            new ServerNode(1, "localhost", 91, ServerType.TABLET_SERVER);
    private static final long REQUEST_TIMEOUT_MS = 100;
    // far above the request timeout, far below the server's ten-minute idle connection close
    private static final Duration BOUND = Duration.ofSeconds(30);

    // the servers the requests went to
    private final List<ServerNode> maskRequestsTo = new CopyOnWriteArrayList<>();
    private ExecutorService reads;

    @BeforeEach
    void beforeEach() {
        reads = Executors.newSingleThreadExecutor();
    }

    @AfterEach
    void afterEach() {
        reads.shutdownNow();
    }

    /**
     * The leader never answers a request of a part's view: every attempt is abandoned after the
     * request timeout, which drops the connection, and the fetch fails once its retries ran out.
     */
    @Test
    void testUnansweredMaskRequestFailsAndDropsTheConnection() throws Exception {
        TestingRpcClient client =
                new TestingRpcClient(
                        (node, api) -> {
                            assertThat(api).isEqualTo(ApiKeys.GET_DV_SNAPSHOT);
                            maskRequestsTo.add(node);
                            return new CompletableFuture<>();
                        });
        try (FlussAdmin admin = admin(client)) {
            DvMaskFetcher fetcher =
                    new DvMaskFetcher(admin, TABLE_PATH, millis -> {}, REQUEST_TIMEOUT_MS, true);

            Throwable failure =
                    failureOf(
                            () ->
                                    fetcher.fetch(
                                            () ->
                                                    new GetDvSnapshotRequest()
                                                            .setTableId(TABLE_ID)
                                                            .setBucketId(0)
                                                            .setPinId(1)));

            assertThat(ExceptionUtils.findThrowable(failure, TimeoutException.class)).isPresent();
            assertThat(maskRequestsTo)
                    .hasSize(DvMaskFetcher.MAX_LEADER_RETRIES + 1)
                    .containsOnly(LEADER);
            assertThat(client.getDisconnectedNodes()).contains(LEADER);
        }
    }

    /**
     * The planner releases its views at the end of a read, and a leader never answers the release:
     * the release gives up after the request timeout and drops the connection, and the view expires
     * on its leader.
     */
    @Test
    void testUnansweredReleaseEndsWithinTheRequestTimeout() throws Exception {
        AtomicInteger requests = new AtomicInteger();
        TestingRpcClient client =
                new TestingRpcClient(
                        (node, api) -> {
                            assertThat(api).isEqualTo(ApiKeys.GET_DV_SNAPSHOT);
                            maskRequestsTo.add(node);
                            if (requests.getAndIncrement() == 0) {
                                // the pin
                                return CompletableFuture.completedFuture(
                                        (ApiMessage) DvTestBucket.masks(SNAPSHOT, 100, 106));
                            }
                            return new CompletableFuture<>();
                        });
        try (FlussAdmin admin = admin(client)) {
            DvPinnedViews views =
                    DvPinnedViews.pin(
                            admin,
                            TABLE_PATH,
                            1L,
                            Collections.singletonList(new TableBucket(TABLE_ID, 0)),
                            true,
                            REQUEST_TIMEOUT_MS);

            failureOf(
                    () -> {
                        views.release();
                        throw new IllegalStateException("released");
                    });

            assertThat(maskRequestsTo).containsExactly(LEADER, LEADER);
            assertThat(client.getDisconnectedNodes()).containsExactly(LEADER);
        }
    }

    /** Runs the read on another thread and returns its failure, which must come within BOUND. */
    private Throwable failureOf(Callable<?> read) {
        CompletableFuture<Object> done =
                CompletableFuture.supplyAsync(
                        () -> {
                            try {
                                return read.call();
                            } catch (Exception e) {
                                throw new CompletionException(e);
                            }
                        },
                        reads);
        return assertThat(done)
                .failsWithin(BOUND)
                .withThrowableOfType(ExecutionException.class)
                .actual();
    }

    /** An admin whose metadata has the table's one bucket, led by {@link #LEADER}. */
    private static FlussAdmin admin(TestingRpcClient client) {
        PhysicalTablePath path = PhysicalTablePath.of(TABLE_PATH);
        Cluster cluster =
                new Cluster(
                        Collections.singletonMap(LEADER.id(), LEADER),
                        COORDINATOR,
                        Collections.singletonMap(
                                path,
                                Collections.singletonList(
                                        new BucketLocation(
                                                path,
                                                TABLE_ID,
                                                0,
                                                LEADER.id(),
                                                new int[] {LEADER.id()}))),
                        Collections.singletonMap(TABLE_PATH, TABLE_ID),
                        Collections.emptyMap(),
                        Collections.emptyMap(),
                        Collections.emptyMap());
        return new FlussAdmin(client, new MetadataUpdater(client, new Configuration(), cluster));
    }
}
