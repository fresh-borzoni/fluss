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

import org.apache.fluss.exception.DeletionVectorsNotReadyException;
import org.apache.fluss.exception.DisconnectException;
import org.apache.fluss.exception.LeaderNotAvailableException;
import org.apache.fluss.exception.NotLeaderOrFollowerException;
import org.apache.fluss.exception.StaleSnapshotException;
import org.apache.fluss.exception.TimeoutException;
import org.apache.fluss.rpc.messages.GetDvSnapshotRequest;
import org.apache.fluss.rpc.messages.GetDvSnapshotResponse;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.apache.fluss.client.table.scanner.batch.dv.DvTestBucket.SNAPSHOT;
import static org.apache.fluss.client.table.scanner.batch.dv.DvTestBucket.TABLE_ID;
import static org.apache.fluss.client.table.scanner.batch.dv.DvTestBucket.TABLE_PATH;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests of {@link DvMaskFetcher}: the retries of the requests of a union read's views. */
class DvMaskFetcherTest {

    private final DvTestBucket.MaskServer server = new DvTestBucket.MaskServer();
    private final List<Long> sleeps = new ArrayList<>();
    private final DvMaskFetcher waiting =
            new DvMaskFetcher(server, TABLE_PATH, sleeps::add, 30_000L, true);

    private static GetDvSnapshotRequest pin() {
        return new GetDvSnapshotRequest()
                .setTableId(TABLE_ID)
                .setBucketId(0)
                .setPinId(1)
                .setPin(true);
    }

    @Test
    void testNotReadyIsWaitedForWithBackoff() throws Exception {
        server.answer = request -> DvTestBucket.masks(SNAPSHOT, 100, 106);
        for (int i = 0; i < 5; i++) {
            server.failures.add(new DeletionVectorsNotReadyException("rebuilding"));
        }

        GetDvSnapshotResponse response = waiting.fetch(DvMaskFetcherTest::pin);

        assertThat(response.getLogEndOffset()).isEqualTo(106L);
        assertThat(sleeps).containsExactly(300L, 600L, 1200L, 2000L, 2000L);
        assertThat(server.requests()).hasSize(6);
    }

    @Test
    void testNotReadyBeyondTheWaitFails() {
        server.answer = request -> DvTestBucket.masks(SNAPSHOT, 100, 106);
        for (int i = 0; i < 200; i++) {
            server.failures.add(new DeletionVectorsNotReadyException("rebuilding"));
        }

        assertThatThrownBy(() -> waiting.fetch(DvMaskFetcherTest::pin))
                .hasRootCauseInstanceOf(DeletionVectorsNotReadyException.class);
        assertThat(sleeps.stream().mapToLong(Long::longValue).sum())
                .isGreaterThanOrEqualTo(DvMaskFetcher.MAX_NOT_READY_WAIT_MS)
                .isLessThan(
                        DvMaskFetcher.MAX_NOT_READY_WAIT_MS
                                + DvMaskFetcher.MAX_NOT_READY_BACKOFF_MS);
    }

    /** A pin of a read that does not wait never waits: not ready fails it at once, retriably. */
    @Test
    void testNotReadyFailsAPinThatDoesNotWaitAtOnce() {
        DvMaskFetcher noWait = new DvMaskFetcher(server, TABLE_PATH, sleeps::add, 30_000L, false);
        server.failures.add(new DeletionVectorsNotReadyException("rebuilding"));

        assertThatThrownBy(() -> noWait.fetch(DvMaskFetcherTest::pin))
                .hasRootCauseInstanceOf(DeletionVectorsNotReadyException.class);
        assertThat(sleeps).isEmpty();
        assertThat(server.requests()).hasSize(1);
    }

    @Test
    void testLeaderMovesAreFollowedWithinTheirBudget() throws Exception {
        server.answer = request -> DvTestBucket.masks(SNAPSHOT, 100, 106);
        server.failures.add(new NotLeaderOrFollowerException("moved"));
        server.failures.add(new LeaderNotAvailableException("unknown leader"));

        assertThat(waiting.fetch(DvMaskFetcherTest::pin).getLogEndOffset()).isEqualTo(106L);
        assertThat(sleeps).containsExactly(300L, 600L);

        sleeps.clear();
        for (int i = 0; i <= DvMaskFetcher.MAX_LEADER_RETRIES; i++) {
            server.failures.add(new NotLeaderOrFollowerException("no leader"));
        }
        assertThatThrownBy(() -> waiting.fetch(DvMaskFetcherTest::pin))
                .hasRootCauseInstanceOf(NotLeaderOrFollowerException.class);
        assertThat(sleeps).hasSize(DvMaskFetcher.MAX_LEADER_RETRIES);
        assertThat(sleeps).allMatch(ms -> ms <= DvMaskFetcher.MAX_LEADER_BACKOFF_MS);
    }

    /**
     * Any retriable error of the leader is retried within the leader retries, also a request the
     * leader did not answer: every request of a view is safe to send again.
     */
    @Test
    void testRetriableErrorsAndUnansweredRequestsAreRetried() throws Exception {
        server.answer = request -> DvTestBucket.masks(SNAPSHOT, 100, 106);
        server.failures.add(new DisconnectException("connection dropped"));
        server.failures.add(new TimeoutException("unanswered"));

        assertThat(waiting.fetch(DvMaskFetcherTest::pin).getLogEndOffset()).isEqualTo(106L);
        assertThat(sleeps).containsExactly(300L, 600L);
        // the retried pin got the one view
        assertThat(server.views()).containsExactly(1L);
    }

    @Test
    void testStaleFailsAtOnce() {
        server.failures.add(new StaleSnapshotException(SNAPSHOT + 1, SNAPSHOT));

        assertThatThrownBy(() -> waiting.fetch(DvMaskFetcherTest::pin))
                .hasRootCauseInstanceOf(StaleSnapshotException.class);
        assertThat(sleeps).isEmpty();
        assertThat(server.requests()).hasSize(1);
    }
}
