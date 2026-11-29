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

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.client.admin.DvAdmin;
import org.apache.fluss.client.admin.DvRequestRetries;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.rpc.messages.GetDvSnapshotRequest;
import org.apache.fluss.rpc.messages.GetDvSnapshotResponse;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.function.Supplier;

/**
 * Sends the requests of a union read's views to the bucket's leader, a pin, a fetch of parts of a
 * view or its renewal, with the retries of {@link DvRequestRetries}. A request the leader is not
 * ready for waits up to {@link #MAX_NOT_READY_WAIT_MS} if the fetcher waits, else fails at once.
 *
 * <p>Every request is safe to send again after a leader moved or did not answer: a pin under a pin
 * id the leader took gets the same view, and a fetch only reads. A view the leader does not keep
 * fails with {@link org.apache.fluss.exception.StaleSnapshotException}.
 */
@Internal
public class DvMaskFetcher {

    private static final Logger LOG = LoggerFactory.getLogger(DvMaskFetcher.class);

    static final long INITIAL_BACKOFF_MS = 300;
    // A leader election after a tablet-server failure takes seconds; this allows about 20s.
    static final int MAX_LEADER_RETRIES = 8;
    static final long MAX_LEADER_BACKOFF_MS = 4000;
    static final long MAX_NOT_READY_WAIT_MS = 120_000;
    static final long MAX_NOT_READY_BACKOFF_MS = 2000;

    /** Waits between attempts; tests replace it. */
    public interface Sleeper {
        void sleep(long millis) throws InterruptedException;
    }

    private final DvAdmin admin;
    private final TablePath tablePath;
    private final Sleeper sleeper;
    private final DvRequestRetries retries;
    private final long maxNotReadyWaitMs;

    /**
     * @param waitsForNotReady whether a request the leader is not ready for is retried, up to
     *     {@link #MAX_NOT_READY_WAIT_MS}; false for the pins of a read that does not wait
     */
    public DvMaskFetcher(
            DvAdmin admin,
            TablePath tablePath,
            Sleeper sleeper,
            long requestTimeoutMs,
            boolean waitsForNotReady) {
        this.admin = admin;
        this.tablePath = tablePath;
        this.sleeper = sleeper;
        this.maxNotReadyWaitMs = waitsForNotReady ? MAX_NOT_READY_WAIT_MS : 0;
        this.retries =
                new DvRequestRetries(
                        requestTimeoutMs,
                        MAX_LEADER_RETRIES,
                        INITIAL_BACKOFF_MS,
                        MAX_LEADER_BACKOFF_MS,
                        INITIAL_BACKOFF_MS,
                        MAX_NOT_READY_BACKOFF_MS,
                        true);
    }

    /**
     * Sends the request built by {@code request} until the leader answers it or the retries run
     * out. {@code request} is called once per attempt.
     */
    public GetDvSnapshotResponse fetch(Supplier<GetDvSnapshotRequest> request) throws Exception {
        return retries.send(admin, tablePath, request, maxNotReadyWaitMs, this::retry);
    }

    private void retry(GetDvSnapshotRequest request, Throwable cause, long backoffMs)
            throws InterruptedException {
        LOG.info(
                "The leader of bucket {} of {} {} for the view {} ({}); retry in {} ms.",
                request.getBucketId(),
                tablePath,
                DvRequestRetries.isNotReady(cause)
                        ? "is not ready"
                        : "moved, is unavailable or did not answer",
                request.getPinId(),
                cause.getMessage(),
                backoffMs);
        sleeper.sleep(backoffMs);
    }
}
