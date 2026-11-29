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

package org.apache.fluss.client.tiering;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.client.admin.DvAdmin;
import org.apache.fluss.client.admin.DvRequestRetries;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.rpc.messages.GetDvSnapshotRequest;
import org.apache.fluss.rpc.messages.GetDvSnapshotResponse;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Fetches the parts of a tiering round's deletes and log mask from the leaders of its buckets, with
 * the retries of {@link DvRequestRetries}.
 */
@Internal
public final class DvRoundRequests {

    private static final Logger LOG = LoggerFactory.getLogger(DvRoundRequests.class);

    // covers a leader election or a restarted server's registration: about 40 s in all
    @VisibleForTesting static final int MAX_LEADER_RETRIES = 12;
    private static final long LEADER_RETRY_INITIAL_BACKOFF_MS = 200;
    private static final long LEADER_RETRY_MAX_BACKOFF_MS = 5_000;
    // a leader rebuilding its deletion vectors or replaying its change list is not ready for
    // minutes on a large backlog; after this wait the round fails and runs again
    public static final long MAX_NOT_READY_WAIT_MS = 10 * 60_000;
    private static final long NOT_READY_INITIAL_BACKOFF_MS = 250;
    private static final long NOT_READY_MAX_BACKOFF_MS = 5_000;

    private final Admin admin;
    private final TablePath tablePath;
    private final Sleeper sleeper;
    // a round that fails is tiered again from its start, so an unanswered request is retried
    private final DvRequestRetries retries;
    // the buckets whose wait for a leader that is not ready is logged already
    private final Set<TableBucket> waitsLogged = ConcurrentHashMap.newKeySet();

    /** Requests whose attempts wait for an answer at most the default request timeout. */
    public DvRoundRequests(Admin admin, TablePath tablePath, Sleeper sleeper) {
        this(
                admin,
                tablePath,
                sleeper,
                ConfigOptions.CLIENT_REQUEST_TIMEOUT.defaultValue().toMillis());
    }

    /** Requests whose attempts wait for an answer at most {@code requestTimeoutMs}. */
    public DvRoundRequests(
            Admin admin, TablePath tablePath, Sleeper sleeper, long requestTimeoutMs) {
        this.admin = admin;
        this.tablePath = tablePath;
        this.sleeper = sleeper;
        this.retries =
                new DvRequestRetries(
                        requestTimeoutMs,
                        MAX_LEADER_RETRIES,
                        LEADER_RETRY_INITIAL_BACKOFF_MS,
                        LEADER_RETRY_MAX_BACKOFF_MS,
                        NOT_READY_INITIAL_BACKOFF_MS,
                        NOT_READY_MAX_BACKOFF_MS,
                        true);
    }

    /**
     * Fetches the part of the deletes of the bucket's round that ends at {@code endOffset}, from
     * {@code fromOffset} on or from the start if null. Waits for a leader that is not ready as long
     * as the round can wait; a leader on another snapshot fails at once.
     */
    public GetDvSnapshotResponse fetch(
            TableBucket tb, long snapshotId, @Nullable Long fromOffset, long endOffset)
            throws Exception {
        return fetch(tb, snapshotId, fromOffset, endOffset, MAX_NOT_READY_WAIT_MS);
    }

    /**
     * Like {@link #fetch(TableBucket, long, Long, long)}, but waits for a leader that is not ready
     * at most {@code maxNotReadyWaitMs}, then fails with its last answer.
     */
    public GetDvSnapshotResponse fetch(
            TableBucket tb,
            long snapshotId,
            @Nullable Long fromOffset,
            long endOffset,
            long maxNotReadyWaitMs)
            throws Exception {
        return send(
                tb,
                snapshotId,
                part(tb, snapshotId, fromOffset, endOffset),
                "the deletes",
                maxNotReadyWaitMs);
    }

    /**
     * Fetches a part of the log mask of the bucket's round, as {@link #fetch} fetches the deletes.
     * Waits for a leader that is not ready at most {@code maxNotReadyWaitMs}.
     */
    public GetDvSnapshotResponse fetchMask(
            TableBucket tb,
            long snapshotId,
            @Nullable Long fromOffset,
            long endOffset,
            long maxNotReadyWaitMs)
            throws Exception {
        return send(
                tb,
                snapshotId,
                part(tb, snapshotId, fromOffset, endOffset).setRoundLogMask(true),
                "the log mask",
                maxNotReadyWaitMs);
    }

    /** Sends a request of the bucket's round; the first wait of a bucket is logged, and its end. */
    private GetDvSnapshotResponse send(
            TableBucket tb,
            long snapshotId,
            GetDvSnapshotRequest request,
            String what,
            long maxNotReadyWaitMs)
            throws Exception {
        long startMs = System.currentTimeMillis();
        boolean[] waitLogged = {false};
        DvRequestRetries.Backoff backoff =
                (req, cause, backoffMs) -> {
                    if (!DvRequestRetries.isNotReady(cause)) {
                        LOG.info(
                                "The leader of bucket {} of {} is unavailable for {} of a round"
                                        + " ({}); retry in {} ms.",
                                tb,
                                tablePath,
                                what,
                                cause.getMessage(),
                                backoffMs);
                    } else if (waitsLogged.add(tb)) {
                        waitLogged[0] = true;
                        LOG.info(
                                "{} of the round of bucket {} of {} on snapshot {} waits for its"
                                        + " leader: {}",
                                capitalized(what),
                                tb,
                                tablePath,
                                snapshotId,
                                cause.getMessage());
                    } else {
                        LOG.debug(
                                "The leader of bucket {} of {} is not ready ({}); retrying in {}"
                                        + " ms.",
                                tb,
                                tablePath,
                                cause.getMessage(),
                                backoffMs);
                    }
                    sleeper.sleep(backoffMs);
                };
        GetDvSnapshotResponse response =
                retries.send(
                        DvAdmin.of(admin), tablePath, () -> request, maxNotReadyWaitMs, backoff);
        if (waitLogged[0]) {
            LOG.info(
                    "The leader of bucket {} of {} served {} of the round on snapshot {}"
                            + " after {} ms.",
                    tb,
                    tablePath,
                    what,
                    snapshotId,
                    System.currentTimeMillis() - startMs);
        }
        return response;
    }

    private static GetDvSnapshotRequest request(TableBucket tb, long snapshotId) {
        GetDvSnapshotRequest request =
                new GetDvSnapshotRequest()
                        .setTableId(tb.getTableId())
                        .setBucketId(tb.getBucket())
                        .setReadableSnapshotId(snapshotId);
        if (tb.getPartitionId() != null) {
            request.setPartitionId(tb.getPartitionId());
        }
        return request;
    }

    private static GetDvSnapshotRequest part(
            TableBucket tb, long snapshotId, @Nullable Long fromOffset, long endOffset) {
        GetDvSnapshotRequest request = request(tb, snapshotId).setRoundEndOffset(endOffset);
        if (fromOffset != null) {
            request.setRoundFromOffset(fromOffset);
        }
        return request;
    }

    private static String capitalized(String what) {
        return Character.toUpperCase(what.charAt(0)) + what.substring(1);
    }

    /**
     * Fetches a part of the deletes of a bucket's round on a snapshot, from {@code fromOffset} on
     * or from the start if null; replaced in tests.
     */
    @FunctionalInterface
    public interface Fetcher {
        GetDvSnapshotResponse fetch(
                TableBucket bucket, long snapshotId, @Nullable Long fromOffset, long endOffset)
                throws Exception;
    }

    /** Sleeps between retries; replaced in tests. */
    @FunctionalInterface
    public interface Sleeper {
        void sleep(long millis) throws InterruptedException;
    }
}
