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
import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.client.admin.DvAdmin;
import org.apache.fluss.exception.PartitionNotExistException;
import org.apache.fluss.exception.StaleSnapshotException;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.rpc.messages.GetDvSnapshotRequest;
import org.apache.fluss.rpc.messages.GetDvSnapshotResponse;
import org.apache.fluss.utils.ExceptionUtils;
import org.apache.fluss.utils.concurrent.FutureUtils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionService;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorCompletionService;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * The views a union read's planner pinned, one per bucket, under one pin id. The planner renews
 * them while the read runs, since splits can wait longer than a leader keeps a view unrenewed, and
 * releases them once the read ended, never earlier: an engine may read a finished split again after
 * a failure. A view whose release fails expires on its leader.
 *
 * <p>A view is never pinned again under the same pin id: a leader that lost it answers its renewal
 * as stale, and the parts that still need it derive its masks from the keys.
 *
 * <p>Thread-safe: the planner may renew on a timer while another thread releases.
 */
@Internal
public final class DvPinnedViews implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(DvPinnedViews.class);

    public static final int MAX_CONCURRENT_REQUESTS = 16;

    private final DvAdmin admin;
    private final TablePath tablePath;
    private final long pinId;
    private final long requestTimeoutMs;
    private final DvMaskFetcher.Sleeper sleeper;
    // every bucket a pin was sent for: one may have pinned without its answer arriving
    private final List<TableBucket> pinnedFor;
    // the views pinned and not lost, by bucket
    private final Map<TableBucket, DvView> views;
    private final long idleTimeoutMs;
    private final AtomicBoolean released = new AtomicBoolean();

    private DvPinnedViews(
            DvAdmin admin,
            TablePath tablePath,
            long pinId,
            long requestTimeoutMs,
            DvMaskFetcher.Sleeper sleeper,
            List<TableBucket> pinnedFor,
            Map<TableBucket, DvView> views,
            long idleTimeoutMs) {
        this.admin = admin;
        this.tablePath = tablePath;
        this.pinId = pinId;
        this.requestTimeoutMs = requestTimeoutMs;
        this.sleeper = sleeper;
        this.pinnedFor = pinnedFor;
        this.views = new ConcurrentHashMap<>(views);
        this.idleTimeoutMs = idleTimeoutMs;
    }

    /**
     * Pins a view of each of {@code buckets} under {@code pinId}, at most {@link
     * #MAX_CONCURRENT_REQUESTS} at a time. A bucket whose partition was dropped has no view.
     *
     * <p>The first failed pin, or an interrupt, is thrown at once and stops the pins not sent yet;
     * the releases of every bucket are sent and not waited for.
     *
     * @param waitForLatest whether a view goes up to the high watermark, and its pin waits for it
     */
    public static DvPinnedViews pin(
            DvAdmin admin,
            TablePath tablePath,
            long pinId,
            List<TableBucket> buckets,
            boolean waitForLatest,
            long requestTimeoutMs)
            throws Exception {
        return pin(
                admin, tablePath, pinId, buckets, waitForLatest, requestTimeoutMs, Thread::sleep);
    }

    /** As {@link #pin(DvAdmin, TablePath, long, List, boolean, long)}, with its waits. */
    static DvPinnedViews pin(
            DvAdmin admin,
            TablePath tablePath,
            long pinId,
            List<TableBucket> buckets,
            boolean waitForLatest,
            long requestTimeoutMs,
            DvMaskFetcher.Sleeper sleeper)
            throws Exception {
        DvMaskFetcher fetcher =
                new DvMaskFetcher(admin, tablePath, sleeper, requestTimeoutMs, waitForLatest);
        Map<TableBucket, DvView> views = new LinkedHashMap<>();
        AtomicLong idleTimeoutMs = new AtomicLong(Long.MAX_VALUE);
        try {
            Map<TableBucket, DvView> answers =
                    forEach(
                            buckets,
                            bucket ->
                                    pinOne(
                                            fetcher,
                                            request(bucket, pinId),
                                            waitForLatest,
                                            bucket,
                                            idleTimeoutMs));
            for (Map.Entry<TableBucket, DvView> answer : answers.entrySet()) {
                if (answer.getValue() != null) {
                    views.put(answer.getKey(), answer.getValue());
                }
            }
        } catch (Exception e) {
            sendReleases(admin, tablePath, pinId, buckets);
            LOG.info(
                    "Pinning the views {} of {} buckets of {} failed; their releases are sent and"
                            + " not waited for.",
                    pinId,
                    buckets.size(),
                    tablePath);
            throw e;
        }
        return new DvPinnedViews(
                admin,
                tablePath,
                pinId,
                requestTimeoutMs,
                sleeper,
                new ArrayList<>(buckets),
                views,
                idleTimeoutMs.get());
    }

    /**
     * The view the pin of {@code bucket} got, checked as its answer comes; null if its partition
     * was dropped. Lowers {@code idleTimeoutMs} to the time its leader keeps it unrenewed.
     */
    @Nullable
    private static DvView pinOne(
            DvMaskFetcher fetcher,
            GetDvSnapshotRequest pin,
            boolean waitForLatest,
            TableBucket bucket,
            AtomicLong idleTimeoutMs)
            throws Exception {
        pin.setPin(true);
        if (!waitForLatest) {
            pin.setWaitForLatest(false);
        }
        GetDvSnapshotResponse response;
        try {
            response = fetcher.fetch(() -> pin);
        } catch (Exception e) {
            if (ExceptionUtils.findThrowable(e, PartitionNotExistException.class).isPresent()) {
                LOG.info("The partition of {} was dropped before its view was pinned.", bucket);
                return null;
            }
            throw e;
        }
        DvView view = DvView.of(response, "the pin of " + bucket);
        if (response.hasViewIdleTimeoutMs()) {
            idleTimeoutMs.accumulateAndGet(response.getViewIdleTimeoutMs(), Math::min);
        }
        return view;
    }

    /** The id the views are pinned under. */
    public long pinId() {
        return pinId;
    }

    /** The view of {@code bucket}; null if it has none, as its partition was dropped. */
    @Nullable
    DvView view(TableBucket bucket) {
        return views.get(bucket);
    }

    /** The buckets with a view the leader has not lost. */
    @VisibleForTesting
    List<TableBucket> buckets() {
        return new ArrayList<>(views.keySet());
    }

    /**
     * How often the planner renews the views: a third of the shortest time a leader keeps a view
     * unrenewed, so a renewal that fails once is followed by another in time.
     */
    public long renewIntervalMs() {
        return Math.max(1L, idleTimeoutMs / 3);
    }

    /**
     * Renews every view the leaders still keep, at most {@link #MAX_CONCURRENT_REQUESTS} at a time.
     * A view its leader lost is not renewed again: its parts derive their masks from the keys. A
     * renewal that fails otherwise is tried again at the next renewal. Fails only if interrupted.
     */
    public void renew() throws InterruptedException {
        if (released.get() || views.isEmpty()) {
            return;
        }
        DvMaskFetcher fetcher =
                new DvMaskFetcher(admin, tablePath, sleeper, requestTimeoutMs, false);
        Map<TableBucket, DvView> live = new HashMap<>(views);
        try {
            forEach(
                    new ArrayList<>(live.keySet()),
                    bucket -> {
                        try {
                            live.get(bucket)
                                    .check(
                                            fetcher.fetch(() -> request(bucket, pinId)),
                                            "the renewal of the view of " + bucket);
                        } catch (InterruptedException e) {
                            throw e;
                        } catch (Exception e) {
                            renewalFailed(bucket, e);
                        }
                        return null;
                    });
        } catch (InterruptedException e) {
            throw e;
        } catch (Exception e) {
            // each renewal handles its own failure
            LOG.warn("Renewing the views {} of {} failed.", pinId, tablePath, e);
        }
    }

    private void renewalFailed(TableBucket bucket, Exception e) {
        if (ExceptionUtils.findThrowable(e, StaleSnapshotException.class).isPresent()
                || ExceptionUtils.findThrowable(e, PartitionNotExistException.class).isPresent()) {
            views.remove(bucket);
            LOG.info(
                    "The leader of {} of {} no longer keeps the view {} ({}); the parts of the"
                            + " bucket that did not fetch their masks yet derive them from the"
                            + " keys.",
                    bucket,
                    tablePath,
                    pinId,
                    ExceptionUtils.stripExecutionException(e).getMessage());
        } else {
            LOG.warn(
                    "Renewing the view {} of {} of {} failed; it is renewed again later.",
                    pinId,
                    bucket,
                    tablePath,
                    e);
        }
    }

    /**
     * Releases the views on their leaders, once: the read ended. Waits at most the request timeout
     * for the answers and gives up on the rest, whose views expire on their leaders. Never fails.
     */
    public void release() {
        if (!released.compareAndSet(false, true)) {
            return;
        }
        views.clear();
        if (pinnedFor.isEmpty()) {
            return;
        }
        List<CompletableFuture<GetDvSnapshotResponse>> answers =
                sendReleases(admin, tablePath, pinId, pinnedFor);
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(requestTimeoutMs);
        int failed = 0;
        Throwable firstFailure = null;
        for (CompletableFuture<GetDvSnapshotResponse> answer : answers) {
            try {
                answer.get(Math.max(0L, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                failed++;
                break;
            } catch (Exception e) {
                if (ExceptionUtils.findThrowable(e, PartitionNotExistException.class).isPresent()) {
                    continue;
                }
                failed++;
                firstFailure = firstFailure == null ? e : firstFailure;
                if (e instanceof TimeoutException) {
                    admin.abandon(answer);
                }
            }
        }
        if (failed == 0) {
            LOG.info(
                    "Released the views {} of {} buckets of {}.",
                    pinId,
                    pinnedFor.size(),
                    tablePath);
        } else {
            LOG.info(
                    "Released the views {} of {} buckets of {}; {} releases failed, and their views"
                            + " expire on their leaders ({}).",
                    pinId,
                    pinnedFor.size(),
                    tablePath,
                    failed,
                    firstFailure == null
                            ? "interrupted"
                            : ExceptionUtils.stripExecutionException(firstFailure).getMessage());
        }
    }

    /** Sends the release of the view {@code pinId} of each of {@code buckets}. */
    private static List<CompletableFuture<GetDvSnapshotResponse>> sendReleases(
            DvAdmin admin, TablePath tablePath, long pinId, List<TableBucket> buckets) {
        List<CompletableFuture<GetDvSnapshotResponse>> answers = new ArrayList<>();
        for (TableBucket bucket : buckets) {
            try {
                answers.add(
                        admin.getDvSnapshot(tablePath, request(bucket, pinId).setRelease(true)));
            } catch (Exception e) {
                answers.add(FutureUtils.completedExceptionally(e));
            }
        }
        return answers;
    }

    @Override
    public void close() {
        release();
    }

    private static GetDvSnapshotRequest request(TableBucket bucket, long pinId) {
        GetDvSnapshotRequest request =
                new GetDvSnapshotRequest()
                        .setTableId(bucket.getTableId())
                        .setBucketId(bucket.getBucket())
                        .setPinId(pinId);
        if (bucket.getPartitionId() != null) {
            request.setPartitionId(bucket.getPartitionId());
        }
        return request;
    }

    /** A call for one bucket. */
    @FunctionalInterface
    private interface BucketCall<T> {
        T call(TableBucket bucket) throws Exception;
    }

    /**
     * Calls {@code call} for each bucket, at most {@link #MAX_CONCURRENT_REQUESTS} at a time, and
     * returns the results in the buckets' order. The first failure, or an interrupt of the calling
     * thread, cancels the other calls and is thrown.
     */
    private static <T> Map<TableBucket, T> forEach(List<TableBucket> buckets, BucketCall<T> call)
            throws Exception {
        Map<TableBucket, T> results = new LinkedHashMap<>();
        if (buckets.isEmpty()) {
            return results;
        }
        ExecutorService executor =
                Executors.newFixedThreadPool(Math.min(MAX_CONCURRENT_REQUESTS, buckets.size()));
        CompletionService<Map.Entry<TableBucket, T>> done =
                new ExecutorCompletionService<>(executor);
        List<Future<Map.Entry<TableBucket, T>>> running = new ArrayList<>();
        try {
            for (TableBucket bucket : buckets) {
                running.add(
                        done.submit(
                                () -> new AbstractMap.SimpleEntry<>(bucket, call.call(bucket))));
            }
            // in the order they end, so a failure is seen while other calls still wait
            Map<TableBucket, T> answered = new HashMap<>();
            for (int i = 0; i < running.size(); i++) {
                try {
                    Map.Entry<TableBucket, T> answer = done.take().get();
                    answered.put(answer.getKey(), answer.getValue());
                } catch (ExecutionException e) {
                    Throwable cause = e.getCause();
                    if (cause instanceof Exception) {
                        throw (Exception) cause;
                    }
                    throw e;
                }
            }
            for (TableBucket bucket : buckets) {
                results.put(bucket, answered.get(bucket));
            }
            return results;
        } finally {
            for (Future<Map.Entry<TableBucket, T>> r : running) {
                r.cancel(true);
            }
            executor.shutdown();
        }
    }
}
