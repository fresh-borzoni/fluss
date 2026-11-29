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

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.metrics.groups.MetricGroup;
import org.apache.fluss.utils.FatalExitExceptionHandler;
import org.apache.fluss.utils.concurrent.ExecutorThreadFactory;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.IntSupplier;

/**
 * The threads of a tablet server's deletion vectors. The server's {@code KvManager} creates one
 * runtime and shuts it down after its buckets closed, so servers that share a JVM do not share
 * threads. Work submitted after the shutdown is rejected, which callers log or answer as not ready.
 *
 * <p>The owner steps and the scheduler never block. Requests wait for their bucket's owner, index
 * loads download, ingest and replay for minutes, and KV snapshots wait for their change list, each
 * on a pool of its own. Kinds of work that share a pool run on their own share of its threads
 * ({@link BoundedConcurrencyExecutor}), so a rebuild never holds up a switch and an index export
 * never delays a KV snapshot's change list. A {@link VirtualMachineError} stops the tablet server,
 * as on its other pools.
 */
@Internal
public final class DerivedDvRuntime {

    private static final Logger LOG = LoggerFactory.getLogger(DerivedDvRuntime.class);

    static final int STATE_THREADS = 2;
    static final int KEY_LOOKUP_THREADS = 4;
    static final int SWITCH_THREADS = 2;
    static final int CHECKPOINT_THREADS = 2;
    static final int CHANGE_LIST_THREADS = 2;
    // the IO pool of a runtime whose server gives it none: a thread for each slot of its lanes
    static final int IO_THREADS = CHECKPOINT_THREADS + CHANGE_LIST_THREADS;
    // as many as change lists upload at once: a KV snapshot's async phase waits for one
    static final int KV_SNAPSHOT_THREADS = CHANGE_LIST_THREADS;

    private final DerivedDvRequestExecutor requests;
    private final ThreadPoolExecutor bucketState;
    private final ThreadPoolExecutor keyLookup;
    private final ThreadPoolExecutor indexLoad;
    private final BoundedConcurrencyExecutor switches;
    private final DerivedDvRebuildLimiter rebuilds;
    private final ScheduledThreadPoolExecutor scheduler;
    private final BoundedConcurrencyExecutor checkpoints;
    private final BoundedConcurrencyExecutor changeLists;
    private final ThreadPoolExecutor kvSnapshots;
    // the server's IO pool, or the runtime's own
    private final Executor io;
    // the runtime's own IO pool, which it shuts down; null if the server gave one
    @Nullable private final ExecutorService ownIo;
    // guarded by this, like the two flags below
    @Nullable private MetricGroup metricGroup;
    private boolean hostsBuckets;
    private boolean metricsRegistered;

    /**
     * The runtime of a tablet server with {@code conf}: its rebuild slots come from the option, and
     * its checkpoints run on the server's {@code ioExecutor}.
     */
    public DerivedDvRuntime(Configuration conf, ExecutorService ioExecutor) {
        this(
                KEY_LOOKUP_THREADS,
                conf.get(ConfigOptions.KV_DELETION_VECTORS_MAX_CONCURRENT_REBUILDS),
                DerivedDvRequestExecutor.DEFAULT_THREADS,
                DerivedDvRequestExecutor.DEFAULT_QUEUED,
                ioExecutor,
                FatalExitExceptionHandler.INSTANCE);
    }

    /** As above, with an IO pool of the runtime's own, for a server that gives it none. */
    public DerivedDvRuntime(Configuration conf) {
        this(
                KEY_LOOKUP_THREADS,
                conf.get(ConfigOptions.KV_DELETION_VECTORS_MAX_CONCURRENT_REBUILDS),
                DerivedDvRequestExecutor.DEFAULT_THREADS,
                DerivedDvRequestExecutor.DEFAULT_QUEUED,
                null,
                FatalExitExceptionHandler.INSTANCE);
    }

    /** A runtime with the default sizes. */
    @VisibleForTesting
    DerivedDvRuntime() {
        this(KEY_LOOKUP_THREADS);
    }

    /** A runtime with {@code keyLookupThreads} key-lookup threads. */
    @VisibleForTesting
    DerivedDvRuntime(int keyLookupThreads) {
        this(keyLookupThreads, FatalExitExceptionHandler.INSTANCE);
    }

    /**
     * A runtime whose threads hand a {@link VirtualMachineError} to {@code fatalErrorHandler}
     * instead of stopping the process.
     */
    @VisibleForTesting
    DerivedDvRuntime(int keyLookupThreads, Thread.UncaughtExceptionHandler fatalErrorHandler) {
        this(
                keyLookupThreads,
                ConfigOptions.KV_DELETION_VECTORS_MAX_CONCURRENT_REBUILDS.defaultValue(),
                DerivedDvRequestExecutor.DEFAULT_THREADS,
                DerivedDvRequestExecutor.DEFAULT_QUEUED,
                null,
                fatalErrorHandler);
    }

    private DerivedDvRuntime(
            int keyLookupThreads,
            int maxConcurrentRebuilds,
            int requestThreads,
            int queued,
            @Nullable ExecutorService ioExecutor,
            Thread.UncaughtExceptionHandler fatalErrorHandler) {
        this.requests =
                new DerivedDvRequestExecutor(
                        requestPool(requestThreads, queued, fatalErrorHandler));
        this.bucketState =
                fixed(STATE_THREADS, "kv-deletion-vectors-bucket-state", fatalErrorHandler);
        this.keyLookup =
                fixed(keyLookupThreads, "kv-deletion-vectors-key-lookup", fatalErrorHandler);
        this.indexLoad =
                idleEnding(
                        SWITCH_THREADS + maxConcurrentRebuilds,
                        "kv-deletion-vectors-index-load",
                        fatalErrorHandler);
        this.switches = new BoundedConcurrencyExecutor(indexLoad, SWITCH_THREADS);
        this.rebuilds =
                new DerivedDvRebuildLimiter(
                        maxConcurrentRebuilds,
                        new BoundedConcurrencyExecutor(indexLoad, maxConcurrentRebuilds));
        this.scheduler = new Scheduler(fatalErrorHandler);
        this.ownIo =
                ioExecutor == null
                        ? fixed(IO_THREADS, "kv-deletion-vectors-io", fatalErrorHandler)
                        : null;
        this.io = ioExecutor == null ? ownIo : ioExecutor;
        this.checkpoints = new BoundedConcurrencyExecutor(io, CHECKPOINT_THREADS);
        this.changeLists = new BoundedConcurrencyExecutor(io, CHANGE_LIST_THREADS);
        this.kvSnapshots =
                idleEnding(
                        KV_SNAPSHOT_THREADS, "kv-deletion-vectors-kv-snapshot", fatalErrorHandler);
    }

    /** The executor of the server's deletion vector requests. */
    public DerivedDvRequestExecutor requests() {
        return requests;
    }

    /** The server's rebuild slots, and their share of the index-load threads. */
    public DerivedDvRebuildLimiter rebuilds() {
        return rebuilds;
    }

    /** Runs the buckets' owner steps. */
    Executor bucketState() {
        return bucketState;
    }

    /** Looks up the lake positions of changed keys. */
    Executor keyLookup() {
        return keyLookup;
    }

    /** Plans catch-ups and runs switch loads, on their share of the index-load threads. */
    Executor switches() {
        return switches;
    }

    /** Exports and uploads index checkpoints, on the server's IO pool. */
    Executor checkpoints() {
        return checkpoints;
    }

    /**
     * Takes and uploads the checkpoints of the change lists saved with KV snapshots, drops the
     * files of removed changes, and checks the restored KV views for expiry, on a share of the
     * server's IO pool apart from the index checkpoints.
     */
    Executor changeLists() {
        return changeLists;
    }

    /** The server's IO pool, for calls to the remote storage that no lane bounds. */
    Executor io() {
        return io;
    }

    /**
     * Runs the async phase of the KV snapshots of buckets with deletion vectors, which waits for
     * their change lists, apart from the server's KV snapshot worker.
     */
    ExecutorService kvSnapshots() {
        return kvSnapshots;
    }

    /** Runs timers, which only post work to owners and pools. */
    ScheduledExecutorService scheduler() {
        return scheduler;
    }

    /**
     * Runs {@code task} on {@code executor} after {@code delayMs}, posted by the scheduler; at once
     * if there is no delay. If {@code executor} rejects the task once its delay passed, {@code
     * onRejected} runs on the scheduler. Throws {@link RejectedExecutionException} if the delay
     * cannot be scheduled.
     */
    void executeAfter(long delayMs, Executor executor, Runnable task, Runnable onRejected) {
        if (delayMs <= 0) {
            executor.execute(task);
            return;
        }
        scheduler.schedule(
                () -> {
                    try {
                        executor.execute(task);
                    } catch (RejectedExecutionException e) {
                        onRejected.run();
                    }
                },
                delayMs,
                TimeUnit.MILLISECONDS);
    }

    /**
     * Registers each pool's queued and active tasks as gauges in the {@code dvPool} group, once the
     * server hosts a bucket with deletion vectors ({@link #bucketCreated}).
     */
    public synchronized void registerMetrics(MetricGroup group) {
        metricGroup = group;
        registerMetricsIfUsed();
    }

    /** A bucket with deletion vectors was created on the server; any thread. */
    synchronized void bucketCreated() {
        hostsBuckets = true;
        registerMetricsIfUsed();
    }

    private void registerMetricsIfUsed() {
        if (metricGroup == null || !hostsBuckets || metricsRegistered) {
            return;
        }
        metricsRegistered = true;
        MetricGroup pools = metricGroup.addGroup("dvPool");
        ThreadPoolExecutor requestPool = requests.pool();
        register(
                pools, "request", () -> requestPool.getQueue().size(), requestPool::getActiveCount);
        register(pools, "state", () -> bucketState.getQueue().size(), bucketState::getActiveCount);
        register(pools, "resolver", () -> keyLookup.getQueue().size(), keyLookup::getActiveCount);
        register(pools, "advance", switches::queued, switches::active);
        register(pools, "rebuild", rebuilds.lane()::queued, rebuilds.lane()::active);
        register(pools, "checkpoint", checkpoints::queued, checkpoints::active);
        register(pools, "change-list", changeLists::queued, changeLists::active);
        register(
                pools,
                "kv-snapshot",
                () -> kvSnapshots.getQueue().size(),
                kvSnapshots::getActiveCount);
        register(pools, "scheduler", () -> scheduler.getQueue().size(), scheduler::getActiveCount);
    }

    private static void register(
            MetricGroup pools, String pool, IntSupplier queued, IntSupplier active) {
        MetricGroup g = pools.addGroup("pool", pool);
        g.gauge("queued", queued::getAsInt);
        g.gauge("active", active::getAsInt);
    }

    /**
     * Stops accepting work: requests first, then the pools that start work for others, then the
     * owners' steps and the scheduler. Running tasks and queued owner steps finish; delayed timers
     * and waiting shares are dropped, as every bucket is closed by then. KV snapshots in their
     * async phase are interrupted, like on the server's KV snapshot worker. The server shuts down
     * its IO pool itself.
     */
    public void shutdown() {
        kvSnapshots.shutdownNow();
        requests.close();
        switches.shutdown();
        rebuilds.lane().shutdown();
        indexLoad.shutdown();
        checkpoints.shutdown();
        changeLists.shutdown();
        if (ownIo != null) {
            ownIo.shutdown();
        }
        keyLookup.shutdown();
        bucketState.shutdown();
        scheduler.shutdown();
    }

    // ---- how the pools are made ----

    /** A pool of {@code threads} request threads that queue {@code queued} tasks at most. */
    static ThreadPoolExecutor requestPool(
            int threads, int queued, Thread.UncaughtExceptionHandler fatalErrorHandler) {
        return new ThreadPoolExecutor(
                threads,
                threads,
                60,
                TimeUnit.SECONDS,
                new ArrayBlockingQueue<>(queued),
                new ExecutorThreadFactory("kv-deletion-vectors-request", fatalErrorHandler));
    }

    /** A pool of {@code threads} threads, which end once idle for a minute. */
    static ThreadPoolExecutor idleEnding(
            int threads, String name, Thread.UncaughtExceptionHandler fatalErrorHandler) {
        ThreadPoolExecutor pool =
                new ThreadPoolExecutor(
                        threads,
                        threads,
                        60,
                        TimeUnit.SECONDS,
                        new LinkedBlockingQueue<>(),
                        new ExecutorThreadFactory(name, fatalErrorHandler));
        pool.allowCoreThreadTimeOut(true);
        return pool;
    }

    private static ThreadPoolExecutor fixed(
            int threads, String name, Thread.UncaughtExceptionHandler fatalErrorHandler) {
        return new ThreadPoolExecutor(
                threads,
                threads,
                0,
                TimeUnit.MILLISECONDS,
                new LinkedBlockingQueue<>(),
                new ExecutorThreadFactory(name, fatalErrorHandler));
    }

    /**
     * The scheduler's pool. A scheduled pool keeps what a task throws in the task's future, so this
     * one takes it out: a {@link VirtualMachineError} goes to the thread's uncaught exception
     * handler, as on the other pools, and anything else is logged.
     */
    private static final class Scheduler extends ScheduledThreadPoolExecutor {

        Scheduler(Thread.UncaughtExceptionHandler fatalErrorHandler) {
            super(1, new ExecutorThreadFactory("kv-deletion-vectors-scheduler", fatalErrorHandler));
            setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
        }

        @Override
        protected void afterExecute(Runnable task, Throwable thrown) {
            super.afterExecute(task, thrown);
            if (!(task instanceof Future) || !((Future<?>) task).isDone()) {
                return;
            }
            try {
                ((Future<?>) task).get();
            } catch (ExecutionException e) {
                Throwable failure = e.getCause();
                if (failure instanceof VirtualMachineError) {
                    Thread t = Thread.currentThread();
                    t.getUncaughtExceptionHandler().uncaughtException(t, failure);
                } else {
                    LOG.error("A deletion vector timer failed.", failure);
                }
            } catch (CancellationException | InterruptedException e) {
                // cancelled: nothing failed
            }
        }
    }
}
