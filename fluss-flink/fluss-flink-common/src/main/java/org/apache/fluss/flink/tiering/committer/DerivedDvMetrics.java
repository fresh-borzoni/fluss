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

package org.apache.fluss.flink.tiering.committer;

import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.metrics.MetricGroup;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * The metrics of derived DV rounds, in the operator's group {@code derivedDeletionVectors}. They
 * are registered at the first round of a table with deletion vectors, so a job without such tables
 * has none.
 */
final class DerivedDvMetrics {

    final Counter rounds = new ConcurrentCounter();
    final Counter changedKeys = new ConcurrentCounter();
    final Counter reindexes = new ConcurrentCounter();
    final Counter reindexMs = new ConcurrentCounter();
    final Counter compactionJoins = new ConcurrentCounter();
    final Counter roundReplans = new ConcurrentCounter();
    final Counter chainEntriesTrimmed = new ConcurrentCounter();
    final Counter orphanChangesRemoved = new ConcurrentCounter();
    final Counter checkpointBuildsFailed = new ConcurrentCounter();
    final Counter indexTrimsFailed = new ConcurrentCounter();
    // per table, as of its last trim: the chain's length, and the buckets holding it back
    private final Map<Long, Integer> chainLengths = new ConcurrentHashMap<>();
    private final Map<Long, Integer> holdingBuckets = new ConcurrentHashMap<>();
    volatile long lastPublishMs;
    volatile long lastLakeCommitMs;
    volatile long lastReindexMs;

    private final MetricGroup metricGroup;
    private final AtomicBoolean registered = new AtomicBoolean();

    DerivedDvMetrics(MetricGroup metricGroup) {
        this.metricGroup = metricGroup;
    }

    /** Registers the metrics, once. */
    void register() {
        if (!registered.compareAndSet(false, true)) {
            return;
        }
        MetricGroup dv = metricGroup.addGroup("derivedDeletionVectors");
        dv.counter("rounds", rounds);
        dv.counter("changedKeys", changedKeys);
        dv.counter("reindexes", reindexes);
        dv.counter("reindexMs", reindexMs);
        dv.counter("compactionJoins", compactionJoins);
        dv.counter("roundReplans", roundReplans);
        dv.counter("chainEntriesTrimmed", chainEntriesTrimmed);
        dv.counter("orphanChangesRemoved", orphanChangesRemoved);
        dv.counter("checkpointBuildsFailed", checkpointBuildsFailed);
        dv.counter("indexTrimsFailed", indexTrimsFailed);
        dv.gauge(
                "indexChainLength",
                (Gauge<Integer>) () -> chainLengths.values().stream().reduce(0, Math::max));
        dv.gauge(
                "bucketsHoldingIndexChain",
                (Gauge<Integer>) () -> holdingBuckets.values().stream().reduce(0, Integer::sum));
        dv.gauge("lastPublishMs", (Gauge<Long>) () -> lastPublishMs);
        dv.gauge("lastLakeCommitMs", (Gauge<Long>) () -> lastLakeCommitMs);
        dv.gauge("lastReindexMs", (Gauge<Long>) () -> lastReindexMs);
    }

    /** Records what a trim of a table left: its chain's length and the buckets holding it. */
    void trimmed(long tableId, int chainLength, int holding) {
        chainLengths.put(tableId, chainLength);
        holdingBuckets.put(tableId, holding);
    }
}
