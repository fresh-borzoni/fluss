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

package org.apache.fluss.flink.tiering.source.metrics;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.metrics.MetricNames;

import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.metrics.MeterView;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.metrics.ThreadSafeSimpleCounter;
import org.apache.flink.metrics.groups.SourceReaderMetricGroup;
import org.apache.flink.metrics.groups.SplitEnumeratorMetricGroup;
import org.apache.flink.runtime.metrics.groups.AbstractMetricGroup;

import javax.annotation.Nullable;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Metrics for the Flink-based tiering source.
 *
 * <p>All metrics are registered under group "fluss.tieringService", as a child of {@link
 * SourceReaderMetricGroup} for reader metrics or {@link SplitEnumeratorMetricGroup} for enumerator
 * metrics.
 *
 * <p>The following metrics are available:
 *
 * <ul>
 *   <li>{@code fluss.tieringService.readBytes} - Counter: cumulative bytes read from Fluss records
 *       since the job started (actual Fluss records size).
 *   <li>{@code fluss.tieringService.readBytesPerSecond} - Meter: bytes-per-second rate derived from
 *       the counter using a 60-second sliding window.
 *   <li>{@code fluss.tieringService.dvRoundMaskMismatches}, per bucket in the groups {@code
 *       database}, {@code table}, {@code partition} (of a partitioned table) and {@code bucket} -
 *       Counter: attempts of planned rounds whose log mask did not match, each read again.
 *   <li>{@code fluss.tieringService.dvRoundPreparationFailures} - Counter: rounds of buckets whose
 *       delete files could not be prepared; each failed its table's round.
 *   <li>{@code fluss.tieringService.dvCompactionJoinMismatches} - Counter: rounds of buckets whose
 *       compaction join did not match their leader's deletes, also counted as preparation failures.
 *   <li>{@code fluss.tieringService.readersAwaitingSplitRatio} - Gauge: fraction of source readers
 *       waiting for splits, reported by the enumerator.
 *   <li>{@code fluss.tieringService.maxConsecutiveFailedRounds} - Gauge: the most rounds in a row a
 *       table tiered by the job failed, reported by the enumerator.
 * </ul>
 */
@Internal
public class TieringMetrics {

    // Metric group names
    public static final String FLUSS_METRIC_GROUP = "fluss";
    public static final String TIERING_SERVICE_GROUP = "tieringService";

    private final MetricGroup tieringServiceGroup;
    private final Counter readBytesCounter;
    // The counters of rounds of tables with deletion vectors, registered at first use, so a job
    // without such tables has none. Preparation threads count concurrently.
    private final Map<String, Counter> dvCounters = new ConcurrentHashMap<>();
    // by database, table, partition and bucket, the names the metric is registered under
    private final Map<List<String>, Counter> dvRoundMaskMismatches = new ConcurrentHashMap<>();

    public TieringMetrics(SourceReaderMetricGroup sourceReaderMetricGroup) {
        this.tieringServiceGroup =
                sourceReaderMetricGroup
                        .addGroup(FLUSS_METRIC_GROUP)
                        .addGroup(TIERING_SERVICE_GROUP);

        this.readBytesCounter = tieringServiceGroup.counter(MetricNames.TIERING_SERVICE_READ_BYTES);
        tieringServiceGroup.meter(
                MetricNames.TIERING_SERVICE_READ_BYTES_RATE, new MeterView(readBytesCounter));
    }

    /** Records bytes read from Fluss records. Called per batch or record processing. */
    public void recordBytesRead(long bytes) {
        readBytesCounter.inc(bytes);
    }

    /**
     * Counts an attempt of a planned round of {@code bucket} whose leader's log mask did not match
     * the round.
     */
    public void dvRoundMaskMismatch(
            TablePath tablePath, @Nullable String partitionName, TableBucket bucket) {
        String bucketName = String.valueOf(bucket.getBucket());
        dvRoundMaskMismatches
                .computeIfAbsent(
                        Arrays.asList(
                                tablePath.getDatabaseName(),
                                tablePath.getTableName(),
                                partitionName,
                                bucketName),
                        names -> {
                            MetricGroup group =
                                    tieringServiceGroup
                                            .addGroup("database", tablePath.getDatabaseName())
                                            .addGroup("table", tablePath.getTableName());
                            if (partitionName != null) {
                                group = group.addGroup("partition", partitionName);
                            }
                            return group.addGroup("bucket", bucketName)
                                    .counter(MetricNames.TIERING_SERVICE_DV_ROUND_MASK_MISMATCHES);
                        })
                .inc();
    }

    /** Counts a round of a bucket whose delete files could not be prepared. */
    public void dvRoundPreparationFailed() {
        dvCounter(MetricNames.TIERING_SERVICE_DV_ROUND_PREPARATION_FAILURES).inc();
    }

    /** Counts a round of a bucket whose compaction join did not match its leader's deletes. */
    public void dvCompactionJoinMismatch() {
        dvCounter(MetricNames.TIERING_SERVICE_DV_COMPACTION_JOIN_MISMATCHES).inc();
    }

    private Counter dvCounter(String name) {
        return dvCounters.computeIfAbsent(
                name, n -> tieringServiceGroup.counter(n, new ThreadSafeSimpleCounter()));
    }

    /**
     * Registers the enumerator's metrics, the waiting reader ratio and the most consecutive failed
     * rounds of a table, and returns a handle to close their metric subgroup.
     */
    public static AutoCloseable registerEnumeratorMetrics(
            SplitEnumeratorMetricGroup metricGroup,
            Gauge<Double> readersAwaitingSplitRatio,
            Gauge<Integer> maxConsecutiveFailedRounds) {
        MetricGroup tieringServiceGroup =
                metricGroup.addGroup(FLUSS_METRIC_GROUP).addGroup(TIERING_SERVICE_GROUP);
        tieringServiceGroup.gauge(
                MetricNames.TIERING_SERVICE_READERS_AWAITING_SPLIT_RATIO,
                readersAwaitingSplitRatio);
        tieringServiceGroup.gauge(
                MetricNames.TIERING_SERVICE_MAX_CONSECUTIVE_FAILED_ROUNDS,
                maxConsecutiveFailedRounds);
        return () -> {
            if (tieringServiceGroup instanceof AbstractMetricGroup) {
                ((AbstractMetricGroup<?>) tieringServiceGroup).close();
            }
        };
    }
}
