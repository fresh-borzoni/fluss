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

package org.apache.fluss.flink.tiering.source;

import org.apache.fluss.flink.tiering.source.metrics.TieringMetrics;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.metrics.MetricNames;

import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.testutils.MetricListener;
import org.apache.flink.runtime.metrics.groups.InternalSourceReaderMetricGroup;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;

import static org.assertj.core.api.Assertions.assertThat;

/** Test for {@link TieringMetrics}. */
class TieringMetricsTest {

    @Test
    void testRecordBytesRead() {
        MetricListener metricListener = new MetricListener();
        TieringMetrics tieringMetrics =
                new TieringMetrics(
                        InternalSourceReaderMetricGroup.mock(metricListener.getMetricGroup()));

        tieringMetrics.recordBytesRead(100);
        tieringMetrics.recordBytesRead(200);

        Optional<Counter> counter =
                metricListener.getCounter(
                        TieringMetrics.FLUSS_METRIC_GROUP,
                        TieringMetrics.TIERING_SERVICE_GROUP,
                        MetricNames.TIERING_SERVICE_READ_BYTES);
        assertThat(counter).isPresent();
        assertThat(counter.get().getCount()).isEqualTo(300);
    }

    /** A job that tiers no table with deletion vectors has none of their counters. */
    @Test
    void testDeletionVectorCountersAreRegisteredAtFirstUse() {
        MetricListener metricListener = new MetricListener();
        TieringMetrics tieringMetrics =
                new TieringMetrics(
                        InternalSourceReaderMetricGroup.mock(metricListener.getMetricGroup()));
        assertThat(
                        counter(
                                metricListener,
                                MetricNames.TIERING_SERVICE_DV_ROUND_PREPARATION_FAILURES))
                .isEmpty();
        assertThat(
                        counter(
                                metricListener,
                                MetricNames.TIERING_SERVICE_DV_COMPACTION_JOIN_MISMATCHES))
                .isEmpty();

        tieringMetrics.dvRoundPreparationFailed();
        tieringMetrics.dvCompactionJoinMismatch();

        assertThat(
                        counter(
                                metricListener,
                                MetricNames.TIERING_SERVICE_DV_ROUND_PREPARATION_FAILURES))
                .map(Counter::getCount)
                .hasValue(1L);
        assertThat(
                        counter(
                                metricListener,
                                MetricNames.TIERING_SERVICE_DV_COMPACTION_JOIN_MISMATCHES))
                .map(Counter::getCount)
                .hasValue(1L);
    }

    /** Preparations that fail on several threads at once are all counted. */
    @Test
    void testConcurrentPreparationFailuresAreAllCounted() throws Exception {
        MetricListener metricListener = new MetricListener();
        TieringMetrics tieringMetrics =
                new TieringMetrics(
                        InternalSourceReaderMetricGroup.mock(metricListener.getMetricGroup()));
        int threads = 4;
        int failuresPerThread = 100_000;
        CountDownLatch start = new CountDownLatch(1);
        List<Thread> failing = new ArrayList<>();
        for (int i = 0; i < threads; i++) {
            Thread thread =
                    new Thread(
                            () -> {
                                try {
                                    start.await();
                                } catch (InterruptedException e) {
                                    Thread.currentThread().interrupt();
                                    return;
                                }
                                for (int j = 0; j < failuresPerThread; j++) {
                                    tieringMetrics.dvRoundPreparationFailed();
                                }
                            });
            thread.start();
            failing.add(thread);
        }
        start.countDown();
        for (Thread thread : failing) {
            thread.join();
        }

        assertThat(
                        counter(
                                metricListener,
                                MetricNames.TIERING_SERVICE_DV_ROUND_PREPARATION_FAILURES))
                .map(Counter::getCount)
                .hasValue((long) threads * failuresPerThread);
    }

    /** The mask mismatches of a bucket of a recreated partition count in the bucket's metric. */
    @Test
    void testMaskMismatchesOfARecreatedPartitionAreCounted() {
        MetricListener metricListener = new MetricListener();
        TieringMetrics tieringMetrics =
                new TieringMetrics(
                        InternalSourceReaderMetricGroup.mock(metricListener.getMetricGroup()));
        TablePath tablePath = TablePath.of("db", "t");

        tieringMetrics.dvRoundMaskMismatch(tablePath, "p", new TableBucket(1L, 10L, 0));
        // the partition was dropped and created again under the same name
        tieringMetrics.dvRoundMaskMismatch(tablePath, "p", new TableBucket(1L, 11L, 0));

        assertThat(
                        metricListener.getCounter(
                                TieringMetrics.FLUSS_METRIC_GROUP,
                                TieringMetrics.TIERING_SERVICE_GROUP,
                                "database",
                                "db",
                                "table",
                                "t",
                                "partition",
                                "p",
                                "bucket",
                                "0",
                                MetricNames.TIERING_SERVICE_DV_ROUND_MASK_MISMATCHES))
                .map(Counter::getCount)
                .hasValue(2L);
    }

    private static Optional<Counter> counter(MetricListener metricListener, String name) {
        return metricListener.getCounter(
                TieringMetrics.FLUSS_METRIC_GROUP, TieringMetrics.TIERING_SERVICE_GROUP, name);
    }
}
