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

import org.apache.fluss.exception.DeletionVectorsNotReadyException;
import org.apache.fluss.server.kv.RowTtlFilterClock;
import org.apache.fluss.server.kv.dv.DerivedDvManagerTest.Index;
import org.apache.fluss.server.kv.snapshot.RowTtlFilterState;
import org.apache.fluss.utils.clock.ManualClock;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Configuration;
import org.apache.logging.log4j.core.config.LoggerConfig;
import org.apache.logging.log4j.core.config.Property;
import org.junit.jupiter.api.Test;

import javax.annotation.Nullable;

import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.apache.fluss.server.kv.dv.DerivedDvManagerTest.dict;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for {@link DvRowTtlGuard}. Covering a snapshot caps the row TTL filter below the TTL of the
 * oldest version above the readable offset. A readable offset below P, the offset the filter was
 * capped for, means the saved TTL state is corrupt, and the bucket serves no masks. Snapshot 100 is
 * readable from offset 10, snapshot 101 from 14.
 */
class DvRowTtlGuardTest extends DerivedDvManagerTestBase {

    private static final Duration TTL = Duration.ofMinutes(10);
    private static final long WRITTEN = 1_000_000;
    private static final long CAP = WRITTEN + TTL.toMillis() - 1;

    private final ManualClock clock = new ManualClock(WRITTEN);

    /**
     * Once the bucket covers a snapshot, the filter's time stops below the TTL of the oldest
     * version above it, however long tiering stalls; masks stay exact.
     */
    @Test
    void testAStallLongerThanTheTtlKeepsMasks() throws Exception {
        manager.useRowTtl(TTL, clock);
        RowTtlFilterClock filter = manager.rowTtlFilterClock();
        filter.track(10, WRITTEN);
        filter.track(12, WRITTEN + 1);
        assertThat(filter.getAsLong()).isEqualTo(RowTtlFilterClock.EXPIRES_NOTHING);
        recoverAtSnapshot100();
        waitUntil(() -> filter.getAsLong() != RowTtlFilterClock.EXPIRES_NOTHING);

        clock.advanceTime(Duration.ofDays(30));
        assertThat(filter.getAsLong()).isEqualTo(CAP);
        assertThat(unionRead(100).getLogEndOffset()).isEqualTo(14L);
        assertThat(metrics.rowTtlCorruptions()).isZero();
    }

    /** A switch to a snapshot readable from a later offset lifts the cap past what it tiered. */
    @Test
    void testASwitchToANewerSnapshotLiftsTheCap() throws Exception {
        manager.useRowTtl(TTL, clock);
        RowTtlFilterClock filter = manager.rowTtlFilterClock();
        filter.track(10, WRITTEN);
        clock.advanceTime(Duration.ofSeconds(1));
        filter.track(14, WRITTEN + TTL.toMillis());
        recoverAtSnapshot100();
        clock.advanceTime(Duration.ofDays(1));
        waitUntil(() -> filter.getAsLong() == CAP);

        src.publish(101, 2, 14, dict(2, F2), new Index().put("k1", 2, 0).build());
        src.readable = new long[] {101, 14};
        assertThat(manager.ensureCovered(101)).isTrue();
        waitUntil(() -> filter.getAsLong() == CAP + TTL.toMillis());
        assertThat(filter.cappedFrom()).isEqualTo(14);
    }

    /**
     * A KV restored at 14 without the filter's state is corrupt below 14: reads are not ready,
     * rounds wait and the filter expires nothing until the bucket covers a snapshot readable from
     * 14.
     */
    @Test
    void testARestoreWithoutTheFiltersStateServesNoMasksBelowTheSnapshotOffset() throws Exception {
        assertARestoreWithCorruptStateServesNoMasksBelow14(null, "saved no state");
    }

    /** Saved slices that do not follow each other are corrupt too. */
    @Test
    void testARestoreWithSlicesOutOfOrderServesNoMasksBelowTheSnapshotOffset() throws Exception {
        assertARestoreWithCorruptStateServesNoMasksBelow14(
                new RowTtlFilterState(
                        10, 10, Arrays.asList(new long[] {14, WRITTEN}, new long[] {12, 0})),
                "slices out of order");
    }

    private void assertARestoreWithCorruptStateServesNoMasksBelow14(
            @Nullable RowTtlFilterState state, String saved) throws Exception {
        manager.useRowTtl(TTL, clock);
        RowTtlFilterClock filter = manager.rowTtlFilterClock();
        try (ErrorLog errors = ErrorLog.of(DvRowTtlGuard.class)) {
            manager.restoredRowTtlFilter(14, state);
            assertThat(errors.messages).hasSize(1);
            assertThat(errors.messages.get(0)).contains(saved, "corrupt");

            recoverAtSnapshot100();
            assertThat(errors.messages).hasSize(2);
            assertThat(errors.messages.get(1))
                    .contains("readable from offset 10, below offset 14", "serves no masks");
        }
        assertServesNoMasks(100, 14);
        // the reads and rounds started no replay of the change list
        assertThat(src.replayedFrom).containsExactly(10L);
        assertThat(filter.getAsLong()).isEqualTo(RowTtlFilterClock.EXPIRES_NOTHING);
        assertThat(metrics.rowTtlCorruptions()).isEqualTo(2L);

        filter.track(14, WRITTEN);
        src.publish(101, 2, 14, dict(2, F2), new Index().put("k1", 2, 0).build());
        src.readable = new long[] {101, 14};
        assertThat(manager.ensureCovered(101)).isTrue();
        assertThat(unionRead(101).getLogEndOffset()).isEqualTo(14L);
        clock.advanceTime(Duration.ofDays(1));
        waitUntil(() -> filter.getAsLong() == CAP);
        assertThat(metrics.rowTtlCorruptions()).isEqualTo(2L);
    }

    /**
     * A cover below P = 14 is corrupt, and so is a switch to a snapshot readable from 13; a switch
     * to one readable from 14 serves masks again.
     */
    @Test
    void testACoverBelowTheCapServesNoMasks() throws Exception {
        manager.useRowTtl(TTL, clock);
        manager.restoredRowTtlFilter(
                14,
                new RowTtlFilterState(14, 10, Collections.singletonList(new long[] {14, WRITTEN})));
        assertThat(metrics.rowTtlCorruptions()).isZero();
        try (ErrorLog errors = ErrorLog.of(DvRowTtlGuard.class)) {
            recoverAtSnapshot100();
            assertThat(errors.messages).hasSize(1);
            assertThat(errors.messages.get(0)).contains("readable from offset 10, below offset 14");
        }
        assertServesNoMasks(100, 14);
        assertThat(metrics.rowTtlCorruptions()).isEqualTo(1L);

        src.publish(101, 2, 13, dict(2, F2), new Index().put("k1", 2, 0).build());
        src.readable = new long[] {101, 13};
        assertThat(manager.ensureCovered(101)).isTrue();
        assertServesNoMasks(101, 14);
        assertThat(metrics.rowTtlCorruptions()).isEqualTo(2L);

        src.publish(102, 3, 14, dict(3, F3), new Index().put("k4", 3, 0).build());
        src.readable = new long[] {102, 14};
        assertThat(manager.ensureCovered(102)).isTrue();
        assertThat(unionRead(102).getLogEndOffset()).isEqualTo(14L);
        assertThat(roundMask(102, 14)).isNotNull();
        assertThat(metrics.rowTtlCorruptions()).isEqualTo(2L);
    }

    /** The empty lake, covered from 0, is below the restored cap of 5: no masks, no replay. */
    @Test
    void testAnEmptyLakeBelowTheCapServesNoMasks() throws Exception {
        manager.useRowTtl(TTL, clock);
        manager.restoredRowTtlFilter(5, null);
        src.append("k1", 0, 0);
        src.append("k2", 1, 1);
        highWatermark.set(2);
        manager.recover(src);
        assertServesNoMasks(-1, 2);
        assertThat(src.replayedFrom).isEmpty();
        assertThat(metrics.rowTtlCorruptions()).isEqualTo(2L);
    }

    /**
     * A KV restored with the state its leader saved, P = 10 and a version written at {@code
     * WRITTEN} below 14, keeps masks long after the TTL.
     */
    @Test
    void testARestoreWithTheFiltersStateKeepsMasks() throws Exception {
        manager.useRowTtl(TTL, clock);
        manager.restoredRowTtlFilter(
                14,
                new RowTtlFilterState(10, 10, Collections.singletonList(new long[] {14, WRITTEN})));
        recoverAtSnapshot100();
        waitUntil(() -> manager.rowTtlFilterClock().getAsLong() == WRITTEN);
        clock.advanceTime(Duration.ofDays(1));
        assertThat(manager.rowTtlFilterClock().getAsLong()).isEqualTo(CAP);
        assertThat(unionRead(100).getLogEndOffset()).isEqualTo(14L);
        assertThat(metrics.rowTtlCorruptions()).isZero();
    }

    /** The tracker's heap counts towards the deletion vectors' heap budget. */
    @Test
    void testTheTrackerCountsTowardsTheHeapBudget() throws Exception {
        manager.useRowTtl(TTL, clock);
        long before = DvTestManagers.budget().totalBytes();
        for (int i = 0; i < 128; i++) {
            manager.rowTtlFilterClock().track(20 + i, WRITTEN);
            clock.advanceTime(Duration.ofSeconds(1));
        }
        assertThat(DvTestManagers.budget().totalBytes() - before).isGreaterThanOrEqualTo(64 * 32L);
    }

    /** A table without row TTL has no filter to cap, and its state is never corrupt. */
    @Test
    void testATableWithoutRowTtlHasNoFilter() throws Exception {
        recoverAtSnapshot100();
        clock.advanceTime(Duration.ofDays(365));

        assertThat(manager.rowTtlFilterClock()).isNull();
        assertThat(metrics.rowTtlCorruptions()).isZero();
    }

    /** Waits until the bucket covers {@code snapshotId}, then checks that it serves no masks. */
    private void assertServesNoMasks(long snapshotId, long cut) throws Exception {
        waitUntil(() -> manager.state().coveredSnapshotId == snapshotId);
        assertThatThrownBy(() -> manager.pin(1, false, null))
                .isInstanceOf(DeletionVectorsNotReadyException.class)
                .hasMessageContaining("(replay)");
        assertThatThrownBy(() -> manager.pin(2, true, null))
                .isInstanceOf(DeletionVectorsNotReadyException.class)
                .hasMessageContaining("corrupt");
        assertThatThrownBy(() -> manager.roundMask(snapshotId, null, cut))
                .isInstanceOf(DeletionVectorsNotReadyException.class)
                .hasMessageContaining("corrupt");
        assertThatThrownBy(() -> manager.roundDeletes(snapshotId, null, cut))
                .isInstanceOf(DeletionVectorsNotReadyException.class)
                .hasMessageContaining("corrupt");
        assertThat(manager.pinnedCutCount()).isZero();
    }

    /** The round's log mask, once the bucket serves it. */
    private DvRoundMask roundMask(long snapshotId, long end) throws Exception {
        long deadline = System.currentTimeMillis() + 30_000;
        while (true) {
            try {
                return manager.roundMask(snapshotId, null, end);
            } catch (DeletionVectorsNotReadyException e) {
                if (System.currentTimeMillis() > deadline) {
                    throw e;
                }
                Thread.sleep(10);
            }
        }
    }

    /** Captures the ERROR messages of a logger until closed. */
    private static final class ErrorLog extends AbstractAppender implements AutoCloseable {
        private final String loggerName;
        final List<String> messages = new CopyOnWriteArrayList<>();

        private ErrorLog(String loggerName) {
            super("errors-" + loggerName, null, null, true, Property.EMPTY_ARRAY);
            this.loggerName = loggerName;
        }

        static ErrorLog of(Class<?> logger) {
            ErrorLog log = new ErrorLog(logger.getName());
            log.start();
            LoggerContext context = (LoggerContext) LogManager.getContext(false);
            Configuration config = context.getConfiguration();
            LoggerConfig loggerConfig = new LoggerConfig(log.loggerName, Level.ERROR, false);
            loggerConfig.addAppender(log, Level.ERROR, null);
            config.addLogger(log.loggerName, loggerConfig);
            context.updateLoggers();
            return log;
        }

        @Override
        public void append(LogEvent event) {
            messages.add(event.getMessage().getFormattedMessage());
        }

        @Override
        public void close() {
            LoggerContext context = (LoggerContext) LogManager.getContext(false);
            context.getConfiguration().removeLogger(loggerName);
            context.updateLoggers();
            stop();
        }
    }
}
