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

package org.apache.fluss.flink.tiering.source.enumerator;

import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.exception.LakeTableTieringStoppedException;
import org.apache.fluss.metadata.TableInfo;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.function.LongSupplier;

/**
 * The tables with deletion vectors whose tiering a round stopped. A stopped table is not tiered
 * while its lake table's current snapshot is the one the stop was found on, as every round would
 * fail the same way; if that is unknown, it is tried again after {@link #RETRY_UNKNOWN_AFTER_MS}.
 * Used by the enumerator's thread only.
 */
final class TieringStops {

    private static final Logger LOG = LoggerFactory.getLogger(TieringStops.class);

    /** How long a stopped table waits when its lake cannot tell whether the lake table changed. */
    @VisibleForTesting static final long RETRY_UNKNOWN_AFTER_MS = Duration.ofMinutes(10).toMillis();

    /** Reads the current snapshot of a table's lake table, or null if the lake cannot tell. */
    interface LakeSnapshots {
        @Nullable
        Long current(TableInfo tableInfo) throws IOException;
    }

    private final LakeSnapshots lakeSnapshots;
    private final LongSupplier clock;
    // table ID -> the stop of its tiering
    private final Map<Long, Stop> stops = new HashMap<>();

    TieringStops(LakeSnapshots lakeSnapshots, LongSupplier clock) {
        this.lakeSnapshots = lakeSnapshots;
        this.clock = clock;
    }

    /**
     * Throws the stop of the table's tiering before a round of it is planned, if a round stopped it
     * and its lake table did not change since, or if the stop or the lake cannot tell and the stop
     * is recent.
     */
    void planning(long tableId, TableInfo tableInfo) {
        Stop stop = stops.get(tableId);
        if (stop == null) {
            return;
        }
        Long current = currentSnapshot(tableInfo);
        if (stop.lakeSnapshotId != null && current != null) {
            if (stop.lakeSnapshotId.equals(current)) {
                throw new LakeTableTieringStoppedException(stop.message);
            }
            LOG.info(
                    "The lake table of {} changed since its tiering stopped at snapshot {}; it is"
                            + " tiered again.",
                    tableInfo.getTablePath(),
                    stop.lakeSnapshotId);
        } else {
            long stoppedMs = clock.getAsLong() - stop.stoppedAtMs;
            if (stoppedMs < RETRY_UNKNOWN_AFTER_MS) {
                throw new LakeTableTieringStoppedException(stop.message);
            }
            LOG.info(
                    "Tiering of {} stopped {} ms ago; it is tried again, as its lake cannot tell"
                            + " whether the lake table changed.",
                    tableInfo.getTablePath(),
                    stoppedMs);
        }
        stops.remove(tableId);
    }

    /**
     * Records that a round of the table stopped its tiering, for {@code message}, on lake snapshot
     * {@code lakeSnapshotId} (-1 if the lake table had none, null if unknown).
     */
    void stopped(long tableId, String message, @Nullable Long lakeSnapshotId) {
        stops.put(tableId, new Stop(lakeSnapshotId, message, clock.getAsLong()));
    }

    @Nullable
    private Long currentSnapshot(TableInfo tableInfo) {
        try {
            return lakeSnapshots.current(tableInfo);
        } catch (Exception e) {
            LOG.warn(
                    "Could not read the current snapshot of the lake table of {}.",
                    tableInfo.getTablePath(),
                    e);
            return null;
        }
    }

    /** The stop of a table's tiering and the lake snapshot it was found on, null if unknown. */
    private static final class Stop {
        @Nullable private final Long lakeSnapshotId;
        private final String message;
        private final long stoppedAtMs;

        private Stop(@Nullable Long lakeSnapshotId, String message, long stoppedAtMs) {
            this.lakeSnapshotId = lakeSnapshotId;
            this.message = message;
            this.stoppedAtMs = stoppedAtMs;
        }
    }
}
