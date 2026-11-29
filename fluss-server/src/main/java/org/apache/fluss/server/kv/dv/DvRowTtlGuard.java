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

import org.apache.fluss.server.kv.RowTtlFilterClock;
import org.apache.fluss.server.kv.snapshot.RowTtlFilterState;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;

import static org.apache.fluss.utils.Preconditions.checkArgument;

/**
 * The cap of a bucket's row TTL filter ({@link RowTtlFilterClock}), and whether its masks are
 * exact.
 *
 * <p>The masks are exact while the covered snapshot's readable offset o is at least P, the highest
 * o the filter was capped for. On Iceberg o only moves forward, and a rollback past the registered
 * snapshot stops tiering, so saved TTL state that is missing or out of order, or a cover below P,
 * means corruption. It is logged at ERROR and counted, and a bucket covered below P drops its
 * change list and serves no masks until it covers a snapshot at or after P.
 *
 * <p>{@link #restored} runs before the bucket's recovery, {@link #covered} as an owner step, the
 * others on any thread.
 */
final class DvRowTtlGuard {

    private static final Logger LOG = LoggerFactory.getLogger(DvRowTtlGuard.class);

    private final DvOwner o;
    // -1: the table has no row TTL; set before the first recovery
    private volatile long ttlMs = -1;
    // the time of the bucket's TTL filter; null without row TTL
    @Nullable private volatile RowTtlFilterClock filterClock;

    DvRowTtlGuard(DvOwner o) {
        this.o = o;
    }

    /**
     * Marks the table as one with row TTL of {@code ttlMs}, whose KV filter takes its time from
     * {@code filterClock}; before recovery. A negative TTL leaves the guard off.
     */
    void useRowTtl(long ttlMs, @Nullable RowTtlFilterClock filterClock) {
        checkArgument(ttlMs < 0 || filterClock != null, "Row TTL needs the filter's clock.");
        this.filterClock = filterClock;
        this.ttlMs = ttlMs;
    }

    @Nullable
    RowTtlFilterClock filterClock() {
        return filterClock;
    }

    /**
     * Starts the filter of a KV restored from a snapshot at {@code snapshotOffset} from what the
     * snapshot saved of it; state that is missing or out of order is logged and counted as corrupt.
     */
    void restored(long snapshotOffset, @Nullable RowTtlFilterState saved) {
        RowTtlFilterClock fc = filterClock;
        if (ttlMs < 0 || fc == null) {
            return;
        }
        if (saved == null || !saved.slicesFollowEachOther()) {
            o.metrics.rowTtlCorrupt();
            LOG.error(
                    "The KV snapshot of {} at offset {} saved {} of its row TTL filter: the"
                            + " bucket's TTL state is corrupt. The filter expires nothing below"
                            + " offset {}, and union reads use masks only of lake snapshots"
                            + " readable from there.",
                    o.logName,
                    snapshotOffset,
                    saved == null ? "no state" : "slices out of order, " + saved + ",",
                    snapshotOffset);
        }
        fc.restored(snapshotOffset, saved);
    }

    /**
     * Caps the filter for the covered snapshot readable from {@code readableOffset}; an owner step.
     * Returns the failure the bucket's change list is dropped with if its TTL state is corrupt
     * ({@link #corruption}), logged and counted; null otherwise.
     */
    @Nullable
    IOException covered(long readableOffset) {
        RowTtlFilterClock fc = filterClock;
        if (ttlMs < 0 || fc == null) {
            return null;
        }
        fc.coveredAt(readableOffset);
        String corruption = corruption(readableOffset);
        if (corruption == null) {
            return null;
        }
        o.metrics.rowTtlCorrupt();
        LOG.error(
                "{} The bucket serves no masks: union reads of it are not ready, and its"
                        + " tiering rounds wait. filter={}",
                corruption,
                fc);
        return new IOException(corruption);
    }

    /**
     * Why the masks of the bucket covered from {@code readableOffset} cannot be exact, as the
     * offset is below P; null if they can.
     */
    @Nullable
    String corruption(long readableOffset) {
        RowTtlFilterClock fc = filterClock;
        if (ttlMs < 0 || fc == null || fc.safe(readableOffset)) {
            return null;
        }
        return String.format(
                "The deletion vectors of %s cover a lake snapshot readable from offset %d, below"
                        + " offset %d their row TTL filter was capped for: the bucket's TTL state"
                        + " is corrupt, and a version after the readable offset may have expired"
                        + " before it was tiered.",
                o.logName, readableOffset, fc.cappedFrom());
    }
}
