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

import org.apache.fluss.exception.LakeTableTieringStoppedException;
import org.apache.fluss.lake.dv.index.IndexFileIds;
import org.apache.fluss.metadata.TableInfo;

import org.junit.jupiter.api.Test;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.concurrent.atomic.AtomicInteger;

import static org.apache.fluss.record.TestData.DATA1_TABLE_INFO_PK;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

/** Tests the tables whose tiering a round stopped. */
class TieringStopsTest {

    private static final TableInfo TABLE = DATA1_TABLE_INFO_PK;
    private static final String STOP = "Tiering of db.t stopped at lake snapshot 5: two buckets";

    @Test
    void testStoppedTableIsPlannedAgainOnceItsLakeTableChanges() {
        Lake lake = new Lake(5L);
        long[] now = {0};
        TieringStops stops = new TieringStops(lake, () -> now[0]);
        stops.planning(1L, TABLE);
        stops.stopped(1L, STOP, 5L);

        for (int round = 0; round < 2; round++) {
            now[0] += TieringStops.RETRY_UNKNOWN_AFTER_MS;
            assertThatThrownBy(() -> stops.planning(1L, TABLE))
                    .isInstanceOf(LakeTableTieringStoppedException.class)
                    .hasMessage(STOP);
        }

        // the lake table was repaired: the table is planned again, and stops only once more
        lake.snapshot = 6L;
        assertThatCode(() -> stops.planning(1L, TABLE)).doesNotThrowAnyException();
        assertThatCode(() -> stops.planning(1L, TABLE)).doesNotThrowAnyException();
        stops.stopped(1L, STOP, 6L);
        assertThatThrownBy(() -> stops.planning(1L, TABLE))
                .isInstanceOf(LakeTableTieringStoppedException.class);
    }

    /**
     * A stop keeps the lake snapshot its round failed on, not the one when the stop arrives, so a
     * repair of the lake table in between lets the table be tiered again.
     */
    @Test
    void testRepairBeforeTheStopArrivesLetsTheTableBeTiered() {
        Lake lake = new Lake(5L);
        TieringStops stops = new TieringStops(lake, () -> 0L);
        stops.planning(1L, TABLE);
        // the round fails on snapshot 5, then the lake table is repaired before the stop arrives
        lake.snapshot = 4L;
        stops.stopped(1L, STOP, 5L);

        assertThatCode(() -> stops.planning(1L, TABLE)).doesNotThrowAnyException();
    }

    /** Planned again after the wait, the table stops again if the condition still holds. */
    @Test
    void testStoppedTableOfALakeThatCannotTellIsTriedAgainAfterAWait() {
        Lake lake = new Lake(null);
        long[] now = {1_000};
        TieringStops stops = new TieringStops(lake, () -> now[0]);
        stops.planning(1L, TABLE);
        stops.stopped(1L, STOP, 5L);

        now[0] += TieringStops.RETRY_UNKNOWN_AFTER_MS - 1;
        assertThatThrownBy(() -> stops.planning(1L, TABLE))
                .isInstanceOf(LakeTableTieringStoppedException.class)
                .hasMessage(STOP);
        now[0] += 1;
        assertThatCode(() -> stops.planning(1L, TABLE)).doesNotThrowAnyException();

        // a lake that fails to tell counts as one that cannot tell
        lake.failure = new IOException("catalog down");
        stops.stopped(1L, STOP, 5L);
        assertThatThrownBy(() -> stops.planning(1L, TABLE))
                .isInstanceOf(LakeTableTieringStoppedException.class);
        now[0] += TieringStops.RETRY_UNKNOWN_AFTER_MS;
        assertThatCode(() -> stops.planning(1L, TABLE)).doesNotThrowAnyException();

        // and so does a stop that cannot tell the snapshot it was found on
        lake.failure = null;
        lake.snapshot = 5L;
        stops.stopped(1L, STOP, null);
        now[0] += TieringStops.RETRY_UNKNOWN_AFTER_MS - 1;
        assertThatThrownBy(() -> stops.planning(1L, TABLE))
                .isInstanceOf(LakeTableTieringStoppedException.class);
        now[0] += 1;
        assertThatCode(() -> stops.planning(1L, TABLE)).doesNotThrowAnyException();
    }

    /** Only stopped tables are read from the lake; the rounds of the others cost no lake read. */
    @Test
    void testTablesThatDidNotStopAreNotReadFromTheLake() {
        Lake lake = new Lake(5L);
        TieringStops stops = new TieringStops(lake, () -> 0L);
        for (int round = 0; round < 3; round++) {
            stops.planning(1L, TABLE);
            stops.planning(2L, TABLE);
        }
        assertThat(lake.reads).hasValue(0);

        stops.stopped(1L, STOP, 5L);
        assertThat(lake.reads).hasValue(0);
        assertThatThrownBy(() -> stops.planning(1L, TABLE))
                .isInstanceOf(LakeTableTieringStoppedException.class);
        stops.planning(2L, TABLE);
        assertThat(lake.reads).hasValue(1);
    }

    /**
     * A table that ran out of position index file ids stays stopped past the wait for a lake that
     * cannot tell, while its lake table is at the snapshot the round ran out on.
     */
    @Test
    void testTableOutOfFileIdsStaysStoppedWhileItsLakeTableIsUnchanged() {
        Lake lake = new Lake(5L);
        long[] now = {0};
        TieringStops stops = new TieringStops(lake, () -> now[0]);
        stops.planning(1L, TABLE);
        LakeTableTieringStoppedException stop =
                catchThrowableOfType(
                        () -> new IndexFileIds(Integer.MAX_VALUE, () -> 5L).allocate(1),
                        LakeTableTieringStoppedException.class);
        stops.stopped(1L, stop.getMessage(), stop.lakeSnapshotId());

        now[0] += TieringStops.RETRY_UNKNOWN_AFTER_MS + 1;
        assertThatThrownBy(() -> stops.planning(1L, TABLE))
                .isInstanceOf(LakeTableTieringStoppedException.class)
                .hasMessageContaining("ran out of position index file ids");
    }

    /** A lake whose current snapshot the test sets. */
    private static final class Lake implements TieringStops.LakeSnapshots {
        @Nullable private Long snapshot;
        @Nullable private IOException failure;
        private final AtomicInteger reads = new AtomicInteger();

        private Lake(@Nullable Long snapshot) {
            this.snapshot = snapshot;
        }

        @Nullable
        @Override
        public Long current(TableInfo tableInfo) throws IOException {
            reads.incrementAndGet();
            if (failure != null) {
                throw failure;
            }
            return snapshot;
        }
    }
}
