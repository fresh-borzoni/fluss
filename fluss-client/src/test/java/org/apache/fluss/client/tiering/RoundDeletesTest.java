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

import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.rpc.messages.GetDvSnapshotResponse;

import org.junit.jupiter.api.Test;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The deletes of a bucket's round, as they are fetched from its leader part by part. */
class RoundDeletesTest {

    private static final TableBucket BUCKET = new TableBucket(1L, 0);
    private static final long SNAPSHOT = 5L;
    private static final long START = 100L;
    private static final long END = 130L;

    /**
     * Each part goes to the consumer before the next is asked, a file named by two parts twice;
     * each part asks from the last.
     */
    @Test
    void testPartsStreamToTheConsumer() throws Exception {
        List<String> events = new ArrayList<>();
        RoundDeletes.fetch(
                BUCKET,
                SNAPSHOT,
                START,
                END,
                (tb, snapshotId, from, end) -> {
                    assertThat(tb).isEqualTo(BUCKET);
                    assertThat(snapshotId).isEqualTo(SNAPSHOT);
                    assertThat(end).isEqualTo(END);
                    events.add("ask " + from);
                    if (from == null) {
                        return part(START, 110L, "a", "b");
                    }
                    return from == 110L ? part(START, 120L, "b") : part(START, END, "c");
                },
                (file, positions) -> events.add(file + ":" + positions.length));

        assertThat(events)
                .containsExactly("ask null", "a:8", "b:8", "ask 110", "b:8", "ask 120", "c:8");
    }

    /** A leader that reads the snapshot from another offset fails the fetch. */
    @Test
    void testWrongStartFails() {
        assertThatThrownBy(() -> fetch(part(START + 1, END, "a")))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("reads base snapshot 5 from offset 101");
    }

    /**
     * A next part that does not advance, or that is past the round's end, fails the fetch before
     * its deletes go anywhere.
     */
    @Test
    void testNextPartOutsideTheRoundFails() {
        List<String> taken = new ArrayList<>();
        assertThatThrownBy(() -> fetch(part(START, START, "a"), taken))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("with the next part at 100");
        assertThatThrownBy(() -> fetch(part(START, END + 1, "a"), taken))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("with the next part at 131");
        assertThatThrownBy(() -> fetch(part(START, null, "a"), taken))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("with the next part at -1");
        assertThat(taken).isEmpty();
    }

    private static void fetch(GetDvSnapshotResponse part) throws Exception {
        fetch(part, new ArrayList<>());
    }

    private static void fetch(GetDvSnapshotResponse part, List<String> taken) throws Exception {
        RoundDeletes.fetch(
                BUCKET,
                SNAPSHOT,
                START,
                END,
                (tb, snapshotId, from, end) -> part,
                (file, positions) -> taken.add(file));
    }

    /** A part of 8 bytes of positions per file. */
    private static GetDvSnapshotResponse part(long start, @Nullable Long next, String... files) {
        GetDvSnapshotResponse part = new GetDvSnapshotResponse().setSnapshotStartOffset(start);
        if (next != null) {
            part.setRoundNextOffset(next);
        }
        for (String file : Arrays.asList(files)) {
            part.addLakeDvEntry().setFilePath(file).setDeletedPositionsBitmap(new byte[8]);
        }
        return part;
    }
}
