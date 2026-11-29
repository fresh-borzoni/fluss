/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.fluss.lake.dv.index;

import org.apache.fluss.exception.LakeTableTieringStoppedException;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link IndexFileIds}. */
class IndexFileIdsTest {

    @Test
    void testIdsStartAboveTheRegisteredOnes() {
        IndexFileIds fresh = new IndexFileIds(IndexRegistration.NO_FILE_ID);
        assertThat(fresh.max()).isEqualTo(IndexRegistration.NO_FILE_ID);
        assertThat(fresh.allocate(3)).isZero();
        assertThat(fresh.allocate(2)).isEqualTo(3);
        assertThat(fresh.max()).isEqualTo(4);

        IndexFileIds next = new IndexFileIds(41);
        assertThat(next.max()).isEqualTo(41);
        assertThat(next.allocate(1)).isEqualTo(42);
        assertThatThrownBy(() -> next.allocate(0)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void testConcurrentAllocationsNeverShareAnId() throws Exception {
        IndexFileIds ids = new IndexFileIds(IndexRegistration.NO_FILE_ID);
        ExecutorService pool = Executors.newFixedThreadPool(8);
        try {
            List<Future<Integer>> firsts = new ArrayList<>();
            for (int i = 0; i < 64; i++) {
                firsts.add(pool.submit(() -> ids.allocate(10)));
            }
            Set<Integer> seen = new HashSet<>();
            for (Future<Integer> first : firsts) {
                int f = first.get();
                for (int id = f; id < f + 10; id++) {
                    assertThat(seen.add(id)).as("id %s handed out twice", id).isTrue();
                }
            }
            assertThat(ids.max()).isEqualTo(639);
        } finally {
            pool.shutdownNow();
        }
    }

    /**
     * Ids are 32 bits and never reused: a table that used them all stops tiering instead of
     * wrapping.
     */
    @Test
    void testRunningOutOfIdsFailsTheAllocation() {
        IndexFileIds ids = new IndexFileIds(Integer.MAX_VALUE - 3);
        assertThat(ids.allocate(2)).isEqualTo(Integer.MAX_VALUE - 2);
        assertThatThrownBy(() -> ids.allocate(2))
                .isInstanceOf(LakeTableTieringStoppedException.class)
                .hasMessageContaining("ran out of position index file ids")
                .hasMessageContaining("tier the table into a new table");
        // the failed allocation hands out nothing, so the last id is still free
        assertThat(ids.max()).isEqualTo(Integer.MAX_VALUE - 1);
        assertThat(ids.allocate(1)).isEqualTo(Integer.MAX_VALUE);
        assertThatThrownBy(() -> ids.allocate(1))
                .isInstanceOf(LakeTableTieringStoppedException.class);

        IndexFileIds small = new IndexFileIds(IndexRegistration.NO_FILE_ID, 9, () -> null);
        assertThat(small.allocate(10)).isZero();
        assertThatThrownBy(() -> small.allocate(1)).hasMessageContaining("ids end at 9");

        // the stop names the lake table's current snapshot, read only when the ids run out
        AtomicInteger reads = new AtomicInteger();
        IndexFileIds last =
                new IndexFileIds(
                        Integer.MAX_VALUE - 1,
                        () -> {
                            reads.incrementAndGet();
                            return 7L;
                        });
        assertThat(last.allocate(1)).isEqualTo(Integer.MAX_VALUE);
        assertThat(reads).hasValue(0);
        assertThatThrownBy(() -> last.allocate(1))
                .isInstanceOf(LakeTableTieringStoppedException.class)
                .extracting(e -> ((LakeTableTieringStoppedException) e).lakeSnapshotId())
                .isEqualTo(7L);
        assertThat(reads).hasValue(1);

        // a registered id past the last one is refused rather than wrapped around
        assertThatThrownBy(() -> new IndexFileIds(Long.MAX_VALUE))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Invalid registered file id");
    }
}
