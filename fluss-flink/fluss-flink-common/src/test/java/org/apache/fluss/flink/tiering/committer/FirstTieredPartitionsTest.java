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

import org.apache.fluss.client.metadata.LakeSnapshot;
import org.apache.fluss.client.tiering.TableBucketWriteResult;
import org.apache.fluss.flink.tiering.TestingWriteResult;
import org.apache.fluss.metadata.ResolvedPartitionSpec;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests which partitions a round of a table with deletion vectors tiers first. */
class FirstTieredPartitionsTest {

    private static final TablePath TABLE = TablePath.of("db", "t");
    private static final List<String> KEYS = Collections.singletonList("p");

    /**
     * A partition is tiered first if the round commits offsets of one of its buckets, also without
     * rows, while the registered snapshot lacks its id: a partition created again gets a new id.
     */
    @Test
    void testPartitionsTheRegisteredSnapshotLacks() {
        Map<TableBucket, Long> registered = new HashMap<>();
        registered.put(new TableBucket(1, 10L, 0), 5L);
        // partition a, dropped and created again as 12
        registered.put(new TableBucket(1, 11L, 0), 7L);
        List<TableBucketWriteResult<TestingWriteResult>> round =
                Arrays.asList(
                        result(new TableBucket(1, 10L, 0), "b", true, 9),
                        result(new TableBucket(1, 12L, 1), "a", false, 3),
                        result(new TableBucket(1, 13L, 0), "c", true, -1),
                        result(new TableBucket(1, 14L, 0), "d", true, 4));

        assertThat(
                        DerivedDvRound.firstTieredPartitions(
                                KEYS, round, new LakeSnapshot(3, registered)))
                .containsExactlyInAnyOrder(partition("a"), partition("d"));
        // nothing registered yet: every partition the round commits
        assertThat(DerivedDvRound.firstTieredPartitions(KEYS, round, null))
                .containsExactlyInAnyOrder(partition("a"), partition("b"), partition("d"));
        // a table without partitions has none
        assertThat(
                        DerivedDvRound.firstTieredPartitions(
                                Collections.emptyList(),
                                Collections.singletonList(
                                        result(new TableBucket(1, 0), null, true, 4)),
                                null))
                .isEmpty();
    }

    private static ResolvedPartitionSpec partition(String name) {
        return ResolvedPartitionSpec.fromPartitionName(KEYS, name);
    }

    private static TableBucketWriteResult<TestingWriteResult> result(
            TableBucket bucket, String partition, boolean rows, long logEndOffset) {
        return new TableBucketWriteResult<>(
                TABLE,
                bucket,
                partition,
                rows ? new TestingWriteResult(1) : null,
                logEndOffset,
                -1,
                1);
    }
}
