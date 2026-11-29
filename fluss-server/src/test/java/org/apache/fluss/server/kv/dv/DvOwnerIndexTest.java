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

import org.junit.jupiter.api.Test;

import static org.apache.fluss.server.kv.dv.DvOwnerIndex.MAX_CHANGES_BETWEEN_CHECKPOINTS;
import static org.apache.fluss.server.kv.dv.DvOwnerIndex.checkpointDue;
import static org.assertj.core.api.Assertions.assertThat;

/** Tests when a bucket checkpoints its position index. */
class DvOwnerIndexTest {

    private static final int MAX = MAX_CHANGES_BETWEEN_CHECKPOINTS;

    @Test
    void testDueOnceTheChangesAddUpToTheCheckpoint() {
        // a checkpoint of 100 bytes: a rebuild loads it and the changes after it
        assertThat(checkpointDue(1, 99, 100, MAX)).isFalse();
        assertThat(checkpointDue(3, 100, 100, MAX)).isTrue();
        assertThat(checkpointDue(1, 250, 100, MAX)).isTrue();
        // no checkpoint yet, or an empty index: the first change makes one
        assertThat(checkpointDue(1, 1, 0, MAX)).isTrue();
    }

    @Test
    void testDueAfterAtMostFiftyChanges() {
        assertThat(MAX).isEqualTo(50);
        assertThat(checkpointDue(MAX - 1, 10, 1_000_000, MAX)).isFalse();
        assertThat(checkpointDue(MAX, 10, 1_000_000, MAX)).isTrue();
        // changes without index data, like rounds that did not touch the bucket, count only here
        assertThat(checkpointDue(MAX - 1, 0, 0, MAX)).isFalse();
        assertThat(checkpointDue(MAX, 0, 0, MAX)).isTrue();
        assertThat(checkpointDue(0, 0, 0, MAX)).isFalse();
    }
}
