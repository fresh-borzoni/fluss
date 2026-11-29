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

import org.junit.jupiter.api.Test;

import static org.apache.fluss.client.tiering.TieringSplitGenerator.roundEnd;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Test for the bound of the planned rounds of a {@link TieringSplitGenerator}. */
class TieringSplitGeneratorTest {

    private static final long N = TieringSplitGenerator.MAX_DV_ROUND_RECORDS;

    /** A round without a positive bound could not tier anything, so it is refused. */
    @Test
    void testNonPositiveRoundBoundIsRefused() {
        // the bound is checked before the admin is used
        for (long records : new long[] {0, -1}) {
            assertThatThrownBy(() -> new TieringSplitGenerator(null, records))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("may tier " + records);
        }
    }

    /**
     * A round ends at the bucket's latest offset, or the bound past its start if that comes first:
     * a backlog larger than the bound is cut, a smaller or equal one is not.
     */
    @Test
    void testRoundEndsAtTheLatestOffsetOrTheBound() {
        assertThat(N).isEqualTo(2_000_000L);
        assertThat(roundEnd(0, 6_000_000, N)).isEqualTo(2_000_000);
        assertThat(roundEnd(500, 2_000_501, N)).isEqualTo(2_000_500);
        assertThat(roundEnd(500, 2_000_500, N)).isEqualTo(2_000_500);
        assertThat(roundEnd(500, 1_999_999, N)).isEqualTo(1_999_999);
        assertThat(roundEnd(0, 3 * N, N)).isEqualTo(N);
        assertThat(roundEnd(100, 100 + N + 1, N)).isEqualTo(100 + N);
        assertThat(roundEnd(100, 100 + N, N)).isEqualTo(100 + N);
        assertThat(roundEnd(100, 150, N)).isEqualTo(150);
        assertThat(roundEnd(100, 101, N)).isEqualTo(101);
        assertThat(roundEnd(7, 20, 5)).isEqualTo(12);
    }

    /**
     * The bound counts offsets from the round's start, wherever the log holds them: a start far
     * into the remote log, beyond the int range, ends the round at the same distance, and offsets
     * near the largest one do not overflow.
     */
    @Test
    void testRoundEndOverRemoteLogOffsets() {
        long remote = 5_000_000_000L;
        assertThat(roundEnd(remote, remote + 2 * N, N)).isEqualTo(remote + N);
        assertThat(roundEnd(remote, remote + 3, N)).isEqualTo(remote + 3);
        long last = Long.MAX_VALUE - 10;
        assertThat(roundEnd(last - N - 5, last, N)).isEqualTo(last - 5);
        assertThat(roundEnd(1, Long.MAX_VALUE, Long.MAX_VALUE - 1)).isEqualTo(Long.MAX_VALUE);
    }
}
