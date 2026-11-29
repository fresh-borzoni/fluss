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

package org.apache.fluss.flink.tiering.event;

import org.apache.fluss.client.tiering.TieringSplit;

import org.apache.flink.api.connector.source.SourceEvent;

import javax.annotation.Nullable;

/** SourceEvent used to represent a Fluss table is failed during tiering. */
public class FailedTieringEvent implements SourceEvent {

    private static final long serialVersionUID = 1L;

    private final long tableId;

    /**
     * The tiering epoch of the failed round, or {@link TieringSplit#UNKNOWN_TIERING_EPOCH}; a
     * failure under an older epoch than the table's is stale.
     */
    private final long tieringEpoch;

    private final String failReason;

    /**
     * The message of the {@link org.apache.fluss.exception.LakeTableTieringStoppedException} that
     * failed the round, if any: the table is not tiered until its lake table changes.
     */
    @Nullable private final String tieringStop;

    /**
     * The lake table's snapshot the stop was found on, -1 if it had none, or null if unknown or no
     * stop.
     */
    @Nullable private final Long tieringStopSnapshotId;

    public FailedTieringEvent(long tableId, String failReason) {
        this(tableId, TieringSplit.UNKNOWN_TIERING_EPOCH, failReason);
    }

    public FailedTieringEvent(long tableId, long tieringEpoch, String failReason) {
        this(tableId, tieringEpoch, failReason, null, null);
    }

    public FailedTieringEvent(
            long tableId,
            long tieringEpoch,
            String failReason,
            @Nullable String tieringStop,
            @Nullable Long tieringStopSnapshotId) {
        this.tableId = tableId;
        this.tieringEpoch = tieringEpoch;
        this.failReason = failReason;
        this.tieringStop = tieringStop;
        this.tieringStopSnapshotId = tieringStopSnapshotId;
    }

    public long getTableId() {
        return tableId;
    }

    public long getTieringEpoch() {
        return tieringEpoch;
    }

    public String failReason() {
        return failReason;
    }

    /** The message of the stop of the table's tiering, or null if the round may be retried. */
    @Nullable
    public String tieringStop() {
        return tieringStop;
    }

    /**
     * The lake table's snapshot the stop of the table's tiering was found on, -1 if it had none, or
     * null if unknown.
     */
    @Nullable
    public Long tieringStopSnapshotId() {
        return tieringStopSnapshotId;
    }
}
