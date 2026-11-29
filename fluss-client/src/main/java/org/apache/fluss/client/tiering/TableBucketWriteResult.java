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

import org.apache.fluss.lake.source.RowPosResult;
import org.apache.fluss.lake.writer.LakeWriter;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;

import javax.annotation.Nullable;

import java.io.Serializable;
import java.util.List;

import static org.apache.fluss.utils.Preconditions.checkArgument;
import static org.apache.fluss.utils.Preconditions.checkState;

/**
 * This class contains the {@link WriteResult} of {@link LakeWriter}, the table path and the bucket
 * that the write result is for, the end log offset of tiering, the total number of write results in
 * one round of tiering. It'll be passed to downstream committer operator to collect all the write
 * results of a table and do commit.
 */
public class TableBucketWriteResult<WriteResult> implements Serializable {

    private static final long serialVersionUID = 1L;

    /** The log start offset of a result that tiered no log split. */
    public static final long UNKNOWN_LOG_START_OFFSET = -1L;

    private final TablePath tablePath;

    private final TableBucket tableBucket;

    // null when the bucket is not for a partition
    @Nullable private final String partitionName;

    // will be null when no any data write, such as for tiering an empty log split
    @Nullable private final WriteResult writeResult;

    // the offset the bucket's log split started tiering at
    private final long logStartOffset;

    // the end offset of tiering, should be the last tiered record's offset + 1
    private final long logEndOffset;

    // the max timestamp of tiering, should be the last tiered record's timestamp,
    // will be -1 for empty log splits or snapshot splits
    private final long maxTimestamp;

    // the total number of write results in one round of tiering,
    // used for downstream committer operator to determine when all write results
    // for the round of tiering is finished
    private final int numberOfWriteResults;

    // the re-index result carried from the reader to the committer; null for a write result
    @Nullable private final RowPosResult rowPosResult;

    // whether the round's bound cut the bucket's round below its high watermark
    private final boolean endedEarly;

    // the epoch the coordinator assigned the round's table under, which fences the round's commits
    private final long tieringEpoch;

    // why the reader could not prepare the round's delete files, which fails the round
    @Nullable private final String preparationFailure;

    // how the preparation failed; null if it did not
    @Nullable private final PreparationFailureKind preparationFailureKind;

    public TableBucketWriteResult(
            TablePath tablePath,
            TableBucket tableBucket,
            @Nullable String partitionName,
            @Nullable WriteResult writeResult,
            long logEndOffset,
            long maxTimestamp,
            int numberOfWriteResults) {
        this(
                tablePath,
                tableBucket,
                partitionName,
                writeResult,
                logEndOffset,
                maxTimestamp,
                numberOfWriteResults,
                null);
    }

    public TableBucketWriteResult(
            TablePath tablePath,
            TableBucket tableBucket,
            @Nullable String partitionName,
            @Nullable WriteResult writeResult,
            long logEndOffset,
            long maxTimestamp,
            int numberOfWriteResults,
            @Nullable RowPosResult rowPosResult) {
        this(
                tablePath,
                tableBucket,
                partitionName,
                writeResult,
                logEndOffset,
                maxTimestamp,
                numberOfWriteResults,
                rowPosResult,
                false);
    }

    public TableBucketWriteResult(
            TablePath tablePath,
            TableBucket tableBucket,
            @Nullable String partitionName,
            @Nullable WriteResult writeResult,
            long logEndOffset,
            long maxTimestamp,
            int numberOfWriteResults,
            @Nullable RowPosResult rowPosResult,
            boolean endedEarly) {
        this(
                tablePath,
                tableBucket,
                partitionName,
                writeResult,
                logEndOffset,
                maxTimestamp,
                numberOfWriteResults,
                rowPosResult,
                endedEarly,
                TieringSplit.UNKNOWN_TIERING_EPOCH);
    }

    public TableBucketWriteResult(
            TablePath tablePath,
            TableBucket tableBucket,
            @Nullable String partitionName,
            @Nullable WriteResult writeResult,
            long logEndOffset,
            long maxTimestamp,
            int numberOfWriteResults,
            @Nullable RowPosResult rowPosResult,
            boolean endedEarly,
            long tieringEpoch) {
        this(
                tablePath,
                tableBucket,
                partitionName,
                writeResult,
                UNKNOWN_LOG_START_OFFSET,
                logEndOffset,
                maxTimestamp,
                numberOfWriteResults,
                rowPosResult,
                endedEarly,
                tieringEpoch);
    }

    public TableBucketWriteResult(
            TablePath tablePath,
            TableBucket tableBucket,
            @Nullable String partitionName,
            @Nullable WriteResult writeResult,
            long logStartOffset,
            long logEndOffset,
            long maxTimestamp,
            int numberOfWriteResults,
            @Nullable RowPosResult rowPosResult,
            boolean endedEarly,
            long tieringEpoch) {
        this(
                tablePath,
                tableBucket,
                partitionName,
                writeResult,
                logStartOffset,
                logEndOffset,
                maxTimestamp,
                numberOfWriteResults,
                rowPosResult,
                endedEarly,
                tieringEpoch,
                null,
                null);
    }

    public TableBucketWriteResult(
            TablePath tablePath,
            TableBucket tableBucket,
            @Nullable String partitionName,
            @Nullable WriteResult writeResult,
            long logStartOffset,
            long logEndOffset,
            long maxTimestamp,
            int numberOfWriteResults,
            @Nullable RowPosResult rowPosResult,
            boolean endedEarly,
            long tieringEpoch,
            @Nullable String preparationFailure,
            @Nullable PreparationFailureKind preparationFailureKind) {
        checkArgument(
                (preparationFailure == null) == (preparationFailureKind == null),
                "A preparation failure needs its kind.");
        this.tablePath = tablePath;
        this.tableBucket = tableBucket;
        this.partitionName = partitionName;
        this.writeResult = writeResult;
        this.logStartOffset = logStartOffset;
        this.logEndOffset = logEndOffset;
        this.maxTimestamp = maxTimestamp;
        this.numberOfWriteResults = numberOfWriteResults;
        this.rowPosResult = rowPosResult;
        this.endedEarly = endedEarly;
        this.tieringEpoch = tieringEpoch;
        this.preparationFailure = preparationFailure;
        this.preparationFailureKind = preparationFailureKind;
    }

    /** Returns this write result of a round the coordinator assigned under {@code tieringEpoch}. */
    public TableBucketWriteResult<WriteResult> withTieringEpoch(long tieringEpoch) {
        return tieringEpoch == this.tieringEpoch
                ? this
                : new TableBucketWriteResult<>(
                        tablePath,
                        tableBucket,
                        partitionName,
                        writeResult,
                        logStartOffset,
                        logEndOffset,
                        maxTimestamp,
                        numberOfWriteResults,
                        rowPosResult,
                        endedEarly,
                        tieringEpoch,
                        preparationFailure,
                        preparationFailureKind);
    }

    /**
     * Returns this write result of a round whose delete files its reader could not prepare. The
     * committer fails the round and deletes its files.
     */
    public TableBucketWriteResult<WriteResult> withPreparationFailure(
            String failure, PreparationFailureKind kind) {
        return new TableBucketWriteResult<>(
                tablePath,
                tableBucket,
                partitionName,
                writeResult,
                logStartOffset,
                logEndOffset,
                maxTimestamp,
                numberOfWriteResults,
                rowPosResult,
                endedEarly,
                tieringEpoch,
                failure,
                kind);
    }

    /** Returns this write result with another lake write result, like the prepared delete files. */
    public TableBucketWriteResult<WriteResult> withWriteResult(WriteResult writeResult) {
        return new TableBucketWriteResult<>(
                tablePath,
                tableBucket,
                partitionName,
                writeResult,
                logStartOffset,
                logEndOffset,
                maxTimestamp,
                numberOfWriteResults,
                rowPosResult,
                endedEarly,
                tieringEpoch,
                preparationFailure,
                preparationFailureKind);
    }

    public TablePath tablePath() {
        return tablePath;
    }

    public TableBucket tableBucket() {
        return tableBucket;
    }

    @Nullable
    public String partitionName() {
        return partitionName;
    }

    @Nullable
    public WriteResult writeResult() {
        return writeResult;
    }

    public int numberOfWriteResults() {
        return numberOfWriteResults;
    }

    /**
     * Returns the offset the bucket's log split started tiering at, or {@link
     * #UNKNOWN_LOG_START_OFFSET}.
     */
    public long logStartOffset() {
        return logStartOffset;
    }

    public long logEndOffset() {
        return logEndOffset;
    }

    public long maxTimestamp() {
        return maxTimestamp;
    }

    /** Returns whether this write result carries a re-index result. */
    public boolean isRowPosResult() {
        return rowPosResult != null;
    }

    /** Returns the re-index result, or null for a normal write result. */
    @Nullable
    public RowPosResult getRowPosResult() {
        return rowPosResult;
    }

    /**
     * Returns whether the round's bound cut the bucket's round at {@link #logEndOffset()}, below
     * its high watermark; the next round tiers the rest.
     */
    public boolean endedEarly() {
        return endedEarly;
    }

    /**
     * Returns the tiering epoch the coordinator assigned the round's table under, or {@link
     * TieringSplit#UNKNOWN_TIERING_EPOCH}.
     */
    public long tieringEpoch() {
        return tieringEpoch;
    }

    /**
     * Returns why the bucket's reader could not prepare the delete files of its round, or null if
     * it did or the round has none. Such a round is not committed.
     */
    @Nullable
    public String preparationFailure() {
        return preparationFailure;
    }

    /** How the preparation of the round's delete files failed; null if it did not. */
    @Nullable
    public PreparationFailureKind preparationFailureKind() {
        return preparationFailureKind;
    }

    /** How a bucket's reader failed to prepare the delete files of its round. */
    public enum PreparationFailureKind {
        /** Another attempt of the round may succeed. */
        RETRIABLE((byte) 0),
        /**
         * The rows the bucket's compaction kept did not match the deletes its leader derived;
         * another attempt redoes the compaction, but a mismatch that keeps coming stops tiering.
         */
        COMPACTION_JOIN_MISMATCH((byte) 1),
        /** No attempt can succeed until the lake table changes; tiering of the table stops. */
        STOPS_TIERING((byte) 2);

        private final byte code;

        PreparationFailureKind(byte code) {
            this.code = code;
        }

        public byte code() {
            return code;
        }

        public static PreparationFailureKind of(byte code) {
            for (PreparationFailureKind kind : values()) {
                if (kind.code == code) {
                    return kind;
                }
            }
            throw new IllegalArgumentException("Unknown preparation failure kind " + code);
        }
    }

    /**
     * Returns the tiering epoch of a round from its write results, or {@link
     * TieringSplit#UNKNOWN_TIERING_EPOCH} if none knows it.
     */
    public static long tieringEpochOf(List<? extends TableBucketWriteResult<?>> roundResults) {
        long epoch = TieringSplit.UNKNOWN_TIERING_EPOCH;
        for (TableBucketWriteResult<?> result : roundResults) {
            if (result.tieringEpoch == TieringSplit.UNKNOWN_TIERING_EPOCH) {
                continue;
            }
            checkState(
                    epoch == TieringSplit.UNKNOWN_TIERING_EPOCH || epoch == result.tieringEpoch,
                    "The write results of a round of table %s have tiering epochs %s and %s.",
                    result.tablePath,
                    epoch,
                    result.tieringEpoch);
            epoch = result.tieringEpoch;
        }
        return epoch;
    }
}
