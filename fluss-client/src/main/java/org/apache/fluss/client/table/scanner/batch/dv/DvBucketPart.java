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

package org.apache.fluss.client.table.scanner.batch.dv;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.lake.source.LakeSplit;
import org.apache.fluss.metadata.TableBucket;

import javax.annotation.Nullable;

import java.io.Serializable;
import java.util.List;
import java.util.Objects;

import static org.apache.fluss.utils.Preconditions.checkArgument;

/**
 * A part of a bounded union read of one bucket of a primary-key table with deletion vectors: some
 * of the bucket's data files in a lake snapshot, masked by the rows the log changed since, the
 * bucket's log after the snapshot's readable offset, masked by the versions superseded within it,
 * or both.
 *
 * <p>Every part of a bucket reads through the masks of the one view the planner pinned on the
 * leader ({@link DvBucketPlanner}): lake snapshot S, its readable offset o and log end h. A started
 * part keeps its masks, so a restore reads with the same view.
 */
@Internal
public final class DvBucketPart implements Serializable {

    private static final long serialVersionUID = 1L;

    /** Returned by {@link #getNextLogOffset()} while the log is not read yet. */
    public static final long LOG_NOT_STARTED = -1L;

    /** Returned by {@link #getMaskLogEndOffset()} for a part not read with masks. */
    public static final long NO_MASK_CUT = -1L;

    /** Returned by {@link #getFileGroup()} for a part that reads all of its bucket. */
    public static final int WHOLE_BUCKET = -1;

    /** Returned by {@link #getFileGroup()} for the log part of a bucket read in several parts. */
    public static final int BUCKET_LOG = -2;

    /** How a reader reads the part. */
    public enum ReadMode {
        /** The lake files and the log are read with the masks of the bucket's pinned view. */
        MASKED((byte) 1),
        /** The partition was dropped from Fluss: only its lake files are read, unmasked. */
        LAKE_ONLY((byte) 2),
        /**
         * The leader lost the view before the part fetched its masks: the same masks are derived
         * from the keys of the lake files and of the log in [o, h), folded to each key's latest
         * change.
         */
        FOLDED((byte) 3);

        private final byte code;

        ReadMode(byte code) {
            this.code = code;
        }

        public byte code() {
            return code;
        }

        public static ReadMode of(byte code) {
            for (ReadMode mode : values()) {
                if (mode.code == code) {
                    return mode;
                }
            }
            throw new IllegalArgumentException("Unknown read mode " + code);
        }
    }

    private final TableBucket tableBucket;
    @Nullable private final String partitionName;
    // the lake snapshot whose files the part reads, -1 if nothing was tiered yet
    private final long snapshotId;
    // the bucket's readable offset in the snapshot, where the log read starts
    private final long snapshotLogOffset;
    // the part's data files in the snapshot, null if it reads none
    @Nullable private final List<LakeSplit> lakeSplits;

    private final ReadMode readMode;
    // the view's log end, where the log read ends
    private final long maskLogEndOffset;
    private final int currentLakeSplitIndex;
    // the rows of lake split currentLakeSplitIndex emitted so far
    private final long recordsToSkip;
    private final long nextLogOffset;
    // the masks of a started part, so a restore reads with the same view
    @Nullable private final DvBucketMaskState maskState;

    private final int fileGroup;
    private final long pinId;

    public DvBucketPart(
            TableBucket tableBucket,
            @Nullable String partitionName,
            long snapshotId,
            long snapshotLogOffset,
            @Nullable List<LakeSplit> lakeSplits,
            ReadMode readMode,
            long maskLogEndOffset,
            int currentLakeSplitIndex,
            long recordsToSkip,
            long nextLogOffset,
            @Nullable DvBucketMaskState maskState,
            int fileGroup,
            long pinId) {
        this.tableBucket = tableBucket;
        this.partitionName = partitionName;
        this.snapshotId = snapshotId;
        this.snapshotLogOffset = snapshotLogOffset;
        this.lakeSplits = lakeSplits;
        this.readMode = readMode;
        this.maskLogEndOffset = maskLogEndOffset;
        this.currentLakeSplitIndex = currentLakeSplitIndex;
        this.recordsToSkip = recordsToSkip;
        this.nextLogOffset = nextLogOffset;
        this.maskState = maskState;
        this.fileGroup = fileGroup;
        this.pinId = pinId;
    }

    /**
     * Creates a part read with the view {@code pinId} of its bucket. It reads all of the bucket
     * ({@link #WHOLE_BUCKET}), a group of its lake files ({@code fileGroup} from 0) or its log
     * alone ({@link #BUCKET_LOG}).
     */
    public static DvBucketPart ofView(
            TableBucket tableBucket,
            @Nullable String partitionName,
            long pinId,
            long snapshotId,
            long snapshotLogOffset,
            long logEndOffset,
            @Nullable List<LakeSplit> lakeSplits,
            int fileGroup) {
        checkArgument(
                fileGroup >= BUCKET_LOG, "Unknown group %s of a bucket's lake files.", fileGroup);
        return new DvBucketPart(
                tableBucket,
                partitionName,
                snapshotId,
                snapshotLogOffset,
                lakeSplits,
                ReadMode.MASKED,
                logEndOffset,
                0,
                0,
                LOG_NOT_STARTED,
                null,
                fileGroup,
                pinId);
    }

    /**
     * Creates a part that reads the lake files of a bucket whose partition was dropped from Fluss,
     * unmasked: no log changes them any more.
     */
    public static DvBucketPart lakeOnly(
            TableBucket tableBucket,
            @Nullable String partitionName,
            long snapshotId,
            List<LakeSplit> lakeSplits) {
        return new DvBucketPart(
                tableBucket,
                partitionName,
                snapshotId,
                -1L,
                lakeSplits,
                ReadMode.LAKE_ONLY,
                NO_MASK_CUT,
                0,
                0,
                LOG_NOT_STARTED,
                null,
                WHOLE_BUCKET,
                0L);
    }

    /** Returns this part read as {@code readMode}, from its start, without masks yet. */
    public DvBucketPart readAs(ReadMode readMode) {
        return new DvBucketPart(
                tableBucket,
                partitionName,
                snapshotId,
                snapshotLogOffset,
                lakeSplits,
                readMode,
                readMode == ReadMode.LAKE_ONLY ? NO_MASK_CUT : maskLogEndOffset,
                0,
                0,
                LOG_NOT_STARTED,
                null,
                fileGroup,
                pinId);
    }

    /**
     * Returns this part at the given read position: lake split {@code currentLakeSplitIndex} with
     * {@code recordsToSkip} of its rows read, or the log from {@code nextLogOffset} once read.
     */
    public DvBucketPart atPosition(
            int currentLakeSplitIndex, long recordsToSkip, long nextLogOffset) {
        return new DvBucketPart(
                tableBucket,
                partitionName,
                snapshotId,
                snapshotLogOffset,
                lakeSplits,
                readMode,
                maskLogEndOffset,
                currentLakeSplitIndex,
                recordsToSkip,
                nextLogOffset,
                maskState,
                fileGroup,
                pinId);
    }

    /** Returns this part with the given masks, or none. */
    public DvBucketPart withMaskState(@Nullable DvBucketMaskState maskState) {
        return new DvBucketPart(
                tableBucket,
                partitionName,
                snapshotId,
                snapshotLogOffset,
                lakeSplits,
                readMode,
                maskLogEndOffset,
                currentLakeSplitIndex,
                recordsToSkip,
                nextLogOffset,
                maskState,
                fileGroup,
                pinId);
    }

    public TableBucket getTableBucket() {
        return tableBucket;
    }

    @Nullable
    public String getPartitionName() {
        return partitionName;
    }

    /** The group of the bucket's lake files the part reads, or {@link #WHOLE_BUCKET}. */
    public int getFileGroup() {
        return fileGroup;
    }

    /** Whether the part reads its bucket's log: it reads all of the bucket, or its log alone. */
    public boolean readsLog() {
        return fileGroup < 0;
    }

    /** The id the planner pinned the bucket's view under. */
    public long getPinId() {
        return pinId;
    }

    /** The masks the part was read with, kept once it started; null if not kept. */
    @Nullable
    public DvBucketMaskState getMaskState() {
        return maskState;
    }

    public long getSnapshotId() {
        return snapshotId;
    }

    public long getSnapshotLogOffset() {
        return snapshotLogOffset;
    }

    @Nullable
    public List<LakeSplit> getLakeSplits() {
        return lakeSplits;
    }

    public int lakeSplitCount() {
        return lakeSplits == null ? 0 : lakeSplits.size();
    }

    public ReadMode getReadMode() {
        return readMode;
    }

    /** The view's log end the part is read with, or {@link #NO_MASK_CUT}. */
    public long getMaskLogEndOffset() {
        return maskLogEndOffset;
    }

    public int getCurrentLakeSplitIndex() {
        return currentLakeSplitIndex;
    }

    public long getRecordsToSkip() {
        return recordsToSkip;
    }

    public long getNextLogOffset() {
        return nextLogOffset;
    }

    /** Whether rows of the part may have been emitted, so it must resume where it was. */
    public boolean isStarted() {
        return currentLakeSplitIndex > 0 || recordsToSkip > 0 || nextLogOffset >= 0;
    }

    /** A short name of the part for messages. */
    public String describe() {
        String part =
                fileGroup == BUCKET_LOG
                        ? "log"
                        : fileGroup == WHOLE_BUCKET ? "all" : "files " + fileGroup;
        return "bucket " + tableBucket + " (" + part + ")";
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof DvBucketPart)) {
            return false;
        }
        DvBucketPart that = (DvBucketPart) o;
        return snapshotId == that.snapshotId
                && snapshotLogOffset == that.snapshotLogOffset
                && maskLogEndOffset == that.maskLogEndOffset
                && currentLakeSplitIndex == that.currentLakeSplitIndex
                && recordsToSkip == that.recordsToSkip
                && nextLogOffset == that.nextLogOffset
                && fileGroup == that.fileGroup
                && pinId == that.pinId
                && readMode == that.readMode
                && tableBucket.equals(that.tableBucket)
                && Objects.equals(partitionName, that.partitionName)
                && Objects.equals(lakeSplits, that.lakeSplits);
    }

    @Override
    public int hashCode() {
        return Objects.hash(
                tableBucket,
                partitionName,
                snapshotId,
                snapshotLogOffset,
                readMode,
                maskLogEndOffset,
                currentLakeSplitIndex,
                recordsToSkip,
                nextLogOffset,
                fileGroup,
                pinId);
    }

    @Override
    public String toString() {
        return "DvBucketPart{"
                + "tableBucket="
                + tableBucket
                + ", partitionName='"
                + partitionName
                + '\''
                + ", snapshotId="
                + snapshotId
                + ", snapshotLogOffset="
                + snapshotLogOffset
                + ", lakeSplits="
                + lakeSplitCount()
                + ", readMode="
                + readMode
                + ", maskLogEndOffset="
                + maskLogEndOffset
                + ", currentLakeSplitIndex="
                + currentLakeSplitIndex
                + ", recordsToSkip="
                + recordsToSkip
                + ", nextLogOffset="
                + nextLogOffset
                + ", maskBytes="
                + (maskState == null ? 0 : maskState.maskBytes())
                + ", fileGroup="
                + fileGroup
                + ", pinId="
                + pinId
                + '}';
    }
}
