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

package org.apache.fluss.metadata;

import org.apache.fluss.annotation.Internal;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

import static org.apache.fluss.utils.Preconditions.checkArgument;
import static org.apache.fluss.utils.Preconditions.checkNotNull;

/** Immutable standard metadata stored in a KV snapshot {@code _METADATA} file. */
@Internal
public final class KvSnapshotFileMetadata {

    private final TableBucket tableBucket;
    private final long snapshotId;
    private final String snapshotLocation;
    private final List<FileHandle> sharedFiles;
    private final List<FileHandle> privateFiles;
    private final long incrementalSize;
    private final long logOffset;
    private final @Nullable Long rowCount;
    private final @Nullable List<AutoIncrementRange> autoIncrementRanges;
    private final @Nullable DvChangeList dvChangeList;
    private final @Nullable RowTtl rowTtl;

    /** Creates immutable standard KV snapshot file metadata. */
    public KvSnapshotFileMetadata(
            TableBucket tableBucket,
            long snapshotId,
            String snapshotLocation,
            List<FileHandle> sharedFiles,
            List<FileHandle> privateFiles,
            long incrementalSize,
            long logOffset,
            @Nullable Long rowCount,
            @Nullable List<AutoIncrementRange> autoIncrementRanges) {
        this(
                tableBucket,
                snapshotId,
                snapshotLocation,
                sharedFiles,
                privateFiles,
                incrementalSize,
                logOffset,
                rowCount,
                autoIncrementRanges,
                null);
    }

    /**
     * Creates immutable standard KV snapshot file metadata with the change list of derived deletion
     * vectors at the snapshot's log offset, if the bucket's leader attached one.
     */
    public KvSnapshotFileMetadata(
            TableBucket tableBucket,
            long snapshotId,
            String snapshotLocation,
            List<FileHandle> sharedFiles,
            List<FileHandle> privateFiles,
            long incrementalSize,
            long logOffset,
            @Nullable Long rowCount,
            @Nullable List<AutoIncrementRange> autoIncrementRanges,
            @Nullable DvChangeList dvChangeList) {
        this(
                tableBucket,
                snapshotId,
                snapshotLocation,
                sharedFiles,
                privateFiles,
                incrementalSize,
                logOffset,
                rowCount,
                autoIncrementRanges,
                dvChangeList,
                null);
    }

    /**
     * Creates immutable standard KV snapshot file metadata with the change list of derived deletion
     * vectors and what the bucket's leader saved of its row TTL filter.
     */
    public KvSnapshotFileMetadata(
            TableBucket tableBucket,
            long snapshotId,
            String snapshotLocation,
            List<FileHandle> sharedFiles,
            List<FileHandle> privateFiles,
            long incrementalSize,
            long logOffset,
            @Nullable Long rowCount,
            @Nullable List<AutoIncrementRange> autoIncrementRanges,
            @Nullable DvChangeList dvChangeList,
            @Nullable RowTtl rowTtl) {
        this.tableBucket = checkNotNull(tableBucket, "Table bucket must not be null.");
        this.snapshotId = snapshotId;
        this.snapshotLocation =
                checkNotNull(snapshotLocation, "Snapshot location must not be null.");
        this.sharedFiles = immutableCopy(sharedFiles, "Shared files must not be null.");
        this.privateFiles = immutableCopy(privateFiles, "Private files must not be null.");
        this.incrementalSize = incrementalSize;
        this.logOffset = logOffset;
        this.rowCount = rowCount;
        this.autoIncrementRanges =
                autoIncrementRanges == null
                        ? null
                        : immutableCopy(
                                autoIncrementRanges,
                                "Auto-increment ranges must not contain null entries.");
        this.dvChangeList = dvChangeList;
        this.rowTtl = rowTtl;
    }

    /** Returns the table bucket described by this metadata. */
    public TableBucket getTableBucket() {
        return tableBucket;
    }

    /** Returns the snapshot ID. */
    public long getSnapshotId() {
        return snapshotId;
    }

    /** Returns the snapshot location. */
    public String getSnapshotLocation() {
        return snapshotLocation;
    }

    /** Returns the shared snapshot files. */
    public List<FileHandle> getSharedFiles() {
        return sharedFiles;
    }

    /** Returns the private snapshot files. */
    public List<FileHandle> getPrivateFiles() {
        return privateFiles;
    }

    /** Returns the incremental snapshot size. */
    public long getIncrementalSize() {
        return incrementalSize;
    }

    /** Returns the next log offset at snapshot time. */
    public long getLogOffset() {
        return logOffset;
    }

    /** Returns the row count when present. */
    @Nullable
    public Long getRowCount() {
        return rowCount;
    }

    /** Returns the auto-increment ranges when present. */
    @Nullable
    public List<AutoIncrementRange> getAutoIncrementRanges() {
        return autoIncrementRanges;
    }

    /**
     * Returns the change list of derived deletion vectors at the snapshot's log offset, or null if
     * the snapshot has none.
     */
    @Nullable
    public DvChangeList getDvChangeList() {
        return dvChangeList;
    }

    /**
     * Returns what the bucket's leader saved of its row TTL filter on a table with deletion
     * vectors, or null.
     */
    @Nullable
    public RowTtl getRowTtl() {
        return rowTtl;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        KvSnapshotFileMetadata that = (KvSnapshotFileMetadata) o;
        return snapshotId == that.snapshotId
                && incrementalSize == that.incrementalSize
                && logOffset == that.logOffset
                && Objects.equals(tableBucket, that.tableBucket)
                && Objects.equals(snapshotLocation, that.snapshotLocation)
                && Objects.equals(sharedFiles, that.sharedFiles)
                && Objects.equals(privateFiles, that.privateFiles)
                && Objects.equals(rowCount, that.rowCount)
                && Objects.equals(autoIncrementRanges, that.autoIncrementRanges)
                && Objects.equals(dvChangeList, that.dvChangeList)
                && Objects.equals(rowTtl, that.rowTtl);
    }

    @Override
    public int hashCode() {
        return Objects.hash(
                tableBucket,
                snapshotId,
                snapshotLocation,
                sharedFiles,
                privateFiles,
                incrementalSize,
                logOffset,
                rowCount,
                autoIncrementRanges,
                dvChangeList,
                rowTtl);
    }

    /**
     * What the leader of a bucket with deletion vectors saved of its row TTL filter: {@code
     * cappedFrom}, the highest readable offset the filter was capped for, and the TTL times below
     * the snapshot's offset, as slices from {@code slicesFrom}, each ending at its entry of {@code
     * sliceEnds}, exclusive, with the oldest time in {@code sliceMins}.
     */
    @Internal
    public static final class RowTtl {
        private final long cappedFrom;
        private final long slicesFrom;
        private final List<Long> sliceEnds;
        private final List<Long> sliceMins;

        public RowTtl(
                long cappedFrom, long slicesFrom, List<Long> sliceEnds, List<Long> sliceMins) {
            checkArgument(
                    sliceEnds.size() == sliceMins.size(), "Each slice has an end and a minimum.");
            this.cappedFrom = cappedFrom;
            this.slicesFrom = slicesFrom;
            this.sliceEnds = immutableCopy(sliceEnds, "Slice ends must not be null.");
            this.sliceMins = immutableCopy(sliceMins, "Slice minimums must not be null.");
        }

        public long getCappedFrom() {
            return cappedFrom;
        }

        public long getSlicesFrom() {
            return slicesFrom;
        }

        public List<Long> getSliceEnds() {
            return sliceEnds;
        }

        public List<Long> getSliceMins() {
            return sliceMins;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            RowTtl that = (RowTtl) o;
            return cappedFrom == that.cappedFrom
                    && slicesFrom == that.slicesFrom
                    && sliceEnds.equals(that.sliceEnds)
                    && sliceMins.equals(that.sliceMins);
        }

        @Override
        public int hashCode() {
            return Objects.hash(cappedFrom, slicesFrom, sliceEnds, sliceMins);
        }
    }

    private static <T> List<T> immutableCopy(List<T> values, String message) {
        checkNotNull(values, message);
        ArrayList<T> copy = new ArrayList<>(values.size());
        for (T value : values) {
            copy.add(checkNotNull(value, message));
        }
        return Collections.unmodifiableList(copy);
    }

    /** Immutable file reference stored in standard KV snapshot metadata. */
    @Internal
    public static final class FileHandle {

        private final String path;
        private final long size;
        private final String localPath;
        private final @Nullable String sha256;

        /** Creates an immutable file reference without a content digest. */
        public FileHandle(String path, long size, String localPath) {
            this(path, size, localPath, null);
        }

        /** Creates an immutable file reference with an optional SHA-256 content digest. */
        public FileHandle(String path, long size, String localPath, @Nullable String sha256) {
            this.path = checkNotNull(path, "File path must not be null.");
            checkArgument(size >= 0L, "File size must not be negative.");
            this.size = size;
            this.localPath = checkNotNull(localPath, "File local path must not be null.");
            checkArgument(
                    sha256 == null || sha256.matches("[0-9a-f]{64}"),
                    "File SHA-256 must contain exactly 64 lowercase hexadecimal characters.");
            this.sha256 = sha256;
        }

        /** Returns the remote file path. */
        public String getPath() {
            return path;
        }

        /** Returns the file size. */
        public long getSize() {
            return size;
        }

        /** Returns the local-path identity stored in the metadata. */
        public String getLocalPath() {
            return localPath;
        }

        /** Returns the lowercase hexadecimal SHA-256 when present. */
        @Nullable
        public String getSha256() {
            return sha256;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            FileHandle that = (FileHandle) o;
            return size == that.size
                    && Objects.equals(path, that.path)
                    && Objects.equals(localPath, that.localPath)
                    && Objects.equals(sha256, that.sha256);
        }

        @Override
        public int hashCode() {
            return Objects.hash(path, size, localPath, sha256);
        }
    }

    /** Immutable auto-increment range stored in standard KV snapshot metadata. */
    @Internal
    public static final class AutoIncrementRange {

        private final int columnId;
        private final long start;
        private final long end;

        /** Creates an immutable auto-increment range. */
        public AutoIncrementRange(int columnId, long start, long end) {
            this.columnId = columnId;
            this.start = start;
            this.end = end;
        }

        /** Returns the auto-increment column ID. */
        public int getColumnId() {
            return columnId;
        }

        /** Returns the range start. */
        public long getStart() {
            return start;
        }

        /** Returns the range end. */
        public long getEnd() {
            return end;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            AutoIncrementRange that = (AutoIncrementRange) o;
            return columnId == that.columnId && start == that.start && end == that.end;
        }

        @Override
        public int hashCode() {
            return Objects.hash(columnId, start, end);
        }
    }

    /**
     * The change list of a bucket with derived deletion vectors at a KV snapshot: a checkpoint of
     * the RocksDB holding the bucket's change lists, taken once the leader had applied every change
     * below the snapshot's log offset. Change list {@code listId} holds every update and delete in
     * [{@code from}, {@code end}) with the version each superseded; the rest of the checkpoint is
     * not used. A change list of an unknown version is kept as unsupported: it names no files and
     * is not written again.
     */
    @Internal
    public static final class DvChangeList {

        /** The version this build writes and reads. */
        public static final int VERSION = 2;

        private final int version;
        private final long listId;
        private final long from;
        private final long end;
        private final long validFrom;
        private final long lakeSnapshotId;
        private final List<FileHandle> sharedFiles;
        private final List<FileHandle> privateFiles;

        /** Creates a change list of the current version. */
        public DvChangeList(
                long listId,
                long from,
                long end,
                long validFrom,
                long lakeSnapshotId,
                List<FileHandle> sharedFiles,
                List<FileHandle> privateFiles) {
            checkArgument(
                    0 <= from && from <= end, "A change list must cover [from, end), from >= 0.");
            checkArgument(
                    validFrom >= 0, "A change list's valid-from offset must not be negative.");
            this.version = VERSION;
            this.listId = listId;
            this.from = from;
            this.end = end;
            this.validFrom = validFrom;
            this.lakeSnapshotId = lakeSnapshotId;
            this.sharedFiles = immutableCopy(sharedFiles, "Shared files must not be null.");
            this.privateFiles = immutableCopy(privateFiles, "Private files must not be null.");
        }

        private DvChangeList(int version) {
            this.version = version;
            this.listId = -1;
            this.from = -1;
            this.end = -1;
            this.validFrom = -1;
            this.lakeSnapshotId = -1;
            this.sharedFiles = Collections.emptyList();
            this.privateFiles = Collections.emptyList();
        }

        /** A change list of a version this build does not read. */
        public static DvChangeList unsupported(int version) {
            checkArgument(version != VERSION, "Version %s is supported.", version);
            return new DvChangeList(version);
        }

        /** Whether this build reads the change list's version. */
        public boolean isSupported() {
            return version == VERSION;
        }

        public int getVersion() {
            return version;
        }

        /** The id of the change list in the checkpointed RocksDB. */
        public long getListId() {
            return listId;
        }

        /** The first offset the change list covers. */
        public long getFrom() {
            return from;
        }

        /** The offset after the last one the change list covers: the snapshot's log offset. */
        public long getEnd() {
            return end;
        }

        /** Superseded versions before this offset are named only as before it. */
        public long getValidFrom() {
            return validFrom;
        }

        /** The lake snapshot the leader covered when it took the checkpoint, for logs. */
        public long getLakeSnapshotId() {
            return lakeSnapshotId;
        }

        /** The SST files of the checkpoint, shared across the bucket's KV snapshots. */
        public List<FileHandle> getSharedFiles() {
            return sharedFiles;
        }

        /** The other files of the checkpoint, of this KV snapshot only. */
        public List<FileHandle> getPrivateFiles() {
            return privateFiles;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            DvChangeList that = (DvChangeList) o;
            return version == that.version
                    && listId == that.listId
                    && from == that.from
                    && end == that.end
                    && validFrom == that.validFrom
                    && lakeSnapshotId == that.lakeSnapshotId
                    && sharedFiles.equals(that.sharedFiles)
                    && privateFiles.equals(that.privateFiles);
        }

        @Override
        public int hashCode() {
            return Objects.hash(
                    version,
                    listId,
                    from,
                    end,
                    validFrom,
                    lakeSnapshotId,
                    sharedFiles,
                    privateFiles);
        }
    }
}
