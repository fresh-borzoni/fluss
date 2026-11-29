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

package org.apache.fluss.lake.iceberg.maintenance;

import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.lake.dv.FilePos;
import org.apache.fluss.lake.dv.index.SpillingPositionSorter;
import org.apache.fluss.lake.iceberg.source.IcebergRecordAsFlussRow;
import org.apache.fluss.lake.iceberg.utils.IcebergConversions;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.row.encode.KeyEncoder;

import org.apache.iceberg.DataFile;
import org.apache.iceberg.data.Record;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.Closeable;
import java.io.File;
import java.io.IOException;
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;

/**
 * Collects the new positions of the rows a compaction of one bucket of a table with deletion
 * vectors rewrites, so the round's index part needs no re-index from the lake ({@link
 * CompactionHandOff}).
 *
 * <p>A row's number in write order stands in for its position until its file group's files are
 * known. Keys are sorted in bounded memory, spilling runs to local disk. On any failure nothing is
 * handed over, and the round drops its compaction.
 */
public class CompactionIndexWriter implements Closeable {

    private static final Logger LOG = LoggerFactory.getLogger(CompactionIndexWriter.class);

    private final TableBucket bucket;
    private final KeyEncoder keyEncoder;
    private final IcebergRecordAsFlussRow row = new IcebergRecordAsFlussRow();
    @Nullable private final File localTmpDir;
    private final int maxBufferedEntries;

    // created with the first row; handed over with the rows on completion
    @Nullable private SpillingPositionSorter sorter;
    // the rows added so far; a row's number in write order stands in for its position
    private long rows;
    // the number of the current file group's first row
    private long groupStart;
    // the kept files in write order, with the number of their first row and their row count
    private final List<String> files = new ArrayList<>();
    private long[] fileStarts = new long[16];
    private long[] fileRows = new long[16];
    @Nullable private String failure;

    public CompactionIndexWriter(
            TableInfo tableInfo, TableBucket bucket, @Nullable File localTmpDir) {
        this(tableInfo, bucket, localTmpDir, SpillingPositionSorter.DEFAULT_MAX_BUFFERED);
    }

    @VisibleForTesting
    public CompactionIndexWriter(
            TableInfo tableInfo,
            TableBucket bucket,
            @Nullable File localTmpDir,
            int maxBufferedEntries) {
        this.bucket = bucket;
        this.localTmpDir = localTmpDir;
        this.maxBufferedEntries = maxBufferedEntries;
        this.keyEncoder =
                KeyEncoder.ofPrimaryKeyEncoder(
                        tableInfo.getRowType(),
                        tableInfo.getPhysicalPrimaryKeys(),
                        tableInfo.getTableConfig(),
                        tableInfo.isDefaultBucketKey());
    }

    /** Records the key of a row the current file group writes, in write order. */
    void add(Record record) {
        if (failure != null) {
            return;
        }
        byte[] key = keyEncoder.encodeKey(row.replaceIcebergRecord(record));
        try {
            if (sorter == null) {
                sorter =
                        new SpillingPositionSorter(
                                localTmpDir,
                                maxBufferedEntries,
                                (k, first, second) -> new DuplicateKeyException());
            }
            sorter.add(Arrays.copyOf(key, key.length), new FilePos(0, rows++));
        } catch (DuplicateKeyException e) {
            fail(e.getMessage());
        } catch (IOException e) {
            fail("its keys could not be spilled to local disk: " + e);
        }
    }

    /** Assigns the current file group's rows to the files it wrote, in write order. */
    void groupWritten(DataFile[] dataFiles) {
        if (failure != null) {
            return;
        }
        long written = 0;
        for (DataFile f : dataFiles) {
            written += f.recordCount();
        }
        if (written != rows - groupStart) {
            fail("its files hold " + written + " rows but it wrote " + (rows - groupStart));
            return;
        }
        long start = groupStart;
        for (DataFile f : dataFiles) {
            int i = files.size();
            if (i == fileStarts.length) {
                fileStarts = Arrays.copyOf(fileStarts, 2 * i);
                fileRows = Arrays.copyOf(fileRows, 2 * i);
            }
            files.add(IcebergConversions.fileName(f.location()));
            fileStarts[i] = start;
            fileRows[i] = f.recordCount();
            start += f.recordCount();
        }
        groupStart = rows;
    }

    /**
     * Forgets the rows of a file group whose files were not kept. They may already be in a sorted
     * run, but their numbers fall in no kept file, so the hand-off skips them.
     */
    void groupDiscarded() {
        groupStart = rows;
    }

    /**
     * Hands over the kept rows of the compaction of snapshot {@code readSnapshotId}, which replaced
     * {@code removedFiles}. Returns null if nothing is handed over.
     */
    @Nullable
    CompactionHandOff complete(long readSnapshotId, List<String> removedFiles) {
        try {
            if (failure == null) {
                try {
                    return handOff(readSnapshotId, removedFiles);
                } catch (DuplicateKeyException e) {
                    // found while merging the sorted runs
                    fail(e.getMessage());
                } catch (Exception e) {
                    LOG.warn(
                            "The compaction of bucket {} could not hand its positions over; the"
                                    + " round drops it.",
                            bucket,
                            e);
                    return null;
                }
            }
            LOG.info(
                    "The compaction of bucket {} hands no positions over ({}); the round drops it.",
                    bucket,
                    failure);
            return null;
        } finally {
            close();
        }
    }

    private CompactionHandOff handOff(long readSnapshotId, List<String> removedFiles)
            throws IOException {
        SpillingPositionSorter runs = sorter;
        Iterator<Map.Entry<byte[], FilePos>> kept;
        if (runs == null) {
            kept = Collections.emptyIterator();
        } else {
            if (runs.runs() > 0) {
                // a key in two sorted runs shows only when they are merged, which would fail the
                // round's index part half written
                Iterator<Map.Entry<byte[], FilePos>> check = runs.sorted();
                while (check.hasNext()) {
                    check.next();
                }
            }
            kept = new KeptRows(runs.sorted());
        }
        long keptRows = 0;
        for (int i = 0; i < files.size(); i++) {
            keptRows += fileRows[i];
        }
        LOG.info(
                "The compaction of bucket {} hands {} rows in {} files over ({} sorted runs).",
                bucket,
                keptRows,
                files.size(),
                runs == null ? 0 : runs.runs());
        // the hand-off owns the sorted runs now
        sorter = null;
        return new CompactionHandOff(
                readSnapshotId,
                new ArrayList<>(files),
                new ArrayList<>(removedFiles),
                kept,
                runs == null ? () -> {} : runs::close);
    }

    /** Deletes the sorted runs unless handed over; the compaction calls it however it ends. */
    @Override
    public void close() {
        if (sorter != null) {
            sorter.close();
            sorter = null;
        }
    }

    private void fail(String reason) {
        if (failure == null) {
            failure = reason;
        }
        close();
    }

    /** The sorted rows of the kept files at their positions, without discarded file groups. */
    private final class KeptRows implements Iterator<Map.Entry<byte[], FilePos>> {

        private final Iterator<Map.Entry<byte[], FilePos>> sorted;
        @Nullable private Map.Entry<byte[], FilePos> next;

        private KeptRows(Iterator<Map.Entry<byte[], FilePos>> sorted) {
            this.sorted = sorted;
        }

        @Override
        public boolean hasNext() {
            while (next == null && sorted.hasNext()) {
                Map.Entry<byte[], FilePos> e = sorted.next();
                FilePos pos = keptPosition(e.getValue().rowPosition());
                if (pos != null) {
                    next = new AbstractMap.SimpleImmutableEntry<>(e.getKey(), pos);
                }
            }
            return next != null;
        }

        @Override
        public Map.Entry<byte[], FilePos> next() {
            if (!hasNext()) {
                throw new NoSuchElementException();
            }
            Map.Entry<byte[], FilePos> e = next;
            next = null;
            return e;
        }

        /** The file and position of row {@code n}, or null if its file group was discarded. */
        @Nullable
        private FilePos keptPosition(long n) {
            int i = Arrays.binarySearch(fileStarts, 0, files.size(), n);
            i = i >= 0 ? i : -i - 2;
            // an empty file starts where the next one does
            while (i >= 0 && i + 1 < files.size() && fileStarts[i + 1] <= n) {
                i++;
            }
            if (i < 0 || n - fileStarts[i] >= fileRows[i]) {
                return null;
            }
            return new FilePos(i, n - fileStarts[i]);
        }
    }

    /** One live row per key is expected; indexing either of two would leave the other unmasked. */
    private static final class DuplicateKeyException extends RuntimeException {

        private static final long serialVersionUID = 1L;

        private DuplicateKeyException() {
            super("two of its rows have the same key", null, false, false);
        }
    }
}
