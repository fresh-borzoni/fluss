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

package org.apache.fluss.lake.iceberg.tiering.writer;

import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.lake.dv.FilePos;
import org.apache.fluss.lake.dv.index.PositionIndexStore;
import org.apache.fluss.lake.dv.index.StagedIndexPart;
import org.apache.fluss.lake.iceberg.maintenance.CompactionHandOff;
import org.apache.fluss.lake.iceberg.source.FlussRowAsIcebergRecord;
import org.apache.fluss.lake.iceberg.tiering.RecordWriter;
import org.apache.fluss.lake.iceberg.utils.IcebergConversions;
import org.apache.fluss.lake.writer.DeletionVectorWriterInitContext;
import org.apache.fluss.lake.writer.RoundMaskMismatchException;
import org.apache.fluss.lake.writer.SpillingKeySortBuffer;
import org.apache.fluss.lake.writer.WriterInitContext;
import org.apache.fluss.lake.writer.WriterMemoryPool;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.record.ChangeType;
import org.apache.fluss.record.LogRecord;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.encode.KeyEncoder;
import org.apache.fluss.types.RowType;
import org.apache.fluss.utils.CloseableIterator;
import org.apache.fluss.utils.FileUtils;

import org.apache.iceberg.DataFile;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.deletes.PositionDeleteIndex;
import org.apache.iceberg.io.TaskWriter;
import org.apache.iceberg.io.WriteResult;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;

import static org.apache.fluss.utils.Preconditions.checkArgument;
import static org.apache.fluss.utils.Preconditions.checkNotNull;

/**
 * The record writer of tables with deletion vectors. It writes the last version of each key the
 * round changed and stages the bucket's index part: each key's row position, and the keys the round
 * deleted. A compaction of the bucket in the round adds its kept rows ({@link #handOver}).
 *
 * <p>The round comes through its leader's log mask as the versions live at its end, never from a KV
 * snapshot. Index entries are buffered, spilling to disk past the task's shared memory, and sorted
 * by key and offset on completion. A row followed by a later entry of its key is a version the mask
 * missed, so the round fails with a {@link RoundMaskMismatchException} and is read again.
 */
public class DerivedDvRecordWriter extends RecordWriter {

    private static final Logger LOG = LoggerFactory.getLogger(DerivedDvRecordWriter.class);

    private static final int ROW_POSITION_BYTES = Integer.BYTES + Long.BYTES;

    private final TableInfo tableInfo;
    private final TableBucket tableBucket;
    private final GenericRecordAppendOnlyWriter dataWriter;
    private final KeyEncoder keyEncoder;
    private final FlussRowAsIcebergRecord icebergRecord;
    private final SpillingKeySortBuffer buffer;
    // an index entry's position of its row: the data file's id and the row's position in it
    private final byte[] rowPosition = new byte[ROW_POSITION_BYTES];
    private final PositionIndexStore indexStore;
    private final long stagingId;
    private final String stagingPrefix;
    @Nullable private final File localTmpDir;

    // the data files rows were written to, by their ids in the staged part
    private final Map<String, Integer> fileIds = new HashMap<>();
    private final List<String> filePaths = new ArrayList<>();
    private final List<long[]> fileRows = new ArrayList<>();
    // the row position writeRow wrote its row at
    private long lastPosition;
    private long records;
    // the round completed: its files are the write result's, not the writer's to drop
    private boolean completed;
    @Nullable private StagedIndexPart stagedIndexPart;
    // the hand-off of the bucket's compaction in the round, merged into the staged part
    @Nullable private CompactionHandOff handOff;
    private Map<String, PositionDeleteIndex> deletesOnRewrite = Collections.emptyMap();

    public DerivedDvRecordWriter(
            Table icebergTable,
            WriterInitContext writerInitContext,
            TaskWriter<Record> taskWriter) {
        super(
                taskWriter,
                icebergTable.schema(),
                writerInitContext.tableInfo().getRowType(),
                writerInitContext.tableBucket());
        checkArgument(
                taskWriter instanceof GenericRecordAppendOnlyWriter,
                "A table with deletion vectors is written by an append-only task writer, not %s.",
                taskWriter.getClass().getName());
        this.dataWriter = (GenericRecordAppendOnlyWriter) taskWriter;
        this.tableInfo = writerInitContext.tableInfo();
        this.tableBucket = writerInitContext.tableBucket();
        RowType rowType = tableInfo.getRowType();
        this.keyEncoder =
                KeyEncoder.ofPrimaryKeyEncoder(
                        rowType,
                        tableInfo.getPhysicalPrimaryKeys(),
                        tableInfo.getTableConfig(),
                        tableInfo.isDefaultBucketKey());
        this.icebergRecord = new FlussRowAsIcebergRecord(icebergTable.schema().asStruct(), rowType);
        DeletionVectorWriterInitContext dvContext = checkContext(writerInitContext);
        WriterMemoryPool pool = dvContext.writerMemoryPool();
        if (pool == null) {
            pool =
                    new WriterMemoryPool(
                            ConfigOptions.LAKE_TIERING_DELETION_VECTORS_WRITE_BUFFER_SIZE
                                    .defaultValue()
                                    .getBytes());
        }
        String[] tmpDirs = writerInitContext.ioTmpDirs();
        this.buffer = new SpillingKeySortBuffer(pool, tmpDirs);
        this.localTmpDir = FileUtils.randomTmpDir(tmpDirs, "dv");
        this.indexStore = PositionIndexStore.forTable(dvContext.positionIndexDir(), localTmpDir);
        long roundTimestamp = writerInitContext.tieringRoundTimestamp();
        this.stagingId =
                roundTimestamp == WriterInitContext.UNKNOWN_TIERING_ROUND_TIMESTAMP
                        ? ThreadLocalRandom.current().nextLong(1, Long.MAX_VALUE)
                        : StagedIndexPart.stagingIdOf(tableInfo.getTableId(), roundTimestamp);
        // the writers of a bucket in different attempts of the round stage different files
        this.stagingPrefix = "w" + UUID.randomUUID().toString().replace("-", "") + "_";
    }

    /**
     * Returns the context of a writer of a table with deletion vectors; fails for any other, and
     * for one without an index directory.
     */
    public static DeletionVectorWriterInitContext checkContext(
            WriterInitContext writerInitContext) {
        checkArgument(
                writerInitContext instanceof DeletionVectorWriterInitContext,
                "The lake writer of %s, a table with deletion vectors, needs a %s.",
                writerInitContext.tableInfo().getTablePath(),
                DeletionVectorWriterInitContext.class.getSimpleName());
        DeletionVectorWriterInitContext dvContext =
                (DeletionVectorWriterInitContext) writerInitContext;
        checkNotNull(
                dvContext.positionIndexDir(),
                "The lake writer of %s has no position index directory.",
                writerInitContext.tableInfo().getTablePath());
        return dvContext;
    }

    @Override
    public void write(LogRecord record) throws Exception {
        ChangeType changeType = record.getChangeType();
        records++;
        if (changeType == ChangeType.UPDATE_BEFORE) {
            return; // the following +U carries the key and the new version
        }
        writeIndexEntry(keyEncoder.encodeKey(record.getRow()), record);
    }

    /**
     * Writes a version of the round and buffers its index entry, keyed by key and offset, so a key
     * that comes again after a row shows when the round completes.
     */
    private void writeIndexEntry(byte[] key, LogRecord record) throws IOException {
        byte[] entryKey = RoundIndexEntries.entryKey(key, record.logOffset());
        if (record.getChangeType() == ChangeType.DELETE) {
            buffer.add(entryKey, 0, entryKey.length, record.logOffset(), null, 0, 0);
            return;
        }
        int fileId = writeRow(record.getRow());
        ByteBuffer.wrap(rowPosition).putInt(fileId).putLong(lastPosition);
        buffer.add(
                entryKey,
                0,
                entryKey.length,
                record.logOffset(),
                rowPosition,
                0,
                ROW_POSITION_BYTES);
    }

    /** Writes a row and returns the id of its data file; lastPosition is set to its position. */
    private int writeRow(InternalRow row) throws IOException {
        String path = dataWriter.currentPath().toString();
        Integer fileId = fileIds.get(path);
        if (fileId == null) {
            fileId = filePaths.size();
            fileIds.put(path, fileId);
            filePaths.add(path);
            fileRows.add(new long[1]);
        }
        lastPosition = dataWriter.currentRows();
        dataWriter.write(icebergRecord.replace(row));
        fileRows.get(fileId)[0]++;
        return fileId;
    }

    /**
     * Merges the kept rows of the bucket's compaction in the round into the round's index part;
     * called before {@link #complete()}. The writer owns the hand-off from now on.
     */
    public void handOver(CompactionHandOff handOff) {
        this.handOff = handOff;
    }

    @Override
    public WriteResult complete() throws Exception {
        long start = System.currentTimeMillis();
        PositionIndexStore.StagedPartWriter staged =
                indexStore.stageBucket(stagingId, tableBucket, stagingPrefix, localTmpDir);
        HandOffMerge merge = null;
        if (handOff != null) {
            merge = new HandOffMerge(staged, handOff);
            staged = merge;
            handOff = null;
        }
        long keys = 0;
        long deletes = 0;
        WriteResult result;
        Map<Integer, String> files;
        try {
            result = dataWriter.complete();
            files = checkFiles(result);
            RoundIndex index = new RoundIndex(staged);
            try (CloseableIterator<SpillingKeySortBuffer.Entry> entries = buffer.lastVersions()) {
                while (entries.hasNext()) {
                    index.add(entries.next());
                }
                index.finish();
            }
            keys = index.keys;
            deletes = index.deletes;
        } catch (UncheckedIOException e) {
            staged.close();
            throw e.getCause();
        } catch (Exception e) {
            staged.close();
            throw e;
        }
        PositionIndexStore.BucketPart part;
        try {
            // also stages the compaction's kept keys after the round's last one
            part = staged.finish();
        } catch (Exception e) {
            staged.close();
            throw e;
        }
        List<String> removedFiles = Collections.emptyList();
        if (merge != null) {
            files = merge.files(files);
            removedFiles = merge.removedFiles();
            deletesOnRewrite = merge.deletesOnRewrite();
        }
        stagedIndexPart = StagedIndexPart.of(stagingId, part, files, removedFiles, keys, deletes);
        LOG.info(
                "The deletion vector writer of {} wrote {} records through the round's log mask,"
                        + " {} keys ({} deleted) in {} data files; {} spills of {} bytes; completed"
                        + " in {} ms.",
                tableBucket,
                records,
                keys,
                deletes,
                files.size(),
                buffer.spills(),
                buffer.bytes(),
                System.currentTimeMillis() - start);
        buffer.close();
        completed = true;
        return result;
    }

    /**
     * Checks that the data files hold the rows written to them and returns their names by the ids
     * the staged part uses.
     */
    @VisibleForTesting
    protected Map<Integer, String> checkFiles(WriteResult result) {
        Map<Integer, String> files = new HashMap<>();
        for (DataFile f : result.dataFiles()) {
            String location = f.location();
            Integer id = fileIds.get(location);
            long written = id == null ? 0 : fileRows.get(id)[0];
            if (written != f.recordCount()) {
                throw new IllegalStateException(
                        String.format(
                                "The deletion vector writer of %s wrote %d rows to %s, but it holds %d.",
                                tableBucket, written, location, f.recordCount()));
            }
            files.put(id, IcebergConversions.fileName(location));
        }
        for (int id = 0; id < filePaths.size(); id++) {
            if (fileRows.get(id)[0] > 0 && !files.containsKey(id)) {
                throw new IllegalStateException(
                        String.format(
                                "The deletion vector writer of %s wrote %d rows to %s, which is not"
                                        + " among the data files.",
                                tableBucket, fileRows.get(id)[0], filePaths.get(id)));
            }
        }
        return files;
    }

    /**
     * Stages the index entries of the round, which come in key order and, within a key, in offset
     * order. A key that comes again after a delete was written again; one that comes again after a
     * row is a mismatch, as a later record of the key superseded a version the mask kept.
     */
    private final class RoundIndex {
        private final PositionIndexStore.StagedPartWriter staged;
        // the key's last entry so far: its offset, and its row's file id and position, or a delete
        @Nullable private byte[] key;
        private long offset;
        private boolean delete;
        private int fileId;
        private long position;
        long keys;
        long deletes;

        RoundIndex(PositionIndexStore.StagedPartWriter staged) {
            this.staged = staged;
        }

        void add(SpillingKeySortBuffer.Entry entry) throws IOException {
            byte[] entryKey = RoundIndexEntries.keyOf(entry.key());
            long entryOffset = RoundIndexEntries.offsetOf(entry.key());
            if (key != null && Arrays.equals(key, entryKey)) {
                if (!delete) {
                    throw new RoundMaskMismatchException(
                            String.format(
                                    "The log mask of the round of bucket %s does not match the"
                                            + " round: the key of the row at offset %d comes again"
                                            + " at offset %d.",
                                    tableBucket, offset, entryOffset));
                }
            } else {
                stage();
                key = entryKey;
            }
            offset = entryOffset;
            delete = entry.isDelete();
            if (!delete) {
                ByteBuffer value =
                        ByteBuffer.wrap(
                                entry.valueArray(), entry.valueOffset(), entry.valueLength());
                fileId = value.getInt();
                position = value.getLong();
            }
        }

        void finish() throws IOException {
            stage();
            key = null;
        }

        private void stage() throws IOException {
            if (key == null) {
                return;
            }
            keys++;
            if (delete) {
                deletes++;
                staged.delete(key);
            } else {
                staged.put(key, new FilePos(fileId, position));
            }
        }
    }

    @Nullable
    public StagedIndexPart stagedIndexPart() {
        return stagedIndexPart;
    }

    /**
     * By the name of a file the bucket's compaction wrote in the round, the positions of the rows
     * whose keys the round changed; empty without a compaction.
     */
    public Map<String, PositionDeleteIndex> deletesOnRewrite() {
        return deletesOnRewrite;
    }

    @Override
    public void close() throws Exception {
        // deletes the spilled runs, also of a round that never completed
        buffer.close();
        if (handOff != null) {
            handOff.close();
        }
        if (completed) {
            super.close();
            return;
        }
        // A writer closed before its round completed never has its files committed; they go too.
        try {
            dataWriter.abort();
        } catch (IOException e) {
            LOG.warn(
                    "The deletion vector writer of {} could not delete the data files of a round"
                            + " that did not complete.",
                    tableBucket,
                    e);
        }
    }
}
