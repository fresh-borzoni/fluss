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

package org.apache.fluss.lake.iceberg.tiering.writer;

import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.deletes.Deletes;
import org.apache.iceberg.deletes.PositionDelete;
import org.apache.iceberg.deletes.PositionDeleteIndex;
import org.apache.iceberg.deletes.PositionDeleteWriter;
import org.apache.iceberg.encryption.EncryptedOutputFile;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.DeleteWriteResult;
import org.apache.iceberg.io.OutputFileFactory;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.util.CharSequenceSet;
import org.apache.iceberg.util.ContentFileUtil;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

/**
 * Counterpart of {@link IcebergDvFileWriter} for format version 2 tables. It writes one merged,
 * file-scoped position delete file per data file, which replaces the data file's previous ones.
 */
public class IcebergPositionDeleteFileWriter implements PositionDeleteFilesWriter {

    private final Table table;
    private final WrittenDeleteFiles writtenFiles;
    private final OutputFileFactory outputFileFactory;
    private final Function<String, PositionDeleteIndex> loadPrevious;
    private final Function<String, List<DeleteFile>> previousFiles;
    private final Map<String, DataFile> dataFiles = new LinkedHashMap<>();
    private final Map<String, PositionDeleteIndex> newPositions = new HashMap<>();
    private boolean completed;

    public IcebergPositionDeleteFileWriter(
            Table table,
            int partitionId,
            Function<String, PositionDeleteIndex> loadPrevious,
            Function<String, List<DeleteFile>> previousFiles) {
        this.table = table;
        this.writtenFiles = new WrittenDeleteFiles(table.io());
        this.outputFileFactory =
                OutputFileFactory.builderFor(table, partitionId, 0)
                        .format(FileFormat.PARQUET)
                        .ioSupplier(() -> writtenFiles)
                        .build();
        this.loadPrevious = loadPrevious;
        this.previousFiles = previousFiles;
    }

    /** Marks the given row positions as deleted in the given data file. */
    public void delete(DataFile dataFile, long... positions) {
        PositionDeleteIndex index = positionsOf(dataFile);
        for (long position : positions) {
            index.delete(position);
        }
    }

    @Override
    public void delete(DataFile dataFile, PositionDeleteIndex positions) {
        positionsOf(dataFile).merge(positions);
    }

    private PositionDeleteIndex positionsOf(DataFile dataFile) {
        String path = dataFile.location();
        dataFiles.putIfAbsent(path, dataFile);
        return newPositions.computeIfAbsent(
                path,
                k -> Deletes.toPositionIndex(CloseableIterable.withNoopClose(new ArrayList<>())));
    }

    /** Writes the delete files and reports the previous file-scoped ones they replace. */
    @Override
    public DeleteWriteResult complete() throws IOException {
        List<DeleteFile> written = new ArrayList<>();
        List<DeleteFile> rewritten = new ArrayList<>();
        CharSequenceSet referenced = CharSequenceSet.empty();
        for (Map.Entry<String, DataFile> e : dataFiles.entrySet()) {
            String path = e.getKey();
            DataFile dataFile = e.getValue();
            PositionDeleteIndex all = newPositions.remove(path);
            PositionDeleteIndex current = loadPrevious.apply(path);
            if (current != null) {
                all.merge(current);
            }
            PartitionSpec spec = table.specs().get(dataFile.specId());
            EncryptedOutputFile out = outputFileFactory.newOutputFile(spec, dataFile.partition());
            // Path/position-only deletes, written with APIs of both Iceberg 1.10 and 1.12 (1.12
            // removed GenericAppenderFactory and position deletes with rows).
            PositionDeleteWriter<Record> writer =
                    Parquet.writeDeletes(out)
                            .withSpec(spec)
                            .withPartition(dataFile.partition())
                            .withKeyMetadata(out.keyMetadata())
                            .overwrite()
                            .buildPositionWriter();
            PositionDelete<Record> delete = PositionDelete.create();
            try {
                // in ascending order, as position delete files require
                all.forEach(pos -> writer.write(delete.set(path, pos)));
            } finally {
                writer.close();
            }
            // The referenced data file makes it file-scoped: the next round can replace it, and
            // readers of other data files skip it without opening it.
            written.add(
                    org.apache.iceberg.FileMetadata.deleteFileBuilder(spec)
                            .copy(writer.toDeleteFile())
                            .withReferencedDataFile(path)
                            .build());
            referenced.add(path);
            // Shared delete files are kept; re-stating their positions here is harmless.
            for (DeleteFile previous : previousFiles.apply(path)) {
                if (previous.content() == FileContent.POSITION_DELETES
                        && ContentFileUtil.isFileScoped(previous)) {
                    rewritten.add(previous);
                }
            }
        }
        completed = true;
        return new DeleteWriteResult(written, referenced, rewritten);
    }

    /**
     * Deletes the files the writer wrote unless {@link #complete()} returned them, like those of a
     * write that failed midway.
     */
    @Override
    public void close() {
        if (!completed) {
            writtenFiles.deleteAll();
        }
    }
}
