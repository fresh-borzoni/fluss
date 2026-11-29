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

import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableUtil;
import org.apache.iceberg.deletes.PositionDeleteIndex;
import org.apache.iceberg.io.DeleteWriteResult;

import java.io.Closeable;
import java.io.IOException;
import java.util.List;
import java.util.function.Function;

/**
 * Writes one delete file per data file, deletion vectors on format version 3 and file-scoped
 * position delete files on version 2, each holding the data file's previous deletes and the new
 * ones. The result names the previous file-scoped delete files they replace, so a data file never
 * piles up delete files.
 */
public interface PositionDeleteFilesWriter extends Closeable {

    /**
     * Returns the writer of the table's format version. {@code loadPrevious} returns the current
     * deletes of a data file by its location, null if it has none, and {@code previousFiles} its
     * current delete files.
     */
    static PositionDeleteFilesWriter of(
            Table table,
            int partitionId,
            Function<String, PositionDeleteIndex> loadPrevious,
            Function<String, List<DeleteFile>> previousFiles) {
        return TableUtil.formatVersion(table) >= 3
                ? new IcebergDvFileWriter(table, partitionId, loadPrevious)
                : new IcebergPositionDeleteFileWriter(
                        table, partitionId, loadPrevious, previousFiles);
    }

    /** Marks the given row positions as deleted in the given data file. */
    void delete(DataFile dataFile, PositionDeleteIndex positions);

    /** Writes the delete files and reports the previous file-scoped ones they replace. */
    DeleteWriteResult complete() throws IOException;

    /** Deletes what the writer wrote unless {@link #complete()} returned it. */
    @Override
    void close();
}
