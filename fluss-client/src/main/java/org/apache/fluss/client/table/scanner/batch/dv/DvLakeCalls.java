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
import org.apache.fluss.lake.dv.DeletionVectorCapabilities;
import org.apache.fluss.lake.source.LakeSource;
import org.apache.fluss.lake.source.LakeSplit;
import org.apache.fluss.lake.source.RecordReader;
import org.apache.fluss.lake.source.RecordReaders;
import org.apache.fluss.lake.source.RowWithPosResult;
import org.apache.fluss.lake.source.SupportsFileChangePlanning;
import org.apache.fluss.lake.source.SupportsRowPositions;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.LogRecord;
import org.apache.fluss.utils.CloseableIterator;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.List;

/**
 * The read core's calls on the lake plugin beyond a plain lake read: rows with their positions
 * ({@link SupportsRowPositions}), file change planning ({@link SupportsFileChangePlanning}) and a
 * split's data files ({@link LakeSplit#fileNames()}). They are made here only, so a lake without
 * them fails with one clear error.
 */
@Internal
final class DvLakeCalls {

    private DvLakeCalls() {}

    /** The lake source as one that plans file changes; checked once, where the read is planned. */
    static SupportsFileChangePlanning<LakeSplit> fileChangePlanning(
            LakeSource<LakeSplit> lakeSource, TablePath tablePath) {
        return DeletionVectorCapabilities.fileChangePlanning(lakeSource, tablePath);
    }

    /**
     * Reads the rows of {@code lakeSplit}, each with its data file and position in it. Closing the
     * iterator closes the reader it creates.
     */
    static CloseableIterator<RowWithPosResult> readWithPos(
            LakeSource<LakeSplit> lakeSource, LakeSplit lakeSplit) throws IOException {
        return readWithPos(
                lakeSource.createRecordReader(
                        (LakeSource.ReaderContext<LakeSplit>) () -> lakeSplit));
    }

    /**
     * Reads the rows of {@code reader}, each with its data file and position in it. The iterator
     * owns the reader: closing it, or a failure to open it, closes the reader.
     */
    static CloseableIterator<RowWithPosResult> readWithPos(RecordReader reader) throws IOException {
        return RecordReaders.readWithPos(reader);
    }

    /** Reads the rows of {@code reader}; the iterator owns the reader, as for readWithPos. */
    static CloseableIterator<LogRecord> read(RecordReader reader) throws IOException {
        return RecordReaders.read(reader);
    }

    /**
     * The names of the data files of {@code lakeSplit}, by which masks are keyed; null if unknown.
     */
    @Nullable
    static List<String> fileNames(LakeSplit lakeSplit) {
        return lakeSplit.fileNames();
    }
}
