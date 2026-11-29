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

import org.apache.fluss.lake.dv.FilePos;

import java.io.Closeable;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

import static org.apache.fluss.utils.Preconditions.checkState;

/**
 * What a compaction of one bucket hands to its round's index part ({@link CompactionIndexWriter}):
 * every kept row by key, in ascending unsigned order, at its new position, and the data files it
 * replaced. The rows are read once, from local sorted runs that {@link #close()} deletes.
 */
public final class CompactionHandOff implements Closeable {

    private final long readSnapshotId;
    private final List<String> files;
    private final List<String> removedFiles;
    private Iterator<Map.Entry<byte[], FilePos>> rows;
    private final Runnable deleteSortedRuns;
    private boolean rowsTaken;

    CompactionHandOff(
            long readSnapshotId,
            List<String> files,
            List<String> removedFiles,
            Iterator<Map.Entry<byte[], FilePos>> rows,
            Runnable deleteSortedRuns) {
        this.readSnapshotId = readSnapshotId;
        this.files = files;
        this.removedFiles = removedFiles;
        this.rows = rows;
        this.deleteSortedRuns = deleteSortedRuns;
    }

    /** The lake snapshot the compaction read. */
    public long readSnapshotId() {
        return readSnapshotId;
    }

    /** The names of the data files the compaction wrote, by the ids from 0 its positions use. */
    public List<String> files() {
        return Collections.unmodifiableList(files);
    }

    /** The names of the data files the compaction replaced. */
    public List<String> removedFiles() {
        return Collections.unmodifiableList(removedFiles);
    }

    /** The kept rows by key, in ascending unsigned key order; taken once. */
    public Iterator<Map.Entry<byte[], FilePos>> rows() {
        checkState(!rowsTaken, "The rows of a compaction's hand-off are taken once.");
        rowsTaken = true;
        return rows;
    }

    @Override
    public void close() {
        deleteSortedRuns.run();
        // the write result that carries the hand-off keeps none of its rows
        rows = Collections.emptyIterator();
    }
}
