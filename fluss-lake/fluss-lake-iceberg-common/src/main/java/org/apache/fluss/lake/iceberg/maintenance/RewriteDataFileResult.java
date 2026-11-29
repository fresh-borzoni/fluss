/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.fluss.lake.iceberg.maintenance;

import org.apache.iceberg.util.DataFileSet;
import org.apache.iceberg.util.DeleteFileSet;

import javax.annotation.Nullable;

import java.io.Serializable;

/** The result for rewrite iceberg data files. */
public class RewriteDataFileResult implements Serializable {

    private static final long serialVersionUID = 1L;

    private final long snapshotId;
    private final DataFileSet deletedDataFiles;
    private final DataFileSet addedDataFiles;
    // Null when read from a result written before this field existed.
    private final DeleteFileSet deletedDeleteFiles;
    // the new positions of the kept rows, which the bucket's writer merges into its round's index
    // part; null if none were handed over or the writer took them
    @Nullable private final transient CompactionHandOff handOff;

    public RewriteDataFileResult(
            long snapshotId, DataFileSet deletedDataFiles, DataFileSet addedDataFiles) {
        this(snapshotId, deletedDataFiles, addedDataFiles, DeleteFileSet.create(), null);
    }

    public RewriteDataFileResult(
            long snapshotId,
            DataFileSet deletedDataFiles,
            DataFileSet addedDataFiles,
            DeleteFileSet deletedDeleteFiles,
            @Nullable CompactionHandOff handOff) {
        this.snapshotId = snapshotId;
        this.deletedDataFiles = deletedDataFiles;
        this.addedDataFiles = addedDataFiles;
        this.deletedDeleteFiles = deletedDeleteFiles;
        this.handOff = handOff;
    }

    /**
     * Returns the new positions of the rows the compaction of a table with deletion vectors kept,
     * or null if they were not handed over. Not serialized: the bucket's writer takes them.
     */
    @Nullable
    public CompactionHandOff handOff() {
        return handOff;
    }

    public DataFileSet deletedDataFiles() {
        return deletedDataFiles;
    }

    public DataFileSet addedDataFiles() {
        return addedDataFiles;
    }

    /**
     * Returns the position delete files, deletion vectors included, that only reference deleted
     * data files. The rewrite applied them, so the commit of a table with deletion vectors removes
     * them with the data files; that of another table keeps them.
     */
    public DeleteFileSet deletedDeleteFiles() {
        return deletedDeleteFiles == null ? DeleteFileSet.create() : deletedDeleteFiles;
    }

    public long snapshotId() {
        return snapshotId;
    }

    @Override
    public String toString() {
        return "RewriteDataFileResult{"
                + "snapshotId="
                + snapshotId
                + ", deletedDataFiles="
                + deletedDataFiles
                + ", addedDataFiles="
                + addedDataFiles
                + ", deletedDeleteFiles="
                + deletedDeleteFiles()
                + '}';
    }
}
