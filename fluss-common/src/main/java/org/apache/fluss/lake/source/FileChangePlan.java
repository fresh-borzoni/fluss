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

package org.apache.fluss.lake.source;

import org.apache.fluss.annotation.PublicEvolving;

import java.util.List;
import java.util.Map;

/**
 * How the data files of a lake table changed from one snapshot to another: the files added, as
 * splits to read, and the names of the files removed.
 *
 * <p>Each split holds one data file, which its {@link LakeSplit#fileNames()} names. The position
 * index reads each split with {@link SupportsRowPositions#readWithPos()} and maps the primary key
 * of every live row to its file and row position; it drops the entries of removed files, like files
 * a rewrite replaced.
 *
 * @param <Split> The type of data split
 * @since 1.1
 */
@PublicEvolving
public class FileChangePlan<Split extends LakeSplit> {

    private final long targetSnapshotId;
    private final List<Split> addedFiles;
    private final Map<String, Map<Integer, List<String>>> removedFiles;

    public FileChangePlan(
            long targetSnapshotId,
            List<Split> addedFiles,
            Map<String, Map<Integer, List<String>>> removedFiles) {
        this.targetSnapshotId = targetSnapshotId;
        this.addedFiles = addedFiles;
        this.removedFiles = removedFiles;
    }

    /** Returns the lake snapshot the plan leads to. */
    public long getTargetSnapshotId() {
        return targetSnapshotId;
    }

    /** Returns the added data files, one split each. */
    public List<Split> getAddedFiles() {
        return addedFiles;
    }

    /**
     * Returns the names of the removed data files by partition name and bucket id. The partition
     * name is null for a non-partitioned table: lake formats know partition names, not ids.
     */
    public Map<String, Map<Integer, List<String>>> getRemovedFiles() {
        return removedFiles;
    }
}
