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

import javax.annotation.Nullable;

/**
 * A {@link LakeSource} that can tell how the data files of a lake table changed between two
 * snapshots. Tables with deletion vectors need it: their position index follows the lake's data
 * files. Fluss refuses to read or tier such a table if the lake source lacks this capability.
 *
 * @param <Split> the split type of the lake source
 * @since 1.1
 */
@PublicEvolving
public interface SupportsFileChangePlanning<Split extends LakeSplit> {

    /**
     * Plans how the data files of the table changed from snapshot {@code baseSnapshotId} (-1 for
     * none) to snapshot {@code targetSnapshotId} (null for the current one). It compares the
     * readable data files of the two snapshots, so expired snapshots in between cannot hide a
     * rewrite.
     *
     * <p>Returns one split per data file that was added (read with {@link
     * SupportsRowPositions#readWithPos()}), and the names of the data files that were removed.
     * Returns every readable file of the target if the base is gone, or null if nothing changed. If
     * a snapshot between the two expired, it returns an empty plan instead of null, so the position
     * index moves to the target.
     *
     * <p>Files whose positions the tiering writer staged in the index itself (see {@code
     * StagedIndexPartProvider}) may be left out.
     *
     * <p>Reads only. Throws {@link org.apache.fluss.exception.LakeTableRolledBackException} if the
     * target does not descend from the base.
     */
    @Nullable
    FileChangePlan<Split> planFileChanges(long baseSnapshotId, @Nullable Long targetSnapshotId);
}
