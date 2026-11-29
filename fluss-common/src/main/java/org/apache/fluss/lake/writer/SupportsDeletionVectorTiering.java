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

package org.apache.fluss.lake.writer;

import org.apache.fluss.annotation.PublicEvolving;
import org.apache.fluss.lake.committer.SupportsPositionDeleteCommit;
import org.apache.fluss.lake.source.LakeSource;
import org.apache.fluss.lake.source.LakeSplit;
import org.apache.fluss.lake.source.SupportsFileChangePlanning;
import org.apache.fluss.lake.source.SupportsRowPositions;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;

import javax.annotation.Nullable;

import java.io.IOException;

/**
 * A {@link LakeTieringFactory} of a lake that can tier tables with deletion vectors ({@code
 * table.datalake.deletion-vectors.enabled}). Fluss refuses to tier such a table if the factory
 * lacks this capability.
 *
 * <p>A factory with this capability promises, for tables with deletion vectors:
 *
 * <ul>
 *   <li>its lake committers implement {@link SupportsPositionDeleteCommit};
 *   <li>the lake source of {@link #createLakeSource} implements {@link SupportsFileChangePlanning};
 *       its record readers implement {@link SupportsRowPositions} and its splits name their data
 *       files ({@link LakeSplit#fileNames()});
 *   <li>its lake writers take the table's position index directory from the {@link
 *       DeletionVectorWriterInitContext} Fluss gives them;
 *   <li>its tiering writers prepare the delete files of their buckets' rounds ({@link
 *       #createDeletionVectorPreparer}).
 * </ul>
 *
 * @since 1.1
 */
@PublicEvolving
public interface SupportsDeletionVectorTiering {

    /**
     * Creates a {@link LakeSource} of the lake table using the factory's configuration. Tiering
     * uses it to plan the re-index of rewritten data files and to read the positions of their rows.
     *
     * @param lakeTablePath the path of the lake table
     * @return the lake source, which implements {@link SupportsFileChangePlanning}
     */
    LakeSource<?> createLakeSource(TablePath lakeTablePath);

    /**
     * Creates the preparer of the delete files of a table's rounds, which the tiering readers of a
     * task share. Its write results are those of the factory's lake writers. Fluss closes it once
     * the task stops.
     *
     * @param tableInfo the Fluss table metadata
     * @return the preparer of the table's delete files
     * @throws IOException if the lake table cannot be loaded
     */
    DeletionVectorPreparer<?> createDeletionVectorPreparer(TableInfo tableInfo) throws IOException;

    /**
     * The lake table's current snapshot id. Fluss reads it only for a table whose tiering stopped
     * ({@link org.apache.fluss.exception.LakeTableTieringStoppedException}) and tiers the table
     * again once the id changes, or after a fixed wait if the lake cannot tell.
     *
     * @param tableInfo the Fluss table metadata
     * @return the current snapshot id, -1 if the lake table has none, or null if the lake cannot
     *     tell, which is the default
     * @throws IOException if the lake table cannot be loaded
     */
    @Nullable
    default Long currentSnapshotId(TableInfo tableInfo) throws IOException {
        return null;
    }
}
