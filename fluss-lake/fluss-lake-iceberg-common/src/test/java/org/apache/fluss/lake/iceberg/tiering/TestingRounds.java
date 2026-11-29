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

package org.apache.fluss.lake.iceberg.tiering;

import org.apache.fluss.lake.committer.LakeCommitter.CommitContext;
import org.apache.fluss.lake.dv.FormatVersions;
import org.apache.fluss.lake.writer.DeletionVectorPreparer;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;

import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.io.WriteResult;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static org.apache.fluss.lake.committer.LakeCommitter.FLUSS_LAKE_SNAP_BASE_PROPERTY;

/** Prepares and commits rounds of tables with deletion vectors as the tiering service does. */
public final class TestingRounds {

    private TestingRounds() {}

    /** A write result without data, like a bucket whose round only deletes. */
    public static IcebergWriteResult noData(Map<Integer, PartitionSpec> specs) {
        return new IcebergWriteResult(WriteResult.builder().build(), specs, null);
    }

    /**
     * {@code writeResult} with its delete files prepared on {@code base} for bucket {@code bucket}:
     * the deletes by data file name merged into those the data files have.
     */
    @SuppressWarnings("unchecked")
    public static IcebergWriteResult prepare(
            IcebergLakeTieringFactory factory,
            TableInfo tableInfo,
            TableBucket bucket,
            IcebergWriteResult writeResult,
            long base,
            Map<String, long[]> deletes)
            throws Exception {
        try (DeletionVectorPreparer<IcebergWriteResult> preparer =
                (DeletionVectorPreparer<IcebergWriteResult>)
                        factory.createDeletionVectorPreparer(tableInfo)) {
            DeletionVectorPreparer.Preparation<IcebergWriteResult> preparation =
                    preparer.start(bucket, base, 0L, 1L);
            try {
                for (Map.Entry<String, long[]> e : deletes.entrySet()) {
                    preparation.delete(e.getKey(), Arrays.stream(e.getValue()).iterator());
                }
                return preparation.finish(writeResult);
            } catch (Exception e) {
                preparation.close();
                throw e;
            }
        }
    }

    /** The commit context of a round on {@code base}, as the tiering committer gives it. */
    public static CommitContext roundContext(long base, Map<String, String> properties) {
        Map<String, String> roundProperties = new HashMap<>(properties);
        roundProperties.put(FLUSS_LAKE_SNAP_BASE_PROPERTY, String.valueOf(base));
        FormatVersions.putSnapshotVersion(roundProperties);
        return new CommitContext(roundProperties, Collections.emptyMap());
    }

    /** Commits a round of the write results on {@code base}; returns its snapshot. */
    public static long commitRound(
            IcebergLakeCommitter committer,
            long base,
            Map<String, String> properties,
            IcebergWriteResult... writeResults)
            throws IOException {
        return committer
                .commit(
                        committer.toCommittable(Arrays.asList(writeResults)),
                        roundContext(base, properties))
                .getCommittedSnapshotId();
    }
}
