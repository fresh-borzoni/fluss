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

import org.apache.fluss.lake.dv.PreparedDeletionVectors;
import org.apache.fluss.lake.dv.PreparedDeletionVectorsProvider;
import org.apache.fluss.lake.dv.index.StagedIndexPart;
import org.apache.fluss.lake.dv.index.StagedIndexPartProvider;
import org.apache.fluss.lake.iceberg.maintenance.RewriteDataFileResult;

import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.deletes.PositionDeleteIndex;
import org.apache.iceberg.io.DeleteWriteResult;
import org.apache.iceberg.io.WriteResult;

import javax.annotation.Nullable;

import java.io.Serializable;
import java.util.Collections;
import java.util.Map;

/** The write result of Iceberg lake writer to pass to committer to commit. */
public class IcebergWriteResult
        implements Serializable, StagedIndexPartProvider, PreparedDeletionVectorsProvider {

    private static final long serialVersionUID = 1L;

    // the normal result of tiering writing to iceberg; for a table with deletion vectors, with the
    // delete files its reader prepared and the previous ones they replace
    private final WriteResult writeResult;

    // the partition specs of the table by spec id, to serialize the files of the write result.
    // Null if restored from version 1 of the serializer, which did not persist the specs.
    @Nullable private final Map<Integer, PartitionSpec> specs;

    // the rewrite result
    @Nullable private final RewriteDataFileResult rewriteDataFileResult;

    // the bucket's index part, staged by the writer of a table with deletion vectors
    @Nullable private final StagedIndexPart stagedIndexPart;

    // the round the bucket's delete files were prepared for, null if they were not prepared
    @Nullable private final PreparedDeletionVectors preparedRound;

    // by the name of a file the bucket's compaction wrote, the positions of the rows the round
    // changed there; not serialized, as the delete files are prepared before the result moves on
    private final transient Map<String, PositionDeleteIndex> deletesOnRewrite;

    public IcebergWriteResult(
            WriteResult writeResult,
            @Nullable Map<Integer, PartitionSpec> specs,
            @Nullable RewriteDataFileResult rewriteDataFileResult) {
        this(writeResult, specs, rewriteDataFileResult, null, null, Collections.emptyMap());
    }

    public IcebergWriteResult(
            WriteResult writeResult,
            @Nullable Map<Integer, PartitionSpec> specs,
            @Nullable RewriteDataFileResult rewriteDataFileResult,
            @Nullable StagedIndexPart stagedIndexPart,
            Map<String, PositionDeleteIndex> deletesOnRewrite) {
        this(writeResult, specs, rewriteDataFileResult, stagedIndexPart, null, deletesOnRewrite);
    }

    IcebergWriteResult(
            WriteResult writeResult,
            @Nullable Map<Integer, PartitionSpec> specs,
            @Nullable RewriteDataFileResult rewriteDataFileResult,
            @Nullable StagedIndexPart stagedIndexPart,
            @Nullable PreparedDeletionVectors preparedRound,
            Map<String, PositionDeleteIndex> deletesOnRewrite) {
        this.writeResult = writeResult;
        this.specs = specs;
        this.rewriteDataFileResult = rewriteDataFileResult;
        this.stagedIndexPart = stagedIndexPart;
        this.preparedRound = preparedRound;
        this.deletesOnRewrite = deletesOnRewrite;
    }

    /**
     * This write result with the delete files its reader prepared for {@code round}, which replace
     * the previous delete files {@code deletes} names.
     */
    IcebergWriteResult withPrepared(PreparedDeletionVectors round, DeleteWriteResult deletes) {
        WriteResult prepared =
                WriteResult.builder()
                        .add(writeResult)
                        .addDeleteFiles(deletes.deleteFiles())
                        .addReferencedDataFiles(deletes.referencedDataFiles())
                        .addRewrittenDeleteFiles(deletes.rewrittenDeleteFiles())
                        .build();
        return new IcebergWriteResult(
                prepared,
                specs,
                rewriteDataFileResult,
                stagedIndexPart,
                round,
                Collections.emptyMap());
    }

    @Override
    @Nullable
    public StagedIndexPart stagedIndexPart() {
        return stagedIndexPart;
    }

    @Override
    @Nullable
    public PreparedDeletionVectors preparedDeletionVectors() {
        return preparedRound;
    }

    /**
     * By the name of a data file the bucket's compaction wrote in the round, the positions of the
     * rows whose keys the round changed; empty without a compaction or once prepared.
     */
    Map<String, PositionDeleteIndex> deletesOnRewrite() {
        return deletesOnRewrite == null ? Collections.emptyMap() : deletesOnRewrite;
    }

    public WriteResult getWriteResult() {
        return writeResult;
    }

    @Nullable
    public Map<Integer, PartitionSpec> specs() {
        return specs;
    }

    @Nullable
    public RewriteDataFileResult rewriteDataFileResult() {
        return rewriteDataFileResult;
    }

    @Override
    public String toString() {
        return "IcebergWriteResult{"
                + "dataFiles="
                + writeResult.dataFiles().length
                + ", deleteFiles="
                + writeResult.deleteFiles().length
                + (rewriteDataFileResult != null
                        ? (", rewriteDataFiles=" + rewriteDataFileResult)
                        : "")
                + (stagedIndexPart != null ? (", stagedIndexPart=" + stagedIndexPart) : "")
                + (preparedRound != null ? (", prepared=" + preparedRound) : "")
                + '}';
    }
}
