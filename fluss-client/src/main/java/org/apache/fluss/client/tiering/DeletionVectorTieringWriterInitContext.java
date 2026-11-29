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

package org.apache.fluss.client.tiering;

import org.apache.fluss.fs.FsPath;
import org.apache.fluss.lake.writer.DeletionVectorWriterInitContext;
import org.apache.fluss.lake.writer.WriterMemoryPool;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;

import javax.annotation.Nullable;

import static org.apache.fluss.utils.Preconditions.checkNotNull;

/**
 * The {@link DeletionVectorWriterInitContext} of a lake writer of a table with deletion vectors.
 */
public class DeletionVectorTieringWriterInitContext extends TieringWriterInitContext
        implements DeletionVectorWriterInitContext {

    private final FsPath positionIndexDir;
    @Nullable private final WriterMemoryPool writerMemoryPool;
    private final long roundSnapshotId;

    public DeletionVectorTieringWriterInitContext(
            TablePath tablePath,
            TableBucket tableBucket,
            @Nullable String partition,
            TableInfo tableInfo,
            int splitIndex,
            long tieringRoundTimestamp,
            @Nullable Integer bucketCount,
            @Nullable String[] ioTmpDirs,
            FsPath positionIndexDir,
            @Nullable WriterMemoryPool writerMemoryPool,
            long roundSnapshotId) {
        super(
                tablePath,
                tableBucket,
                partition,
                tableInfo,
                splitIndex,
                tieringRoundTimestamp,
                bucketCount,
                ioTmpDirs);
        this.positionIndexDir = checkNotNull(positionIndexDir, "positionIndexDir");
        this.writerMemoryPool = writerMemoryPool;
        this.roundSnapshotId = roundSnapshotId;
    }

    @Override
    public FsPath positionIndexDir() {
        return positionIndexDir;
    }

    @Nullable
    @Override
    public WriterMemoryPool writerMemoryPool() {
        return writerMemoryPool;
    }

    @Override
    public long roundSnapshotId() {
        return roundSnapshotId;
    }
}
