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
import org.apache.fluss.fs.FsPath;

import javax.annotation.Nullable;

/**
 * The {@link WriterInitContext} of the lake writers of a table with deletion vectors, with the
 * table's position index directory and the memory the writers of a tiering task share. Writers of
 * other tables get a plain {@link WriterInitContext}; a lake writer checks for this one with {@code
 * instanceof}.
 *
 * <p>Through its leader's log mask, the writer of a round gets at most the last version of each
 * key, in log order: Fluss skips the versions a later change of the round supersedes, and the -U
 * records. A row of a key that a later record of the key follows is a version the mask missed; the
 * writer then throws a {@link RoundMaskMismatchException} from {@link LakeWriter#complete()}.
 *
 * @since 1.1
 */
@PublicEvolving
public interface DeletionVectorWriterInitContext extends WriterInitContext {

    /**
     * Returns the remote directory of the table's position index: its lake directory under the
     * Fluss remote data directory. A lake writer stores there the positions of the rows its
     * compaction rewrote. Fluss resolves it before it creates the writer, and fails the writer's
     * creation if it cannot.
     *
     * @return the position index directory
     */
    FsPath positionIndexDir();

    /**
     * Returns the memory that the lake writers of the tiering task share for what they buffer of a
     * round, or null if the lake writer should use its own.
     *
     * @return the shared writer memory, or null
     */
    @Nullable
    WriterMemoryPool writerMemoryPool();

    /**
     * Returns the round's base, the lake snapshot it is tiered on: -1 if the table has none yet,
     * for the bucket's first round and for tables without deletion vectors. A lake writer that
     * compacts the bucket's files compacts those of this snapshot, since the round's deletes are
     * relative to it.
     *
     * @return the round's base snapshot, or -1
     */
    long roundSnapshotId();
}
