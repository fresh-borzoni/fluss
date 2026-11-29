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
import org.apache.fluss.metadata.TableBucket;

import java.io.Closeable;
import java.io.IOException;
import java.util.PrimitiveIterator;

/**
 * Prepares the delete files of a bucket's tiering round, as the lake's own engines do: merges the
 * round's deletes into the current deletes of their data files and writes the merged delete files,
 * so the committer only commits them with the round's data. Created per table by a {@link
 * SupportsDeletionVectorTiering} factory. One thread at a time adds a {@link Preparation}'s deletes
 * and then finishes it, while another thread may close it at any time.
 *
 * <p>The tiering reader starts a preparation when it starts reading a round, streams the round's
 * deletes into it as the bucket's leader serves them, and finishes it once the round's writer
 * completed. A failed preparation fails the table's round, which is tiered again.
 *
 * @param <WriteResult> the write result type of the lake writer
 * @since 1.1
 */
@PublicEvolving
public interface DeletionVectorPreparer<WriteResult> extends AutoCloseable {

    /**
     * Starts preparing the delete files of the bucket's round from {@code startOffset} to {@code
     * endOffset} on lake snapshot {@code snapshotId}, the round's base. The preparer may start
     * reading what it needs of the snapshot in the background; it must not block.
     */
    Preparation<WriteResult> start(
            TableBucket bucket, long snapshotId, long startOffset, long endOffset)
            throws IOException;

    /**
     * The delete files of one bucket's round in preparation.
     *
     * @param <WriteResult> the write result type of the lake writer
     */
    interface Preparation<WriteResult> extends Closeable {

        /**
         * Adds positions of rows the round deletes in a data file of the base snapshot, by the data
         * file's name; a data file may come several times.
         */
        void delete(String dataFile, PrimitiveIterator.OfLong positions) throws IOException;

        /**
         * Returns {@code writeResult}, the result of the bucket's round, with its delete files:
         * those of the deletes added, and those of the rows its own compaction rewrote, if any. A
         * failure every later attempt of the round would hit too, like a delete layout the lake
         * cannot merge, is a {@link org.apache.fluss.exception.LakeTableTieringStoppedException}:
         * it stops tiering of the table until its lake table changes.
         */
        WriteResult finish(WriteResult writeResult) throws IOException;

        /**
         * Discards the preparation and the files it wrote, since its round does not go on: it was
         * not finished, its finish failed, or its finished write result was dropped. It is never
         * called after the write result went on, and may run while another thread adds deletes or
         * finishes; a finish that runs into it fails and leaves no files.
         */
        @Override
        void close();
    }
}
