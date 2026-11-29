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

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.rpc.messages.GetDvSnapshotResponse;
import org.apache.fluss.rpc.messages.PbLakeDvEntry;

import static org.apache.fluss.utils.Preconditions.checkState;

/**
 * Fetches the deletes of a bucket's tiering round on a lake snapshot from the bucket's leader: per
 * data file of the snapshot, the positions of the rows whose keys the round changed. The leader
 * serves them in parts, and a data file may come in several parts.
 */
@Internal
public final class RoundDeletes {

    private RoundDeletes() {}

    /**
     * Fetches the deletes part by part and hands each part to {@code consumer} before asking for
     * the next, so only the consumer holds the round's deletes. Checks that the parts cover the
     * round from {@code startOffset} to {@code endOffset}.
     */
    public static void fetch(
            TableBucket tb,
            long snapshotId,
            long startOffset,
            long endOffset,
            DvRoundRequests.Fetcher fetcher,
            Consumer consumer)
            throws Exception {
        // the first part starts at the leader's readable offset
        Long from = null;
        long partStart = startOffset;
        while (true) {
            GetDvSnapshotResponse part = fetcher.fetch(tb, snapshotId, from, endOffset);
            checkState(
                    part.hasSnapshotStartOffset() && part.getSnapshotStartOffset() == startOffset,
                    "The leader of bucket %s reads base snapshot %s from offset %s, but the round"
                            + " starts at %s.",
                    tb,
                    snapshotId,
                    part.hasSnapshotStartOffset() ? part.getSnapshotStartOffset() : null,
                    startOffset);
            long next = part.hasRoundNextOffset() ? part.getRoundNextOffset() : -1;
            checkState(
                    next == endOffset || (next > partStart && next < endOffset),
                    "The leader of bucket %s answered the part from offset %s of the deletes of the"
                            + " round on snapshot %s ending at %s with the next part at %s.",
                    tb,
                    partStart,
                    snapshotId,
                    endOffset,
                    next);
            for (PbLakeDvEntry entry : part.getLakeDvEntriesList()) {
                consumer.accept(entry.getFilePath(), entry.getDeletedPositionsBitmap());
            }
            if (next == endOffset) {
                return;
            }
            from = next;
            partStart = next;
        }
    }

    /** Takes the deletes of a round as they come. */
    @FunctionalInterface
    public interface Consumer {

        /**
         * Takes the positions of rows the round deletes in a data file of the snapshot, by its
         * name, as a serialized {@code Roaring64Bitmap}.
         */
        void accept(String dataFile, byte[] positions) throws Exception;
    }
}
