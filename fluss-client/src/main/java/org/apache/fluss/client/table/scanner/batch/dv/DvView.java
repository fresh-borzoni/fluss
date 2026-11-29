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

package org.apache.fluss.client.table.scanner.batch.dv;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.rpc.messages.GetDvSnapshotResponse;

import java.io.IOException;

/**
 * A bucket's view a union read pinned on its leader: lake snapshot {@code snapshotId}, its readable
 * offset {@code startOffset}, and the log end {@code logEndOffset}. Every answer of the leader
 * about the view names these, and a reader checks them ({@link #check}).
 */
@Internal
final class DvView {

    final long snapshotId;
    final long startOffset;
    final long logEndOffset;

    DvView(long snapshotId, long startOffset, long logEndOffset) {
        this.snapshotId = snapshotId;
        this.startOffset = startOffset;
        this.logEndOffset = logEndOffset;
    }

    /** The view an answer of the leader names. */
    static DvView of(GetDvSnapshotResponse answer, String what) throws IOException {
        if (!answer.hasReadableSnapshotId()
                || !answer.hasSnapshotStartOffset()
                || !answer.hasLogEndOffset()) {
            throw new IOException(
                    String.format(
                            "The leader answered %s without naming the view's snapshot, readable"
                                    + " offset and log end.",
                            what));
        }
        return new DvView(
                answer.getReadableSnapshotId(),
                answer.getSnapshotStartOffset(),
                answer.getLogEndOffset());
    }

    /**
     * Checks that an answer of the leader about this view names this view. A leader never pins
     * another view under a pin id, so another one is a bug, and its masks would not fit the
     * snapshot and the log range the reader reads.
     */
    void check(GetDvSnapshotResponse answer, String what) throws IOException {
        DvView named = of(answer, what);
        // an empty lake's masks start at the log's first offset, named 0 or -1
        if (named.snapshotId != snapshotId
                || Math.max(0L, named.startOffset) != Math.max(0L, startOffset)
                || named.logEndOffset != logEndOffset) {
            throw new IOException(
                    String.format(
                            "The leader answered %s with the view %s, not the pinned view %s.",
                            what, named, this));
        }
    }

    @Override
    public String toString() {
        return String.format(
                "(snapshot %d, log from %d up to %d)", snapshotId, startOffset, logEndOffset);
    }
}
