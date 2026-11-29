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

package org.apache.fluss.server.kv.snapshot;

import javax.annotation.Nullable;

/**
 * Saves the change list of a bucket with derived deletion vectors with each KV snapshot, so a new
 * leader replays the log from the snapshot's offset rather than the readable offset. The change
 * list's RocksDB is checkpointed natively and uploaded incrementally, like the KV.
 *
 * <p>A bucket's calls come from its KV snapshots, which run one at a time.
 */
public interface DvChangeListCheckpoints {

    /**
     * Starts saving the change list of KV snapshot {@code kvSnapshotId}, whose log offset is {@code
     * logOffset}, into {@code location}; called in the snapshot's synchronous phase.
     */
    Checkpoint prepare(long kvSnapshotId, long logOffset, SnapshotLocation location);

    /**
     * KV snapshot {@code kvSnapshotId} is the bucket's latest committed one: later change lists
     * reuse the files of its change list, if it has one.
     */
    void completed(long kvSnapshotId);

    /** KV snapshot {@code kvSnapshotId} was not committed. */
    void aborted(long kvSnapshotId);

    /** The change list of one KV snapshot. */
    interface Checkpoint {
        /**
         * The change list to attach, in the snapshot's asynchronous phase after its KV files, or
         * null if it is not saved within a bound: it is then left out, and its files are deleted.
         * Logs the outcome. Never throws.
         */
        @Nullable
        DvChangeListHandle attach();
    }
}
