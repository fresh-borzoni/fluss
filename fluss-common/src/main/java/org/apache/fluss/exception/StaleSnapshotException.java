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

package org.apache.fluss.exception;

import org.apache.fluss.annotation.PublicEvolving;

/**
 * Thrown when a deletion vector request names a lake snapshot other than the one the tablet
 * server's position index covers, or a union read's view the server does not keep: one whose pin id
 * it never pinned, released, let expire, or lost as its leader changed.
 *
 * <p>A tiering round plans again on the snapshot the server covers. A union read cannot get the
 * view back: no request ever pins another view under the same pin id.
 *
 * @since 1.1
 */
@PublicEvolving
public class StaleSnapshotException extends ApiException {
    private static final long serialVersionUID = 1L;

    private final long currentSnapshotId;
    private final long requestedSnapshotId;

    public StaleSnapshotException(long currentSnapshotId, long requestedSnapshotId) {
        super(
                String.format(
                        "Stale snapshot: requested %d, current %d",
                        requestedSnapshotId, currentSnapshotId));
        this.currentSnapshotId = currentSnapshotId;
        this.requestedSnapshotId = requestedSnapshotId;
    }

    /** Creates the exception from its message, as an RPC delivers it; both ids are -1. */
    public StaleSnapshotException(String message) {
        super(message);
        this.requestedSnapshotId = -1L;
        this.currentSnapshotId = -1L;
    }

    /** Returns the lake snapshot ID the tablet server covers, or -1 for the empty lake. */
    public long getCurrentSnapshotId() {
        return currentSnapshotId;
    }

    /** Returns the snapshot ID that was requested by the client. */
    public long getRequestedSnapshotId() {
        return requestedSnapshotId;
    }
}
