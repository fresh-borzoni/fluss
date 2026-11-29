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

import javax.annotation.Nullable;

/**
 * Thrown when tiering of a table with deletion vectors stops because its lake table is in a state
 * no tiering round can commit on: it was changed outside Fluss ({@link
 * LakeTableExternallyModifiedException}), or it holds files Fluss cannot merge a round's deletes
 * into, like a data file with rows of two buckets. Every round would fail the same way, so the
 * table is not tiered until its lake table changes. Union reads go on from the snapshot registered
 * in Fluss and the log.
 *
 * <p>The message names the table, the lake snapshot and the cause, and says how to repair it.
 *
 * @since 1.1
 */
@PublicEvolving
public class LakeTableTieringStoppedException extends FlussRuntimeException {

    private static final long serialVersionUID = 1L;

    @Nullable private final Long lakeSnapshotId;

    public LakeTableTieringStoppedException(String message) {
        this(message, null);
    }

    /**
     * Creates the error with the lake table's snapshot the condition was found on, see {@link
     * #lakeSnapshotId()}.
     */
    public LakeTableTieringStoppedException(String message, @Nullable Long lakeSnapshotId) {
        super(message);
        this.lakeSnapshotId = lakeSnapshotId;
    }

    /**
     * The lake table's snapshot the condition was found on: its current snapshot then, -1 if it had
     * none, or {@code null} if unknown. Tiering resumes once the lake table's current snapshot is
     * another one.
     */
    @Nullable
    public Long lakeSnapshotId() {
        return lakeSnapshotId;
    }

    /**
     * Returns the error of lake table {@code table} that no round can commit on at snapshot {@code
     * snapshotId} ({@code null} if none) for {@code cause}, repaired as {@code repair} says.
     */
    public static LakeTableTieringStoppedException of(
            String table, @Nullable Long snapshotId, String cause, String repair) {
        return new LakeTableTieringStoppedException(
                String.format(
                        "Tiering of %s stopped at lake snapshot %s: %s. It resumes once the lake"
                                + " table changes: %s",
                        table, snapshotId == null ? "(none)" : snapshotId, cause, repair),
                snapshotId);
    }
}
