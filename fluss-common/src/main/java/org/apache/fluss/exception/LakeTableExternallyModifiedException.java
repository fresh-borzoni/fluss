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
 * Thrown when the lake table of a table with deletion vectors was changed outside Fluss in a way
 * Fluss cannot follow. Either it was rolled back past the latest snapshot Fluss registered ({@link
 * LakeTableRolledBackException}), or another engine changed its rows after that snapshot, like an
 * INSERT, UPDATE, DELETE or MERGE. Rewrites that keep the rows, like compactions, are allowed.
 *
 * <p>Fluss derives the table's deletion vectors from the rows it tiered, so the table is not tiered
 * until the change is undone, like any {@link LakeTableTieringStoppedException}. The lake format's
 * message names the snapshot and says how.
 *
 * @since 1.1
 */
@PublicEvolving
public class LakeTableExternallyModifiedException extends LakeTableTieringStoppedException {

    private static final long serialVersionUID = 1L;

    public LakeTableExternallyModifiedException(String message) {
        super(message);
    }

    /**
     * Creates the error with the lake table's current snapshot the change was found on, -1 if it
     * had none, or {@code null} if unknown.
     */
    public LakeTableExternallyModifiedException(String message, @Nullable Long lakeSnapshotId) {
        super(message, lakeSnapshotId);
    }
}
