/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.fluss.lake.dv.index;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.exception.LakeTableTieringStoppedException;

import javax.annotation.concurrent.ThreadSafe;

import java.util.function.Supplier;

import static org.apache.fluss.utils.Preconditions.checkArgument;

/**
 * Hands out the data-file ids of one index change, above the largest id the registered index uses.
 * The tiering committer is the only allocator of a table's ids and registers one change at a time,
 * so the next change starts at the latest registration's {@link IndexRegistration#maxFileId}. Ids
 * of a change that never registers are taken again by the next one.
 *
 * <p>A position stores its file id in 32 bits and ids are never reused, so allocation fails after
 * {@link Integer#MAX_VALUE} files instead of wrapping, as a reused id would mask the rows of the
 * wrong file. The failure stops tiering of the table ({@link LakeTableTieringStoppedException}) at
 * its lake table's current snapshot, which is read only then.
 */
@Internal
@ThreadSafe
public final class IndexFileIds {

    private final long limit;
    // reads the lake table's current snapshot, which a stop for running out names; null if unknown
    private final Supplier<Long> currentLakeSnapshot;
    // the largest id handed out, or the registered one before the first
    private long max;

    /** Allocates above {@code registeredMax}, {@link IndexRegistration#NO_FILE_ID} for none. */
    public IndexFileIds(long registeredMax) {
        this(registeredMax, () -> null);
    }

    /**
     * Allocates above {@code registeredMax}. If the ids run out, the stop names the lake table's
     * current snapshot that {@code currentLakeSnapshot} reads (-1 if it has none, null if unknown).
     */
    public IndexFileIds(long registeredMax, Supplier<Long> currentLakeSnapshot) {
        this(registeredMax, Integer.MAX_VALUE, currentLakeSnapshot);
    }

    @VisibleForTesting
    IndexFileIds(long registeredMax, long limit, Supplier<Long> currentLakeSnapshot) {
        checkArgument(
                registeredMax >= IndexRegistration.NO_FILE_ID && registeredMax <= limit,
                "Invalid registered file id %s.",
                registeredMax);
        this.max = registeredMax;
        this.limit = limit;
        this.currentLakeSnapshot = currentLakeSnapshot;
    }

    /** Hands out {@code count} ids and returns the first. */
    public synchronized int allocate(int count) {
        checkArgument(count > 0, "Cannot allocate %s file ids.", count);
        long first = max + 1;
        long last = first + count - 1;
        if (last > limit) {
            throw new LakeTableTieringStoppedException(
                    String.format(
                            "The table ran out of position index file ids: ids up to %d are"
                                    + " used, and %d more files need ids, but ids end at %d."
                                    + " Ids are never reused, so tier the table into a new table.",
                            max, count, limit),
                    currentLakeSnapshot.get());
        }
        max = last;
        return (int) first;
    }

    /** The largest id the index uses once the change registers. */
    public synchronized long max() {
        return max;
    }
}
