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

/**
 * The state of the read of one {@link DvBucketPart}. {@link DvPartMachine} keeps it and changes it
 * on each answer of the bucket's leader, lake or log; its javadoc has the transitions.
 */
@Internal
enum DvPartState {

    /** Fetches its masks of the bucket's view by the view's pin id. */
    FETCHING,

    /** Derives the masks of the view, which the leader lost, from the keys of its files and log. */
    DERIVING,

    /** Restored with the masks it kept: checks they are of its view. */
    RESUMING,

    /** Has its masks, fetched, derived or kept, or reads its lake files only. */
    READY,

    /** Returns the rows of its lake files that the masks do not hide. */
    READING_LAKE,

    /** Returns the log rows up to the view's log end that the masks do not hide. */
    READING_LOG,

    /** Read to the end. */
    DONE,

    /** Failed; the failure is rethrown. */
    FAILED,

    /** Closed by the engine. */
    CLOSED;

    /** Whether the part's masks are not in hand yet. */
    boolean isResolving() {
        switch (this) {
            case FETCHING:
            case DERIVING:
            case RESUMING:
                return true;
            default:
                return false;
        }
    }

    /** Whether the part's read ended. */
    boolean isTerminal() {
        return this == DONE || this == FAILED || this == CLOSED;
    }
}
