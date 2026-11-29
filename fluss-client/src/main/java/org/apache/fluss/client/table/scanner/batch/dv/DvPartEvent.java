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
import org.apache.fluss.exception.DeletionVectorsNotReadyException;
import org.apache.fluss.exception.InvalidMetadataException;
import org.apache.fluss.exception.LakeTableRolledBackException;
import org.apache.fluss.exception.PartitionNotExistException;
import org.apache.fluss.exception.StaleSnapshotException;
import org.apache.fluss.utils.ExceptionUtils;

import javax.annotation.Nullable;

import static org.apache.fluss.utils.Preconditions.checkNotNull;

/**
 * What a part learns that changes its {@link DvPartState}: an answer of its bucket's leader, the
 * end of an action on the lake or the log, or a call of the engine. {@link DvPartMachine#apply}
 * applies it.
 */
@Internal
final class DvPartEvent {

    /** The kinds of events. */
    enum Kind {
        /** The leader served the part's masks of the view, or a restored part kept them. */
        MASKS,
        /** The leader does not keep the view: released, expired, or its leadership moved. */
        VIEW_LOST,
        /** The leader was not ready within the fetch's wait. */
        NOT_READY,
        /** No leader of the bucket was found within the fetch's retries. */
        LEADER_LOST,
        /** The bucket's partition was dropped. */
        PARTITION_DROPPED,
        /** The lake snapshot names another commit than the one the masks are of. */
        ROLLED_BACK,
        /** The reading thread was interrupted: the engine cancels the read. */
        INTERRUPTED,
        /** Any other failure, also an answer of another view. */
        ERROR,
        /** The masks of the view were derived from the keys. */
        DERIVED,
        /** The engine asks for the part's first rows. */
        POLL,
        /** All lake files were read. */
        LAKE_END,
        /** The log was read up to the view's log end. */
        LOG_END,
        /** The engine closes the part's reader. */
        CLOSE
    }

    final Kind kind;
    @Nullable final Throwable failure;
    // MASKS, DERIVED
    @Nullable final DvBucketMaskState masks;

    private DvPartEvent(Kind kind, @Nullable Throwable failure, @Nullable DvBucketMaskState masks) {
        this.kind = kind;
        this.failure = failure;
        this.masks = masks;
    }

    static DvPartEvent of(Kind kind) {
        return new DvPartEvent(kind, null, null);
    }

    /** All masks of the part: fetched, or kept by a restored part. */
    static DvPartEvent masks(DvBucketMaskState masks) {
        return new DvPartEvent(Kind.MASKS, null, checkNotNull(masks));
    }

    static DvPartEvent derived(DvBucketMaskState masks) {
        return new DvPartEvent(Kind.DERIVED, null, checkNotNull(masks));
    }

    /** The failure of a request to the bucket's leader, as the part tells them apart. */
    static DvPartEvent of(Throwable e) {
        if (e instanceof InterruptedException) {
            return failed(Kind.INTERRUPTED, e);
        }
        if (ExceptionUtils.findThrowable(e, LakeTableRolledBackException.class).isPresent()) {
            return failed(Kind.ROLLED_BACK, e);
        }
        if (ExceptionUtils.findThrowable(e, PartitionNotExistException.class).isPresent()) {
            return failed(Kind.PARTITION_DROPPED, e);
        }
        if (ExceptionUtils.findThrowable(e, StaleSnapshotException.class).isPresent()) {
            return failed(Kind.VIEW_LOST, e);
        }
        if (ExceptionUtils.findThrowable(e, DeletionVectorsNotReadyException.class).isPresent()) {
            return failed(Kind.NOT_READY, e);
        }
        if (ExceptionUtils.findThrowable(e, InvalidMetadataException.class).isPresent()) {
            return failed(Kind.LEADER_LOST, e);
        }
        return failed(Kind.ERROR, e);
    }

    /** A failure other than the leader's answer about the masks, like a failed lake or log read. */
    static DvPartEvent failed(Throwable e) {
        if (e instanceof InterruptedException) {
            return failed(Kind.INTERRUPTED, e);
        }
        if (ExceptionUtils.findThrowable(e, LakeTableRolledBackException.class).isPresent()) {
            return failed(Kind.ROLLED_BACK, e);
        }
        return failed(Kind.ERROR, e);
    }

    private static DvPartEvent failed(Kind kind, Throwable e) {
        return new DvPartEvent(kind, checkNotNull(e), null);
    }

    @Override
    public String toString() {
        return kind.name();
    }
}
