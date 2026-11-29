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

package org.apache.fluss.server.kv.dv;

import org.apache.fluss.annotation.Internal;

import javax.annotation.Nullable;

import java.util.Collections;
import java.util.List;

import static org.apache.fluss.utils.Preconditions.checkArgument;

/**
 * A union read's request of a bucket's view, by the view's pin id ({@link DerivedDvPinnedCuts}):
 * pin it, fetch parts of it, or release it.
 *
 * <p>A pin or a fetch is answered with the view, the masks of the named lake data files, and the
 * log mask from {@code logFromOffset} on, at most {@code maxLogBytes} of it.
 */
@Internal
public final class DvMaskRequest {

    /** What the request does with the view. */
    public enum Kind {
        /** Pins the view, unless one is pinned under the pin id already. */
        PIN,
        /** Fetches parts of the view, which renews it. It never pins one. */
        FETCH,
        /** Releases the view, if the server keeps it. */
        RELEASE
    }

    private final Kind kind;
    private final long pinId;
    private final List<String> lakeFileNames;
    @Nullable private final Long logFromOffset;
    private final int maxLogBytes;
    private final boolean waitForLatest;

    private DvMaskRequest(
            Kind kind,
            long pinId,
            List<String> lakeFileNames,
            @Nullable Long logFromOffset,
            int maxLogBytes,
            boolean waitForLatest) {
        checkArgument(maxLogBytes > 0, "A log mask page of %s bytes is requested.", maxLogBytes);
        this.kind = kind;
        this.pinId = pinId;
        this.lakeFileNames = lakeFileNames;
        this.logFromOffset = logFromOffset;
        this.maxLogBytes = maxLogBytes;
        this.waitForLatest = waitForLatest;
    }

    /** Pins the view of {@code pinId}, and fetches the named parts of it. */
    public static DvMaskRequest pin(
            long pinId,
            boolean waitForLatest,
            List<String> lakeFileNames,
            @Nullable Long logFromOffset,
            int maxLogBytes) {
        return new DvMaskRequest(
                Kind.PIN, pinId, lakeFileNames, logFromOffset, maxLogBytes, waitForLatest);
    }

    /** Fetches the named parts of the view of {@code pinId}; naming none only renews it. */
    public static DvMaskRequest fetch(
            long pinId, List<String> lakeFileNames, @Nullable Long logFromOffset, int maxLogBytes) {
        return new DvMaskRequest(
                Kind.FETCH, pinId, lakeFileNames, logFromOffset, maxLogBytes, true);
    }

    /** Releases the view of {@code pinId}. */
    public static DvMaskRequest release(long pinId) {
        return new DvMaskRequest(
                Kind.RELEASE,
                pinId,
                Collections.emptyList(),
                null,
                DvPinnedCut.DEFAULT_LOG_PAGE_BYTES,
                true);
    }

    public Kind kind() {
        return kind;
    }

    /** The id the read's planner gave the view. */
    public long pinId() {
        return pinId;
    }

    /**
     * Whether a pin waits for masks up to the high watermark. If not, the leader pins its newest
     * complete view at once (see {@link DerivedDvManager#pin}).
     */
    public boolean waitForLatest() {
        return waitForLatest;
    }

    public List<String> lakeFileNames() {
        return lakeFileNames;
    }

    @Nullable
    public Long logFromOffset() {
        return logFromOffset;
    }

    public int maxLogBytes() {
        return maxLogBytes;
    }

    @Override
    public String toString() {
        return "DvMaskRequest{kind="
                + kind
                + ", pinId="
                + pinId
                + ", lakeFiles="
                + lakeFileNames.size()
                + ", logFrom="
                + logFromOffset
                + ", maxLogBytes="
                + maxLogBytes
                + ", waitForLatest="
                + waitForLatest
                + '}';
    }
}
