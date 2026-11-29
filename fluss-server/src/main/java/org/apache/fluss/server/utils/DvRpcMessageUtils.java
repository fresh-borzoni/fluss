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

package org.apache.fluss.server.utils;

import org.apache.fluss.exception.InvalidRequestException;
import org.apache.fluss.rpc.messages.GetDvSnapshotRequest;
import org.apache.fluss.rpc.messages.GetDvSnapshotResponse;
import org.apache.fluss.server.kv.dv.DvMaskRequest;
import org.apache.fluss.server.kv.dv.DvPinnedCut;
import org.apache.fluss.server.kv.dv.DvRoundDeletes;
import org.apache.fluss.server.kv.dv.DvRoundMask;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** Utilities for the {@code GetDvSnapshot} requests and responses of deletion vector tables. */
public class DvRpcMessageUtils {

    private DvRpcMessageUtils() {}

    /**
     * The request of a union read's view that a {@link GetDvSnapshotRequest} makes, read off the
     * request before it is handed to another thread. The request was checked ({@link
     * #checkDvSnapshotRequest}).
     */
    public static DvMaskRequest toDvMaskRequest(GetDvSnapshotRequest request) {
        long pinId = request.getPinId();
        if (request.hasRelease() && request.isRelease()) {
            return DvMaskRequest.release(pinId);
        }
        List<String> fileNames = new ArrayList<>(request.getLakeDvFileNamesCount());
        for (int i = 0; i < request.getLakeDvFileNamesCount(); i++) {
            fileNames.add(request.getLakeDvFileNameAt(i));
        }
        Long logFrom = request.hasLogDvFromOffset() ? request.getLogDvFromOffset() : null;
        int maxLogBytes =
                request.hasMaxLogDvBytes()
                        ? request.getMaxLogDvBytes()
                        : DvPinnedCut.DEFAULT_LOG_PAGE_BYTES;
        if (request.hasPin() && request.isPin()) {
            return DvMaskRequest.pin(
                    pinId,
                    !request.hasWaitForLatest() || request.isWaitForLatest(),
                    fileNames,
                    logFrom,
                    maxLogBytes);
        }
        return DvMaskRequest.fetch(pinId, fileNames, logFrom, maxLogBytes);
    }

    /**
     * Builds the {@link GetDvSnapshotResponse} of a union read's pin or fetch: the view, and the
     * masks of the named lake files and of the log from the requested offset on, if any.
     */
    public static GetDvSnapshotResponse buildDvViewResponse(DvPinnedCut view, DvMaskRequest request)
            throws IOException {
        GetDvSnapshotResponse resp =
                new GetDvSnapshotResponse()
                        .setReadableSnapshotId(view.snapshotId())
                        .setLogEndOffset(view.logEndOffset())
                        .setSnapshotStartOffset(view.snapshotStartOffset());
        for (Map.Entry<String, byte[]> entry :
                view.lakeMasksOf(request.lakeFileNames()).entrySet()) {
            resp.addLakeDvEntry()
                    .setFilePath(entry.getKey())
                    .setDeletedPositionsBitmap(entry.getValue());
        }
        if (request.logFromOffset() != null) {
            long from = request.logFromOffset();
            DvPinnedCut.checkLogPageStart(from, view.snapshotStartOffset(), view.logEndOffset());
            DvPinnedCut.LogPage page = view.logPage(from, request.maxLogBytes());
            resp.setLogDvToOffset(page.to());
            if (page.bitmap() != null) {
                resp.setLogDvBitmap(page.bitmap());
            }
        }
        return resp;
    }

    /**
     * Checks that a {@link GetDvSnapshotRequest} is of one kind: a union read's pin, fetch or
     * release of a view, or one for a part of a tiering round's deletes or log mask, which starts
     * at or before the round's end. A request of a union read sets no field of a round, and the
     * other way round.
     */
    public static void checkDvSnapshotRequest(GetDvSnapshotRequest request) {
        if (!request.hasTableId() || !request.hasBucketId()) {
            throw new InvalidRequestException(
                    "A GetDvSnapshot request must set table_id and bucket_id.");
        }
        if (!request.hasRoundEndOffset()) {
            if (request.hasRoundFromOffset() || request.hasRoundLogMask()) {
                throw new InvalidRequestException(
                        "A request sets round_from_offset or round_log_mask without"
                                + " round_end_offset.");
            }
            checkUnionReadRequest(request);
            return;
        }
        if (!request.hasReadableSnapshotId()) {
            throw new InvalidRequestException(
                    "A request for a tiering round must set readable_snapshot_id.");
        }
        if (request.hasPinId()
                || request.hasPin()
                || request.hasRelease()
                || request.getLakeDvFileNamesCount() > 0
                || request.hasLogDvFromOffset()
                || request.hasMaxLogDvBytes()
                || request.hasWaitForLatest()) {
            throw new InvalidRequestException(
                    "A request for a tiering round sets fields of a union read.");
        }
        long end = request.getRoundEndOffset();
        long from = request.hasRoundFromOffset() ? request.getRoundFromOffset() : 0;
        if (end < 0 || from < 0 || from > end) {
            throw new InvalidRequestException(
                    String.format(
                            "A part of a tiering round ending at offset %d is requested from offset"
                                    + " %d.",
                            end, from));
        }
    }

    /**
     * Checks a union read's request: it names a view (pin_id) and no lake snapshot, does at most
     * one of pin and release, a release asks for no masks, and only a pin says whether it waits.
     */
    private static void checkUnionReadRequest(GetDvSnapshotRequest request) {
        if (!request.hasPinId()) {
            throw new InvalidRequestException(
                    "A request of a union read must set pin_id, and one of a tiering round"
                            + " round_end_offset.");
        }
        if (request.hasReadableSnapshotId()) {
            throw new InvalidRequestException(
                    "A request of a union read sets readable_snapshot_id; the leader picks the"
                            + " snapshot of its view.");
        }
        boolean pin = request.hasPin() && request.isPin();
        boolean release = request.hasRelease() && request.isRelease();
        if (pin && release) {
            throw new InvalidRequestException("A request both pins and releases a view.");
        }
        if (!pin && request.hasWaitForLatest()) {
            throw new InvalidRequestException(
                    "A request sets wait_for_latest without pinning a view.");
        }
        if (release
                && (request.getLakeDvFileNamesCount() > 0
                        || request.hasLogDvFromOffset()
                        || request.hasMaxLogDvBytes())) {
            throw new InvalidRequestException("A request releases a view and asks for its masks.");
        }
        if (request.hasMaxLogDvBytes() && request.getMaxLogDvBytes() <= 0) {
            throw new InvalidRequestException(
                    String.format(
                            "A log mask page of %d bytes is requested.",
                            request.getMaxLogDvBytes()));
        }
    }

    /** Builds the answer to a request for a part of a tiering round's deletes. */
    public static GetDvSnapshotResponse buildDvRoundDeletesResponse(DvRoundDeletes part) {
        GetDvSnapshotResponse resp =
                new GetDvSnapshotResponse().setSnapshotStartOffset(part.startOffset());
        for (Map.Entry<String, byte[]> entry : part.deletes().entrySet()) {
            resp.addLakeDvEntry()
                    .setFilePath(entry.getKey())
                    .setDeletedPositionsBitmap(entry.getValue());
        }
        return resp.setRoundNextOffset(part.nextOffset());
    }

    /** Builds the answer to a request for a part of a tiering round's log mask. */
    public static GetDvSnapshotResponse buildDvRoundMaskResponse(DvRoundMask part) {
        GetDvSnapshotResponse resp =
                new GetDvSnapshotResponse()
                        .setSnapshotStartOffset(part.startOffset())
                        .setRoundNextOffset(part.nextOffset())
                        .setRoundChanges(part.changes())
                        .setRoundChangesWithInserts(part.changesWithInserts());
        if (part.bitmap() != null) {
            resp.setLogDvBitmap(part.bitmap());
        }
        return resp;
    }
}
