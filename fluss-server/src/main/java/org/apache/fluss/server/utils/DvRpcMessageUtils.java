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
import org.apache.fluss.exception.StaleSnapshotException;
import org.apache.fluss.rpc.messages.GetDvSnapshotRequest;
import org.apache.fluss.rpc.messages.GetDvSnapshotResponse;
import org.apache.fluss.server.kv.dv.DvMaskRequest;
import org.apache.fluss.server.kv.dv.DvPinnedCut;
import org.apache.fluss.server.kv.dv.DvRoundDeletes;
import org.apache.fluss.server.kv.dv.DvRoundEnd;
import org.apache.fluss.server.kv.dv.DvRoundMask;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** Utilities for the {@code GetDvSnapshot} requests and responses of deletion vector tables. */
public class DvRpcMessageUtils {

    private DvRpcMessageUtils() {}

    /**
     * The masks a union read's {@link GetDvSnapshotRequest} asks for, read off the request before
     * it is handed to another thread.
     */
    public static DvMaskRequest toDvMaskRequest(GetDvSnapshotRequest request) {
        if (request.hasMaxLogDvBytes() && request.getMaxLogDvBytes() <= 0) {
            throw new InvalidRequestException(
                    String.format(
                            "A log mask page of %d bytes is requested.",
                            request.getMaxLogDvBytes()));
        }
        List<String> fileNames = new ArrayList<>(request.getLakeDvFileNamesCount());
        for (int i = 0; i < request.getLakeDvFileNamesCount(); i++) {
            fileNames.add(request.getLakeDvFileNameAt(i));
        }
        return new DvMaskRequest(
                request.hasLogEndOffset() ? request.getLogEndOffset() : null,
                fileNames,
                request.hasLogDvFromOffset() ? request.getLogDvFromOffset() : null,
                request.hasMaxLogDvBytes()
                        ? request.getMaxLogDvBytes()
                        : DvPinnedCut.DEFAULT_LOG_PAGE_BYTES,
                !request.hasWaitForCatchUp() || request.isWaitForCatchUp(),
                request.hasPinRequestId() ? request.getPinRequestId() : null);
    }

    /**
     * Builds the {@link GetDvSnapshotResponse} of a union read: the cut, and the masks of the named
     * lake files and of the log from the requested offset on, if any.
     */
    public static GetDvSnapshotResponse buildDvCutResponse(DvPinnedCut cut, DvMaskRequest request)
            throws IOException {
        GetDvSnapshotResponse resp =
                new GetDvSnapshotResponse()
                        .setLogEndOffset(cut.logEndOffset())
                        .setSnapshotStartOffset(cut.snapshotStartOffset());
        if (cut.lakeSnapshotIdentity() != null) {
            resp.setLakeSnapshotIdentity(cut.lakeSnapshotIdentity());
        }
        for (Map.Entry<String, byte[]> entry :
                cut.lakeMasksOf(request.lakeFileNames()).entrySet()) {
            resp.addLakeDvEntry()
                    .setFilePath(entry.getKey())
                    .setDeletedPositionsBitmap(entry.getValue());
        }
        if (request.logFromOffset() != null) {
            long from = request.logFromOffset();
            if (from < 0 || from > cut.logEndOffset()) {
                throw new InvalidRequestException(
                        String.format(
                                "The log mask is requested from offset %d, outside [0, %d].",
                                from, cut.logEndOffset()));
            }
            DvPinnedCut.LogPage page = cut.logPage(from, request.maxLogBytes());
            resp.setLogDvToOffset(page.to());
            if (page.bitmap() != null) {
                resp.setLogDvBitmap(page.bitmap());
            }
        }
        return resp;
    }

    /**
     * Checks that a {@link GetDvSnapshotRequest} is of one kind: a union read's; the plan of a
     * tiering round, from a valid offset with positive caps; or one for a part of a tiering round's
     * deletes or log mask, which starts at or before the round's end. A request for a round sets
     * none of a union read's fields.
     */
    public static void checkDvSnapshotRequest(GetDvSnapshotRequest request) {
        boolean plan = request.hasRoundStartOffset();
        boolean part = request.hasRoundEndOffset();
        if (!plan && (request.hasRoundMaxRecords() || request.hasRoundMaxBytes())) {
            throw new InvalidRequestException(
                    "A request sets round_max_records or round_max_bytes without"
                            + " round_start_offset.");
        }
        if (!part && (request.hasRoundFromOffset() || request.hasRoundLogMask())) {
            throw new InvalidRequestException(
                    "A request sets round_from_offset or round_log_mask without round_end_offset.");
        }
        if (!plan && !part) {
            return;
        }
        if (request.hasLogEndOffset()
                || request.getLakeDvFileNamesCount() > 0
                || request.hasLogDvFromOffset()
                || request.hasMaxLogDvBytes()
                || request.hasWaitForCatchUp()
                || request.hasPinRequestId()) {
            throw new InvalidRequestException(
                    "A request for a tiering round sets fields of a union read.");
        }
        if (plan) {
            if (part) {
                throw new InvalidRequestException(
                        "A request plans a tiering round and asks for a part of one.");
            }
            long start = request.getRoundStartOffset();
            if (start < 0
                    || !request.hasRoundMaxRecords()
                    || request.getRoundMaxRecords() <= 0
                    || !request.hasRoundMaxBytes()
                    || request.getRoundMaxBytes() <= 0) {
                throw new InvalidRequestException(
                        String.format(
                                "A tiering round is planned from offset %d with at most %s records"
                                        + " and %s bytes.",
                                start,
                                request.hasRoundMaxRecords() ? request.getRoundMaxRecords() : null,
                                request.hasRoundMaxBytes() ? request.getRoundMaxBytes() : null));
            }
            return;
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

    /** Builds the answer to the plan of a tiering round. */
    public static GetDvSnapshotResponse buildDvRoundEndResponse(DvRoundEnd end) {
        return new GetDvSnapshotResponse()
                .setRoundEndOffset(end.endOffset())
                .setRoundCapped(end.capped());
    }

    /**
     * Builds the answer to a read that does not wait for catch-ups whose bucket's leader covers
     * another snapshot than the requested one.
     */
    public static GetDvSnapshotResponse buildDvCoveredSnapshotResponse(StaleSnapshotException e) {
        GetDvSnapshotResponse response =
                new GetDvSnapshotResponse()
                        .setCoveredSnapshotId(e.getCurrentSnapshotId())
                        .setBehind(e.isBehind());
        if (e.getCurrentStartOffset() >= 0) {
            response.setSnapshotStartOffset(e.getCurrentStartOffset());
        }
        return response;
    }

    /**
     * Builds the answer to a read that does not wait for catch-ups whose bucket's leader has no
     * masks to serve yet: the reader reads the bucket by key up to {@code cut}.
     */
    public static GetDvSnapshotResponse buildDvFoldResponse(long cut) {
        return new GetDvSnapshotResponse().setFoldCut(cut);
    }
}
