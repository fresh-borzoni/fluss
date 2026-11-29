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
import org.apache.fluss.client.table.scanner.batch.dv.DvBucketPartReader.ReadStats;
import org.apache.fluss.lake.source.LakeSplit;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.rpc.messages.GetDvSnapshotRequest;
import org.apache.fluss.rpc.messages.GetDvSnapshotResponse;

import org.roaringbitmap.longlong.Roaring64Bitmap;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;

/**
 * Fetches a part's masks of its bucket's view from the leader, by the view's pin id: those of the
 * part's lake files, and the log mask in pages if the part reads the log. Every answer must name
 * the part's view. Counts the time and the requests in the part's {@link ReadStats}.
 */
@Internal
final class DvViewFetcher {

    private final DvBucketPart part;
    private final TableBucket bucket;
    private final DvBucketPartReader.Context context;
    private final ReadStats stats;

    DvViewFetcher(DvBucketPart part, DvBucketPartReader.Context context, ReadStats stats) {
        this.part = part;
        this.bucket = part.getTableBucket();
        this.context = context;
        this.stats = stats;
    }

    /**
     * Fetches the part's masks of its view.
     *
     * @throws org.apache.fluss.exception.StaleSnapshotException if the leader does not keep the
     *     view
     */
    DvBucketMaskState fetch() throws Exception {
        DvView view =
                new DvView(
                        part.getSnapshotId(),
                        part.getSnapshotLogOffset(),
                        part.getMaskLogEndOffset());
        long cut = view.logEndOffset;
        Map<String, byte[]> lakeMasks = new HashMap<>();
        List<String> fileNames = new ArrayList<>();
        List<LakeSplit> lakeSplits = part.getLakeSplits();
        if (lakeSplits != null) {
            for (LakeSplit lakeSplit : lakeSplits) {
                List<String> names = DvLakeCalls.fileNames(lakeSplit);
                if (names == null) {
                    throw new IOException(
                            String.format(
                                    "Lake split %s of %s names no data files, by which its masks"
                                            + " are keyed.",
                                    lakeSplit, part.describe()));
                }
                fileNames.addAll(names);
            }
        }
        if (!fileNames.isEmpty()) {
            GetDvSnapshotResponse response = fetchMasks(() -> request(fileNames));
            view.check(response, "the masks of " + part.describe());
            lakeMasks.putAll(DvBucketMasks.lakeMasksOf(response));
        }
        byte[] logMask = null;
        if (part.readsLog() && view.startOffset < cut) {
            Roaring64Bitmap log = new Roaring64Bitmap();
            // the leader pages the log from offset 0 at the earliest
            for (long from = Math.max(0L, view.startOffset); from < cut; ) {
                long pageFrom = from;
                GetDvSnapshotResponse page =
                        fetchMasks(() -> request(null).setLogDvFromOffset(pageFrom));
                view.check(page, "a log mask page of " + part.describe());
                long to = page.hasLogDvToOffset() ? page.getLogDvToOffset() : cut;
                if (to <= from) {
                    throw new IOException(
                            String.format(
                                    "The log mask page of %s from offset %d ends at %d.",
                                    part.describe(), from, to));
                }
                if (page.hasLogDvBitmap()) {
                    log.or(DvBucketMasks.deserialize(page.getLogDvBitmap(), "the log"));
                }
                from = to;
            }
            logMask = DvBucketMasks.serialize(log);
        }
        return new DvBucketMaskState(view.startOffset, cut, lakeMasks, logMask);
    }

    /**
     * Fetches masks from the bucket's leader, counting the time, including retries, and the
     * requests sent.
     */
    private GetDvSnapshotResponse fetchMasks(Supplier<GetDvSnapshotRequest> request)
            throws Exception {
        long start = System.nanoTime();
        stats.maskFetches++;
        try {
            return context.maskFetcher()
                    .fetch(
                            () -> {
                                stats.maskRpcs++;
                                return request.get();
                            });
        } finally {
            stats.maskFetchNanos += System.nanoTime() - start;
        }
    }

    private GetDvSnapshotRequest request(@Nullable List<String> fileNames) {
        GetDvSnapshotRequest request =
                new GetDvSnapshotRequest()
                        .setTableId(bucket.getTableId())
                        .setBucketId(bucket.getBucket())
                        .setPinId(part.getPinId());
        if (bucket.getPartitionId() != null) {
            request.setPartitionId(bucket.getPartitionId());
        }
        if (fileNames != null) {
            for (String fileName : fileNames) {
                request.addLakeDvFileName(fileName);
            }
        }
        return request;
    }
}
