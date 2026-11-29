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

package org.apache.fluss.flink.tiering.committer;

import org.apache.fluss.lake.dv.index.IndexFileIds;
import org.apache.fluss.lake.dv.index.PositionIndexStore;
import org.apache.fluss.lake.dv.index.StagedIndexPart;
import org.apache.fluss.metadata.TableBucket;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

/** What publishing the writers' parts produced. */
final class PublishedParts {

    private static final Comparator<TableBucket> BUCKET_ORDER =
            Comparator.comparingLong(
                            (TableBucket tb) ->
                                    tb.getPartitionId() == null ? -1L : tb.getPartitionId())
                    .thenComparingInt(TableBucket::getBucket);

    final Map<TableBucket, PositionIndexStore.BucketChange> changes = new HashMap<>();
    long keys;
    long deletes;
    // the buckets whose compaction in the round is part of the change
    int compactedBuckets;

    private PublishedParts() {}

    /**
     * Publishes every bucket's staged part under change {@code indexId}, {@code threads} buckets at
     * once, with file ids from {@code fileIds}. A bucket compacted in the round removes the files
     * its compaction replaced.
     */
    static PublishedParts publish(
            PositionIndexStore store,
            long indexId,
            IndexFileIds fileIds,
            Map<TableBucket, StagedIndexPart> parts,
            int threads)
            throws Exception {
        PublishedParts out = new PublishedParts();
        if (parts.isEmpty()) {
            return out;
        }
        List<TableBucket> order = new ArrayList<>(parts.keySet());
        order.sort(BUCKET_ORDER);
        // File ids start above every registered one; a colliding id masks the wrong file.
        int files = 0;
        for (StagedIndexPart part : parts.values()) {
            files += part.files().size();
        }
        int nextId = files == 0 ? 0 : fileIds.allocate(files);
        Map<TableBucket, Map<Integer, Integer>> newIds = new HashMap<>();
        Map<TableBucket, Map<Integer, String>> addedFiles = new HashMap<>();
        for (TableBucket tb : order) {
            Map<Integer, Integer> ids = new HashMap<>();
            Map<Integer, String> added = new HashMap<>();
            for (Map.Entry<Integer, String> f : new TreeMap<>(parts.get(tb).files()).entrySet()) {
                ids.put(f.getKey(), nextId);
                added.put(nextId, f.getValue());
                nextId++;
            }
            newIds.put(tb, ids);
            addedFiles.put(tb, added);
        }
        ExecutorService publishers = Executors.newFixedThreadPool(Math.min(threads, order.size()));
        try {
            Map<TableBucket, Future<PositionIndexStore.BucketPart>> futures = new HashMap<>();
            for (TableBucket tb : order) {
                StagedIndexPart part = parts.get(tb);
                futures.put(
                        tb,
                        publishers.submit(
                                () ->
                                        store.publishStaged(
                                                part.stagingId(),
                                                indexId,
                                                tb,
                                                part.part(),
                                                newIds.get(tb))));
            }
            for (TableBucket tb : order) {
                StagedIndexPart part = parts.get(tb);
                out.changes.put(
                        tb,
                        new PositionIndexStore.BucketChange(
                                join(futures.get(tb)),
                                addedFiles.get(tb),
                                new ArrayList<>(part.removedFiles())));
                out.keys += part.keys();
                out.deletes += part.deletes();
                if (!part.removedFiles().isEmpty()) {
                    out.compactedBuckets++;
                }
            }
        } finally {
            publishers.shutdownNow();
        }
        return out;
    }

    /** The threads that publish the index parts of a round's buckets, buckets in parallel. */
    static final int PUBLISH_THREADS = 8;

    private static <T> T join(Future<T> future) throws Exception {
        try {
            return future.get();
        } catch (ExecutionException e) {
            throw e.getCause() instanceof Exception ? (Exception) e.getCause() : e;
        }
    }
}
