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

package org.apache.fluss.flink.tiering.source;

import org.apache.fluss.client.tiering.DvRoundRequests;
import org.apache.fluss.client.tiering.RoundDeletes;
import org.apache.fluss.client.tiering.TieringLogSplit;
import org.apache.fluss.lake.writer.DeletionVectorPreparer;
import org.apache.fluss.metadata.TableBucket;

import org.roaringbitmap.longlong.LongIterator;
import org.roaringbitmap.longlong.Roaring64Bitmap;

import javax.annotation.Nullable;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.PrimitiveIterator;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;

import static org.apache.fluss.utils.Preconditions.checkNotNull;

/**
 * The delete files of a bucket's planned round in preparation on its tiering reader. The round's
 * deletes are fetched part by part in the background and merged into the lake's preparation as they
 * come, within the reader's {@link RoundDeletesMemory}.
 */
final class RoundDeletesPreparation<WriteResult> {

    private final TableBucket bucket;
    // null if the preparation could not start
    @Nullable private final DeletionVectorPreparer.Preparation<WriteResult> preparation;
    private final RoundDeletesMemory memory;
    // completes once every part of the deletes is merged
    private final CompletableFuture<Void> fetched = new CompletableFuture<>();
    private volatile boolean canceled;
    private volatile Future<?> fetch;

    private RoundDeletesPreparation(
            TableBucket bucket,
            @Nullable DeletionVectorPreparer.Preparation<WriteResult> preparation,
            RoundDeletesMemory memory) {
        this.bucket = bucket;
        this.preparation = preparation;
        this.memory = memory;
    }

    /** Starts fetching the round's deletes and merging them into {@code preparation}. */
    static <WriteResult> RoundDeletesPreparation<WriteResult> start(
            TieringLogSplit split,
            DeletionVectorPreparer.Preparation<WriteResult> preparation,
            DvRoundRequests.Fetcher fetcher,
            RoundDeletesMemory memory,
            ExecutorService fetchers) {
        RoundDeletesPreparation<WriteResult> round =
                new RoundDeletesPreparation<>(split.getTableBucket(), preparation, memory);
        round.fetch = fetchers.submit(() -> round.fetch(split, fetcher));
        return round;
    }

    /** A preparation of the bucket's round that could not start, for the reason given. */
    static <WriteResult> RoundDeletesPreparation<WriteResult> failed(
            TableBucket bucket, Throwable failure, RoundDeletesMemory memory) {
        RoundDeletesPreparation<WriteResult> round =
                new RoundDeletesPreparation<>(bucket, null, memory);
        round.fetched.completeExceptionally(failure);
        return round;
    }

    private void fetch(TieringLogSplit split, DvRoundRequests.Fetcher fetcher) {
        DeletionVectorPreparer.Preparation<WriteResult> preparation =
                checkNotNull(this.preparation);
        try {
            RoundDeletes.fetch(
                    bucket,
                    split.getRoundSnapshotId(),
                    split.getStartingOffset(),
                    split.getStoppingOffset(),
                    fetcher,
                    (dataFile, positions) -> {
                        memory.acquire(this, positions.length, () -> canceled);
                        Roaring64Bitmap bitmap = new Roaring64Bitmap();
                        bitmap.deserialize(ByteBuffer.wrap(positions));
                        preparation.delete(dataFile, iterator(bitmap));
                    });
            fetched.complete(null);
        } catch (Throwable t) {
            memory.release(this);
            // the preparation does not finish, so it discards what it wrote; a cancel did already
            if (!canceled) {
                preparation.close();
            }
            fetched.completeExceptionally(t);
        }
        if (canceled) {
            memory.release(this);
        }
    }

    /**
     * Finishes the preparation with the writer's {@code writeResult} once the deletes are merged,
     * and frees their memory; the returned result has the round's delete files.
     */
    CompletableFuture<WriteResult> finish(WriteResult writeResult, Executor executor) {
        return fetched.thenApplyAsync(
                done -> {
                    DeletionVectorPreparer.Preparation<WriteResult> finishing =
                            checkNotNull(preparation);
                    try {
                        return finishing.finish(writeResult);
                    } catch (IOException e) {
                        // a failed preparation discards what it wrote
                        finishing.close();
                        throw new CompletionException(e);
                    } catch (RuntimeException e) {
                        finishing.close();
                        throw e;
                    } finally {
                        memory.release(this);
                    }
                },
                executor);
    }

    /** Whether the preparation was canceled, as its write result does not go on. */
    boolean canceled() {
        return canceled;
    }

    /** Whether the deletes are fetched or their fetch failed. */
    boolean fetchDone() {
        return fetched.isDone();
    }

    /**
     * Stops the fetch and discards the preparation, with the delete files it wrote, also those of a
     * finished one whose write result does not go on.
     */
    void cancel() {
        canceled = true;
        Future<?> running = fetch;
        if (running != null) {
            running.cancel(true);
        }
        fetched.cancel(false);
        if (preparation != null) {
            preparation.close();
        }
        memory.release(this);
    }

    private static PrimitiveIterator.OfLong iterator(Roaring64Bitmap bitmap) {
        LongIterator it = bitmap.getLongIterator();
        return new PrimitiveIterator.OfLong() {
            @Override
            public boolean hasNext() {
                return it.hasNext();
            }

            @Override
            public long nextLong() {
                return it.next();
            }
        };
    }
}
