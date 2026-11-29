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
import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.client.table.scanner.batch.BatchScanner;
import org.apache.fluss.client.table.scanner.batch.IndexedRowIterator;
import org.apache.fluss.client.table.scanner.batch.LogRowIterator;
import org.apache.fluss.client.table.scanner.batch.dv.DvBucketPart.ReadMode;
import org.apache.fluss.client.table.scanner.log.LogScanner;
import org.apache.fluss.lake.source.LakeSource;
import org.apache.fluss.lake.source.LakeSplit;
import org.apache.fluss.lake.source.RowWithPosResult;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.utils.CloseableIterator;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.Locale;
import java.util.function.Consumer;

import static org.apache.fluss.utils.Preconditions.checkNotNull;

/**
 * Reads a {@link DvBucketPart}: its lake files with the rows the log changed masked, then the log
 * up to the masks' cut without superseded versions, deletes and before-images.
 *
 * <p>The masks of the part's view are fetched from the bucket's leader by the view's pin id. If the
 * leader lost the view, the reader derives the same masks from the keys of the lake files and the
 * log ({@link ReadMode#FOLDED}). A part restored after it emitted rows reads with the masks it
 * kept: masks of another view would emit rows twice or lose them. {@link DvPartMachine} has the
 * states of the read.
 *
 * <p>The reader starts at lake split {@link DvBucketPart#getCurrentLakeSplitIndex()} and log offset
 * {@link DvBucketPart#getNextLogOffset()}. Lake rows come in {@link IndexedRowIterator}s and log
 * rows in {@link LogRowIterator}s, so a caller that restores reads can track its position; it skips
 * the rows of a lake split it read before.
 */
@Internal
public class DvBucketPartReader implements BatchScanner {

    private static final Logger LOG = LoggerFactory.getLogger(DvBucketPartReader.class);

    /** What the reader needs of the engine beyond the part; see {@link DvTableReadContext}. */
    public interface Context {

        TablePath tablePath();

        DvMaskFetcher maskFetcher();

        /** The lake source, projected as the read emits rows. */
        LakeSource<LakeSplit> lakeSource();

        LogScanner createLogScanner();

        /** Reads the primary keys of the bucket, to derive masks without the server. */
        KeyReader keyReader();

        /** Whether the partition was dropped from Fluss. */
        boolean isPartitionDropped(long partitionId);
    }

    /** Reads primary keys of lake rows and log rows, encoded alike. */
    public interface KeyReader {

        /** Reads the keys of a lake split's live rows, with their positions in its files. */
        CloseableIterator<RowWithPosResult> readLakeKeys(LakeSplit lakeSplit) throws IOException;

        /** A scanner of the log that reads the primary keys only. */
        LogScanner createLogScanner();

        /** Encodes the key of a row read by this reader; the bytes are not reused. */
        byte[] encode(InternalRow keyRow);
    }

    private final DvBucketPart part;
    private final TableBucket bucket;
    private final Context context;
    private final DvPartMachine machine;
    private final DvPartResolver resolver;

    @Nullable private DvPartLakeReader lakeReader;
    @Nullable private DvPartLogReader logReader;

    // where the read's time goes, logged at DEBUG when the read ends
    private final ReadStats stats = new ReadStats();
    private boolean readEnded;
    @Nullable private Consumer<ReadStats> onReadEnd;

    public DvBucketPartReader(DvBucketPart part, Context context) {
        this.part = part;
        this.bucket = part.getTableBucket();
        this.context = context;
        this.machine = new DvPartMachine(part, context.tablePath(), stats);
        this.resolver = new DvPartResolver(machine, context, stats);
    }

    /**
     * Resolves how the part is read and fetches its masks if it is read with them. Returns the
     * resolved part, with the masks a caller keeps to restore it once it emitted rows.
     */
    public DvBucketPart resolve() throws IOException {
        DvBucketPart resolved = machine.resolved();
        if (resolved != null) {
            if (!stats.started && machine.state() == DvPartState.READY) {
                // a lake-only part starts READY without resolving: its read starts here, once
                stats.start();
                logReading(resolved);
            }
            return resolved;
        }
        long start = stats.start();
        try {
            resolver.run();
        } finally {
            stats.resolveNanos += System.nanoTime() - start;
        }
        resolved = machine.resolved();
        if (resolved == null) {
            throw failure();
        }
        logReading(resolved);
        return resolved;
    }

    /** Logs how the part is read, once it resolved. */
    private static void logReading(DvBucketPart resolved) {
        LOG.info(
                "Reading {} as {} (snapshot {}, {} lake splits, masks up to log offset {}).",
                resolved.describe(),
                resolved.getReadMode(),
                resolved.getSnapshotId(),
                resolved.lakeSplitCount(),
                resolved.getMaskLogEndOffset());
    }

    /** The failure of a part that failed or was closed, as the reader's calls throw it. */
    private IOException failure() {
        if (machine.state() == DvPartState.CLOSED) {
            throw new IllegalStateException("The reader of " + part.describe() + " is closed.");
        }
        Throwable e = checkNotNull(machine.failure());
        if (e instanceof IOException) {
            return (IOException) e;
        }
        if (e instanceof RuntimeException) {
            throw (RuntimeException) e;
        }
        if (e instanceof Error) {
            throw (Error) e;
        }
        if (e instanceof InterruptedException) {
            Thread.currentThread().interrupt();
            return new IOException("Interrupted while fetching the masks of " + part.describe(), e);
        }
        return new IOException("Failed to fetch the masks of " + part.describe(), e);
    }

    /** Performs the action of the part's state, if it resolves, and applies how it ended. */
    @VisibleForTesting
    void step() {
        if (machine.state().isResolving()) {
            machine.apply(resolver.act());
        }
    }

    /** The state of the part's read. */
    @VisibleForTesting
    DvPartState state() {
        return machine.state();
    }

    /** The states the part's read went through. */
    @VisibleForTesting
    List<DvPartState> history() {
        return machine.history();
    }

    /**
     * Sets what receives the read's measurements once it ends: the reader returned its last rows or
     * was closed.
     */
    public void onReadEnd(Consumer<ReadStats> listener) {
        this.onReadEnd = listener;
    }

    @Nullable
    @Override
    public CloseableIterator<InternalRow> pollBatch(Duration timeout) throws IOException {
        resolve();
        try {
            while (true) {
                switch (machine.state()) {
                    case READY:
                        lakeReader =
                                new DvPartLakeReader(
                                        part, machine.resolved(), machine.masks(), context, stats);
                        machine.apply(DvPartEvent.of(DvPartEvent.Kind.POLL));
                        break;
                    case READING_LAKE:
                        CloseableIterator<InternalRow> lakeRows = checkNotNull(lakeReader).poll();
                        if (lakeRows != null) {
                            machine.returnedRows();
                            return lakeRows;
                        }
                        machine.apply(DvPartEvent.of(DvPartEvent.Kind.LAKE_END));
                        break;
                    case READING_LOG:
                        if (logReader == null) {
                            logReader =
                                    new DvPartLogReader(
                                            part,
                                            machine.resolved(),
                                            machine.masks(),
                                            context,
                                            stats);
                        }
                        // empty while the log has no records yet
                        CloseableIterator<InternalRow> logRows = logReader.poll(timeout);
                        if (logRows != null) {
                            if (logReader.hasReturnedRows()) {
                                machine.returnedRows();
                            }
                            return logRows;
                        }
                        machine.apply(
                                DvPartEvent.of(
                                        logReader.isPartitionDropped()
                                                ? DvPartEvent.Kind.PARTITION_DROPPED
                                                : DvPartEvent.Kind.LOG_END));
                        break;
                    case DONE:
                        readEnded(true);
                        return null;
                    default:
                        throw failure();
                }
            }
        } catch (IOException | RuntimeException e) {
            if (!machine.state().isTerminal()) {
                machine.apply(DvPartEvent.failed(e));
            }
            throw e;
        }
    }

    @Override
    public void close() throws IOException {
        // a read closed before it returned its last rows
        readEnded(false);
        machine.apply(DvPartEvent.of(DvPartEvent.Kind.CLOSE));
        Exception failure = null;
        try {
            if (lakeReader != null) {
                lakeReader.close();
            }
        } catch (Exception e) {
            failure = e;
        }
        try {
            if (logReader != null) {
                logReader.close();
            }
        } catch (Exception e) {
            failure = failure == null ? e : failure;
        }
        if (failure != null) {
            throw new IOException("Failed to close the scanner of " + part.describe(), failure);
        }
    }

    /**
     * Reports the read's measurements, once: when the reader returns its last rows ({@code
     * finished}) or is closed. A reader that never started reports nothing.
     */
    private void readEnded(boolean finished) {
        if (readEnded || !stats.started) {
            return;
        }
        readEnded = true;
        stats.end();
        if (LOG.isDebugEnabled()) {
            logReadEnded(finished);
        }
        if (onReadEnd != null) {
            onReadEnd.accept(stats);
        }
    }

    private void logReadEnded(boolean finished) {
        DvBucketPart resolved = machine.resolved();
        DvBucketMasks masks = machine.masks();
        DvBucketPart current = resolved != null ? resolved : part;
        long logStart;
        long logStop;
        if (masks != null) {
            logStart = masks.logStartOffset();
            logStop = masks.logEndOffset();
        } else {
            logStart = current.getSnapshotLogOffset();
            logStop = current.getMaskLogEndOffset();
        }
        int fileGroup = current.getFileGroup();
        LOG.debug(
                "Read a deletion vector union read part: table={} partition={} bucket={}"
                        + " part={} mode={}"
                        + " snapshot={} log_start={} log_stop={} mask_fetch_ms={} lake_open_ms={}"
                        + " lake_rows_read={} lake_rows_masked={} log_read_ms={} log_records={}"
                        + " log_records_masked={} total_ms={}"
                        + " resolve_ms={} derive_ms={} mask_fetches={} mask_rpcs={}"
                        + " pin_id={} derived={} lake_splits={}"
                        + " log_rows_emitted={} reads_log={} finished={}",
                context.tablePath(),
                bucket.getPartitionId() == null ? "-" : bucket.getPartitionId(),
                bucket.getBucket(),
                fileGroup == DvBucketPart.BUCKET_LOG
                        ? "log"
                        : fileGroup == DvBucketPart.WHOLE_BUCKET ? "all" : "files-" + fileGroup,
                resolved == null ? "UNRESOLVED" : resolved.getReadMode(),
                current.getSnapshotId(),
                logStart,
                logStop,
                ms(stats.maskFetchNanos),
                ms(stats.lakeOpenNanos),
                stats.lakeRowsRead,
                stats.lakeRowsMasked,
                ms(stats.logReadNanos),
                stats.logRecords,
                stats.logRecordsMasked,
                ms(stats.totalNanos),
                ms(stats.resolveNanos),
                ms(stats.deriveNanos),
                stats.maskFetches,
                stats.maskRpcs,
                current.getPinId(),
                stats.derived,
                stats.lakeSplits,
                stats.logRowsEmitted,
                current.readsLog(),
                finished);
    }

    /** Nanoseconds as milliseconds with one decimal. */
    private static String ms(long nanos) {
        return String.format(Locale.ROOT, "%.1f", nanos / 1_000_000.0);
    }

    /**
     * Where the time of a part's read goes, for the log and an engine's metrics. The reader's
     * threads update it one at a time, since an engine iterating a batch on another thread hands it
     * over and back. Read it once the read ended.
     *
     * <ul>
     *   <li>mask fetch: requests for masks and log mask pages, with retries and the leader's waits;
     *   <li>lake open: opening the lake splits, without the mask fetches;
     *   <li>log read: polling the log up to the cut and dropping masked versions;
     *   <li>resolve: fetching or deriving the part's masks, including the fetch time.
     * </ul>
     *
     * <p>Lake rows are not timed: a clock read per row would cost more than it tells.
     */
    public static final class ReadStats {

        // package-private: the reader and its row iterators update them
        boolean started;
        long startNanos;
        long totalNanos;

        long resolveNanos;
        long deriveNanos;
        boolean derived;

        long maskFetchNanos;
        int maskFetches;
        int maskRpcs;

        long lakeOpenNanos;
        int lakeSplits;
        long lakeRowsRead;
        long lakeRowsMasked;

        long logReadNanos;
        long logRecords;
        long logRecordsMasked;
        long logRowsEmitted;

        /** Starts the read on its first call and returns the current time. */
        long start() {
            long now = System.nanoTime();
            if (!started) {
                started = true;
                startNanos = now;
            }
            return now;
        }

        void end() {
            this.totalNanos = System.nanoTime() - startNanos;
        }

        public long totalMs() {
            return totalNanos / 1_000_000;
        }

        public long resolveMs() {
            return resolveNanos / 1_000_000;
        }

        public long maskFetchMs() {
            return maskFetchNanos / 1_000_000;
        }

        public long lakeOpenMs() {
            return lakeOpenNanos / 1_000_000;
        }

        public long lakeRowsRead() {
            return lakeRowsRead;
        }

        public long lakeRowsMasked() {
            return lakeRowsMasked;
        }

        public long logReadMs() {
            return logReadNanos / 1_000_000;
        }

        public long logRecords() {
            return logRecords;
        }

        public long logRecordsMasked() {
            return logRecordsMasked;
        }

        /** Whether the leader lost the part's view, and its masks were derived from the keys. */
        public boolean isDerived() {
            return derived;
        }

        public long deriveMs() {
            return deriveNanos / 1_000_000;
        }
    }
}
