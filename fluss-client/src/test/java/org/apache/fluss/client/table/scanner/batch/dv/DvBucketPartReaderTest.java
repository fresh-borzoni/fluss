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

import org.apache.fluss.client.table.scanner.batch.dv.DvBucketPart.ReadMode;
import org.apache.fluss.client.table.scanner.batch.dv.DvTestBucket.FileSplit;
import org.apache.fluss.client.table.scanner.batch.dv.DvTestBucket.Read;
import org.apache.fluss.exception.DeletionVectorsNotReadyException;
import org.apache.fluss.exception.LeaderNotAvailableException;
import org.apache.fluss.exception.PartitionNotExistException;
import org.apache.fluss.lake.source.LakeSplit;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.record.ChangeType;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.rpc.messages.GetDvSnapshotRequest;
import org.apache.fluss.rpc.messages.GetDvSnapshotResponse;
import org.apache.fluss.utils.CloseableIterator;

import org.junit.jupiter.api.Test;
import org.roaringbitmap.longlong.Roaring64Bitmap;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.apache.fluss.client.table.scanner.batch.dv.DvTestBucket.EXACT;
import static org.apache.fluss.client.table.scanner.batch.dv.DvTestBucket.PIN_ID;
import static org.apache.fluss.client.table.scanner.batch.dv.DvTestBucket.SNAPSHOT;
import static org.apache.fluss.client.table.scanner.batch.dv.DvTestBucket.TABLE_ID;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link DvBucketPartReader}. */
class DvBucketPartReaderTest {

    // the rows of the standard bucket as of log end 107, after offset 106 updated key 0
    private static final List<String> AT_107 =
            Arrays.asList("0=late", "1=b", "2=a", "3=a", "5=a", "6=b");

    private final DvTestBucket bucket = new DvTestBucket();
    private final DvTestBucket.MaskServer server = bucket.server;
    private final DvTestBucket.FileLakeSource lake = bucket.lake;
    private final DvTestBucket.FakeLogScanner log = bucket.log;
    private final DvTestBucket.Context context = bucket.context;

    /**
     * A part reads the view the planner pinned up to its log end: it fetches its masks by the
     * view's pin id, names no snapshot, and pins nothing.
     */
    @Test
    void testMaskedReadIsExactAndStopsAtTheViewEnd() throws Exception {
        bucket.standardBucket();
        DvBucketPart part = bucket.bucketPart();
        server.clearRequests();

        Read read = bucket.read(part, Integer.MAX_VALUE);

        assertThat(read.rows).containsExactlyInAnyOrderElementsOf(EXACT);
        assertThat(read.resolved.getReadMode()).isEqualTo(ReadMode.MASKED);
        assertThat(read.resolved.getMaskLogEndOffset()).isEqualTo(106L);
        assertThat(server.requests())
                .isNotEmpty()
                .allSatisfy(
                        request -> {
                            assertThat(request.getPinId()).isEqualTo(PIN_ID);
                            assertThat(request.hasPin()).isFalse();
                            assertThat(request.hasRelease()).isFalse();
                            assertThat(request.hasReadableSnapshotId()).isFalse();
                        });
        assertThat(log.subscribedFrom).isEqualTo(100L);
        // the masked lake files are read with positions; every reader is closed
        assertThat(bucket.lake.readersOpened).hasPositiveValue();
        assertThat(bucket.lake.readersClosed).hasValue(bucket.lake.readersOpened.get());
    }

    /**
     * A part fetches the masks of its lake files in one request and the log mask in pages, each
     * mask once.
     */
    @Test
    void testPagedMasks() throws Exception {
        bucket.standardBucket();
        DvBucketPart part = bucket.bucketPart();
        server.clearRequests();

        Read read = bucket.read(part, Integer.MAX_VALUE);

        assertThat(read.rows).containsExactlyInAnyOrderElementsOf(EXACT);
        List<GetDvSnapshotRequest> requests = server.requests();
        assertThat(requests.get(0).getLakeDvFileNamesList())
                .containsExactly("f0.parquet", "f1.parquet");
        assertThat(requests)
                .filteredOn(GetDvSnapshotRequest::hasLogDvFromOffset)
                .extracting(GetDvSnapshotRequest::getLogDvFromOffset)
                .containsExactly(100L, 102L, 104L);
        assertThat(read.resolved.getMaskState()).isNotNull();
        assertThat(read.resolved.getMaskState().getLakeMasks())
                .containsOnlyKeys("f0.parquet", "f1.parquet");
    }

    /**
     * The parts of a bucket read the masks of its one view while writes move the high watermark.
     * Together they read the bucket as of the view's log end.
     */
    @Test
    void testPartsOfAViewReadItWhileWritesContinue() throws Exception {
        bucket.standardBucket();
        bucket.pinAtTheHighWatermark();
        List<LakeSplit> files = lake.plans.get(SNAPSHOT);
        DvBucketPart group0 = bucket.part(files.subList(0, 1), 0);
        DvBucketPart group1 = bucket.part(files.subList(1, 2), 1);
        DvBucketPart logPart = bucket.part(null, DvBucketPart.BUCKET_LOG);
        assertThat(group0.getMaskLogEndOffset()).isEqualTo(107L);
        server.clearRequests();

        List<String> rows = new ArrayList<>(bucket.read(group0, Integer.MAX_VALUE).rows);
        // keys 3 and 5 of the second group change after the view's log end
        log.append(107, ChangeType.UPDATE_AFTER, 3, "later");
        log.append(108, ChangeType.DELETE, 5, "x");
        rows.addAll(bucket.read(group1, Integer.MAX_VALUE).rows);
        log.append(109, ChangeType.UPDATE_AFTER, 1, "later");
        rows.addAll(bucket.read(logPart, Integer.MAX_VALUE).rows);

        assertThat(rows).containsExactlyInAnyOrderElementsOf(AT_107);
        // the file groups asked for their own files' masks only, the log part for log pages
        assertThat(server.requests())
                .filteredOn(request -> request.getLakeDvFileNamesCount() > 0)
                .extracting(GetDvSnapshotRequest::getLakeDvFileNamesList)
                .containsExactly(
                        Collections.singletonList("f0.parquet"),
                        Collections.singletonList("f1.parquet"));
        assertThat(server.requests())
                .filteredOn(GetDvSnapshotRequest::hasLogDvFromOffset)
                .isNotEmpty();
    }

    /**
     * Parts whose view the leader lost, as on a leader change, derive its masks from the keys and
     * ask the leader nothing more. The derived masks are those the leader served, so with the parts
     * that fetched theirs they read the bucket as of the view's log end.
     */
    @Test
    void testPartsDeriveTheMasksOfALostView() throws Exception {
        bucket.standardBucket();
        bucket.pinAtTheHighWatermark();
        List<LakeSplit> files = lake.plans.get(SNAPSHOT);
        DvBucketPart group0 = bucket.part(files.subList(0, 1), 0);
        DvBucketPart group1 = bucket.part(files.subList(1, 2), 1);
        DvBucketPart logPart = bucket.part(null, DvBucketPart.BUCKET_LOG);
        GetDvSnapshotResponse served = bucket.masksAt(107L);

        Read fetched = bucket.read(group0, Integer.MAX_VALUE);
        assertThat(context.keyReads).isEmpty();
        server.lose(PIN_ID);
        log.append(107, ChangeType.UPDATE_AFTER, 3, "later");
        log.append(108, ChangeType.DELETE, 2, "x");
        List<DvBucketPartReader.ReadStats> ends = new ArrayList<>();
        Read derivedGroup = read(group1, ends);
        Read derivedLog = read(logPart, ends);

        List<String> rows = new ArrayList<>(fetched.rows);
        rows.addAll(derivedGroup.rows);
        rows.addAll(derivedLog.rows);
        assertThat(rows).containsExactlyInAnyOrderElementsOf(AT_107);
        assertThat(context.keyReads).containsExactly("log", "f1.parquet", "log");
        // a lost view is not asked for again
        assertThat(context.sleeps).isEmpty();
        assertThat(derivedGroup.resolved.getReadMode()).isEqualTo(ReadMode.FOLDED);
        DvBucketMaskState group1Masks = derivedGroup.resolved.getMaskState();
        assertThat(group1Masks.getLogStartOffset()).isEqualTo(100L);
        assertThat(group1Masks.getLogEndOffset()).isEqualTo(107L);
        assertThat(bitmapOf(group1Masks.getLakeMasks().get("f1.parquet")))
                .isEqualTo(bitmapOf(DvBucketMasks.lakeMasksOf(served).get("f1.parquet")));
        DvBucketMaskState logMasks = derivedLog.resolved.getMaskState();
        assertThat(bitmapOf(logMasks.getLogMask())).isEqualTo(bitmapOf(served.getLogDvBitmap()));
        assertThat(ends).hasSize(2).allMatch(DvBucketPartReader.ReadStats::isDerived);
    }

    /** A part that cannot derive the masks of its lost view fails rather than read another. */
    @Test
    void testLostViewFailsAPartThatCannotDeriveIt() throws Exception {
        bucket.standardBucket();
        DvBucketPart group0 = bucket.part(lake.plans.get(SNAPSHOT).subList(0, 1), 0);
        server.lose(PIN_ID);
        log.subscribeFails = true;

        assertThatThrownBy(() -> bucket.read(group0, Integer.MAX_VALUE))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("is no longer served")
                .hasMessageContaining("could not derive its masks");
    }

    /** A partition dropped before a whole-bucket part starts has its lake files read unmasked. */
    @Test
    void testDroppedPartitionAtStartReadsTheLakeOnly() throws Exception {
        bucket.standardBucket();
        DvBucketPart part = bucket.bucketPart();
        server.failures.add(new PartitionNotExistException("dropped"));

        Read read = bucket.read(part, Integer.MAX_VALUE);

        assertThat(read.resolved.getReadMode()).isEqualTo(ReadMode.LAKE_ONLY);
        assertThat(read.rows).containsExactlyInAnyOrder("0=a", "1=a", "2=a", "3=a", "4=a", "5=a");
        assertThat(log.subscribedFrom).isNull();
    }

    /**
     * A part of a bucket read in several parts fails when its partition is dropped before it
     * fetched its masks: the other parts may read the bucket's log with masks, which unmasked lake
     * rows would contradict.
     */
    @Test
    void testDroppedPartitionAtStartFailsAPartOfASplitBucket() throws Exception {
        bucket.standardBucket();
        DvBucketPart group0 = bucket.part(lake.plans.get(SNAPSHOT).subList(0, 1), 0);
        server.failures.add(new PartitionNotExistException("dropped"));

        assertThatThrownBy(() -> bucket.read(group0, Integer.MAX_VALUE))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("was dropped while a union read was reading the log");
    }

    /**
     * A lake-only part restored after it emitted rows reports the end of its read once, as any
     * other part does: the read's log line and the engine's metrics.
     */
    @Test
    void testRestoredLakeOnlyPartReportsTheEndOfItsRead() throws Exception {
        bucket.standardBucket();
        DvBucketPart part = bucket.bucketPart();
        server.failures.add(new PartitionNotExistException("dropped"));
        DvBucketPart lakeOnly = bucket.read(part, Integer.MAX_VALUE).resolved;
        assertThat(lakeOnly.getReadMode()).isEqualTo(ReadMode.LAKE_ONLY);
        // restored after the rows of its first lake split
        DvBucketPart started = lakeOnly.atPosition(1, 0, -1L);

        List<DvBucketPartReader.ReadStats> ends = new ArrayList<>();
        Read read = read(started, ends);

        assertThat(read.resolved).isSameAs(started);
        assertThat(read.rows).containsExactlyInAnyOrder("3=a", "4=a", "5=a");
        assertThat(ends).hasSize(1);
    }

    /** The read fails rather than lose rows when the log that masked the lake rows is gone. */
    @Test
    void testPartitionDroppedDuringTheLogFails() throws Exception {
        bucket.standardBucket();
        TableBucket partitioned = new TableBucket(TABLE_ID, 7L, 0);
        log.bucket = partitioned;
        log.dropped = true;
        context.partitionDropped = true;
        server.pin(partitioned, PIN_ID);
        DvBucketPart part =
                DvBucketPart.ofView(
                        partitioned,
                        "p",
                        PIN_ID,
                        SNAPSHOT,
                        100L,
                        106L,
                        lake.plans.get(SNAPSHOT),
                        DvBucketPart.WHOLE_BUCKET);

        assertThatThrownBy(() -> bucket.read(part, Integer.MAX_VALUE))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("was dropped while a union read was reading the log");
    }

    /** A log-only bucket whose partition is gone before any row was read ends without rows. */
    @Test
    void testPartitionDroppedBeforeAnyRowEndsThePart() throws Exception {
        bucket.standardBucket();
        log.subscribeFails = true;
        DvBucketPart logOnly = bucket.part(null, DvBucketPart.WHOLE_BUCKET);

        Read read = bucket.read(logOnly, Integer.MAX_VALUE);

        assertThat(read.rows).isEmpty();
    }

    /**
     * The log part of a bucket read in several parts fails when its partition is dropped before it
     * read a row: the other parts of the bucket return lake rows masked by changes in that log, so
     * ending it without rows would lose the keys those changes wrote.
     */
    @Test
    void testPartitionDroppedBeforeTheLogOfASplitBucketFails() throws Exception {
        bucket.standardBucket();
        TableBucket partitioned = new TableBucket(TABLE_ID, 7L, 0);
        log.bucket = partitioned;
        log.subscribeFails = true;
        context.partitionDropped = true;
        server.pin(partitioned, PIN_ID);
        DvBucketPart logPart =
                DvBucketPart.ofView(
                        partitioned,
                        "p",
                        PIN_ID,
                        SNAPSHOT,
                        100L,
                        106L,
                        null,
                        DvBucketPart.BUCKET_LOG);

        assertThatThrownBy(() -> bucket.read(logPart, Integer.MAX_VALUE))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Partition 'p'")
                .hasMessageContaining("was dropped");
    }

    /**
     * The masks are keyed by data file, so a row of a split of several files that names no file
     * fails the read rather than be returned unmasked next to its newer version.
     */
    @Test
    void testRowNamingNoFileOfASplitOfSeveralFilesFailsTheRead() {
        bucket.standardBucket();
        lake.plan(
                SNAPSHOT,
                new FileSplit(Arrays.asList("f0.parquet", "f1.parquet"), new int[] {0, 1, 2}, "a"));

        assertThatThrownBy(() -> bucket.read(bucket.bucketPart(), Integer.MAX_VALUE))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("does not name its data file");
    }

    /** A part whose leader moved when it starts follows the leader. */
    @Test
    void testInvalidMetadataAtStartIsRetried() throws Exception {
        bucket.standardBucket();
        DvBucketPart part = bucket.bucketPart();
        server.failures.add(new LeaderNotAvailableException("leader moved"));

        Read read = bucket.read(part, Integer.MAX_VALUE);

        assertThat(read.rows).containsExactlyInAnyOrderElementsOf(EXACT);
        assertThat(context.sleeps).hasSize(1);
    }

    /**
     * A part interrupted while it fetches its masks fails, as the engine cancels the read: it does
     * not derive the masks.
     */
    @Test
    void testInterruptedFetchFailsTheRead() {
        bucket.standardBucket();
        DvBucketPart part = bucket.part(lake.plans.get(SNAPSHOT).subList(0, 1), 0);
        server.failures.add(new DeletionVectorsNotReadyException("switching"));
        context.interruptSleeps = true;

        try {
            assertThatThrownBy(() -> bucket.read(part, Integer.MAX_VALUE))
                    .isInstanceOf(IOException.class)
                    .hasRootCauseInstanceOf(InterruptedException.class);
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
        } finally {
            Thread.interrupted();
        }
        assertThat(context.keyReads).isEmpty();
    }

    /** Reads {@code part} to its end and records the measurements of its read. */
    private Read read(DvBucketPart part, List<DvBucketPartReader.ReadStats> ends)
            throws IOException {
        List<String> rows = new ArrayList<>();
        DvBucketPart resolved;
        try (DvBucketPartReader reader = new DvBucketPartReader(part, context)) {
            reader.onReadEnd(ends::add);
            resolved = reader.resolve();
            CloseableIterator<InternalRow> batch;
            while ((batch = reader.pollBatch(Duration.ofMillis(10))) != null) {
                while (batch.hasNext()) {
                    rows.add(DvTestBucket.rowString(batch.next()));
                }
                batch.close();
            }
        }
        return new Read(rows, resolved);
    }

    private static Roaring64Bitmap bitmapOf(byte[] bytes) throws IOException {
        return DvBucketMasks.deserialize(bytes, "a test mask");
    }
}
