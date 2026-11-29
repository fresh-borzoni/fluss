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

import org.apache.fluss.client.admin.DvAdmin;
import org.apache.fluss.client.metadata.LakeIndexHistory;
import org.apache.fluss.client.metadata.LakeSnapshot;
import org.apache.fluss.client.table.scanner.ScanRecord;
import org.apache.fluss.client.table.scanner.log.LogScanner;
import org.apache.fluss.client.table.scanner.log.ScanRecords;
import org.apache.fluss.exception.LogOffsetOutOfRangeException;
import org.apache.fluss.exception.PartitionNotExistException;
import org.apache.fluss.exception.StaleSnapshotException;
import org.apache.fluss.lake.serializer.SimpleVersionedSerializer;
import org.apache.fluss.lake.source.FileChangePlan;
import org.apache.fluss.lake.source.LakeSource;
import org.apache.fluss.lake.source.LakeSplit;
import org.apache.fluss.lake.source.Planner;
import org.apache.fluss.lake.source.RecordReader;
import org.apache.fluss.lake.source.RecordReaders;
import org.apache.fluss.lake.source.RowWithPosResult;
import org.apache.fluss.lake.source.SupportsFileChangePlanning;
import org.apache.fluss.lake.source.SupportsRowPositions;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.predicate.Predicate;
import org.apache.fluss.record.ChangeType;
import org.apache.fluss.record.GenericRecord;
import org.apache.fluss.record.LogRecord;
import org.apache.fluss.row.BinaryString;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.rpc.messages.GetDvSnapshotRequest;
import org.apache.fluss.rpc.messages.GetDvSnapshotResponse;
import org.apache.fluss.utils.CloseableIterator;

import org.roaringbitmap.longlong.Roaring64Bitmap;

import javax.annotation.Nullable;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

/**
 * The bucket the tests of union reads with deletion vectors read: its leader, lake and log, and the
 * reader context over them. Engine tests read it through their split types.
 */
public final class DvTestBucket {

    public static final TablePath TABLE_PATH = TablePath.of("db", "t");
    public static final long TABLE_ID = 1L;
    public static final TableBucket BUCKET = new TableBucket(TABLE_ID, 0);
    public static final long SNAPSHOT = 5L;
    /** The pin id of the views the tests' planner pins. */
    public static final long PIN_ID = 77L;

    /** The rows of the standard bucket up to cut 106. */
    public static final List<String> EXACT =
            Arrays.asList("0=a", "1=b", "2=a", "3=a", "5=a", "6=b");

    public final MaskServer server = new MaskServer();
    public final FileLakeSource lake = new FileLakeSource();
    public final FakeLogScanner log = new FakeLogScanner();
    public final Context context = new Context();

    /**
     * Fills the standard bucket: two lake files of keys 0..5 tiered up to offset 100, and a log
     * tail that updates key 1, deletes key 4, inserts key 6 and updates it again. The leader pins
     * views of log end 106.
     */
    public void standardBucket() {
        lake.plan(
                SNAPSHOT,
                new FileSplit("f0.parquet", new int[] {0, 1, 2}, "a"),
                new FileSplit("f1.parquet", new int[] {3, 4, 5}, "a"));
        log.append(100, ChangeType.UPDATE_BEFORE, 1, "a");
        log.append(101, ChangeType.UPDATE_AFTER, 1, "b");
        log.append(102, ChangeType.DELETE, 4, "a");
        log.append(103, ChangeType.INSERT, 6, "a");
        log.append(104, ChangeType.UPDATE_BEFORE, 6, "a");
        log.append(105, ChangeType.UPDATE_AFTER, 6, "b");
        // written after the view was pinned
        log.append(106, ChangeType.UPDATE_AFTER, 0, "late");
        server.answer = request -> masks(SNAPSHOT, 100, 106);
    }

    /** The part that reads all of the standard bucket through the view {@link #PIN_ID}. */
    public DvBucketPart bucketPart() {
        return part(lake.plans.get(SNAPSHOT), DvBucketPart.WHOLE_BUCKET);
    }

    /**
     * A part of the standard bucket read through the view {@link #PIN_ID}, which the leader pinned:
     * {@code files} and the log ({@link DvBucketPart#WHOLE_BUCKET}), a group of files or the log
     * ({@link DvBucketPart#BUCKET_LOG}).
     */
    public DvBucketPart part(@Nullable List<LakeSplit> files, int fileGroup) {
        GetDvSnapshotResponse view = server.pin(PIN_ID);
        return DvBucketPart.ofView(
                BUCKET,
                null,
                PIN_ID,
                view.getReadableSnapshotId(),
                view.getSnapshotStartOffset(),
                view.getLogEndOffset(),
                files,
                fileGroup);
    }

    /** The view of the standard bucket: keys 1 and 4 changed, offset 103 superseded. */
    public static GetDvSnapshotResponse masks(long snapshotId, long start, long cut) {
        GetDvSnapshotResponse response =
                new GetDvSnapshotResponse()
                        .setReadableSnapshotId(snapshotId)
                        .setLogEndOffset(cut)
                        .setSnapshotStartOffset(start);
        response.addLakeDvEntry()
                .setFilePath("s3://bucket/data/f0.parquet")
                .setDeletedPositionsBitmap(bitmap(1));
        response.addLakeDvEntry().setFilePath("f1.parquet").setDeletedPositionsBitmap(bitmap(1));
        response.setLogDvBitmap(bitmap(103));
        return response;
    }

    /** The requests that pinned a view. */
    public List<GetDvSnapshotRequest> pins() {
        List<GetDvSnapshotRequest> pins = new ArrayList<>();
        for (GetDvSnapshotRequest request : server.requests()) {
            if (request.hasPin() && request.isPin()) {
                pins.add(request);
            }
        }
        return pins;
    }

    /** The rows a reader returns for a part, at most {@code maxRows}, and how it resolved it. */
    public Read read(DvBucketPart part, int maxRows) throws IOException {
        List<String> rows = new ArrayList<>();
        DvBucketPart resolved;
        try (DvBucketPartReader reader = new DvBucketPartReader(part, context)) {
            resolved = reader.resolve();
            CloseableIterator<InternalRow> batch;
            while (rows.size() < maxRows
                    && (batch = reader.pollBatch(Duration.ofMillis(10))) != null) {
                while (rows.size() < maxRows && batch.hasNext()) {
                    rows.add(rowString(batch.next()));
                }
                batch.close();
            }
        }
        return new Read(rows, resolved);
    }

    /** What a reader read of a part. */
    public static final class Read {
        public final List<String> rows;
        public final DvBucketPart resolved;

        Read(List<String> rows, DvBucketPart resolved) {
            this.rows = rows;
            this.resolved = resolved;
        }
    }

    public static String rowString(InternalRow row) {
        return row.getInt(0) + "=" + row.getString(1);
    }

    public static InternalRow row(int key, String value) {
        return GenericRow.of(key, BinaryString.fromString(value));
    }

    public static byte[] bitmap(long... values) {
        Roaring64Bitmap bitmap = new Roaring64Bitmap();
        for (long value : values) {
            bitmap.addLong(value);
        }
        return serialize(bitmap);
    }

    public static byte[] serialize(Roaring64Bitmap bitmap) {
        try (ByteArrayOutputStream bytes = new ByteArrayOutputStream();
                DataOutputStream out = new DataOutputStream(bytes)) {
            bitmap.serialize(out);
            out.flush();
            return bytes.toByteArray();
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    public static Roaring64Bitmap deserialize(byte[] bytes) {
        Roaring64Bitmap bitmap = new Roaring64Bitmap();
        try {
            bitmap.deserialize(new DataInputStream(new ByteArrayInputStream(bytes)));
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
        return bitmap;
    }

    /** The answer of a server holding {@code all}, with log pages of two offsets. */
    public static GetDvSnapshotResponse page(
            GetDvSnapshotResponse all, GetDvSnapshotRequest request) {
        GetDvSnapshotResponse page = new GetDvSnapshotResponse();
        if (!all.hasReadableSnapshotId()) {
            // an answer without a view, as one that tells the read to read the bucket by key
            return page;
        }
        page.setReadableSnapshotId(all.getReadableSnapshotId())
                .setLogEndOffset(all.getLogEndOffset())
                .setSnapshotStartOffset(all.getSnapshotStartOffset());
        for (String name : request.getLakeDvFileNamesList()) {
            for (int i = 0; i < all.getLakeDvEntriesCount(); i++) {
                String path = all.getLakeDvEntryAt(i).getFilePath();
                if (path.endsWith(name)) {
                    page.addLakeDvEntry()
                            .setFilePath(path)
                            .setDeletedPositionsBitmap(
                                    all.getLakeDvEntryAt(i).getDeletedPositionsBitmap());
                }
            }
        }
        if (request.hasLogDvFromOffset()) {
            long from = request.getLogDvFromOffset();
            long to = Math.min(from + 2, all.getLogEndOffset());
            Roaring64Bitmap logMask =
                    all.hasLogDvBitmap()
                            ? deserialize(all.getLogDvBitmap())
                            : new Roaring64Bitmap();
            Roaring64Bitmap range = new Roaring64Bitmap();
            logMask.forEach(
                    offset -> {
                        if (offset >= from && offset < to) {
                            range.addLong(offset);
                        }
                    });
            page.setLogDvBitmap(serialize(range)).setLogDvToOffset(to);
        }
        return page;
    }

    // ------------------------------------------------------------------------------------------

    /**
     * The bucket's leader. A pin under a pin id it keeps no view of pins the view {@link #answer}
     * gives, all its masks; a fetch gets parts of a pinned view, or a stale error for a view it
     * does not keep; a release drops a view. Every answer carries the parts the request asks for.
     * Failures and queued answers come first, in order.
     */
    public static final class MaskServer implements DvAdmin {
        public static final long IDLE_TIMEOUT_MS = 300_000;

        public Function<GetDvSnapshotRequest, GetDvSnapshotResponse> answer;
        private final List<GetDvSnapshotRequest> requests = new ArrayList<>();
        // the views pinned, by bucket and pin id
        private final Map<List<Long>, GetDvSnapshotResponse> views = new HashMap<>();
        public final Deque<Exception> failures = new ArrayDeque<>();
        public final Deque<GetDvSnapshotResponse> answers = new ArrayDeque<>();
        @Nullable public LakeSnapshot readable;

        @Override
        public synchronized CompletableFuture<GetDvSnapshotResponse> getDvSnapshot(
                TablePath tablePath, GetDvSnapshotRequest request) {
            requests.add(request);
            CompletableFuture<GetDvSnapshotResponse> response = new CompletableFuture<>();
            if (!failures.isEmpty()) {
                response.completeExceptionally(failures.poll());
            } else if (!answers.isEmpty()) {
                response.complete(answers.poll());
            } else {
                try {
                    response.complete(handle(request));
                } catch (RuntimeException e) {
                    response.completeExceptionally(
                            e instanceof CompletionException && e.getCause() != null
                                    ? e.getCause()
                                    : e);
                }
            }
            return response;
        }

        private GetDvSnapshotResponse handle(GetDvSnapshotRequest request) {
            long pinId = request.getPinId();
            List<Long> key =
                    Arrays.asList(
                            request.hasPartitionId() ? request.getPartitionId() : -1L,
                            (long) request.getBucketId(),
                            pinId);
            if (request.hasRelease() && request.isRelease()) {
                views.remove(key);
                return new GetDvSnapshotResponse();
            }
            if (request.hasPin() && request.isPin()) {
                GetDvSnapshotResponse view = views.get(key);
                if (view == null) {
                    view = answer.apply(request);
                    views.put(key, view);
                }
                return page(view, request).setViewIdleTimeoutMs(IDLE_TIMEOUT_MS);
            }
            GetDvSnapshotResponse view = views.get(key);
            if (view == null) {
                throw new StaleSnapshotException(
                        String.format("The view %d of a union read is not kept.", pinId));
            }
            return page(view, request);
        }

        /** Pins the view {@code pinId} of the bucket as a planner does, and returns it. */
        public GetDvSnapshotResponse pin(long pinId) {
            return pin(BUCKET, pinId);
        }

        /** Pins the view {@code pinId} of {@code bucket} as a planner does, and returns it. */
        public synchronized GetDvSnapshotResponse pin(TableBucket bucket, long pinId) {
            GetDvSnapshotRequest pin =
                    new GetDvSnapshotRequest()
                            .setTableId(bucket.getTableId())
                            .setBucketId(bucket.getBucket())
                            .setPinId(pinId)
                            .setPin(true);
            if (bucket.getPartitionId() != null) {
                pin.setPartitionId(bucket.getPartitionId());
            }
            return handle(pin);
        }

        /** Drops the views {@code pinId} of every bucket, as an expiry or a leader change does. */
        public synchronized void lose(long pinId) {
            views.keySet().removeIf(key -> key.get(2) == pinId);
        }

        /** The pin ids of the views the leader keeps. */
        public synchronized Set<Long> views() {
            Set<Long> pinIds = new HashSet<>();
            for (List<Long> key : views.keySet()) {
                pinIds.add(key.get(2));
            }
            return pinIds;
        }

        @Override
        public CompletableFuture<LakeIndexHistory> lakeIndexHistory(TablePath tablePath) {
            throw new UnsupportedOperationException();
        }

        @Override
        public CompletableFuture<LakeSnapshot> readableLakeSnapshot(TablePath tablePath) {
            return CompletableFuture.completedFuture(readable);
        }

        /** The requests the leader got, in order. */
        public synchronized List<GetDvSnapshotRequest> requests() {
            return new ArrayList<>(requests);
        }

        public synchronized void clearRequests() {
            requests.clear();
        }
    }

    /**
     * Makes the leader pin views of the standard bucket up to the high watermark of the log when
     * they are pinned.
     */
    public void pinAtTheHighWatermark() {
        server.answer = request -> masksAt(log.highWatermark());
    }

    /** The view of the standard bucket's lake files and its log up to {@code cut}. */
    public GetDvSnapshotResponse masksAt(long cut) {
        Map<Integer, Long> live = new HashMap<>();
        Set<Integer> changed = new HashSet<>();
        Roaring64Bitmap dead = new Roaring64Bitmap();
        for (ScanRecord record : log.records) {
            long offset = record.logOffset();
            if (offset < 100 || offset >= cut) {
                continue;
            }
            ChangeType type = record.getChangeType();
            if (type == ChangeType.UPDATE_BEFORE) {
                continue;
            }
            int key = record.getRow().getInt(0);
            changed.add(key);
            Long previous = live.remove(key);
            if (previous != null) {
                dead.addLong(previous);
            }
            if (type != ChangeType.DELETE) {
                live.put(key, offset);
            }
        }
        GetDvSnapshotResponse response =
                new GetDvSnapshotResponse()
                        .setReadableSnapshotId(SNAPSHOT)
                        .setLogEndOffset(cut)
                        .setSnapshotStartOffset(100);
        for (LakeSplit split : lake.plans.get(SNAPSHOT)) {
            FileSplit file = (FileSplit) split;
            Roaring64Bitmap mask = new Roaring64Bitmap();
            for (int pos = 0; pos < file.keys.length; pos++) {
                if (changed.contains(file.keys[pos])) {
                    mask.addLong(pos);
                }
            }
            response.addLakeDvEntry()
                    .setFilePath(file.fileName)
                    .setDeletedPositionsBitmap(serialize(mask));
        }
        return response.setLogDvBitmap(serialize(dead));
    }

    /** The reader's context over the bucket's leader, lake and log. */
    public final class Context implements DvBucketPartReader.Context {
        public final List<Long> sleeps = new ArrayList<>();
        public final List<String> keyReads = new ArrayList<>();
        public boolean partitionDropped;
        // waits are interrupted, as when the engine cancels the read
        public boolean interruptSleeps;
        // fails reading lake keys
        @Nullable public RuntimeException keyReadFailure;

        @Override
        public TablePath tablePath() {
            return TABLE_PATH;
        }

        @Override
        public DvMaskFetcher maskFetcher() {
            return new DvMaskFetcher(server, TABLE_PATH, this::sleep, 30_000L, true);
        }

        @Override
        public LakeSource<LakeSplit> lakeSource() {
            return lake;
        }

        @Override
        public LogScanner createLogScanner() {
            return log;
        }

        @Override
        public DvBucketPartReader.KeyReader keyReader() {
            return new DvBucketPartReader.KeyReader() {
                @Override
                public CloseableIterator<RowWithPosResult> readLakeKeys(LakeSplit lakeSplit)
                        throws IOException {
                    keyReads.add(((FileSplit) lakeSplit).fileName());
                    if (keyReadFailure != null) {
                        throw keyReadFailure;
                    }
                    return RecordReaders.readWithPos(lake.createRecordReader(() -> lakeSplit));
                }

                @Override
                public LogScanner createLogScanner() {
                    keyReads.add("log");
                    return log;
                }

                @Override
                public byte[] encode(InternalRow keyRow) {
                    return Integer.toString(keyRow.getInt(0)).getBytes(StandardCharsets.UTF_8);
                }
            };
        }

        @Override
        public boolean isPartitionDropped(long partitionId) {
            return partitionDropped;
        }

        private void sleep(long millis) throws InterruptedException {
            sleeps.add(millis);
            if (interruptSleeps) {
                throw new InterruptedException("the read is cancelled");
            }
        }
    }

    /**
     * A lake data file of the bucket: rows of {@code keys} at their positions, of one value. A
     * split of several files names them all, and its rows name no file.
     */
    public static final class FileSplit implements LakeSplit {
        private final int bucket;
        private final String fileName;
        private final List<String> fileNames;
        private final int[] keys;
        private final String value;

        public FileSplit(String fileName, int[] keys, String value) {
            this(BUCKET.getBucket(), fileName, keys, value);
        }

        /** A data file of bucket {@code bucket}. */
        public FileSplit(int bucket, String fileName, int[] keys, String value) {
            this(bucket, Collections.singletonList(fileName), keys, value);
        }

        public FileSplit(List<String> fileNames, int[] keys, String value) {
            this(BUCKET.getBucket(), fileNames, keys, value);
        }

        private FileSplit(int bucket, List<String> fileNames, int[] keys, String value) {
            this.bucket = bucket;
            this.fileName = fileNames.get(0);
            this.fileNames = fileNames;
            this.keys = keys;
            this.value = value;
        }

        @Override
        public int bucket() {
            return bucket;
        }

        @Override
        public List<String> partition() {
            return Collections.emptyList();
        }

        public String fileName() {
            return fileName;
        }

        @Override
        public List<String> fileNames() {
            return fileNames;
        }

        @Override
        public String toString() {
            return fileName;
        }
    }

    /** A lake record reader that reads rows with their positions. */
    private interface PositionReader extends RecordReader, SupportsRowPositions {}

    /** A lake whose files hold rows at their positions. */
    public static final class FileLakeSource
            implements LakeSource<LakeSplit>, SupportsFileChangePlanning<LakeSplit> {
        private static final long serialVersionUID = 1L;

        public final Map<Long, List<LakeSplit>> plans = new HashMap<>();
        // the record readers created and closed
        public final AtomicInteger readersOpened = new AtomicInteger();
        public final AtomicInteger readersClosed = new AtomicInteger();

        public void plan(long snapshotId, LakeSplit... splits) {
            plans.put(snapshotId, Arrays.asList(splits));
        }

        @Override
        public LakeSource<LakeSplit> copy() {
            return this;
        }

        @Override
        public void withProject(int[][] project) {}

        @Override
        public void withLimit(int limit) {}

        @Override
        public FilterPushDownResult withFilters(List<Predicate> predicates) {
            return FilterPushDownResult.of(Collections.emptyList(), predicates);
        }

        @Override
        public Planner<LakeSplit> createPlanner(PlannerContext context) {
            return () -> {
                planned.add(context.snapshotId());
                return plans.getOrDefault(context.snapshotId(), Collections.emptyList());
            };
        }

        @Override
        public RecordReader createRecordReader(ReaderContext<LakeSplit> context) {
            FileSplit split = (FileSplit) context.lakeSplit();
            readersOpened.incrementAndGet();
            return new PositionReader() {
                @Override
                public void close() {
                    readersClosed.incrementAndGet();
                }

                @Override
                public CloseableIterator<LogRecord> read() {
                    List<LogRecord> records = new ArrayList<>();
                    for (int key : split.keys) {
                        records.add(
                                new GenericRecord(
                                        -1, -1, ChangeType.INSERT, row(key, split.value)));
                    }
                    return CloseableIterator.wrap(records.iterator());
                }

                @Override
                public CloseableIterator<RowWithPosResult> readWithPos() {
                    return new CloseableIterator<RowWithPosResult>() {
                        int pos = 0;

                        @Override
                        public boolean hasNext() {
                            return pos < split.keys.length;
                        }

                        @Override
                        public RowWithPosResult next() {
                            RowWithPosResult result =
                                    new RowWithPosResult()
                                            .set(
                                                    row(split.keys[pos], split.value),
                                                    pos,
                                                    split.fileNames.size() == 1
                                                            ? split.fileName
                                                            : null);
                            pos++;
                            return result;
                        }

                        @Override
                        public void close() {}
                    };
                }
            };
        }

        @Override
        public SimpleVersionedSerializer<LakeSplit> getSplitSerializer() {
            return new SimpleVersionedSerializer<LakeSplit>() {
                @Override
                public int getVersion() {
                    return 0;
                }

                @Override
                public byte[] serialize(LakeSplit split) {
                    return ((FileSplit) split).fileName.getBytes(StandardCharsets.UTF_8);
                }

                @Override
                public LakeSplit deserialize(int version, byte[] serialized) {
                    String fileName = new String(serialized, StandardCharsets.UTF_8);
                    for (List<LakeSplit> splits : plans.values()) {
                        for (LakeSplit split : splits) {
                            if (((FileSplit) split).fileName.equals(fileName)) {
                                return split;
                            }
                        }
                    }
                    throw new IllegalArgumentException(fileName);
                }
            };
        }

        // the snapshots planned
        public final List<Long> planned = new ArrayList<>();

        @Nullable
        @Override
        public FileChangePlan<LakeSplit> planFileChanges(
                long baseSnapshotId, @Nullable Long targetSnapshotId) {
            throw new UnsupportedOperationException("union reads plan no file changes");
        }
    }

    /** The bucket's log, polled two records at a time. */
    public static final class FakeLogScanner implements LogScanner {
        public final List<ScanRecord> records = new ArrayList<>();
        public TableBucket bucket = BUCKET;
        @Nullable public Long subscribedFrom;
        // the partition is gone: polls return nothing, as a real scanner's do
        public boolean dropped;
        public boolean subscribeFails;
        private long position = -1;

        public long highWatermark() {
            return records.isEmpty() ? 0 : records.get(records.size() - 1).logOffset() + 1;
        }

        public void append(long offset, ChangeType changeType, int key, String value) {
            records.add(new ScanRecord(offset, offset * 10, changeType, row(key, value)));
        }

        @Override
        public ScanRecords poll(Duration timeout) {
            if (dropped || position < 0) {
                return ScanRecords.EMPTY;
            }
            List<ScanRecord> batch = new ArrayList<>();
            for (ScanRecord record : records) {
                if (record.logOffset() >= position && batch.size() < 2) {
                    batch.add(record);
                }
            }
            if (batch.isEmpty()) {
                return ScanRecords.EMPTY;
            }
            position = batch.get(batch.size() - 1).logOffset() + 1;
            return new ScanRecords(
                    Collections.singletonMap(bucket, batch),
                    Collections.singletonMap(bucket, position));
        }

        @Override
        public void subscribe(int bucket, long offset) {
            if (subscribeFails) {
                throw new PartitionNotExistException("dropped");
            }
            if (offset < 0 && offset != LogScanner.EARLIEST_OFFSET) {
                // as a tablet server answers a fetch below the log start
                throw new LogOffsetOutOfRangeException("Log offset " + offset);
            }
            subscribedFrom = offset;
            position = Math.max(0L, offset);
        }

        @Override
        public void subscribe(long partitionId, int bucket, long offset) {
            subscribe(bucket, offset);
        }

        @Override
        public void unsubscribe(long partitionId, int bucket) {}

        @Override
        public void unsubscribe(int bucket) {}

        @Override
        public void wakeup() {}

        @Override
        public void close() {
            position = -1;
        }
    }
}
