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

import org.apache.fluss.client.Connection;
import org.apache.fluss.client.ConnectionFactory;
import org.apache.fluss.client.tiering.TableBucketWriteResult;
import org.apache.fluss.client.tiering.TieringRowPosSplit;
import org.apache.fluss.flink.tiering.TestingLakeTieringFactory;
import org.apache.fluss.flink.tiering.TestingWriteResult;
import org.apache.fluss.flink.tiering.source.metrics.TieringMetrics;
import org.apache.fluss.flink.tiering.source.split.FlinkTieringSplit;
import org.apache.fluss.flink.utils.FlinkTestBase;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.lake.dv.FilePos;
import org.apache.fluss.lake.dv.index.PositionIndexStore;
import org.apache.fluss.lake.dv.index.SpillingPositionSorter;
import org.apache.fluss.lake.serializer.SimpleVersionedSerializer;
import org.apache.fluss.lake.source.LakeSource;
import org.apache.fluss.lake.source.LakeSplit;
import org.apache.fluss.lake.source.Planner;
import org.apache.fluss.lake.source.RecordReader;
import org.apache.fluss.lake.source.RowPosResult;
import org.apache.fluss.lake.source.RowWithPosResult;
import org.apache.fluss.lake.source.SupportsRowPositions;
import org.apache.fluss.lake.writer.DeletionVectorPreparer;
import org.apache.fluss.lake.writer.SupportsDeletionVectorTiering;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.predicate.Predicate;
import org.apache.fluss.record.LogRecord;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.encode.KeyEncoder;
import org.apache.fluss.utils.CloseableIterator;

import io.github.fluss_contrib.rocksdb.Options;
import io.github.fluss_contrib.rocksdb.ReadOptions;
import io.github.fluss_contrib.rocksdb.RocksDB;
import io.github.fluss_contrib.rocksdb.SstFileReader;
import io.github.fluss_contrib.rocksdb.SstFileReaderIterator;
import org.apache.flink.connector.base.source.reader.RecordsWithSplitIds;
import org.apache.flink.connector.base.source.reader.splitreader.SplitsAddition;
import org.apache.flink.metrics.testutils.MetricListener;
import org.apache.flink.runtime.metrics.groups.InternalSourceReaderMetricGroup;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests the re-index of a bucket's rewritten lake files on a {@link TieringSplitReader}: one split
 * holds all files of the bucket, and one reader sorts all their keys within bounded memory.
 */
class TieringSplitReaderReindexTest extends FlinkTestBase {

    // more rows than the reader's sorter buffers, so it spills sorted runs and merges them
    private static final int LARGE_BUCKET_ROWS = SpillingPositionSorter.DEFAULT_MAX_BUFFERED + 1000;

    private static final TableDescriptor ONE_BUCKET_PK_TABLE =
            TableDescriptor.builder()
                    .schema(DEFAULT_PK_TABLE_SCHEMA)
                    .distributedBy(1, "id")
                    .build();

    @TempDir Path tempDir;

    /** Every row's key is indexed once, in key order, at its file and position. */
    @Test
    void testLargeBucketIsIndexedByOneReader() throws Exception {
        TablePath tablePath = TablePath.of("fluss", "reindex_large_bucket");
        TableBucket bucket = new TableBucket(createTable(tablePath, ONE_BUCKET_PK_TABLE), 0);
        // three files of interleaved keys: file f holds the keys k with k % 3 == f
        List<FakeFile> files = new ArrayList<>();
        for (int f = 0; f < 3; f++) {
            files.add(new FakeFile("f" + f + ".parquet", f, 3, LARGE_BUCKET_ROWS / 3));
        }

        RowPosResult result = reindex(tablePath, bucket, 1L, files, 10, 11, 12);

        assertThat(result.isFailed()).as("%s", result.getFailure()).isFalse();
        assertThat(result.getChangeId()).isEqualTo(1L);
        assertThat(result.getNewFileDictEntries())
                .containsEntry(10, "f0.parquet")
                .containsEntry(11, "f1.parquet")
                .containsEntry(12, "f2.parquet")
                .hasSize(3);
        List<Map.Entry<byte[], FilePos>> indexed = readSsts(result);
        assertThat(indexed).hasSize(LARGE_BUCKET_ROWS);
        for (int i = 1; i < indexed.size(); i++) {
            assertThat(compareUnsigned(indexed.get(i - 1).getKey(), indexed.get(i).getKey()))
                    .isNegative();
        }
        KeyEncoder keyEncoder = keyEncoder(tablePath);
        Map<ByteBuffer, FilePos> positions = new HashMap<>();
        for (Map.Entry<byte[], FilePos> entry : indexed) {
            positions.put(ByteBuffer.wrap(entry.getKey()), entry.getValue());
        }
        for (int key : new int[] {0, 1, 2, 3, 1000, LARGE_BUCKET_ROWS - 1}) {
            assertThat(positions.get(ByteBuffer.wrap(keyEncoder.encodeKey(GenericRow.of(key)))))
                    .as("key %s", key)
                    .isEqualTo(new FilePos(10 + key % 3, key / 3));
        }
    }

    /**
     * Two live rows of one key in a bucket's files fail the bucket's re-index, naming both rows,
     * also when the sorter has spilled the first one in an earlier run.
     */
    @Test
    void testTwoLiveRowsOfOneKeyFailTheReindex() throws Exception {
        TablePath tablePath = TablePath.of("fluss", "reindex_duplicate_key");
        TableBucket bucket = new TableBucket(createTable(tablePath, ONE_BUCKET_PK_TABLE), 0);
        int half = LARGE_BUCKET_ROWS / 2;
        List<FakeFile> files =
                Arrays.asList(
                        new FakeFile("a.parquet", 0, 1, half),
                        // key 7 again, at position `half` of b.parquet
                        new FakeFile("b.parquet", half, 1, half, 7));

        RowPosResult result = reindex(tablePath, bucket, 2L, files, 0, 1);

        assertThat(result.isFailed()).isTrue();
        assertThat(result.getChangeId()).isEqualTo(2L);
        assertThat(result.getFailure())
                .contains("two live rows of one key")
                .contains("a.parquet at 7")
                .contains("b.parquet at " + half);
    }

    /** A failed-over reader writes the same SSTs again, so the committer takes either result. */
    @Test
    void testReindexOfABucketIsRepeatable() throws Exception {
        TablePath tablePath = TablePath.of("fluss", "reindex_repeated");
        TableBucket bucket = new TableBucket(createTable(tablePath, ONE_BUCKET_PK_TABLE), 0);
        List<FakeFile> files =
                Arrays.asList(
                        new FakeFile("a.parquet", 0, 2, 1000),
                        new FakeFile("b.parquet", 1, 2, 1000));

        RowPosResult first = reindex(tablePath, bucket, 3L, files, 0, 1);
        List<Map.Entry<byte[], FilePos>> firstIndexed = readSsts(first);
        RowPosResult second = reindex(tablePath, bucket, 3L, files, 0, 1);

        assertThat(second.isFailed()).isFalse();
        assertThat(second.getSstMetas())
                .extracting(RowPosResult.SstMeta::getFileName)
                .containsExactlyElementsOf(
                        first.getSstMetas().stream()
                                .map(RowPosResult.SstMeta::getFileName)
                                .collect(Collectors.toList()));
        List<Map.Entry<byte[], FilePos>> secondIndexed = readSsts(second);
        assertThat(secondIndexed).hasSize(2000).hasSameSizeAs(firstIndexed);
        for (int i = 0; i < secondIndexed.size(); i++) {
            assertThat(secondIndexed.get(i).getKey()).isEqualTo(firstIndexed.get(i).getKey());
            assertThat(secondIndexed.get(i).getValue()).isEqualTo(firstIndexed.get(i).getValue());
        }
    }

    /** Stores the re-index plan of the files and has a reader index the bucket's split. */
    private RowPosResult reindex(
            TablePath tablePath,
            TableBucket bucket,
            long changeId,
            List<FakeFile> files,
            int... fileIds)
            throws Exception {
        FakeFileSerializer serializer = new FakeFileSerializer();
        List<byte[]> serialized = new ArrayList<>();
        for (FakeFile file : files) {
            serialized.add(serializer.serialize(file));
        }
        String lakeDir = tempDir.resolve("lake").toUri().toString();
        String reference =
                PositionIndexStore.forTable(new FsPath(lakeDir), null)
                        .writeReindexPlan(changeId, 0, serializer.getVersion(), serialized);
        TieringRowPosSplit split =
                new TieringRowPosSplit(
                        tablePath, bucket, null, fileIds, reference, 0, 1, changeId, lakeDir);
        try (Connection connection =
                        ConnectionFactory.createConnection(
                                FLUSS_CLUSTER_EXTENSION.getClientConfig());
                TieringSplitReader<TestingWriteResult> reader =
                        new TieringSplitReader<>(
                                connection,
                                new ReindexingLakeTieringFactory(),
                                Thread.currentThread().getContextClassLoader(),
                                new TieringMetrics(
                                        InternalSourceReaderMetricGroup.mock(
                                                new MetricListener().getMetricGroup())))) {
            reader.handleSplitsChanges(
                    new SplitsAddition<>(Collections.singletonList(new FlinkTieringSplit(split))));
            RecordsWithSplitIds<TableBucketWriteResult<TestingWriteResult>> fetched =
                    reader.fetch();
            assertThat(fetched.finishedSplits()).containsExactly(split.splitId());
            assertThat(fetched.nextSplit()).isEqualTo(split.splitId());
            TableBucketWriteResult<TestingWriteResult> result = fetched.nextRecordFromSplit();
            assertThat(result.tableBucket()).isEqualTo(bucket);
            return result.getRowPosResult();
        }
    }

    /** The entries of the result's SSTs, in the order of the SSTs and their keys. */
    private List<Map.Entry<byte[], FilePos>> readSsts(RowPosResult result) throws Exception {
        RocksDB.loadLibrary();
        List<Map.Entry<byte[], FilePos>> entries = new ArrayList<>();
        for (RowPosResult.SstMeta sst : result.getSstMetas()) {
            Path file = findFile(sst.getFileName());
            try (Options options = new Options();
                    ReadOptions readOptions = new ReadOptions();
                    SstFileReader reader = new SstFileReader(options)) {
                reader.open(file.toString());
                try (SstFileReaderIterator it = reader.newIterator(readOptions)) {
                    for (it.seekToFirst(); it.isValid(); it.next()) {
                        entries.add(
                                new AbstractMap.SimpleImmutableEntry<>(
                                        it.key(), FilePos.decode(it.value())));
                    }
                    it.status();
                }
            }
        }
        return entries;
    }

    private Path findFile(String name) throws IOException {
        try (Stream<Path> files = Files.walk(tempDir.resolve("lake"))) {
            return files.filter(path -> path.getFileName().toString().equals(name))
                    .findFirst()
                    .orElseThrow(() -> new NoSuchElementException(name));
        }
    }

    private KeyEncoder keyEncoder(TablePath tablePath) throws Exception {
        TableInfo tableInfo = admin.getTableInfo(tablePath).get();
        return KeyEncoder.ofPrimaryKeyEncoder(
                tableInfo.getRowType().project(new int[] {0}),
                tableInfo.getPhysicalPrimaryKeys(),
                tableInfo.getTableConfig(),
                tableInfo.isDefaultBucketKey());
    }

    private static int compareUnsigned(byte[] a, byte[] b) {
        for (int i = 0; i < Math.min(a.length, b.length); i++) {
            int c = Integer.compare(a[i] & 0xff, b[i] & 0xff);
            if (c != 0) {
                return c;
            }
        }
        return Integer.compare(a.length, b.length);
    }

    /**
     * A lake data file of bucket 0 whose rows have the keys {@code from, from + step, ...}, {@code
     * count} of them, then the extra keys, at positions 0, 1, ...
     */
    private static final class FakeFile implements LakeSplit {
        private final String name;
        private final int from;
        private final int step;
        private final int count;
        private final int[] extraKeys;

        private FakeFile(String name, int from, int step, int count, int... extraKeys) {
            this.name = name;
            this.from = from;
            this.step = step;
            this.count = count;
            this.extraKeys = extraKeys;
        }

        private int key(int position) {
            return position < count ? from + position * step : extraKeys[position - count];
        }

        private int rows() {
            return count + extraKeys.length;
        }

        @Override
        public int bucket() {
            return 0;
        }

        @Override
        public List<String> partition() {
            return Collections.emptyList();
        }

        @Override
        public List<String> fileNames() {
            return Collections.singletonList(name);
        }
    }

    private static final class FakeFileSerializer implements SimpleVersionedSerializer<FakeFile> {
        @Override
        public int getVersion() {
            return 1;
        }

        @Override
        public byte[] serialize(FakeFile file) {
            byte[] name = file.name.getBytes(StandardCharsets.UTF_8);
            ByteBuffer out = ByteBuffer.allocate(20 + name.length + 4 * file.extraKeys.length);
            out.putInt(name.length).put(name).putInt(file.from).putInt(file.step);
            out.putInt(file.count).putInt(file.extraKeys.length);
            for (int key : file.extraKeys) {
                out.putInt(key);
            }
            return out.array();
        }

        @Override
        public FakeFile deserialize(int version, byte[] serialized) {
            ByteBuffer in = ByteBuffer.wrap(serialized);
            byte[] name = new byte[in.getInt()];
            in.get(name);
            int from = in.getInt();
            int step = in.getInt();
            int count = in.getInt();
            int[] extraKeys = new int[in.getInt()];
            for (int i = 0; i < extraKeys.length; i++) {
                extraKeys[i] = in.getInt();
            }
            return new FakeFile(
                    new String(name, StandardCharsets.UTF_8), from, step, count, extraKeys);
        }
    }

    /** Reads the primary key of each row of a {@link FakeFile} with its position. */
    private static final class FakeFileReader implements RecordReader, SupportsRowPositions {
        private final FakeFile file;

        private FakeFileReader(FakeFile file) {
            this.file = file;
        }

        @Override
        public CloseableIterator<LogRecord> read() {
            throw new UnsupportedOperationException();
        }

        @Override
        public CloseableIterator<RowWithPosResult> readWithPos() {
            return new CloseableIterator<RowWithPosResult>() {
                private final RowWithPosResult result = new RowWithPosResult();
                private int position;

                @Override
                public boolean hasNext() {
                    return position < file.rows();
                }

                @Override
                public RowWithPosResult next() {
                    int key = file.key(position);
                    return result.set(GenericRow.of(key), position++, file.name);
                }

                @Override
                public void close() {}
            };
        }
    }

    private static final class FakeLakeSource implements LakeSource<FakeFile> {
        @Override
        public void withProject(int[][] project) {
            // the rows have the primary key column only
            assertThat(project).isDeepEqualTo(new int[][] {{0}});
        }

        @Override
        public void withLimit(int limit) {
            throw new UnsupportedOperationException();
        }

        @Override
        public FilterPushDownResult withFilters(List<Predicate> predicates) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Planner<FakeFile> createPlanner(PlannerContext context) {
            throw new UnsupportedOperationException();
        }

        @Override
        public RecordReader createRecordReader(ReaderContext<FakeFile> context) {
            return new FakeFileReader(context.lakeSplit());
        }

        @Override
        public SimpleVersionedSerializer<FakeFile> getSplitSerializer() {
            return new FakeFileSerializer();
        }

        @Override
        public LakeSource<FakeFile> copy() {
            return this;
        }
    }

    /** A testing lake whose tables with deletion vectors are re-indexed from fake files. */
    private static final class ReindexingLakeTieringFactory extends TestingLakeTieringFactory
            implements SupportsDeletionVectorTiering {

        @Override
        public LakeSource<?> createLakeSource(TablePath lakeTablePath) {
            return new FakeLakeSource();
        }

        @Override
        public DeletionVectorPreparer<TestingWriteResult> createDeletionVectorPreparer(
                TableInfo tableInfo) {
            throw new UnsupportedOperationException();
        }
    }
}
