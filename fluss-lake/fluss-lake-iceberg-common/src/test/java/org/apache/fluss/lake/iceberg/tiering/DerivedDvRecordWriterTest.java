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

package org.apache.fluss.lake.iceberg.tiering;

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.lake.dv.FilePos;
import org.apache.fluss.lake.dv.index.FlussPositionIndexStore;
import org.apache.fluss.lake.dv.index.IndexRegistration;
import org.apache.fluss.lake.dv.index.PositionIndexStore;
import org.apache.fluss.lake.dv.index.StagedIndexPart;
import org.apache.fluss.lake.iceberg.IcebergLakeCatalog;
import org.apache.fluss.lake.iceberg.tiering.writer.DerivedDvRecordWriter;
import org.apache.fluss.lake.iceberg.tiering.writer.TaskWriterFactory;
import org.apache.fluss.lake.lakestorage.TestingLakeCatalogContext;
import org.apache.fluss.lake.writer.DeletionVectorWriterInitContext;
import org.apache.fluss.lake.writer.LakeWriter;
import org.apache.fluss.lake.writer.RoundMaskMismatchException;
import org.apache.fluss.lake.writer.WriterInitContext;
import org.apache.fluss.lake.writer.WriterMemoryPool;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.ChangeType;
import org.apache.fluss.record.GenericRecord;
import org.apache.fluss.record.LogRecord;
import org.apache.fluss.row.BinaryString;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.encode.KeyEncoder;
import org.apache.fluss.types.DataTypes;

import io.github.fluss_contrib.rocksdb.Options;
import io.github.fluss_contrib.rocksdb.ReadOptions;
import io.github.fluss_contrib.rocksdb.RocksDB;
import io.github.fluss_contrib.rocksdb.SstFileReader;
import io.github.fluss_contrib.rocksdb.SstFileReaderIterator;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.WriteResult;
import org.apache.iceberg.parquet.Parquet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nullable;

import java.io.File;
import java.lang.management.ManagementFactory;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.Collectors;

import static org.apache.fluss.lake.iceberg.utils.IcebergConversions.toIceberg;
import static org.apache.fluss.record.TestData.DEFAULT_REMOTE_DATA_DIR;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests the tiering writer of tables with deletion vectors. */
class DerivedDvRecordWriterTest {

    private static final long ROUND = 42L;

    @TempDir File tmp;

    private Configuration configuration;
    private IcebergLakeTieringFactory tieringFactory;
    private IcebergCatalogProvider catalogProvider;
    private File spillDir;
    private File indexDir;
    private FlussPositionIndexStore store;
    private TablePath tablePath;
    private TableInfo tableInfo;
    private int indexDirs;

    @BeforeEach
    void beforeEach() {
        configuration = new Configuration();
        configuration.setString("warehouse", "file://" + new File(tmp, "warehouse"));
        configuration.setString("type", "hadoop");
        configuration.setString("name", "test");
        tieringFactory = new IcebergLakeTieringFactory(configuration);
        catalogProvider = new IcebergCatalogProvider(configuration);
        spillDir = new File(tmp, "spill");
        assertThat(spillDir.mkdirs()).isTrue();
        indexDir = new File(tmp, "index");
        store = new FlussPositionIndexStore(new FsPath(indexDir.toURI()));
    }

    @ParameterizedTest
    @ValueSource(ints = {2, 3})
    void testARoundLargerThanItsBufferWritesTheLiveVersionOfEveryKey(int formatVersion)
            throws Exception {
        Table table = createTable("spilled_v" + formatVersion, formatVersion);
        // a few hundred index entries fit
        WriterMemoryPool pool = new WriterMemoryPool(16 * 1024);
        Random random = new Random(formatVersion);
        // key -> its last value, null if deleted
        Map<Integer, String> expected = new HashMap<>();
        // the round, and the versions a later change of it supersedes
        List<LogRecord> round = new ArrayList<>();
        Map<Integer, Long> liveOffsets = new HashMap<>();
        Set<Long> superseded = new HashSet<>();
        long offset = 0;
        for (int i = 0; i < 30_000; i++) {
            // hot keys get most of the versions
            int key = random.nextInt(4) == 0 ? random.nextInt(10) : random.nextInt(3_000);
            String previous = expected.get(key);
            Long previousOffset = liveOffsets.remove(key);
            if (previousOffset != null) {
                superseded.add(previousOffset);
            }
            int op = random.nextInt(10);
            if (op == 0) {
                round.add(record(offset++, ChangeType.DELETE, key, previous));
                expected.put(key, null);
            } else {
                String value = "v" + key + "_" + i;
                if (previous != null && op < 5) {
                    round.add(record(offset++, ChangeType.UPDATE_BEFORE, key, previous));
                    round.add(record(offset, ChangeType.UPDATE_AFTER, key, value));
                } else {
                    round.add(record(offset, ChangeType.INSERT, key, value));
                }
                liveOffsets.put(key, offset++);
                expected.put(key, value);
            }
        }
        IcebergWriteResult result;
        try (LakeWriter<IcebergWriteResult> writer = createWriter(pool)) {
            for (LogRecord record : round) {
                if (passes(record, superseded)) {
                    writer.write(record);
                }
            }
            // the round's index entries did not fit: their sorted runs are on local disk
            assertThat(spillDirs()).hasSize(1);
            result = writer.complete();
            assertThat(spillDirs()).isEmpty();
        }
        assertThat(pool.used()).isZero();

        // one row per live key, its last version
        List<DataFile> files = Arrays.asList(result.getWriteResult().dataFiles());
        Map<Integer, String> lake = new HashMap<>();
        Map<String, String> positions = new TreeMap<>();
        for (DataFile file : files) {
            long pos = 0;
            for (Record row : read(table, file)) {
                int key = (Integer) row.getField("id");
                assertThat(lake.put(key, (String) row.getField("v"))).isNull();
                positions.put(Arrays.toString(encode(key)), fileName(file) + "@" + pos++);
            }
        }
        Map<Integer, String> live = new HashMap<>(expected);
        live.values().removeIf(v -> v == null);
        assertThat(lake).isEqualTo(live);

        // the staged part: every changed key, at its row or deleted
        StagedIndexPart part = result.stagedIndexPart();
        assertThat(part).isNotNull();
        assertThat(part.stagingId())
                .isEqualTo(StagedIndexPart.stagingIdOf(tableInfo.getTableId(), ROUND));
        assertThat(part.keys()).isEqualTo(expected.size());
        assertThat(part.deletes()).isEqualTo(expected.size() - live.size());
        assertThat(part.files().values())
                .containsExactlyInAnyOrderElementsOf(
                        files.stream()
                                .map(DerivedDvRecordWriterTest::fileName)
                                .collect(Collectors.toList()));
        Published published = publish(part);
        assertThat(published.index.size() + published.deletions).isEqualTo(expected.size());
        assertThat(published.index).isEqualTo(positions);
        assertThat(published.deletions).isEqualTo(part.deletes());
    }

    @Test
    void testAWriterClosedInTheMiddleOfItsRoundLeavesNoSpillFiles() throws Exception {
        Table table = createTable("failover", 3);
        WriterMemoryPool pool = new WriterMemoryPool(16 * 1024);
        LakeWriter<IcebergWriteResult> writer = createWriter(pool);
        for (int i = 0; i < 5_000; i++) {
            writer.write(record(i, ChangeType.INSERT, i % 1_000, "v" + i));
        }
        assertThat(spillDirs()).hasSize(1);
        writer.close();
        assertThat(spillDirs()).isEmpty();
        assertThat(pool.used()).isZero();

        // the round runs again from its first record, with a new writer, through its mask: the
        // first four versions of every key are superseded
        IcebergWriteResult result;
        try (LakeWriter<IcebergWriteResult> again = createWriter(pool)) {
            for (int i = 4_000; i < 5_000; i++) {
                again.write(record(i, ChangeType.INSERT, i % 1_000, "v" + i));
            }
            result = again.complete();
        }
        Map<Integer, String> lake = new HashMap<>();
        Map<String, String> positions = new TreeMap<>();
        for (DataFile file : result.getWriteResult().dataFiles()) {
            long pos = 0;
            for (Record row : read(table, file)) {
                int key = (Integer) row.getField("id");
                assertThat(lake.put(key, (String) row.getField("v"))).isNull();
                positions.put(Arrays.toString(encode(key)), fileName(file) + "@" + pos++);
            }
        }
        assertThat(lake).hasSize(1_000);
        for (int key = 0; key < 1_000; key++) {
            assertThat(lake.get(key)).isEqualTo("v" + (4_000 + key));
        }
        // the closed writer staged nothing, so the part is the new writer's alone
        Published published = publish(result.stagedIndexPart());
        assertThat(published.index).isEqualTo(positions);
    }

    /** Like the writer of an attempt the reader discards: its files are never committed. */
    @Test
    void testAWriterClosedBeforeItsRoundCompletesDropsItsDataFiles() throws Exception {
        Table table = createTable("dropped_files", 3);
        WriterMemoryPool pool = new WriterMemoryPool(1 << 20);
        LakeWriter<IcebergWriteResult> dropped = createWriter(pool);
        for (int i = 0; i < 1_000; i++) {
            dropped.write(record(i, ChangeType.INSERT, i, "v" + i));
        }
        dropped.close();
        assertThat(dataFiles(table)).isEmpty();
        assertThat(pool.used()).isZero();

        // the same round completed keeps its files: they are the write result's
        IcebergWriteResult result;
        try (LakeWriter<IcebergWriteResult> completed = createWriter(pool)) {
            for (int i = 0; i < 1_000; i++) {
                completed.write(record(i, ChangeType.INSERT, i, "v" + i));
            }
            result = completed.complete();
        }
        assertThat(dataFiles(table)).hasSize(result.getWriteResult().dataFiles().length);
        assertThat(pool.used()).isZero();
    }

    /** A copy of every changed row would hold about 376 MB at 1M rows, far above the limit. */
    @Test
    void testTheHeapOfARoundIsBoundedByTheSharedMemory() throws Exception {
        createTable("heap", 3);
        long budget = 32L << 20;
        for (int rows : new int[] {250_000, 500_000, 1_000_000}) {
            WriterMemoryPool pool = new WriterMemoryPool(budget);
            long before = usedHeapAfterGc();
            try (LakeWriter<IcebergWriteResult> writer = createWriter(pool)) {
                StringBuilder pad = new StringBuilder();
                for (int i = 0; i < 100; i++) {
                    pad.append('x');
                }
                for (int i = 0; i < rows; i++) {
                    writer.write(record(i, ChangeType.INSERT, i, pad + Integer.toString(i)));
                }
                long held = usedHeapAfterGc() - before;
                IcebergWriteResult result = writer.complete();
                assertThat(held).isLessThan(budget + (16L << 20));
                assertThat(result.stagedIndexPart().keys()).isEqualTo(rows);
            }
        }
    }

    @Test
    void testWriterWithoutTheDeletionVectorContextIsRefused() throws Exception {
        Table table = createTable("plain_context", 3);
        WriterInitContext dvContext = initContext(new WriterMemoryPool(16 * 1024));
        WriterInitContext plain =
                new WriterInitContext() {
                    @Override
                    public TablePath tablePath() {
                        return dvContext.tablePath();
                    }

                    @Override
                    public TableBucket tableBucket() {
                        return dvContext.tableBucket();
                    }

                    @Nullable
                    @Override
                    public String partition() {
                        return dvContext.partition();
                    }

                    @Override
                    public TableInfo tableInfo() {
                        return dvContext.tableInfo();
                    }

                    @Override
                    public int bucketCount() {
                        return dvContext.bucketCount();
                    }
                };
        assertThatThrownBy(
                        () ->
                                new DerivedDvRecordWriter(
                                        table,
                                        plain,
                                        TaskWriterFactory.createTaskWriter(table, null, 0, true)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("DeletionVectorWriterInitContext");
    }

    /**
     * A round that fails once its data files are written closes the part's SST writer and deletes
     * its directory.
     */
    @Test
    void testAFailedRoundLeavesNoStagedPartOnLocalDisk() throws Exception {
        Table table = createTable("failed", 3);
        DerivedDvRecordWriter writer =
                new DerivedDvRecordWriter(
                        table,
                        initContext(new WriterMemoryPool(16 * 1024)),
                        TaskWriterFactory.createTaskWriter(table, null, 0, true)) {
                    @Override
                    protected Map<Integer, String> checkFiles(WriteResult result) {
                        throw new IllegalStateException("the data files do not match");
                    }
                };
        try {
            for (int i = 0; i < 100; i++) {
                writer.write(record(i, ChangeType.INSERT, i, "v" + i));
            }
            assertThatThrownBy(writer::complete).hasMessage("the data files do not match");
        } finally {
            writer.close();
        }
        assertThat(stagedPartDirs()).isEmpty();
    }

    /**
     * A mask that misses versions leaves a key written twice in the round, which the writer finds
     * as it completes: it fails with a mismatch and drops its files.
     */
    @ParameterizedTest(name = "seed {0}")
    @ValueSource(longs = {1, 2, 3, 4, 5, 6, 7, 8})
    void testMaskedRoundsWriteTheLiveVersionOfEveryKey(long seed) throws Exception {
        Random random = new Random(seed);
        Table table = createTable("masked_v" + (2 + seed % 2) + "_" + seed, (int) (2 + seed % 2));
        for (int trial = 0; trial < 6; trial++) {
            int churn = random.nextInt(100);
            int keys = 1 + random.nextInt(random.nextBoolean() ? 50 : 3_000);
            int changes = random.nextInt(4_000);
            int valueLength = random.nextBoolean() ? 4 : 600;
            WriterMemoryPool pool =
                    new WriterMemoryPool(random.nextBoolean() ? 32 * 1024 : 64 << 20);
            List<LogRecord> round = new ArrayList<>();
            // the offset and value of each key's live version, the versions a later change
            // supersedes, and the keys the round changed
            Map<Integer, Long> live = new HashMap<>();
            Map<Integer, String> liveValues = new HashMap<>();
            Set<Long> superseded = new HashSet<>();
            Set<Integer> changed = new HashSet<>();
            long offset = 0;
            for (int c = 0; c < changes; c++) {
                boolean update = !live.isEmpty() && random.nextInt(100) < churn;
                int key = update ? pickLive(live, random) : random.nextInt(keys);
                changed.add(key);
                Long previous = live.get(key);
                String value = value(key, c, valueLength);
                if (previous != null && random.nextInt(5) == 0) {
                    round.add(record(offset++, ChangeType.DELETE, key, "gone"));
                    superseded.add(previous);
                    live.remove(key);
                    liveValues.remove(key);
                    continue;
                }
                if (previous != null) {
                    round.add(record(offset++, ChangeType.UPDATE_BEFORE, key, "before"));
                    round.add(record(offset, ChangeType.UPDATE_AFTER, key, value));
                    superseded.add(previous);
                } else {
                    round.add(record(offset, ChangeType.INSERT, key, value));
                }
                live.put(key, offset++);
                liveValues.put(key, value);
            }
            // in odd trials the mask misses some versions, which fails the write
            Set<Long> mask = new HashSet<>(superseded);
            if (trial % 2 == 1) {
                mask.removeIf(v -> random.nextInt(3) == 0);
            }

            if (mask.equals(superseded)) {
                Written written = writeRound(table, pool, round, mask);
                assertThat(written.rows).as("trial %d", trial).isEqualTo(liveValues);
                Map<String, String> index = new TreeMap<>();
                liveValues.forEach((key, value) -> index.put(Arrays.toString(encode(key)), value));
                assertThat(written.index).as("trial %d", trial).isEqualTo(index);
                assertThat(written.part.keys()).isEqualTo(changed.size());
                assertThat(written.part.deletes()).isEqualTo(changed.size() - liveValues.size());
            } else {
                int files = dataFiles(table).size();
                assertThatThrownBy(() -> writeRound(table, pool, round, mask))
                        .as("trial %d", trial)
                        .isInstanceOf(RoundMaskMismatchException.class)
                        .hasMessageContaining("comes again");
                assertThat(dataFiles(table)).hasSize(files);
            }
            assertThat(pool.used()).isZero();
        }
    }

    // ------------------------------------------------------------------------------------------

    /** What a round wrote: live rows by key, and its index part as "key -> value or deleted". */
    private static final class Written {
        final Map<Integer, String> rows = new HashMap<>();
        final Map<String, String> index = new TreeMap<>();
        StagedIndexPart part;
    }

    /** Writes the round through the mask, reads its files back and publishes its index part. */
    private Written writeRound(
            Table table, WriterMemoryPool pool, List<LogRecord> round, Set<Long> mask)
            throws Exception {
        // a fresh index store, whose chain the part is published into alone
        indexDir = new File(tmp, "index-" + indexDirs++);
        store = new FlussPositionIndexStore(new FsPath(indexDir.toURI()));
        IcebergWriteResult result;
        try (LakeWriter<IcebergWriteResult> writer = createWriter(pool)) {
            for (LogRecord record : round) {
                if (passes(record, mask)) {
                    writer.write(record);
                }
            }
            result = writer.complete();
        }
        Written written = new Written();
        written.part = result.stagedIndexPart();
        // file name -> rows by position
        Map<String, List<Record>> files = new HashMap<>();
        for (DataFile file : result.getWriteResult().dataFiles()) {
            List<Record> rows = read(table, file);
            files.put(fileName(file), rows);
            for (Record row : rows) {
                assertThat(
                                written.rows.put(
                                        (Integer) row.getField("id"), (String) row.getField("v")))
                        .as("one live row per key")
                        .isNull();
            }
        }
        Published published = publish(written.part);
        for (Map.Entry<String, String> e : published.index.entrySet()) {
            String[] filePos = e.getValue().split("@");
            Record row = files.get(filePos[0]).get(Integer.parseInt(filePos[1]));
            written.index.put(e.getKey(), (String) row.getField("v"));
        }
        assertThat(published.deletions).isEqualTo(written.part.deletes());
        return written;
    }

    /** Whether the tiering reader hands the record to the writer through the round's mask. */
    private static boolean passes(LogRecord record, Set<Long> mask) {
        return record.getChangeType() != ChangeType.UPDATE_BEFORE
                && !mask.contains(record.logOffset());
    }

    private static int pickLive(Map<Integer, Long> live, Random random) {
        List<Integer> keys = new ArrayList<>(live.keySet());
        return keys.get(random.nextInt(keys.size()));
    }

    private static String value(int key, int change, int length) {
        StringBuilder value = new StringBuilder("v" + key + "_" + change + "_");
        while (value.length() < length) {
            value.append((char) ('a' + (value.length() * 31 + change) % 26));
        }
        return value.toString();
    }

    private Table createTable(String name, int formatVersion) throws Exception {
        tablePath = TablePath.of("iceberg", name);
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(
                                Schema.newBuilder()
                                        .column("id", DataTypes.INT())
                                        .column("v", DataTypes.STRING())
                                        .primaryKey("id")
                                        .build())
                        .distributedBy(1, "id")
                        .property(ConfigOptions.TABLE_DATALAKE_ENABLED, true)
                        .property(ConfigOptions.TABLE_DATALAKE_DELETION_VECTORS_ENABLED, true)
                        .customProperty("iceberg.format-version", String.valueOf(formatVersion))
                        .build();
        try (IcebergLakeCatalog catalog = new IcebergLakeCatalog(configuration)) {
            catalog.createTable(tablePath, descriptor, new TestingLakeCatalogContext());
        }
        tableInfo = TableInfo.of(tablePath, 7L, 1, descriptor, DEFAULT_REMOTE_DATA_DIR, 1L, 1L);
        return catalogProvider.get().loadTable(toIceberg(tablePath));
    }

    private LakeWriter<IcebergWriteResult> createWriter(WriterMemoryPool pool) throws Exception {
        return tieringFactory.createLakeWriter(initContext(pool));
    }

    private WriterInitContext initContext(WriterMemoryPool pool) {
        TablePath path = tablePath;
        TableInfo info = tableInfo;
        File index = indexDir;
        return new DeletionVectorWriterInitContext() {
            @Override
            public TablePath tablePath() {
                return path;
            }

            @Override
            public TableBucket tableBucket() {
                return new TableBucket(info.getTableId(), 0);
            }

            @Nullable
            @Override
            public String partition() {
                return null;
            }

            @Override
            public TableInfo tableInfo() {
                return info;
            }

            @Override
            public long tieringRoundTimestamp() {
                return ROUND;
            }

            @Override
            public String[] ioTmpDirs() {
                return new String[] {spillDir.getPath()};
            }

            @Override
            public FsPath positionIndexDir() {
                return new FsPath(index.toURI().toString());
            }

            @Override
            public WriterMemoryPool writerMemoryPool() {
                return pool;
            }

            @Override
            public int bucketCount() {
                return 1;
            }

            @Override
            public long roundSnapshotId() {
                return -1L;
            }
        };
    }

    private File[] stagedPartDirs() {
        File dir = new File(spillDir, "dv");
        File[] dirs = dir.listFiles((d, name) -> name.startsWith("fluss-pkidx-stage-"));
        return dirs == null ? new File[0] : dirs;
    }

    private File[] spillDirs() {
        File[] dirs = spillDir.listFiles((dir, name) -> name.startsWith("fluss-sort-"));
        return dirs == null ? new File[0] : dirs;
    }

    private static LogRecord record(long offset, ChangeType type, int key, String value) {
        GenericRow row = new GenericRow(2);
        row.setField(0, key);
        row.setField(1, value == null ? null : BinaryString.fromString(value));
        return new GenericRecord(offset, 1_000L, type, row);
    }

    /** The data files under the table's location. */
    private static List<java.nio.file.Path> dataFiles(Table table) throws Exception {
        String path = table.location();
        java.nio.file.Path location =
                path.startsWith("file:")
                        ? java.nio.file.Paths.get(new java.net.URI(path))
                        : java.nio.file.Paths.get(path);
        if (!java.nio.file.Files.exists(location)) {
            return Collections.emptyList();
        }
        try (java.util.stream.Stream<java.nio.file.Path> paths =
                java.nio.file.Files.walk(location)) {
            return paths.filter(p -> p.toString().endsWith(".parquet"))
                    .collect(Collectors.toList());
        }
    }

    private byte[] encode(int key) {
        KeyEncoder encoder =
                KeyEncoder.ofPrimaryKeyEncoder(
                        tableInfo.getRowType(),
                        tableInfo.getPhysicalPrimaryKeys(),
                        tableInfo.getTableConfig(),
                        tableInfo.isDefaultBucketKey());
        GenericRow row = new GenericRow(2);
        row.setField(0, key);
        byte[] encoded = encoder.encodeKey(row);
        return Arrays.copyOf(encoded, encoded.length);
    }

    private static List<Record> read(Table table, DataFile file) throws Exception {
        List<Record> rows = new ArrayList<>();
        try (CloseableIterable<Record> records =
                Parquet.read(table.io().newInputFile(file.location()))
                        .project(table.schema())
                        .createReaderFunc(
                                type -> GenericParquetReaders.buildReader(table.schema(), type))
                        .build()) {
            for (Record r : records) {
                rows.add(r.copy());
            }
        }
        return rows;
    }

    private static String fileName(DataFile file) {
        String location = file.location();
        return location.substring(location.lastIndexOf('/') + 1);
    }

    private static final class Published {
        final Map<String, String> index = new TreeMap<>();
        long deletions;
    }

    /** Publishes a staged part as a tablet server reads it: key -> "file@position". */
    private Published publish(StagedIndexPart part) throws Exception {
        TableBucket bucket = new TableBucket(tableInfo.getTableId(), 0);
        Map<Integer, Integer> newIds = new HashMap<>();
        for (int id : part.files().keySet()) {
            newIds.put(id, 100 + id);
        }
        Published published = new Published();
        long changeId = 4242L;
        PositionIndexStore.BucketPart publishedPart =
                store.publishStaged(part.stagingId(), changeId, bucket, part.part(), newIds);
        Map<Integer, String> added = new HashMap<>();
        for (Map.Entry<Integer, String> f : part.files().entrySet()) {
            added.put(100 + f.getKey(), f.getValue());
        }
        IndexRegistration registration =
                store.commitChange(
                        changeId,
                        -1,
                        IndexRegistration.NO_FILE_ID,
                        Collections.singletonMap(
                                bucket,
                                new PositionIndexStore.BucketChange(
                                        publishedPart, added, Collections.emptyList())));
        PositionIndexStore.BucketData data =
                store.readChange(
                        new PositionIndexStore.ChainEntry(-1, 1, registration.manifest()),
                        bucket,
                        new File(tmp, "download"));
        RocksDB.loadLibrary();
        for (String sst : data.localSsts) {
            try (Options options = new Options();
                    SstFileReader reader = new SstFileReader(options);
                    ReadOptions readOptions = new ReadOptions()) {
                reader.open(sst);
                published.deletions += reader.getTableProperties().getNumDeletions();
                try (SstFileReaderIterator it = reader.newIterator(readOptions)) {
                    for (it.seekToFirst(); it.isValid(); it.next()) {
                        FilePos pos = FilePos.decode(it.value());
                        published.index.put(
                                Arrays.toString(it.key()),
                                data.fileId2Name.get(pos.fileId()) + "@" + pos.rowPosition());
                    }
                }
            }
        }
        return published;
    }

    private static long usedHeapAfterGc() throws InterruptedException {
        for (int i = 0; i < 3; i++) {
            System.gc();
            Thread.sleep(100);
        }
        return ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getUsed();
    }
}
