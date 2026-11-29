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
import org.apache.fluss.lake.iceberg.maintenance.CompactionIndexWriter;
import org.apache.fluss.lake.iceberg.maintenance.IcebergRewriteDataFiles;
import org.apache.fluss.lake.iceberg.maintenance.RewriteDataFileResult;
import org.apache.fluss.lake.iceberg.tiering.writer.DerivedDvRecordWriter;
import org.apache.fluss.lake.iceberg.tiering.writer.TaskWriterFactory;
import org.apache.fluss.lake.lakestorage.TestingLakeCatalogContext;
import org.apache.fluss.lake.writer.CompactionJoinMismatchException;
import org.apache.fluss.lake.writer.DeletionVectorWriterInitContext;
import org.apache.fluss.lake.writer.LakeWriter;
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
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.BaseDeleteLoader;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.deletes.PositionDeleteIndex;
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
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.fluss.lake.iceberg.maintenance.TieredCompactionPolicy.MIN_SMALL_FILES;
import static org.apache.fluss.lake.iceberg.utils.IcebergConversions.toIceberg;
import static org.apache.fluss.record.TestData.DEFAULT_REMOTE_DATA_DIR;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests rounds of tables with deletion vectors whose writer compacted the bucket. */
class IcebergRoundCompactionTest {

    private static final long ROUND = 42L;

    @TempDir private File tmp;

    private Configuration configuration;
    private IcebergLakeTieringFactory tieringFactory;
    private IcebergCatalogProvider catalogProvider;
    private FlussPositionIndexStore store;
    private TablePath tablePath;
    private TableInfo tableInfo;
    private TableBucket bucket;

    @BeforeEach
    void beforeEach() {
        configuration = new Configuration();
        configuration.setString("warehouse", "file://" + new File(tmp, "warehouse"));
        configuration.setString("type", "hadoop");
        configuration.setString("name", "test");
        tieringFactory = new IcebergLakeTieringFactory(configuration);
        catalogProvider = new IcebergCatalogProvider(configuration);
        store = new FlussPositionIndexStore(new FsPath(new File(tmp, "index").toURI()));
    }

    /**
     * Key 1, deleted before the round and written again, is in none of the compaction's files.
     * Untouched rows keep their lineage.
     */
    @ParameterizedTest
    @ValueSource(ints = {2, 3})
    void testCompactionAndRoundCommitInOneSnapshot(int formatVersion) throws Exception {
        Table table = createTable(formatVersion);
        List<String> inputs = new ArrayList<>();
        for (int from = 0; from < 9; from += 3) {
            inputs.add(addedFile(table, commitRows(from, 3)));
        }
        // key 1 is deleted before the round, so the base has a delete file on the first file
        long base =
                commitRound(
                        lakeSnapshot(table),
                        Collections.singletonMap(inputs.get(0), positions(table, inputs.get(0), 1)),
                        null);
        Map<Integer, List<Long>> lineageAtBase = IcebergDerivedCommitTest.lineage(table);

        RewriteDataFileResult compaction = compact(table, base, null);
        assertThat(compaction.deletedDataFiles()).hasSize(3);
        // the round changes keys 2 and 4, deletes 7, adds 9 and writes 1 again
        IcebergWriteResult round =
                writeRound(
                        table,
                        base,
                        compaction,
                        upsert(10, 2, "u2"),
                        upsert(11, 4, "u4"),
                        delete(12, 7),
                        upsert(13, 9, "u9"),
                        upsert(14, 1, "u1"));
        Map<String, PositionDeleteIndex> onRewrite = round.deletesOnRewrite();
        assertThat(onRewrite).hasSize(1);
        assertThat(onRewrite.values().iterator().next().cardinality()).isEqualTo(3);
        StagedIndexPart part = round.stagedIndexPart();
        assertThat(part).isNotNull();
        assertThat(part.removedFiles()).containsExactlyInAnyOrderElementsOf(inputs);
        assertThat(part.keys()).isEqualTo(5);
        assertThat(part.deletes()).isEqualTo(1);

        // the leader's deletes on the base: the rows of keys 2, 4 and 7
        Map<String, long[]> leaderDeletes = new HashMap<>();
        leaderDeletes.put(inputs.get(0), positions(table, inputs.get(0), 2));
        leaderDeletes.put(inputs.get(1), positions(table, inputs.get(1), 4));
        leaderDeletes.put(inputs.get(2), positions(table, inputs.get(2), 7));
        IcebergWriteResult prepared = prepare(round, base, leaderDeletes);

        long committed = commitPrepared(base, prepared);
        Snapshot snapshot = refreshed(table).snapshot(committed);
        assertThat(snapshot.parentId()).isEqualTo(base);
        assertThat(snapshot.operation()).isEqualTo("overwrite");
        Set<String> live = new HashSet<>(liveFiles(table));
        Set<String> expectedFiles = new HashSet<>(names(compaction.addedDataFiles()));
        expectedFiles.addAll(names(Arrays.asList(round.getWriteResult().dataFiles())));
        assertThat(live).isEqualTo(expectedFiles);
        Map<Integer, String> rows = rows(table);
        Map<Integer, String> expected = new TreeMap<>();
        for (int key : new int[] {0, 3, 5, 6, 8}) {
            expected.put(key, "v" + key);
        }
        expected.put(1, "u1");
        expected.put(2, "u2");
        expected.put(4, "u4");
        expected.put(9, "u9");
        assertThat(rows).isEqualTo(expected);
        // one delete file, on the rewritten file, with the rows of keys 2, 4 and 7
        List<DeleteFile> deletes = liveDeleteFiles(table);
        assertThat(deletes).hasSize(1);
        assertThat(fileName(deletes.get(0).referencedDataFile().toString()))
                .isEqualTo(onRewrite.keySet().iterator().next());
        if (formatVersion >= 3) {
            Map<Integer, List<Long>> lineage = IcebergDerivedCommitTest.lineage(table);
            for (int key : new int[] {0, 3, 5, 6, 8}) {
                assertThat(lineage.get(key)).as("key %s", key).isEqualTo(lineageAtBase.get(key));
            }
        }
        // the round's index part maps every live key to its row in the snapshot
        assertThat(published(part)).isEqualTo(liveRowPositions(table, part));
    }

    /**
     * A key with a row in a replaced file gets its delete on the rewritten file, a key in a file
     * the compaction left gets the leader's delete there.
     */
    @ParameterizedTest
    @ValueSource(ints = {2, 3})
    void testCompactionStoppedHalfway(int formatVersion) throws Exception {
        Table table = createTable(formatVersion);
        List<String> inputs = new ArrayList<>();
        for (int i = 0; i < 8; i++) {
            inputs.add(addedFile(table, commitRows(3 * i, 3)));
        }
        long base = lakeSnapshot(table);
        RewriteDataFileResult compaction = compact(table, base, 4096L);
        Set<String> replaced = new HashSet<>(names(compaction.deletedDataFiles()));
        assertThat(replaced).hasSize(4);
        int inReplaced = -1;
        int inKept = -1;
        for (int i = 0; i < inputs.size(); i++) {
            if (replaced.contains(inputs.get(i)) && inReplaced < 0) {
                inReplaced = 3 * i + 1;
            } else if (!replaced.contains(inputs.get(i)) && inKept < 0) {
                inKept = 3 * i + 2;
            }
        }
        IcebergWriteResult round =
                writeRound(
                        table,
                        base,
                        compaction,
                        upsert(30, inReplaced, "u"),
                        upsert(31, inKept, "u"),
                        upsert(32, 100, "u"));
        assertThat(round.deletesOnRewrite().values())
                .extracting(PositionDeleteIndex::cardinality)
                .containsExactly(1L);
        Map<String, long[]> leaderDeletes = new HashMap<>();
        String replacedFile = inputs.get(inReplaced / 3);
        String keptFile = inputs.get(inKept / 3);
        leaderDeletes.put(replacedFile, positions(table, replacedFile, inReplaced));
        leaderDeletes.put(keptFile, positions(table, keptFile, inKept));

        commitPrepared(base, prepare(round, base, leaderDeletes));

        Map<Integer, String> rows = rows(table);
        assertThat(rows).hasSize(25);
        assertThat(rows)
                .containsEntry(inReplaced, "u")
                .containsEntry(inKept, "u")
                .containsEntry(100, "u")
                .containsEntry(0, "v0");
        assertThat(liveFiles(table))
                .hasSize(4 + compaction.addedDataFiles().size() + 1)
                .doesNotContainAnyElementsOf(replaced);
        // the part maps the keys of the files it adds: the rewritten ones and the round's
        assertThat(published(round.stagedIndexPart()))
                .isEqualTo(liveRowPositions(table, round.stagedIndexPart()));
    }

    /**
     * The leader's deletes on replaced files and the compaction's kept rows of the round's keys
     * stand for the same keys, so their numbers must match.
     */
    @Test
    void testDeletesTheCompactionDoesNotFindFailThePreparation() throws Exception {
        Table table = createTable(3);
        List<String> inputs = new ArrayList<>();
        for (int from = 0; from < 9; from += 3) {
            inputs.add(addedFile(table, commitRows(from, 3)));
        }
        long base = lakeSnapshot(table);
        RewriteDataFileResult compaction = compact(table, base, null);
        IcebergWriteResult round = writeRound(table, base, compaction, upsert(10, 4, "u4"));
        Set<String> filesBefore = deleteFilesOnDisk(table);

        // a delete of key 0's row too, which the round did not change
        Map<String, long[]> leaderDeletes = new HashMap<>();
        leaderDeletes.put(inputs.get(0), positions(table, inputs.get(0), 0));
        leaderDeletes.put(inputs.get(1), positions(table, inputs.get(1), 4));
        assertThatThrownBy(() -> prepare(round, base, leaderDeletes))
                .isInstanceOf(CompactionJoinMismatchException.class)
                .hasMessageContaining("deletes 2 rows in the files the compaction replaced")
                .hasMessageContaining("but 1 of the round's keys are among the rows");
        assertThat(deleteFilesOnDisk(table)).isEqualTo(filesBefore);
    }

    /**
     * A round without a base compacts nothing; a writer closed before completing deletes what its
     * compaction wrote.
     */
    @ParameterizedTest
    @ValueSource(ints = {2, 3})
    void testLakeWriterCompactsTheRoundsBase(int formatVersion) throws Exception {
        Table table = createTable(formatVersion);
        int baseFiles = MIN_SMALL_FILES;
        for (int file = 0; file < baseFiles; file++) {
            commitRows(3 * file, 3);
        }
        long base = lakeSnapshot(table);
        commitRows(3 * baseFiles, 3);
        String inBase = liveFiles(table).get(0);

        IcebergWriteResult round;
        try (LakeWriter<IcebergWriteResult> writer = createWriter(base)) {
            writer.write(upsert(20, 4, "u4"));
            round = writer.complete();
        }
        RewriteDataFileResult compaction = round.rewriteDataFileResult();
        assertThat(compaction).isNotNull();
        assertThat(compaction.snapshotId()).isEqualTo(base);
        assertThat(compaction.deletedDataFiles()).hasSize(baseFiles);
        assertThat(round.stagedIndexPart().removedFiles()).hasSize(baseFiles);
        assertThat(round.deletesOnRewrite()).hasSize(1);

        try (LakeWriter<IcebergWriteResult> writer = createWriter(-1L)) {
            writer.write(upsert(21, 5, "u5"));
            assertThat(writer.complete().rewriteDataFileResult()).isNull();
        }

        Set<String> dataFilesBefore = dataFilesOnDisk(table);
        try (LakeWriter<IcebergWriteResult> writer = createWriter(base)) {
            writer.write(upsert(22, 6, "u6"));
        }
        // the closed writer's compaction and data files are gone
        assertThat(dataFilesOnDisk(table)).isEqualTo(dataFilesBefore);
        assertThat(liveFiles(table)).contains(inBase);
    }

    // ------------------------------------------------------------------------------------------

    private Table createTable(int formatVersion) throws Exception {
        tablePath = TablePath.of("iceberg", "round_compaction_v" + formatVersion);
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(
                                Schema.newBuilder()
                                        .column("c1", DataTypes.INT())
                                        .column("c2", DataTypes.STRING())
                                        .primaryKey("c1")
                                        .build())
                        .distributedBy(1, "c1")
                        .property(ConfigOptions.TABLE_DATALAKE_ENABLED, true)
                        .property(ConfigOptions.TABLE_DATALAKE_DELETION_VECTORS_ENABLED, true)
                        .property(ConfigOptions.TABLE_DATALAKE_AUTO_COMPACTION, true)
                        .customProperty("iceberg.format-version", String.valueOf(formatVersion))
                        .build();
        try (IcebergLakeCatalog catalog = new IcebergLakeCatalog(configuration)) {
            catalog.createTable(tablePath, descriptor, new TestingLakeCatalogContext());
        }
        tableInfo = TableInfo.of(tablePath, 7L, 1, descriptor, DEFAULT_REMOTE_DATA_DIR, 1L, 1L);
        bucket = new TableBucket(tableInfo.getTableId(), 0);
        return catalogProvider.get().loadTable(toIceberg(tablePath));
    }

    /** Tiers rows with keys [from, from + count) and values "v" + key in one data file. */
    private long commitRows(int from, int count) throws Exception {
        IcebergWriteResult result;
        try (LakeWriter<IcebergWriteResult> writer = createWriter(-1L)) {
            for (int key = from; key < from + count; key++) {
                writer.write(upsert(key, key, "v" + key));
            }
            result = writer.complete();
        }
        try (IcebergLakeCommitter committer =
                new IcebergLakeCommitter(catalogProvider, tablePath)) {
            return committer
                    .commit(
                            committer.toCommittable(Collections.singletonList(result)),
                            new org.apache.fluss.lake.committer.LakeCommitter.CommitContext(
                                    Collections.emptyMap(), Collections.emptyMap()))
                    .getCommittedSnapshotId();
        }
    }

    /** Commits a round on {@code base} that only deletes; returns its snapshot. */
    private long commitRound(
            long base, Map<String, long[]> deletes, @Nullable IcebergWriteResult writeResult)
            throws Exception {
        IcebergWriteResult round =
                writeResult == null
                        ? TestingRounds.noData(refreshed(loadTable()).specs())
                        : writeResult;
        return commitPrepared(base, prepare(round, base, deletes));
    }

    private IcebergWriteResult prepare(
            IcebergWriteResult round, long base, Map<String, long[]> deletes) throws Exception {
        return TestingRounds.prepare(tieringFactory, tableInfo, bucket, round, base, deletes);
    }

    private long commitPrepared(long base, IcebergWriteResult prepared) throws Exception {
        try (IcebergLakeCommitter committer =
                new IcebergLakeCommitter(catalogProvider, tablePath)) {
            return TestingRounds.commitRound(committer, base, new HashMap<>(), prepared);
        }
    }

    /**
     * The compaction of the bucket's files of {@code base}, stopped after a file group if sized.
     */
    private RewriteDataFileResult compact(Table table, long base, @Nullable Long targetSize) {
        IcebergRewriteDataFiles rewrite =
                targetSize == null
                        ? new IcebergRewriteDataFiles(refreshed(table), null, bucket)
                        : new IcebergRewriteDataFiles(refreshed(table), null, bucket) {
                            @Override
                            protected void groupCompleted(int groupIndex) {
                                requestStop();
                            }
                        }.targetSizeInBytes(targetSize);
        RewriteDataFileResult result =
                rewrite.tiered(3)
                        .onSnapshot(base)
                        .handOffPositions(
                                new CompactionIndexWriter(tableInfo, bucket, new File(tmp, "sort")))
                        .execute();
        assertThat(result).isNotNull();
        assertThat(result.handOff()).isNotNull();
        return result;
    }

    /** A round's write result with the compaction's kept rows merged into its index part. */
    private IcebergWriteResult writeRound(
            Table table, long base, RewriteDataFileResult compaction, LogRecord... records)
            throws Exception {
        DerivedDvRecordWriter writer =
                new DerivedDvRecordWriter(
                        refreshed(table),
                        context(base),
                        TaskWriterFactory.createTaskWriter(table, null, 0, true));
        try {
            writer.handOver(compaction.handOff());
            for (LogRecord record : records) {
                writer.write(record);
            }
            WriteResult written = writer.complete();
            return new IcebergWriteResult(
                    written,
                    table.specs(),
                    compaction,
                    writer.stagedIndexPart(),
                    writer.deletesOnRewrite());
        } finally {
            writer.close();
        }
    }

    private LakeWriter<IcebergWriteResult> createWriter(long roundSnapshotId) throws Exception {
        return tieringFactory.createLakeWriter(context(roundSnapshotId));
    }

    private DeletionVectorWriterInitContext context(long roundSnapshotId) {
        TablePath path = tablePath;
        TableInfo info = tableInfo;
        TableBucket tableBucket = bucket;
        File index = new File(tmp, "index");
        File spill = new File(tmp, "spill");
        WriterMemoryPool pool = new WriterMemoryPool(1 << 20);
        return new DeletionVectorWriterInitContext() {
            @Override
            public TablePath tablePath() {
                return path;
            }

            @Override
            public TableBucket tableBucket() {
                return tableBucket;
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
                return new String[] {spill.getPath()};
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
                return roundSnapshotId;
            }
        };
    }

    private static LogRecord upsert(long offset, int key, String value) {
        GenericRow row = new GenericRow(2);
        row.setField(0, key);
        row.setField(1, BinaryString.fromString(value));
        return new GenericRecord(offset, 1_000L, ChangeType.INSERT, row);
    }

    private static LogRecord delete(long offset, int key) {
        GenericRow row = new GenericRow(2);
        row.setField(0, key);
        row.setField(1, null);
        return new GenericRecord(offset, 1_000L, ChangeType.DELETE, row);
    }

    private Table loadTable() {
        return catalogProvider.get().loadTable(toIceberg(tablePath));
    }

    private static Table refreshed(Table table) {
        table.refresh();
        return table;
    }

    private static long lakeSnapshot(Table table) {
        return refreshed(table).currentSnapshot().snapshotId();
    }

    /** The name of the one data file {@code snapshotId} added. */
    private static String addedFile(Table table, long snapshotId) {
        List<String> names = new ArrayList<>();
        refreshed(table)
                .snapshot(snapshotId)
                .addedDataFiles(table.io())
                .forEach(f -> names.add(fileName(f.location())));
        assertThat(names).hasSize(1);
        return names.get(0);
    }

    private static List<String> names(Iterable<DataFile> files) {
        List<String> names = new ArrayList<>();
        files.forEach(f -> names.add(fileName(f.location())));
        return names;
    }

    private static String fileName(String location) {
        return location.substring(location.lastIndexOf('/') + 1);
    }

    /** The positions of the rows of the keys in a live data file, by its name. */
    private static long[] positions(Table table, String name, int... keys) throws Exception {
        Map<Integer, Long> byKey = rowPositions(table, dataFile(table, name));
        long[] positions = new long[keys.length];
        for (int i = 0; i < keys.length; i++) {
            positions[i] = byKey.get(keys[i]);
        }
        return positions;
    }

    private static DataFile dataFile(Table table, String name) throws Exception {
        try (CloseableIterable<FileScanTask> tasks = refreshed(table).newScan().planFiles()) {
            for (FileScanTask task : tasks) {
                if (fileName(task.file().location()).equals(name)) {
                    return task.file();
                }
            }
        }
        throw new AssertionError("No live data file " + name);
    }

    /** Every row of a data file, deleted or not, by key, at its position. */
    private static Map<Integer, Long> rowPositions(Table table, DataFile file) throws Exception {
        Map<Integer, Long> positions = new HashMap<>();
        try (CloseableIterable<Record> records =
                Parquet.read(table.io().newInputFile(file.location()))
                        .project(table.schema())
                        .createReaderFunc(
                                type -> GenericParquetReaders.buildReader(table.schema(), type))
                        .build()) {
            long pos = 0;
            for (Record record : records) {
                positions.put((Integer) record.getField("c1"), pos++);
            }
        }
        return positions;
    }

    /** Every live row of the files the part adds, by its key's bytes, as "file@position". */
    private Map<String, String> liveRowPositions(Table table, StagedIndexPart part)
            throws Exception {
        Map<String, String> out = new TreeMap<>();
        try (CloseableIterable<FileScanTask> tasks = refreshed(table).newScan().planFiles()) {
            for (FileScanTask task : tasks) {
                if (!part.files().containsValue(fileName(task.file().location()))) {
                    continue;
                }
                PositionDeleteIndex deleted =
                        new BaseDeleteLoader(df -> table.io().newInputFile(df.location()))
                                .loadPositionDeletes(task.deletes(), task.file().location());
                for (Map.Entry<Integer, Long> row : rowPositions(table, task.file()).entrySet()) {
                    if (!deleted.isDeleted(row.getValue())) {
                        out.put(
                                key(row.getKey()),
                                fileName(task.file().location()) + "@" + row.getValue());
                    }
                }
            }
        }
        return out;
    }

    private String key(int key) {
        KeyEncoder encoder =
                KeyEncoder.ofPrimaryKeyEncoder(
                        tableInfo.getRowType(),
                        tableInfo.getPhysicalPrimaryKeys(),
                        tableInfo.getTableConfig(),
                        tableInfo.isDefaultBucketKey());
        GenericRow row = new GenericRow(2);
        row.setField(0, key);
        return Arrays.toString(encoder.encodeKey(row));
    }

    /** The staged part published as the change of a snapshot, as a tablet server reads it. */
    private Map<String, String> published(@Nullable StagedIndexPart part) throws Exception {
        assertThat(part).isNotNull();
        Map<Integer, Integer> newIds = new HashMap<>();
        Map<Integer, String> added = new HashMap<>();
        for (Map.Entry<Integer, String> f : part.files().entrySet()) {
            newIds.put(f.getKey(), 100 + f.getKey());
            added.put(100 + f.getKey(), f.getValue());
        }
        long changeId = 4242L;
        PositionIndexStore.BucketPart publishedPart =
                store.publishStaged(part.stagingId(), changeId, bucket, part.part(), newIds);
        IndexRegistration registration =
                store.commitChange(
                        changeId,
                        -1,
                        IndexRegistration.NO_FILE_ID,
                        Collections.singletonMap(
                                bucket,
                                new PositionIndexStore.BucketChange(
                                        publishedPart, added, part.removedFiles())));
        PositionIndexStore.BucketData data =
                store.readChange(
                        new PositionIndexStore.ChainEntry(-1, 1, registration.manifest()),
                        bucket,
                        new File(tmp, "download"));
        assertThat(data.removedFiles).containsExactlyInAnyOrderElementsOf(part.removedFiles());
        RocksDB.loadLibrary();
        Map<String, String> index = new TreeMap<>();
        for (String sst : data.localSsts) {
            try (Options options = new Options();
                    SstFileReader reader = new SstFileReader(options);
                    ReadOptions readOptions = new ReadOptions()) {
                reader.open(sst);
                try (SstFileReaderIterator it = reader.newIterator(readOptions)) {
                    for (it.seekToFirst(); it.isValid(); it.next()) {
                        if (it.value().length == 0) {
                            continue;
                        }
                        FilePos pos = FilePos.decode(it.value());
                        index.put(
                                Arrays.toString(it.key()),
                                data.fileId2Name.get(pos.fileId()) + "@" + pos.rowPosition());
                    }
                }
            }
        }
        return index;
    }

    private static Map<Integer, String> rows(Table table) throws Exception {
        Map<Integer, String> out = new TreeMap<>();
        try (CloseableIterable<Record> records = IcebergGenerics.read(refreshed(table)).build()) {
            for (Record record : records) {
                out.put((Integer) record.getField("c1"), record.getField("c2").toString());
            }
        }
        return out;
    }

    private static List<String> liveFiles(Table table) throws Exception {
        List<String> names = new ArrayList<>();
        try (CloseableIterable<FileScanTask> tasks = refreshed(table).newScan().planFiles()) {
            for (FileScanTask task : tasks) {
                names.add(fileName(task.file().location()));
            }
        }
        return names;
    }

    private static List<DeleteFile> liveDeleteFiles(Table table) throws Exception {
        List<DeleteFile> deletes = new ArrayList<>();
        try (CloseableIterable<FileScanTask> tasks = refreshed(table).newScan().planFiles()) {
            for (FileScanTask task : tasks) {
                deletes.addAll(task.deletes());
            }
        }
        return deletes;
    }

    private static Set<String> deleteFilesOnDisk(Table table) throws Exception {
        return filesOnDisk(table, p -> p.endsWith(".puffin") || p.contains("-deletes-"));
    }

    private static Set<String> dataFilesOnDisk(Table table) throws Exception {
        return filesOnDisk(table, p -> p.endsWith(".parquet") && !p.contains("-deletes-"));
    }

    private static Set<String> filesOnDisk(Table table, java.util.function.Predicate<String> filter)
            throws Exception {
        Path data = new File(java.net.URI.create(table.location() + "/data")).toPath();
        if (!Files.exists(data)) {
            return Collections.emptySet();
        }
        try (Stream<Path> files = Files.walk(data)) {
            return files.map(Path::toString)
                    .filter(p -> !p.endsWith(".crc"))
                    .filter(filter)
                    .collect(Collectors.toSet());
        }
    }
}
