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
import org.apache.fluss.lake.committer.CommittedLakeSnapshot;
import org.apache.fluss.lake.committer.LakeCommitter.CommitContext;
import org.apache.fluss.lake.dv.FormatVersions;
import org.apache.fluss.lake.iceberg.IcebergLakeCatalog;
import org.apache.fluss.lake.iceberg.utils.IcebergSnapshotLineage;
import org.apache.fluss.lake.lakestorage.TestingLakeCatalogContext;
import org.apache.fluss.lake.writer.DeletionVectorWriterInitContext;
import org.apache.fluss.lake.writer.LakeWriter;
import org.apache.fluss.lake.writer.WriterMemoryPool;
import org.apache.fluss.metadata.ResolvedPartitionSpec;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.ChangeType;
import org.apache.fluss.record.GenericRecord;
import org.apache.fluss.row.BinaryString;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.DataTypes;

import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.ManifestReader;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.CloseableIterable;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nullable;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.apache.fluss.lake.committer.LakeCommitter.FLUSS_LAKE_SNAP_BASE_PROPERTY;
import static org.apache.fluss.lake.iceberg.utils.IcebergConversions.toIceberg;
import static org.apache.fluss.record.TestData.DEFAULT_REMOTE_DATA_DIR;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests that the first round of a re-created partition removes the dropped partition's lake files
 * in its one commit.
 */
class IcebergRecreatedPartitionCommitTest {

    private static final long TABLE_ID = 0L;
    // the partitions one round tiers first in the test of many
    private static final int MANY_PARTITIONS = 20_000;

    @TempDir private File warehouse;

    private Configuration configuration;
    private IcebergLakeTieringFactory tieringFactory;
    private IcebergCatalogProvider catalogProvider;
    private TablePath tablePath;
    private TableInfo tableInfo;

    @BeforeEach
    void beforeEach() {
        configuration = new Configuration();
        configuration.setString("warehouse", "file://" + warehouse);
        configuration.setString("type", "hadoop");
        configuration.setString("name", "test");
        tieringFactory = new IcebergLakeTieringFactory(configuration);
        catalogProvider = new IcebergCatalogProvider(configuration);
    }

    @ParameterizedTest
    @ValueSource(ints = {2, 3})
    void testFirstRoundOfARecreatedPartitionRemovesTheFilesOfTheDroppedOne(int formatVersion)
            throws Exception {
        Table table = createTable(formatVersion);
        TableBucket a = new TableBucket(TABLE_ID, 1L, 0);
        TableBucket b = new TableBucket(TABLE_ID, 2L, 0);

        // partitions seen for the first time have no lake files: nothing is removed
        long s1 =
                commitRound(
                        -1,
                        set("a", "b"),
                        write(a, "a", row(0, "v0", "a"), row(1, "v1", "a"), row(2, "v2", "a")),
                        write(b, "b", row(0, "v0", "b"), row(1, "v1", "b")));
        assertThat(liveRows(table))
                .containsExactlyInAnyOrder("0,v0,a", "1,v1,a", "2,v2,a", "0,v0,b", "1,v1,b");
        String firstFileOfA = onlyDataFileName(table, "a");

        // partition a's key 0 is updated, so its first file gets a delete file
        long s2 =
                commitRound(
                        s1,
                        Collections.emptySet(),
                        TestingRounds.prepare(
                                tieringFactory,
                                tableInfo,
                                a,
                                write(a, "a", row(0, "u0", "a")),
                                s1,
                                Collections.singletonMap(firstFileOfA, new long[] {0})));
        assertThat(liveRows(table))
                .containsExactlyInAnyOrder("0,u0,a", "1,v1,a", "2,v2,a", "0,v0,b", "1,v1,b");
        assertThat(liveDeleteFiles(table)).hasSize(1);

        // a is dropped and created again under a new id; its first round writes keys 0 and 5
        TableBucket recreated = new TableBucket(TABLE_ID, 3L, 0);
        long s3 =
                commitRound(
                        s2, set("a"), write(recreated, "a", row(0, "w0", "a"), row(5, "w5", "a")));

        // only the new partition's rows, and no delete file of the removed ones
        assertThat(liveRows(table))
                .containsExactlyInAnyOrder("0,w0,a", "5,w5,a", "0,v0,b", "1,v1,b");
        assertThat(liveDeleteFiles(table)).isEmpty();
        assertThat(dataFiles(table)).hasSize(2);
        // a commit of Fluss's own: the lineage check passes, and a lost registration finds it
        IcebergSnapshotLineage.checkDescendsFrom(refreshed(table), s2);
        try (IcebergLakeCommitter committer =
                new IcebergLakeCommitter(catalogProvider, tablePath)) {
            CommittedLakeSnapshot missing = committer.getMissingLakeSnapshot(s2);
            assertThat(missing).isNotNull();
            assertThat(missing.getLakeSnapshotId()).isEqualTo(s3);
        }

        // the next round of the partition removes nothing
        commitRound(s3, Collections.emptySet(), write(recreated, "a", row(6, "w6", "a")));
        assertThat(liveRows(table))
                .containsExactlyInAnyOrder("0,w0,a", "5,w5,a", "6,w6,a", "0,v0,b", "1,v1,b");
    }

    /**
     * The spec changes after the round's writers checked it: the partition column leaves it and the
     * string key column becomes its first field.
     */
    @Test
    void testFilesOfOtherPartitionsSurviveASpecChange() throws Exception {
        Table table = createTable(2, DataTypes.STRING(), "spec_change");
        long s1 =
                commitRound(
                        -1,
                        set("a", "b"),
                        write(new TableBucket(TABLE_ID, 1L, 0), "a", row("k", "v", "a")),
                        write(
                                new TableBucket(TABLE_ID, 2L, 0),
                                "b",
                                row("A", "v", "b"),
                                row("z", "v", "b")));
        IcebergWriteResult recreated =
                write(new TableBucket(TABLE_ID, 3L, 0), "a", row("k", "w", "a"));

        // another engine changes the spec before the round of the re-created partition commits
        refreshed(table).updateSpec().removeField(Expressions.ref("c3")).commit();
        commitRound(s1, set("a"), recreated);

        assertThat(liveRows(table)).containsExactlyInAnyOrder("k,w,a", "A,v,b", "z,v,b");
    }

    /** A round that tiers many partitions first plans the files of their earlier partitions. */
    @Test
    void testRoundThatTiersManyPartitionsFirst() throws Exception {
        Table table = createTable(3);
        long s1 =
                commitRound(
                        -1,
                        set("b"),
                        write(new TableBucket(TABLE_ID, 2L, 0), "b", row(0, "v0", "b")));
        Set<String> first = new HashSet<>();
        for (int i = 0; i < MANY_PARTITIONS; i++) {
            first.add("p" + i);
        }

        commitRound(s1, first, write(new TableBucket(TABLE_ID, 9L, 0), "p7", row(1, "w1", "p7")));

        assertThat(liveRows(table)).containsExactlyInAnyOrder("0,v0,b", "1,w1,p7");
    }

    // ------------------------------------------------------------------------------------------

    private long commitRound(
            long base, Set<String> firstTieredPartitions, IcebergWriteResult... writeResults)
            throws Exception {
        Map<String, String> properties = new HashMap<>();
        properties.put(FLUSS_LAKE_SNAP_BASE_PROPERTY, String.valueOf(base));
        FormatVersions.putSnapshotVersion(properties);
        try (IcebergLakeCommitter committer =
                new IcebergLakeCommitter(catalogProvider, tablePath)) {
            return committer
                    .commit(
                            committer.toCommittable(Arrays.asList(writeResults)),
                            new CommitContext(
                                    properties,
                                    Collections.emptyMap(),
                                    partitionsOf(firstTieredPartitions)))
                    .getCommittedSnapshotId();
        }
    }

    private Table createTable(int formatVersion) throws Exception {
        return createTable(formatVersion, DataTypes.INT(), "recreated_partition_v" + formatVersion);
    }

    private Table createTable(int formatVersion, DataType keyType, String name) throws Exception {
        tablePath = TablePath.of("iceberg", name);
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(
                                Schema.newBuilder()
                                        .column("c1", keyType)
                                        .column("c2", DataTypes.STRING())
                                        .column("c3", DataTypes.STRING())
                                        .primaryKey("c1", "c3")
                                        .build())
                        .partitionedBy("c3")
                        .distributedBy(1, "c1")
                        .property(ConfigOptions.TABLE_DATALAKE_ENABLED, true)
                        .property(ConfigOptions.TABLE_DATALAKE_DELETION_VECTORS_ENABLED, true)
                        .customProperty("iceberg.format-version", String.valueOf(formatVersion))
                        .build();
        try (IcebergLakeCatalog catalog = new IcebergLakeCatalog(configuration)) {
            catalog.createTable(tablePath, descriptor, new TestingLakeCatalogContext());
        }
        tableInfo =
                TableInfo.of(tablePath, TABLE_ID, 1, descriptor, DEFAULT_REMOTE_DATA_DIR, 1L, 1L);
        return catalogProvider.get().loadTable(toIceberg(tablePath));
    }

    /** Writes the rows of a round of {@code bucket} of partition {@code partition}, uncommitted. */
    private IcebergWriteResult write(TableBucket bucket, String partition, GenericRow... rows)
            throws Exception {
        try (LakeWriter<IcebergWriteResult> writer = createWriter(bucket, partition)) {
            long offset = 0;
            for (GenericRow row : rows) {
                writer.write(new GenericRecord(offset, offset, ChangeType.INSERT, row));
                offset++;
            }
            return writer.complete();
        }
    }

    private LakeWriter<IcebergWriteResult> createWriter(TableBucket bucket, String partition)
            throws Exception {
        return tieringFactory.createLakeWriter(
                new DeletionVectorWriterInitContext() {
                    @Override
                    public FsPath positionIndexDir() {
                        return new FsPath(warehouse.toURI().toString(), "dv-index");
                    }

                    @Nullable
                    @Override
                    public WriterMemoryPool writerMemoryPool() {
                        return null;
                    }

                    @Override
                    public long roundSnapshotId() {
                        return -1L;
                    }

                    @Override
                    public TablePath tablePath() {
                        return tablePath;
                    }

                    @Override
                    public TableBucket tableBucket() {
                        return bucket;
                    }

                    @Override
                    public String partition() {
                        return partition;
                    }

                    @Override
                    public TableInfo tableInfo() {
                        return tableInfo;
                    }

                    @Override
                    public int bucketCount() {
                        return tableInfo.getNumBuckets();
                    }
                });
    }

    private static GenericRow row(String c1, String c2, String c3) {
        GenericRow row = row(0, c2, c3);
        row.setField(0, BinaryString.fromString(c1));
        return row;
    }

    private static GenericRow row(int c1, String c2, String c3) {
        GenericRow row = new GenericRow(3);
        row.setField(0, c1);
        row.setField(1, BinaryString.fromString(c2));
        row.setField(2, BinaryString.fromString(c3));
        return row;
    }

    private static Set<ResolvedPartitionSpec> partitionsOf(Set<String> names) {
        Set<ResolvedPartitionSpec> partitions = new HashSet<>();
        for (String name : names) {
            partitions.add(
                    ResolvedPartitionSpec.fromPartitionName(Collections.singletonList("c3"), name));
        }
        return partitions;
    }

    private static Set<String> set(String... partitions) {
        return new HashSet<>(Arrays.asList(partitions));
    }

    private static List<String> liveRows(Table table) throws IOException {
        List<String> rows = new ArrayList<>();
        try (CloseableIterable<Record> records = IcebergGenerics.read(refreshed(table)).build()) {
            for (Record r : records) {
                rows.add(r.getField("c1") + "," + r.getField("c2") + "," + r.getField("c3"));
            }
        }
        return rows;
    }

    private static List<DataFile> dataFiles(Table table) throws IOException {
        List<DataFile> files = new ArrayList<>();
        for (ManifestFile manifest : refreshed(table).currentSnapshot().dataManifests(table.io())) {
            try (ManifestReader<DataFile> reader = ManifestFiles.read(manifest, table.io())) {
                reader.forEach(f -> files.add(f.copy()));
            }
        }
        return files;
    }

    private static String onlyDataFileName(Table table, String partition) throws IOException {
        List<String> names = new ArrayList<>();
        for (DataFile file : dataFiles(table)) {
            if (partition.equals(String.valueOf(file.partition().get(0, Object.class)))) {
                String location = file.location();
                names.add(location.substring(location.lastIndexOf('/') + 1));
            }
        }
        assertThat(names).hasSize(1);
        return names.get(0);
    }

    private static List<DeleteFile> liveDeleteFiles(Table table) throws IOException {
        List<DeleteFile> deletes = new ArrayList<>();
        for (ManifestFile manifest :
                refreshed(table).currentSnapshot().deleteManifests(table.io())) {
            try (ManifestReader<DeleteFile> reader =
                    ManifestFiles.readDeleteManifest(manifest, table.io(), table.specs())) {
                reader.forEach(d -> deletes.add(d.copy()));
            }
        }
        return deletes;
    }

    private static Table refreshed(Table table) {
        table.refresh();
        return table;
    }
}
