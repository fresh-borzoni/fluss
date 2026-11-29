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
import org.apache.fluss.exception.LakeTableExternallyModifiedException;
import org.apache.fluss.exception.LakeTableRolledBackException;
import org.apache.fluss.exception.LakeTableTieringStoppedException;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.lake.committer.CommittedLakeSnapshot;
import org.apache.fluss.lake.committer.LakeBaseChangedException;
import org.apache.fluss.lake.committer.LakeCommitRejectedException;
import org.apache.fluss.lake.committer.LakeCommitter.CommitContext;
import org.apache.fluss.lake.dv.FilePos;
import org.apache.fluss.lake.dv.FormatVersions;
import org.apache.fluss.lake.iceberg.IcebergLakeCatalog;
import org.apache.fluss.lake.iceberg.maintenance.CompactionHandOff;
import org.apache.fluss.lake.iceberg.maintenance.CompactionIndexWriter;
import org.apache.fluss.lake.iceberg.maintenance.IcebergRewriteDataFiles;
import org.apache.fluss.lake.iceberg.maintenance.RewriteDataFileResult;
import org.apache.fluss.lake.iceberg.source.IcebergLakeSource;
import org.apache.fluss.lake.iceberg.source.IcebergSplit;
import org.apache.fluss.lake.iceberg.testutils.CommitHookCatalog;
import org.apache.fluss.lake.iceberg.testutils.ExternalWrites;
import org.apache.fluss.lake.iceberg.tiering.writer.TaskWriterFactory;
import org.apache.fluss.lake.iceberg.utils.IcebergSnapshotLineage;
import org.apache.fluss.lake.lakestorage.TestingLakeCatalogContext;
import org.apache.fluss.lake.source.FileChangePlan;
import org.apache.fluss.lake.writer.DeletionVectorPreparer;
import org.apache.fluss.lake.writer.DeletionVectorWriterInitContext;
import org.apache.fluss.lake.writer.LakeWriter;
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
import org.apache.fluss.testutils.common.CommonTestUtils;
import org.apache.fluss.types.DataTypes;

import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.ManifestReader;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.RewriteFiles;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotRef;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.TableUtil;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.BaseDeleteLoader;
import org.apache.iceberg.data.IcebergGenericReader;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.deletes.PositionDeleteIndex;
import org.apache.iceberg.encryption.EncryptionManager;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.LocationProvider;
import org.apache.iceberg.io.TaskWriter;
import org.apache.iceberg.io.WriteResult;
import org.apache.iceberg.relocated.com.google.common.collect.Iterables;
import org.apache.iceberg.util.ContentFileUtil;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nullable;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.fluss.lake.committer.LakeCommitter.FLUSS_LAKE_SNAP_BASE_PROPERTY;
import static org.apache.fluss.lake.iceberg.utils.IcebergConversions.toIceberg;
import static org.apache.fluss.record.TestData.DEFAULT_REMOTE_DATA_DIR;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests preparing and committing the rounds of tables with deletion vectors. */
class IcebergDerivedCommitTest {

    private static final TableBucket BUCKET = new TableBucket(0, 0);

    private static final String FAIL_COMMIT = "fail-commit";
    // a snapshot property that makes FailingCatalog fail the commit before it applies it
    private static final String FAIL_BEFORE_COMMIT = "fail-before-commit";
    private static final String ROUND_PROPERTY = "test-round";
    private static final String SKEW_MS = "test-skew-ms";

    @TempDir private File tempWarehouseDir;

    private Configuration configuration;
    private IcebergLakeTieringFactory tieringFactory;
    private IcebergCatalogProvider catalogProvider;
    private TablePath tablePath;
    private TableInfo tableInfo;

    @BeforeEach
    void beforeEach() {
        configuration = new Configuration();
        configuration.setString("warehouse", "file://" + tempWarehouseDir);
        configuration.setString("type", "hadoop");
        configuration.setString("name", "test");
        tieringFactory = new IcebergLakeTieringFactory(configuration);
        catalogProvider = new IcebergCatalogProvider(configuration);
    }

    /** The abort deletes the round's prepared delete files, never one a snapshot references. */
    @ParameterizedTest
    @ValueSource(ints = {2, 3})
    void testRejectedCommitIsAbortedWithItsDeleteFiles(int formatVersion) throws Exception {
        Table table = createTable(formatVersion);
        long first = commitRows(0, 3);
        String file = onlyDataFileName(table);
        long base = commitDeletes(Collections.singletonList(file), 0, first);
        // Another engine appends a data file after the base, which the round must not miss.
        table.newAppend().appendFile(writeExternalDataFile(table, 100)).commit();
        Set<String> filesBefore = filesOnDisk();
        Snapshot snapshotBefore = refreshed(table).currentSnapshot();

        try (IcebergLakeCommitter committer =
                new IcebergLakeCommitter(catalogProvider, tablePath)) {
            IcebergCommittable committable =
                    committer.toCommittable(
                            Collections.singletonList(
                                    prepare(
                                            noData(),
                                            base,
                                            Collections.singletonMap(file, new long[] {1L}))));
            assertThat(committable.getDeleteFiles()).hasSize(1);
            // the round's delete file replaces the one of the base
            assertThat(committable.rewrittenDeleteFiles()).hasSize(1);
            assertThatThrownBy(
                            () ->
                                    committer.commit(
                                            committable, roundContext(base, new HashMap<>())))
                    .isInstanceOf(LakeCommitRejectedException.class)
                    .hasMessageContaining("on base snapshot " + base);
            committer.abort(committable);
        }

        assertThat(refreshed(table).currentSnapshot().snapshotId())
                .isEqualTo(snapshotBefore.snapshotId());
        // The prepared delete file is gone again, the base's delete file stays.
        assertThat(filesOnDisk()).isEqualTo(filesBefore);
        assertThat(countRows(table)).isEqualTo(3);
    }

    /**
     * The index and the lake disagree, which no retry of the round resolves. Dropping the deletes
     * would leave the old rows live next to the round's new ones.
     */
    @ParameterizedTest
    @ValueSource(ints = {2, 3})
    void testDeletesInAFileTheBaseDoesNotHaveStopTiering(int formatVersion) throws Exception {
        Table table = createTable(formatVersion);
        long base = commitRows(0, 3);
        Map<String, long[]> deletes = new HashMap<>();
        deletes.put(onlyDataFileName(table), new long[] {0L});
        deletes.put("not-in-the-base.parquet", new long[] {1L});
        Set<String> filesBefore = filesOnDisk();

        assertThatThrownBy(() -> prepare(noData(), base, deletes))
                .isInstanceOf(LakeTableTieringStoppedException.class)
                .hasMessageContaining("Tiering of " + table.name())
                .hasMessageContaining("stopped at lake snapshot " + base)
                .hasMessageContaining("not-in-the-base.parquet")
                .hasMessageContaining("rewrite_data_files");

        assertThat(refreshed(table).currentSnapshot().snapshotId()).isEqualTo(base);
        assertThat(filesOnDisk()).isEqualTo(filesBefore);
    }

    /**
     * Two buckets' deletes in one data file, like after another engine repartitioned the table:
     * committing both would lose one bucket's deletes. The stop keeps the lake's current snapshot.
     */
    @Test
    void testDataFileOfTwoBucketsStopsTiering() throws Exception {
        Table table = createTable(3);
        long base = commitRows(0, 3);
        String file = onlyDataFileName(table);
        Set<String> filesBefore = filesOnDisk();
        try (IcebergLakeCommitter committer =
                new IcebergLakeCommitter(catalogProvider, tablePath)) {
            IcebergCommittable committable =
                    committer.toCommittable(
                            Arrays.asList(
                                    prepare(
                                            noData(),
                                            base,
                                            Collections.singletonMap(file, new long[] {0L})),
                                    prepare(
                                            noData(),
                                            base,
                                            Collections.singletonMap(file, new long[] {1L}))));
            // another engine rewrites the manifests, which changes no data file
            refreshed(table).rewriteManifests().clusterBy(f -> "all").commit();
            long head = refreshed(table).currentSnapshot().snapshotId();
            assertThat(head).isNotEqualTo(base);
            assertThatThrownBy(
                            () ->
                                    committer.commit(
                                            committable, roundContext(base, new HashMap<>())))
                    .isInstanceOf(LakeCommitRejectedException.class)
                    .rootCause()
                    .isInstanceOfSatisfying(
                            LakeTableTieringStoppedException.class,
                            e -> assertThat(e.lakeSnapshotId()).isEqualTo(head))
                    .hasMessageContaining("stopped at lake snapshot " + base)
                    .hasMessageContaining("two buckets of the round delete rows of data file")
                    .hasMessageContaining(file);
            committer.abort(committable);
            assertThat(refreshed(table).currentSnapshot().snapshotId()).isEqualTo(head);
        }
        assertThat(filesOnDisk()).isEqualTo(filesBefore);
    }

    /** A writer missing the deletion vector context or its index directory closes its catalog. */
    @Test
    void testWriterWithoutItsDeletionVectorContextClosesItsCatalog() throws Exception {
        createTable(3);
        AtomicInteger opened = new AtomicInteger();
        AtomicInteger closed = new AtomicInteger();
        IcebergCatalogProvider tracking =
                new IcebergCatalogProvider(configuration) {
                    @Override
                    public Catalog get() {
                        HadoopCatalog catalog =
                                new HadoopCatalog() {
                                    @Override
                                    public void close() throws IOException {
                                        closed.incrementAndGet();
                                        super.close();
                                    }
                                };
                        catalog.setConf(new org.apache.hadoop.conf.Configuration());
                        catalog.initialize("test", new HashMap<>(configuration.toMap()));
                        opened.incrementAndGet();
                        return catalog;
                    }
                };

        assertThatThrownBy(() -> new IcebergLakeWriter(tracking, plainWriterContext()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("DeletionVectorWriterInitContext");
        assertThatThrownBy(() -> new IcebergLakeWriter(tracking, dvWriterContext(null)))
                .isInstanceOf(NullPointerException.class);
        assertThat(closed.get()).isEqualTo(opened.get());
    }

    /**
     * Iceberg passes a rewrite of files the round's deletes don't reference and would rebase the
     * round on it. The round's index change is relative to the base, so it would miss the rewrite.
     */
    @ParameterizedTest
    @ValueSource(ints = {2, 3})
    void testRewriteDuringCommitRejectsIt(int formatVersion) throws Exception {
        Table table = createTable(formatVersion);
        long first = commitRows(0, 3);
        long base = commitRows(3, 3);
        String fileOfFirst = addedDataFile(refreshed(table), first);
        String fileOfBase = addedDataFile(table, base);
        long[] rewrite = new long[1];
        CommitHookCatalog.armOnce(
                "iceberg." + tablePath.getTableName(),
                ROUND_PROPERTY,
                (b, pending, io) -> rewrite[0] = rewriteDataFile(loadTable(), fileOfBase));
        Set<String> filesBefore = filesOnDisk();

        try (IcebergLakeCommitter committer =
                new IcebergLakeCommitter(hookCatalogProvider(), tablePath)) {
            IcebergCommittable committable =
                    committer.toCommittable(
                            Collections.singletonList(
                                    prepare(
                                            noData(),
                                            base,
                                            Collections.singletonMap(
                                                    fileName(fileOfFirst), new long[] {0L}))));
            assertThatThrownBy(
                            () ->
                                    committer.commit(
                                            committable,
                                            roundContext(
                                                    base,
                                                    Collections.singletonMap(ROUND_PROPERTY, "1"))))
                    .isInstanceOf(LakeBaseChangedException.class)
                    .hasMessageContaining("on base snapshot " + base)
                    .rootCause()
                    .hasMessageContaining(
                            "would follow snapshot "
                                    + rewrite[0]
                                    + " (replace) rather than its base snapshot "
                                    + base);
            committer.abort(committable);
        } finally {
            CommitHookCatalog.disarm("iceberg." + tablePath.getTableName());
        }

        // The rewrite is the current snapshot, with nothing of the round on top of it.
        Snapshot current = refreshed(table).currentSnapshot();
        assertThat(current.snapshotId()).isEqualTo(rewrite[0]);
        assertThat(current.parentId()).isEqualTo(base);
        Set<String> added = new HashSet<>(filesOnDisk());
        added.removeAll(filesBefore);
        // Only the rewrite's data file is new: the round's delete file is gone again.
        assertThat(filesOf(added, "/data/"))
                .containsExactly(fileName(addedDataFile(refreshed(table), current.snapshotId())));
        assertThat(countRows(table)).isEqualTo(6);
    }

    /** A rewrite that changes no data file keeps the positions the round's deletes rely on. */
    @ParameterizedTest
    @ValueSource(ints = {2, 3})
    void testRewriteOfManifestsDuringCommitIsAllowed(int formatVersion) throws Exception {
        Table table = createTable(formatVersion);
        long first = commitRows(0, 3);
        long base = commitRows(3, 3);
        String fileOfFirst = addedDataFile(refreshed(table), first);
        long[] rewrite = new long[1];
        CommitHookCatalog.armOnce(
                "iceberg." + tablePath.getTableName(),
                ROUND_PROPERTY,
                (b, pending, io) -> {
                    Table t = loadTable();
                    t.rewriteManifests().rewriteIf(m -> true).commit();
                    t.refresh();
                    rewrite[0] = t.currentSnapshot().snapshotId();
                });

        long committed;
        try (IcebergLakeCommitter committer =
                new IcebergLakeCommitter(hookCatalogProvider(), tablePath)) {
            committed =
                    commitRound(
                            committer,
                            base,
                            Collections.singletonMap(ROUND_PROPERTY, "1"),
                            prepare(
                                    noData(),
                                    base,
                                    Collections.singletonMap(
                                            fileName(fileOfFirst), new long[] {0L})));
        } finally {
            CommitHookCatalog.disarm("iceberg." + tablePath.getTableName());
        }

        Snapshot rewriteOfManifests = refreshed(table).snapshot(rewrite[0]);
        assertThat(rewriteOfManifests.operation()).isEqualTo("replace");
        assertThat(rewriteOfManifests.parentId()).isEqualTo(base);
        assertThat(table.currentSnapshot().snapshotId()).isEqualTo(committed);
        assertThat(table.currentSnapshot().parentId()).isEqualTo(rewrite[0]);
        assertThat(countRows(table)).isEqualTo(5);
        // the commit retried on top of the rewrite, and its tag with it
        assertThat(table.refs().get(IcebergLakeCommitter.REGISTERED_TAG).snapshotId())
                .isEqualTo(committed);
    }

    /** The snapshot of a commit with an unknown outcome may be live and reference the files. */
    @Test
    void testCommitWithUnknownOutcomeKeepsItsDeleteFiles() throws Exception {
        Table table = createTable(3);
        long base = commitRows(0, 3);
        String fileName = onlyDataFileName(table);
        Set<String> filesBefore = filesOnDisk();

        // The catalog applies the commit, but the response is lost.
        Catalog failingCatalog = new FailingCatalog();
        IcebergCatalogProvider failingProvider =
                new IcebergCatalogProvider(configuration) {
                    @Override
                    public Catalog get() {
                        return failingCatalog;
                    }
                };
        try (IcebergLakeCommitter committer =
                new IcebergLakeCommitter(failingProvider, tablePath)) {
            IcebergCommittable committable =
                    committer.toCommittable(
                            Collections.singletonList(
                                    prepare(
                                            noData(),
                                            base,
                                            Collections.singletonMap(fileName, new long[] {0L}))));
            assertThatThrownBy(
                            () ->
                                    committer.commit(
                                            committable,
                                            roundContext(
                                                    base,
                                                    Collections.singletonMap(FAIL_COMMIT, "true"))))
                    .isInstanceOf(IOException.class)
                    .isNotInstanceOf(LakeCommitRejectedException.class)
                    .hasCauseInstanceOf(CommitStateUnknownException.class);
        }

        Set<String> added = new HashSet<>(filesOnDisk());
        added.removeAll(filesBefore);
        Set<String> dataFiles = filesOf(added, "/data/");
        assertThat(dataFiles).hasSize(1);
        // The live snapshot references the kept deletion vector.
        List<DeleteFile> deletes = new ArrayList<>();
        refreshed(table).currentSnapshot().addedDeleteFiles(table.io()).forEach(deletes::add);
        assertThat(deletes).hasSize(1);
        assertThat(dataFiles).allMatch(f -> deletes.get(0).location().endsWith(f));
        assertThat(countRows(table)).isEqualTo(2);
    }

    /** A rollback past the registered snapshot is found until it is undone. */
    @Test
    void testRollbackIsFound() throws Exception {
        Table table = createTable(3);
        long first = commitRows(0, 3);
        long second = commitRows(3, 3);
        try (IcebergLakeCommitter committer =
                new IcebergLakeCommitter(catalogProvider, tablePath)) {
            checkDescendsFrom(first);
            checkDescendsFrom(second);

            // As Spark's rollback_to_snapshot does.
            table.manageSnapshots().rollbackTo(first).commit();
            checkDescendsFrom(first);
            assertThatThrownBy(() -> checkDescendsFrom(second))
                    .isInstanceOfSatisfying(
                            LakeTableRolledBackException.class,
                            e -> assertThat(e.lakeSnapshotId()).isEqualTo(first))
                    .hasMessageContaining("rolled back outside Fluss")
                    .hasMessageContaining("current snapshot " + first)
                    .hasMessageContaining("is not snapshot " + second)
                    .hasMessageContaining(
                            "set_current_snapshot('iceberg.derived_commit_v3', " + second + ")");

            // Another engine commits on top of the rolled-back snapshot.
            refreshed(table).newAppend().appendFile(writeExternalDataFile(table, 100)).commit();
            assertThatThrownBy(() -> checkDescendsFrom(second))
                    .isInstanceOf(LakeTableRolledBackException.class);

            // A round on the registered snapshot is refused before its commit.
            assertThatThrownBy(
                            () ->
                                    committer.commit(
                                            committer.toCommittable(Collections.emptyList()),
                                            roundContext(second, new HashMap<>())))
                    .isInstanceOf(LakeCommitRejectedException.class)
                    .hasCauseInstanceOf(LakeTableRolledBackException.class);

            // Undone: the registered snapshot is current again, then a descendant of it.
            refreshed(table).manageSnapshots().setCurrentSnapshot(second).commit();
            checkDescendsFrom(second);
            commitRows(6, 1);
            checkDescendsFrom(second);
        }
    }

    /**
     * An INSERT, DELETE or copy-on-write UPDATE by another engine after the registered snapshot
     * stops tiering, also after Fluss committed on top. Undoing the write resumes it.
     */
    @ParameterizedTest
    @CsvSource({"2, append", "3, append", "2, delete", "3, delete", "2, overwrite", "3, overwrite"})
    void testRowsWrittenByAnotherEngineAreFound(int formatVersion, String operation)
            throws Exception {
        Table table = createTable(formatVersion);
        long registered = commitRows(0, 3);
        long write = ExternalWrites.write(refreshed(table), operation);
        String lakeTable = "iceberg." + tablePath.getTableName();
        try (IcebergLakeCommitter committer =
                new IcebergLakeCommitter(catalogProvider, tablePath)) {
            assertExternalWrite(committer, registered, write, operation, lakeTable);
            // A commit of Fluss on top does not hide the write.
            commitRows(3, 1);
            assertExternalWrite(committer, registered, write, operation, lakeTable);

            // Undone: the snapshot before the write is current again.
            refreshed(table).manageSnapshots().setCurrentSnapshot(registered).commit();
            checkDescendsFrom(registered);
            commitRows(4, 1);
            checkDescendsFrom(registered);
        }
    }

    /** The snapshot a stopped table's tiering waits to change: -1 before the first commit. */
    @ParameterizedTest
    @ValueSource(ints = {2, 3})
    void testCurrentSnapshotOfTheLakeTable(int formatVersion) throws Exception {
        createTable(formatVersion);
        assertThat(tieringFactory.currentSnapshotId(tableInfo)).isEqualTo(-1L);
        long first = commitRows(0, 3);
        assertThat(tieringFactory.currentSnapshotId(tableInfo)).isEqualTo(first);
        long second = commitRows(3, 3);
        assertThat(tieringFactory.currentSnapshotId(tableInfo)).isEqualTo(second);
    }

    /** Rewrites by another engine keep the rows, so tiering goes on. */
    @ParameterizedTest
    @ValueSource(ints = {2, 3})
    void testRewritesByAnotherEnginePass(int formatVersion) throws Exception {
        Table table = createTable(formatVersion);
        commitRows(0, 3);
        long registered = commitRows(3, 3);
        rewriteDataFile(refreshed(table), addedDataFile(table, registered));
        refreshed(table).rewriteManifests().rewriteIf(m -> true).commit();
        try (IcebergLakeCommitter committer =
                new IcebergLakeCommitter(catalogProvider, tablePath)) {
            checkDescendsFrom(registered);
        }
    }

    private void assertExternalWrite(
            IcebergLakeCommitter committer,
            long registered,
            long write,
            String operation,
            String lakeTable) {
        for (ThrowingCallable check :
                Arrays.<ThrowingCallable>asList(
                        () -> checkDescendsFrom(registered),
                        () ->
                                committer.commit(
                                        committer.toCommittable(Collections.emptyList()),
                                        roundContext(registered, new HashMap<>())))) {
            assertThatThrownBy(check)
                    .satisfiesAnyOf(
                            e ->
                                    assertThat(e)
                                            .isInstanceOf(
                                                    LakeTableExternallyModifiedException.class),
                            e ->
                                    assertThat(e)
                                            .isInstanceOf(LakeCommitRejectedException.class)
                                            .hasCauseInstanceOf(
                                                    LakeTableExternallyModifiedException.class));
        }
        long current = refreshed(loadTable()).currentSnapshot().snapshotId();
        for (ThrowingCallable check :
                Collections.<ThrowingCallable>singletonList(() -> checkDescendsFrom(registered))) {
            assertThatThrownBy(check)
                    .isInstanceOfSatisfying(
                            LakeTableExternallyModifiedException.class,
                            e -> assertThat(e.lakeSnapshotId()).isEqualTo(current))
                    .isNotInstanceOf(LakeTableRolledBackException.class)
                    .hasMessageContaining(
                            "snapshot "
                                    + write
                                    + " of its lake table changed rows outside Fluss (operation '"
                                    + operation
                                    + "'")
                    .hasMessageContaining("after snapshot " + registered)
                    .hasMessageContaining(
                            "set_current_snapshot('" + lakeTable + "', " + registered + ")");
        }
    }

    /**
     * The hand-off maps every key that survived the deletes to its row in the new files, keyed as
     * the re-index keys rows, and names the replaced files.
     */
    @ParameterizedTest
    @ValueSource(ints = {2, 3})
    void testCompactionHandsItsPositionsOver(int formatVersion) throws Exception {
        Table table = createTable(formatVersion);
        List<String> inputs = new ArrayList<>();
        for (int from = 0; from < 9; from += 3) {
            long snapshotId = commitRows(from, 3);
            inputs.add(addedDataFile(refreshed(table), snapshotId));
        }
        long third = table.currentSnapshot().snapshotId();
        // keys 1 and 7 are deleted before the compaction, by a deletion vector or position deletes
        Map<String, long[]> deletes = new HashMap<>();
        deletes.put(fileName(inputs.get(0)), new long[] {1L});
        deletes.put(fileName(inputs.get(2)), new long[] {1L});
        long read = commitRound(third, prepare(noData(), third, deletes));

        TableBucket bucket = new TableBucket(tableInfo.getTableId(), 0);
        RewriteDataFileResult result =
                new IcebergRewriteDataFiles(refreshed(table), null, bucket)
                        .onSnapshot(read)
                        .handOffPositions(new CompactionIndexWriter(tableInfo, bucket, null))
                        .execute();
        assertThat(result).isNotNull();
        CompactionHandOff handOff = result.handOff();
        assertThat(handOff).isNotNull();
        assertThat(handOff.readSnapshotId()).isEqualTo(read);
        assertThat(handOff.removedFiles())
                .containsExactlyInAnyOrderElementsOf(
                        inputs.stream().map(f -> fileName(f)).collect(Collectors.toList()));
        List<DataFile> outputs = new ArrayList<>();
        result.addedDataFiles().forEach(outputs::add);
        assertThat(handOff.files())
                .containsExactlyInAnyOrderElementsOf(
                        outputs.stream()
                                .map(f -> fileName(f.location()))
                                .collect(Collectors.toList()));
        // the deletion vectors and position deletes of the replaced files go with them
        assertThat(result.deletedDeleteFiles()).hasSize(2);

        Map<String, String> handedOver = handedOver(handOff);

        // The rewrite commits with the round on the snapshot it read.
        long rewrite = commitRewrite(result);
        assertThat(refreshed(table).snapshot(rewrite).parentId()).isEqualTo(read);
        assertThat(liveDeleteFiles(table)).isEmpty();
        assertThat(lineage(table).keySet()).containsExactly(0, 2, 3, 4, 5, 6, 8);
        assertThat(handedOver).isEqualTo(reindexed(table));
    }

    /**
     * A hand-off whose memory limit is below the compaction's keys merges its spilled runs into
     * what a re-index finds, and deletes them on close.
     */
    @ParameterizedTest
    @ValueSource(ints = {2, 3})
    void testCompactionHandOffSpillsSortedRuns(int formatVersion) throws Exception {
        Table table = createTable(formatVersion);
        // every file spans the key range, so the sorted runs overlap
        for (int i = 0; i < 8; i++) {
            commitKeys(i, i + 8, i + 16);
        }
        TableBucket bucket = new TableBucket(tableInfo.getTableId(), 0);
        File sortDir = new File(tempWarehouseDir, "sort");
        List<Integer> runsAfterGroup = new ArrayList<>();
        // at a 4 KB target the test's files are medium: two groups of four, of 12 rows each
        RewriteDataFileResult result =
                new IcebergRewriteDataFiles(refreshed(table), null, bucket) {
                    @Override
                    protected void groupCompleted(int groupIndex) {
                        runsAfterGroup.add(filesUnder(sortDir).size());
                    }
                }.targetSizeInBytes(4096)
                        .tiered(3)
                        .handOffPositions(new CompactionIndexWriter(tableInfo, bucket, sortDir, 5))
                        .execute();
        assertThat(result).isNotNull();
        assertThat(result.deletedDataFiles()).hasSize(8);
        assertThat(runsAfterGroup).containsExactly(2, 4);
        CompactionHandOff handOff = result.handOff();
        assertThat(handOff).isNotNull();
        Map<String, String> handedOver = handedOver(handOff);
        assertThat(filesUnder(sortDir)).isEmpty();

        commitRewrite(result);
        assertThat(lineage(refreshed(table)).keySet()).hasSize(24);
        assertThat(handedOver).isEqualTo(reindexed(table));
    }

    /** The round commits the finished group; nothing of the stopped group is left behind. */
    @ParameterizedTest
    @ValueSource(ints = {2, 3})
    void testStoppedCompactionKeepsTheFileGroupsItFinished(int formatVersion) throws Exception {
        Table table = createTable(formatVersion);
        for (int i = 0; i < 8; i++) {
            commitRows(3 * i, 3);
        }
        TableBucket bucket = new TableBucket(tableInfo.getTableId(), 0);
        // at a 4 KB target the test's files are medium: two groups of four
        IcebergRewriteDataFiles stopping =
                new IcebergRewriteDataFiles(refreshed(table), null, bucket) {
                    @Override
                    protected void groupCompleted(int groupIndex) {
                        requestStop();
                    }
                }.targetSizeInBytes(4096).tiered(3);
        Set<String> filesBefore = filesOnDisk();
        RewriteDataFileResult result = stopping.execute();
        assertThat(result).isNotNull();
        assertThat(result.deletedDataFiles()).hasSize(4);
        assertThat(result.addedDataFiles()).hasSize(1);
        Set<String> added = new HashSet<>(filesOnDisk());
        added.removeAll(filesBefore);
        assertThat(filesOf(added, "/data/"))
                .containsExactly(fileName(result.addedDataFiles().iterator().next().location()));

        commitRewrite(result);
        assertThat(dataFiles(refreshed(table))).hasSize(5);
        assertThat(countRows(table)).isEqualTo(24);

        // a compaction stopped before it starts returns nothing
        IcebergRewriteDataFiles stopped =
                new IcebergRewriteDataFiles(refreshed(table), null, bucket)
                        .targetSizeInBytes(4096)
                        .tiered(3);
        stopped.requestStop();
        assertThat(stopped.execute()).isNull();
    }

    /** Compacts the base's files after the table moved on, and nothing on an unknown snapshot. */
    @Test
    void testCompactionReadsTheRoundsBase() throws Exception {
        Table table = createTable(3);
        for (int i = 0; i < 3; i++) {
            commitRows(3 * i, 3);
        }
        long base = refreshed(table).currentSnapshot().snapshotId();
        commitRows(9, 3);
        TableBucket bucket = new TableBucket(tableInfo.getTableId(), 0);
        RewriteDataFileResult result =
                new IcebergRewriteDataFiles(refreshed(table), null, bucket)
                        .tiered(3)
                        .onSnapshot(base)
                        .execute();
        assertThat(result).isNotNull();
        assertThat(result.snapshotId()).isEqualTo(base);
        assertThat(result.deletedDataFiles()).hasSize(3);
        assertThat(
                        new IcebergRewriteDataFiles(refreshed(table), null, bucket)
                                .tiered(3)
                                .onSnapshot(4242L)
                                .execute())
                .isNull();
    }

    /** Commits the rewrite with an empty round on the snapshot it read; returns its snapshot. */
    private long commitRewrite(RewriteDataFileResult result) throws Exception {
        long base = result.snapshotId();
        return commitRound(
                base,
                prepare(
                        new IcebergWriteResult(
                                WriteResult.builder().build(),
                                refreshed(loadTable()).specs(),
                                result),
                        base,
                        Collections.emptyMap()));
    }

    private static List<DataFile> dataFiles(Table table) throws IOException {
        List<DataFile> files = new ArrayList<>();
        try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
            for (FileScanTask task : tasks) {
                files.add(task.file());
            }
        }
        return files;
    }

    /** A compaction's hand-off as key to "file@position"; closes it. */
    private static Map<String, String> handedOver(CompactionHandOff handOff) {
        Map<String, String> out = new TreeMap<>();
        try {
            Iterator<Map.Entry<byte[], FilePos>> rows = handOff.rows();
            while (rows.hasNext()) {
                Map.Entry<byte[], FilePos> row = rows.next();
                out.put(
                        Arrays.toString(row.getKey()),
                        handOff.files().get(row.getValue().fileId())
                                + "@"
                                + row.getValue().rowPosition());
            }
        } finally {
            handOff.close();
        }
        return out;
    }

    /**
     * What a re-index of the table finds: every live row at its position. The files must have no
     * deletes, so a file's rows come in position order.
     */
    private Map<String, String> reindexed(Table table) throws IOException {
        KeyEncoder reindexKeys =
                KeyEncoder.ofPrimaryKeyEncoder(
                        tableInfo.getRowType().project(new int[] {0}),
                        tableInfo.getPhysicalPrimaryKeys(),
                        tableInfo.getTableConfig(),
                        tableInfo.isDefaultBucketKey());
        Map<String, String> out = new TreeMap<>();
        try (CloseableIterable<FileScanTask> tasks = refreshed(table).newScan().planFiles()) {
            for (FileScanTask task : tasks) {
                assertThat(task.deletes()).isEmpty();
                long pos = 0;
                try (CloseableIterable<Record> records =
                        new IcebergGenericReader(table.newScan(), true).open(task)) {
                    for (Record record : records) {
                        int key = (Integer) record.getField("c1");
                        out.put(
                                Arrays.toString(reindexKeys.encodeKey(GenericRow.of(key))),
                                fileName(task.file().location()) + "@" + pos++);
                    }
                }
            }
        }
        return out;
    }

    private static List<Path> filesUnder(File dir) {
        if (!dir.exists()) {
            return Collections.emptyList();
        }
        try (Stream<Path> files = Files.walk(dir.toPath())) {
            return files.filter(Files::isRegularFile).collect(Collectors.toList());
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * Once the registered snapshot expired, the latest tiered snapshot is missing only if a round
     * committed it on top of the registered one; otherwise rounds re-index instead of failing.
     */
    @Test
    void testMissingSnapshotAfterTheRegisteredOneExpired() throws Exception {
        createTable(3);
        long expired = 4242L;
        long older = 4141L;
        long onExpired;
        try (IcebergLakeCommitter committer =
                new IcebergLakeCommitter(catalogProvider, tablePath)) {
            onExpired = commitRound(committer, expired, new HashMap<>());
            // committed on the expired snapshot and never registered: missing
            assertThat(committer.getMissingLakeSnapshot(expired))
                    .isNotNull()
                    .extracting(CommittedLakeSnapshot::getLakeSnapshotId)
                    .isEqualTo(onExpired);
            // committed before the expired snapshot was registered: nothing is missing
            assertThat(committer.getMissingLakeSnapshot(older)).isNull();
        }
    }

    /** The properties of a snapshot of a newer format are not read for a missing snapshot. */
    @Test
    void testMissingSnapshotOfANewerFormatIsRejected() throws Exception {
        createTable(3);
        long expired = 4242L;
        try (IcebergLakeCommitter committer =
                new IcebergLakeCommitter(catalogProvider, tablePath)) {
            long onExpired =
                    commitRound(
                            committer,
                            expired,
                            Collections.singletonMap(
                                    FormatVersions.SNAPSHOT_FORMAT_VERSION_PROPERTY, "2"));

            assertThatThrownBy(() -> committer.getMissingLakeSnapshot(expired))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage(
                            "Cannot read the deletion vector properties of lake snapshot "
                                    + onExpired
                                    + ": its format version 2 is unknown; this Fluss version"
                                    + " reads format versions up to 1.");
        }
    }

    /**
     * Of two first rounds, like from the tiering service that lost the table and the one that took
     * it over, the second to commit is rejected and may run again on the first one's snapshot.
     */
    @Test
    void testFirstRoundsLandOnlyOnTheTableWithoutData() throws Exception {
        Table table = createTable(3);
        try (IcebergLakeCommitter first = new IcebergLakeCommitter(catalogProvider, tablePath);
                IcebergLakeCommitter second =
                        new IcebergLakeCommitter(catalogProvider, tablePath)) {
            long landed = commitRound(first, -1, new HashMap<>());
            assertThatThrownBy(() -> commitRound(second, -1, new HashMap<>()))
                    .isInstanceOf(LakeBaseChangedException.class);
            assertThat(refreshed(table).currentSnapshot().snapshotId()).isEqualTo(landed);
        }
    }

    /** Another commit since the plan rejects the round; one planned on that commit lands. */
    @Test
    void testRoundOnAnExpiredBaseLandsOnlyOnThePlannedSnapshot() throws Exception {
        Table table = createTable(3);
        long expired = 4242L;
        commitRows(0, 3);
        long other;
        try (IcebergLakeCommitter committer =
                new IcebergLakeCommitter(catalogProvider, tablePath)) {
            other = commitRows(3, 3);
            assertThatThrownBy(() -> commitRound(committer, expired, new HashMap<>()))
                    .isInstanceOf(LakeBaseChangedException.class);
            assertThat(refreshed(table).currentSnapshot().snapshotId()).isEqualTo(other);
        }
        try (IcebergLakeCommitter committer =
                new IcebergLakeCommitter(catalogProvider, tablePath)) {
            long landed = commitRound(committer, expired, new HashMap<>());
            assertThat(refreshed(table).snapshot(landed).parentId()).isEqualTo(other);
        }
    }

    @Test
    void testRoundRemovesPositionDeletesOfRewrittenFiles() throws Exception {
        Table table = createTable(2);
        long first = commitRows(0, 3);
        String fileName = onlyDataFileName(table);
        long withDeletes = commitDeletes(Collections.singletonList(fileName), 0, first);
        List<DeleteFile> positionDeletes = liveDeleteFiles(refreshed(table));
        assertThat(positionDeletes).hasSize(1);
        String danglingDelete = positionDeletes.get(0).location();

        // Another engine rewrites the data file, leaving the position delete file behind, as
        // Spark's rewrite_data_files does without remove-dangling-deletes.
        long rewrite = rewriteAllDataFilesKeepingDeletes(refreshed(table), withDeletes);
        assertThat(liveDeleteFiles(refreshed(table)))
                .extracting(DeleteFile::location)
                .containsExactly(danglingDelete);
        assertThat(countRows(table)).isEqualTo(2);

        // The next round, on the rewrite, removes it.
        commitRound(rewrite);
        assertThat(liveDeleteFiles(refreshed(table))).isEmpty();
        assertThat(countRows(table)).isEqualTo(2);
    }

    /**
     * Only the first round after a start plans the whole base. Preparers that keep nothing across
     * rounds plan it every round.
     */
    @ParameterizedTest
    @ValueSource(ints = {2, 3})
    void testRoundsReadOnlyWhatChangedSinceTheRoundBefore(int formatVersion) throws Exception {
        Table table = createTable(formatVersion);
        commitRows(0, 3);
        String template = onlyDataFileName(table);
        DataFile templateFile = null;
        try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
            for (FileScanTask task : tasks) {
                templateFile = task.file();
            }
        }
        // many data files in many manifests, as tiering leaves them
        int manifests = 100;
        int filesPerManifest = 100;
        List<String> files = new ArrayList<>();
        for (int m = 0; m < manifests; m++) {
            AppendFiles append = table.newAppend();
            for (int i = 0; i < filesPerManifest; i++) {
                String name = "copy-" + m + "-" + i + "-" + template;
                append.appendFile(
                        DataFiles.builder(table.spec())
                                .copy(templateFile)
                                .withPath(templateFile.location().replace(template, name))
                                .build());
                files.add(name);
            }
            append.commit();
        }
        long base = refreshed(table).currentSnapshot().snapshotId();

        int rounds = 10;
        long[] scans = new long[2];
        LiveFilesIndex.Cache kept = new LiveFilesIndex.Cache();
        for (int cached = 0; cached < 2; cached++) {
            for (int r = 0; r < rounds; r++) {
                String file = files.get(cached * rounds + r);
                LiveFilesIndex.Cache cache = cached == 1 ? kept : new LiveFilesIndex.Cache();
                long scansBefore = cache.scans();
                IcebergWriteResult prepared;
                try (IcebergDeletionVectorPreparer preparer =
                        new IcebergDeletionVectorPreparer(
                                SharedIcebergTables.INSTANCE.acquire(
                                        catalogProvider, toIceberg(tablePath)),
                                cache)) {
                    prepared =
                            prepare(
                                    preparer,
                                    noData(),
                                    base,
                                    Collections.singletonMap(file, new long[] {1L}));
                }
                base = commitRound(base, prepared);
                scans[cached] += cache.scans() - scansBefore;
            }
        }
        assertThat(scans[0]).isEqualTo(rounds);
        assertThat(scans[1]).isEqualTo(1);
        // every round's delete landed on its file
        Set<String> deleted = new HashSet<>();
        for (DeleteFile delete : liveDeleteFiles(refreshed(table))) {
            deleted.add(fileName(ContentFileUtil.referencedDataFileLocation(delete)));
        }
        assertThat(deleted).containsExactlyInAnyOrderElementsOf(files.subList(0, 2 * rounds));
    }

    /**
     * Deletes that fit in the byte limit are loaded ahead, the rest while writing. Each file's new
     * delete file holds its earlier deletes and the round's, and replaces the old one.
     */
    @ParameterizedTest
    @ValueSource(ints = {2, 3})
    void testEveryRoundMergesTheEarlierDeletes(int formatVersion) throws Exception {
        Table table = createTable(formatVersion);
        int files = 12;
        int rows = 5;
        List<String> names = new ArrayList<>();
        Set<Integer> live = new HashSet<>();
        long base = 0;
        for (int f = 0; f < files; f++) {
            base = commitRows(f * rows, rows);
            names.add(fileName(addedDataFile(refreshed(table), base)));
            for (int key = f * rows; key < (f + 1) * rows; key++) {
                live.add(key);
            }
        }
        for (int round = 0; round < 4; round++) {
            Map<String, long[]> deletes = new HashMap<>();
            for (int f = 0; f < files; f++) {
                deletes.put(names.get(f), new long[] {round});
                live.remove(f * rows + round);
            }
            base = commitRound(base, prepare(noData(), base, deletes));
            assertThat(liveKeys(refreshed(table))).containsExactlyInAnyOrderElementsOf(live);
            // the round's deletes replaced each file's earlier ones
            assertThat(liveDeleteFiles(refreshed(table))).hasSize(files);
        }
    }

    /**
     * A deletion vector on format version 3, a file-scoped position delete file on version 2. They
     * commit with the round's own rows.
     */
    @ParameterizedTest
    @ValueSource(ints = {2, 3})
    void testPreparedDeleteFilesMergeTheCurrentOnes(int formatVersion) throws Exception {
        Table table = createTable(formatVersion);
        String file = commitFiles(table, 1, 5).get(0);
        long base =
                commitDeletes(
                        Collections.singletonList(file),
                        0,
                        refreshed(table).currentSnapshot().snapshotId());
        String location = locationsOf(refreshed(table), Collections.singletonList(file)).get(0);
        DeleteFile current = liveDeletesOf(table, location).get(0);
        // keys 10..12 in the round's own file
        IcebergWriteResult prepared =
                prepare(
                        writeRows(10, 3).get(0),
                        base,
                        Collections.singletonMap(file, new long[] {2L}));

        WriteResult deletes = prepared.getWriteResult();
        assertThat(deletes.deleteFiles()).hasSize(1);
        assertThat(ContentFileUtil.isDV(deletes.deleteFiles()[0])).isEqualTo(formatVersion >= 3);
        assertThat(ContentFileUtil.referencedDataFileLocation(deletes.deleteFiles()[0]))
                .isEqualTo(location);
        assertThat(deletes.rewrittenDeleteFiles())
                .extracting(DeleteFile::location)
                .containsExactly(current.location());
        assertThat(prepared.preparedDeletionVectors()).isNotNull();
        assertThat(prepared.preparedDeletionVectors().snapshotId()).isEqualTo(base);

        commitRound(base, prepared);
        assertThat(liveKeys(refreshed(table))).containsExactlyInAnyOrder(1, 3, 4, 10, 11, 12);
        List<DeleteFile> live = liveDeletesOf(table, location);
        assertThat(live).hasSize(1);
        assertThat(live.get(0).location()).isEqualTo(deletes.deleteFiles()[0].location());
        assertThat(positionsOf(loadDeletes(table, location, live))).containsExactly(0L, 2L);
    }

    /** The round's commit also replaces the position delete file from before the upgrade. */
    @Test
    void testDeletionVectorMergesPositionDeletesFromBeforeAnUpgrade() throws Exception {
        Table table = createTable(2);
        String file = commitFiles(table, 1, 5).get(0);
        long base =
                commitDeletes(
                        Collections.singletonList(file),
                        1,
                        refreshed(table).currentSnapshot().snapshotId());
        String location = locationsOf(refreshed(table), Collections.singletonList(file)).get(0);
        DeleteFile legacy = liveDeletesOf(table, location).get(0);
        assertThat(ContentFileUtil.isDV(legacy)).isFalse();
        refreshed(table).updateProperties().set("format-version", "3").commit();
        base = refreshed(table).currentSnapshot().snapshotId();
        assertThat(TableUtil.formatVersion(refreshed(table))).isEqualTo(3);

        IcebergWriteResult prepared =
                prepare(noData(), base, Collections.singletonMap(file, new long[] {3L}));
        assertThat(prepared.getWriteResult().deleteFiles()).hasSize(1);
        assertThat(ContentFileUtil.isDV(prepared.getWriteResult().deleteFiles()[0])).isTrue();
        assertThat(prepared.getWriteResult().rewrittenDeleteFiles())
                .extracting(DeleteFile::location)
                .containsExactly(legacy.location());

        commitRound(base, prepared);
        List<DeleteFile> live = liveDeletesOf(refreshed(table), location);
        assertThat(live).hasSize(1);
        assertThat(ContentFileUtil.isDV(live.get(0))).isTrue();
        assertThat(positionsOf(loadDeletes(table, location, live))).containsExactly(1L, 3L);
        assertThat(liveKeys(table)).containsExactlyInAnyOrder(0, 2, 4);
    }

    /**
     * The upgrade keeps the current snapshot, so the round's base stays. Its preparer writes
     * deletion vectors also when it prepared the round before the upgrade.
     */
    @Test
    void testRoundPreparedAgainAfterAnUpgradeWritesDeletionVectors() throws Exception {
        Table table = createTable(2);
        String file = commitFiles(table, 1, 5).get(0);
        long base = refreshed(table).currentSnapshot().snapshotId();
        try (DeletionVectorPreparer<IcebergWriteResult> preparer = preparer()) {
            IcebergWriteResult beforeUpgrade =
                    prepare(
                            preparer,
                            noData(),
                            base,
                            Collections.singletonMap(file, new long[] {1L}));
            assertThat(ContentFileUtil.isDV(beforeUpgrade.getWriteResult().deleteFiles()[0]))
                    .isFalse();
            refreshed(table).updateProperties().set("format-version", "3").commit();
            assertThat(refreshed(table).currentSnapshot().snapshotId()).isEqualTo(base);

            IcebergWriteResult again =
                    prepare(
                            preparer,
                            noData(),
                            base,
                            Collections.singletonMap(file, new long[] {1L}));
            commitRound(base, again);
            assertThat(ContentFileUtil.isDV(again.getWriteResult().deleteFiles()[0])).isTrue();
        }
        assertThat(liveKeys(table)).containsExactlyInAnyOrder(0, 2, 3, 4);
    }

    /** Closing deletes the files also once finished; closing before the end writes none. */
    @ParameterizedTest
    @ValueSource(ints = {2, 3})
    void testClosedPreparationLeavesNoDeleteFiles(int formatVersion) throws Exception {
        Table table = createTable(formatVersion);
        String file = commitFiles(table, 1, 5).get(0);
        long base = refreshed(table).currentSnapshot().snapshotId();
        Set<String> filesBefore = filesOnDisk();
        try (DeletionVectorPreparer<IcebergWriteResult> preparer = preparer()) {
            DeletionVectorPreparer.Preparation<IcebergWriteResult> finished =
                    preparer.start(BUCKET, base, 0L, 8L);
            finished.delete(file, Arrays.stream(new long[] {0L}).iterator());
            IcebergWriteResult prepared = finished.finish(noData());
            String written = prepared.getWriteResult().deleteFiles()[0].location();
            assertThat(table.io().newInputFile(written).exists()).isTrue();
            finished.close();
            assertThat(table.io().newInputFile(written).exists()).isFalse();

            DeletionVectorPreparer.Preparation<IcebergWriteResult> closed =
                    preparer.start(BUCKET, base, 0L, 8L);
            closed.delete(file, Arrays.stream(new long[] {1L}).iterator());
            closed.close();
            assertThatThrownBy(() -> closed.finish(noData()))
                    .isInstanceOf(IOException.class)
                    .hasMessageContaining("discarded");
            assertThatThrownBy(() -> closed.delete(file, Arrays.stream(new long[] {2L}).iterator()))
                    .isInstanceOf(IOException.class);
        }
        assertThat(filesOnDisk()).isEqualTo(filesBefore);
    }

    /** Files past the bound load when asked for; each file's deletes match the table's. */
    @Test
    void testPositionDeletesAreLoadedAheadWithinTheBound() throws Exception {
        Table table = createTable(3);
        List<String> names = commitFiles(table, 2, 5);
        commitDeletes(names, 1, refreshed(table).currentSnapshot().snapshotId());
        Map<String, List<DeleteFile>> deletesByFile = new HashMap<>();
        for (String location : locationsOf(refreshed(table), names)) {
            deletesByFile.put(location, liveDeletesOf(table, location));
        }
        long oneVector = deletesByFile.values().iterator().next().get(0).contentSizeInBytes();

        // {bound, files loaded ahead}
        long[][] bounds = {{0, 0}, {oneVector, 1}, {Long.MAX_VALUE, 2}};
        for (long[] bound : bounds) {
            PositionDeletesLoader.LoadedDeletes loaded =
                    new PositionDeletesLoader(table, 2, bound[0]).loadAhead(deletesByFile);
            assertThat(loaded.loadedAhead()).as("bound %s", bound[0]).isEqualTo(bound[1]);
            for (Map.Entry<String, List<DeleteFile>> e : deletesByFile.entrySet()) {
                assertThat(positionsOf(loaded.apply(e.getKey())))
                        .isEqualTo(positionsOf(loadDeletes(table, e.getKey(), e.getValue())));
            }
            assertThat(loaded.apply("no-deletes.parquet")).isNull();
        }
    }

    /** A write result without data, like a bucket whose round only deletes. */
    private IcebergWriteResult noData() {
        return new IcebergWriteResult(
                WriteResult.builder().build(), refreshed(loadTable()).specs(), null);
    }

    /**
     * {@code writeResult} with its delete files prepared on {@code base} as a tiering reader
     * prepares them: the deletes by data file name merged into those the data files have.
     */
    private IcebergWriteResult prepare(
            IcebergWriteResult writeResult, long base, Map<String, long[]> deletes)
            throws Exception {
        try (DeletionVectorPreparer<IcebergWriteResult> preparer = preparer()) {
            return prepare(preparer, writeResult, base, deletes);
        }
    }

    private static IcebergWriteResult prepare(
            DeletionVectorPreparer<IcebergWriteResult> preparer,
            IcebergWriteResult writeResult,
            long base,
            Map<String, long[]> deletes)
            throws Exception {
        DeletionVectorPreparer.Preparation<IcebergWriteResult> preparation =
                preparer.start(BUCKET, base, 0L, 8L);
        try {
            for (Map.Entry<String, long[]> e : deletes.entrySet()) {
                preparation.delete(e.getKey(), Arrays.stream(e.getValue()).iterator());
            }
            return preparation.finish(writeResult);
        } catch (Exception e) {
            preparation.close();
            throw e;
        }
    }

    @SuppressWarnings("unchecked")
    private DeletionVectorPreparer<IcebergWriteResult> preparer() throws IOException {
        return (DeletionVectorPreparer<IcebergWriteResult>)
                tieringFactory.createDeletionVectorPreparer(tableInfo);
    }

    /** The commit context of a round on {@code base}, as the tiering committer gives it. */
    private static CommitContext roundContext(long base, Map<String, String> properties) {
        Map<String, String> roundProperties = roundProperties(base);
        roundProperties.putAll(properties);
        return new CommitContext(roundProperties, Collections.emptyMap());
    }

    /** Commits a round of the write results on {@code base}; returns its snapshot. */
    private long commitRound(long base, IcebergWriteResult... writeResults) throws Exception {
        try (IcebergLakeCommitter committer =
                new IcebergLakeCommitter(catalogProvider, tablePath)) {
            return commitRound(committer, base, new HashMap<>(), writeResults);
        }
    }

    private static long commitRound(
            IcebergLakeCommitter committer,
            long base,
            Map<String, String> properties,
            IcebergWriteResult... writeResults)
            throws IOException {
        return committer
                .commit(
                        committer.toCommittable(Arrays.asList(writeResults)),
                        roundContext(base, properties))
                .getCommittedSnapshotId();
    }

    /** Checks the lineage of the table's current snapshot, as a round's commit does. */
    private void checkDescendsFrom(long snapshotId) {
        IcebergSnapshotLineage.checkDescendsFrom(refreshed(loadTable()), snapshotId);
    }

    /** Tiers {@code count} data files of {@code rows} rows each; returns their names. */
    private List<String> commitFiles(Table table, int count, int rows) throws Exception {
        List<String> names = new ArrayList<>();
        for (int f = 0; f < count; f++) {
            long snapshot = commitRows(f * rows, rows);
            names.add(fileName(addedDataFile(refreshed(table), snapshot)));
        }
        return names;
    }

    /** Deletes the row at {@code position} of every file on {@code base}; returns the snapshot. */
    private long commitDeletes(List<String> files, long position, long base) throws Exception {
        Map<String, long[]> deletes = new HashMap<>();
        for (String file : files) {
            deletes.put(file, new long[] {position});
        }
        return commitRound(base, prepare(noData(), base, deletes));
    }

    private static List<String> locationsOf(Table table, List<String> names) throws IOException {
        List<String> locations = new ArrayList<>();
        for (DataFile file : dataFiles(table)) {
            if (names.contains(fileName(file.location()))) {
                locations.add(file.location());
            }
        }
        assertThat(locations).hasSameSizeAs(names);
        return locations;
    }

    private static List<DeleteFile> liveDeletesOf(Table table, String location) throws IOException {
        table.refresh();
        try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
            for (FileScanTask task : tasks) {
                if (task.file().location().equals(location)) {
                    return task.deletes();
                }
            }
        }
        throw new AssertionError("No data file " + location);
    }

    private static PositionDeleteIndex loadDeletes(
            Table table, String location, List<DeleteFile> deletes) {
        return new BaseDeleteLoader(df -> table.io().newInputFile(df.location()))
                .loadPositionDeletes(deletes, location);
    }

    private static List<Long> positionsOf(PositionDeleteIndex index) {
        List<Long> positions = new ArrayList<>();
        index.forEach(positions::add);
        Collections.sort(positions);
        return positions;
    }

    /**
     * The spec requires a writer that moves rows to keep their {@code _row_id} and {@code
     * _last_updated_sequence_number}, stored or inherited. Version 2 has no row lineage.
     */
    @ParameterizedTest
    @ValueSource(ints = {2, 3})
    void testCompactionKeepsRowLineage(int formatVersion) throws Exception {
        Table table = createTable(formatVersion);
        List<String> inputs = new ArrayList<>();
        for (int from = 0; from < 9; from += 3) {
            long snapshotId = commitRows(from, 3);
            inputs.add(addedDataFile(refreshed(table), snapshotId));
        }
        long third = table.currentSnapshot().snapshotId();
        // key 4 is deleted before the compaction
        commitDeletes(Collections.singletonList(fileName(inputs.get(1))), 1, third);
        Map<Integer, List<Long>> before = lineage(refreshed(table));
        assertThat(before).hasSize(8).doesNotContainKey(4);

        RewriteDataFileResult result =
                new IcebergRewriteDataFiles(
                                refreshed(table), null, new TableBucket(tableInfo.getTableId(), 0))
                        .execute();
        assertThat(result).isNotNull();
        commitRewrite(result);
        assertThat(dataFiles(refreshed(table))).hasSize(1);

        Map<Integer, List<Long>> after = lineage(refreshed(table));
        assertThat(after).isEqualTo(before);
        if (formatVersion >= 3) {
            Set<Long> rowIds = new HashSet<>();
            for (List<Long> rowLineage : after.values()) {
                assertThat(rowLineage).doesNotContainNull();
                rowIds.add(rowLineage.get(0));
            }
            assertThat(rowIds).hasSize(after.size());
        } else {
            assertThat(after.values()).allSatisfy(l -> assertThat(l).isEmpty());
        }
    }

    /**
     * Every live row's lineage by key, read through Iceberg's metadata columns: [{@code _row_id},
     * {@code _last_updated_sequence_number}], or nothing on a table without row lineage.
     */
    static Map<Integer, List<Long>> lineage(Table table) throws IOException {
        boolean rowLineage = TableUtil.supportsRowLineage(table);
        org.apache.iceberg.Schema projection =
                rowLineage ? MetadataColumns.schemaWithRowLineage(table.schema()) : table.schema();
        Map<Integer, List<Long>> out = new TreeMap<>();
        try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
            for (FileScanTask task : tasks) {
                try (CloseableIterable<Record> records =
                        new IcebergGenericReader(table.newScan().project(projection), false)
                                .open(task)) {
                    for (Record record : records) {
                        List<Long> values = new ArrayList<>();
                        if (rowLineage) {
                            values.add((Long) record.getField(MetadataColumns.ROW_ID.name()));
                            values.add(
                                    (Long)
                                            record.getField(
                                                    MetadataColumns.LAST_UPDATED_SEQUENCE_NUMBER
                                                            .name()));
                        }
                        out.put((Integer) record.getField("c1"), values);
                    }
                }
            }
        }
        return out;
    }

    /** Version 1 has no deletes by position, so every round would fail at its first delete. */
    @Test
    void testTableWithFormatVersion1IsNotTiered() throws Exception {
        tablePath = TablePath.of("iceberg", "derived_commit_v1");
        TableDescriptor plain =
                TableDescriptor.builder()
                        .schema(
                                Schema.newBuilder()
                                        .column("c1", DataTypes.INT())
                                        .column("c2", DataTypes.STRING())
                                        .primaryKey("c1")
                                        .build())
                        .distributedBy(1, "c1")
                        .property(ConfigOptions.TABLE_DATALAKE_ENABLED, true)
                        .customProperty("iceberg.format-version", "1")
                        .build();
        try (IcebergLakeCatalog catalog = new IcebergLakeCatalog(configuration)) {
            catalog.createTable(tablePath, plain, new TestingLakeCatalogContext());
        }
        assertThat(TableUtil.formatVersion(loadTable())).isEqualTo(1);
        TableDescriptor withDeletionVectors =
                plain.withProperties(
                        Collections.singletonMap(
                                ConfigOptions.TABLE_DATALAKE_DELETION_VECTORS_ENABLED.key(),
                                "true"));
        TableInfo dvTableInfo =
                TableInfo.of(tablePath, 0, 1, withDeletionVectors, DEFAULT_REMOTE_DATA_DIR, 1L, 1L);

        assertThatThrownBy(() -> tieringFactory.validateTable(dvTableInfo))
                .hasMessageContaining("format version 1");
        // a table without deletion vectors passes
        tieringFactory.validateTable(
                TableInfo.of(tablePath, 0, 1, plain, DEFAULT_REMOTE_DATA_DIR, 1L, 1L));
    }

    /**
     * The base fence cannot tell what an expired snapshot changed, so the commit on the base is
     * refused. The rewrite plan moves the index to the current snapshot, so the round runs again
     * there instead of failing every time.
     */
    @ParameterizedTest
    @ValueSource(ints = {2, 3})
    void testRewritePlanAcrossAnExpiredSnapshotMovesToTheCurrentOne(int formatVersion)
            throws Exception {
        Table table = createTable(formatVersion);
        commitRows(0, 3);
        long base = commitRows(3, 3);
        refreshed(table).rewriteManifests().rewriteIf(m -> true).commit();
        long expired = refreshed(table).currentSnapshot().snapshotId();
        refreshed(table).rewriteManifests().rewriteIf(m -> true).commit();
        long current = refreshed(table).currentSnapshot().snapshotId();
        assertThat(current).isNotEqualTo(expired);
        refreshed(table).expireSnapshots().expireSnapshotId(expired).commit();
        assertThat(refreshed(table).snapshot(expired)).isNull();
        assertThat(table.snapshot(base)).isNotNull();

        try (IcebergLakeCommitter committer =
                new IcebergLakeCommitter(catalogProvider, tablePath)) {
            assertThatThrownBy(() -> commitRound(committer, base, new HashMap<>()))
                    .isInstanceOf(LakeBaseChangedException.class);
        }

        FileChangePlan<IcebergSplit> plan =
                new IcebergLakeSource(configuration, tablePath).planFileChanges(base, null);
        assertThat(plan).isNotNull();
        assertThat(plan.getTargetSnapshotId()).isEqualTo(current);
        assertThat(plan.getAddedFiles()).isEmpty();
        assertThat(plan.getRemovedFiles()).isEmpty();

        // Once the index is at the current snapshot, the round commits on it.
        try (IcebergLakeCommitter committer =
                new IcebergLakeCommitter(catalogProvider, tablePath)) {
            long landed = commitRound(committer, current, new HashMap<>());
            assertThat(refreshed(table).snapshot(landed).parentId()).isEqualTo(current);
        }
    }

    /** The rewrite is planned from the base's and the current snapshot's files. */
    @Test
    void testRewritePlanAcrossAnExpiredSnapshotReindexesTheRewrite() throws Exception {
        Table table = createTable(3);
        long first = commitRows(0, 3);
        long base = commitRows(3, 3);
        String rewritten = addedDataFile(refreshed(table), first);
        long rewrite = rewriteDataFile(refreshed(table), rewritten);
        refreshed(table).rewriteManifests().rewriteIf(m -> true).commit();
        long current = refreshed(table).currentSnapshot().snapshotId();
        refreshed(table).expireSnapshots().expireSnapshotId(rewrite).commit();

        FileChangePlan<IcebergSplit> plan =
                new IcebergLakeSource(configuration, tablePath).planFileChanges(base, null);
        assertThat(plan).isNotNull();
        assertThat(plan.getTargetSnapshotId()).isEqualTo(current);
        assertThat(plan.getAddedFiles()).hasSize(1);
        assertThat(plan.getRemovedFiles().values())
                .flatExtracting(Map::values)
                .containsExactly(Collections.singletonList(fileName(rewritten)));
    }

    /**
     * The base and the current snapshot hold different numbers of live rows, so tiering stops
     * instead of indexing the other engine's row at Fluss's offsets.
     */
    @Test
    void testForeignInsertHiddenByAnExpiredSnapshotStopsTiering() throws Exception {
        Table table = createTable(3);
        commitRows(0, 3);
        long base = commitRows(3, 3);
        refreshed(table)
                .newAppend()
                .appendFile(writeExternalDataFile(refreshed(table), 1))
                .commit();
        long foreign = refreshed(table).currentSnapshot().snapshotId();
        refreshed(table).rewriteManifests().rewriteIf(m -> true).commit();
        long current = refreshed(table).currentSnapshot().snapshotId();
        refreshed(table).expireSnapshots().expireSnapshotId(foreign).commit();
        assertThat(refreshed(table).snapshot(foreign)).isNull();
        assertThat(refreshed(table).snapshot(base)).isNotNull();

        assertThatThrownBy(
                        () ->
                                new IcebergLakeSource(configuration, tablePath)
                                        .planFileChanges(base, null))
                .isInstanceOf(LakeTableExternallyModifiedException.class)
                .hasMessageContaining(
                        "between snapshot "
                                + base
                                + ", which Fluss registered, and snapshot "
                                + current
                                + " expired")
                .hasMessageContaining("hold 6 and 7 live rows");
    }

    /**
     * Those rows are not in the index, so the first round would leave them live next to its own
     * versions of their keys. The tiering service's check refuses the table too.
     */
    @Test
    void testFirstRoundOnRowsAnotherEngineWroteIsRefused() throws Exception {
        Table table = createTable(3);
        table.newAppend().appendFile(writeExternalDataFile(table, 1)).commit();
        long external = refreshed(table).currentSnapshot().snapshotId();
        Set<String> filesBefore = filesOnDisk();

        try (IcebergLakeCommitter committer =
                new IcebergLakeCommitter(catalogProvider, tablePath)) {
            assertThatThrownBy(() -> commitRound(committer, -1, new HashMap<>()))
                    .isInstanceOf(LakeCommitRejectedException.class)
                    .hasRootCauseInstanceOf(LakeTableExternallyModifiedException.class)
                    .rootCause()
                    .hasMessageContaining("snapshot " + external)
                    .hasMessageContaining("before Fluss");
        }
        assertThat(refreshed(table).currentSnapshot().snapshotId()).isEqualTo(external);
        assertThat(filesOnDisk()).isEqualTo(filesBefore);
    }

    /** Fluss's own commits before the first registered snapshot do not stop the first round. */
    @Test
    void testFirstRoundOnFlussCommitsIsAllowed() throws Exception {
        Table table = createTable(3);
        long tiered = commitRows(0, 3);
        try (IcebergLakeCommitter committer =
                new IcebergLakeCommitter(catalogProvider, tablePath)) {
            long landed = commitRound(committer, -1, new HashMap<>());
            assertThat(refreshed(table).snapshot(landed).parentId()).isEqualTo(tiered);
        }
    }

    /**
     * A round lost before registering its snapshot is missing while the table descends from it.
     * After the rollback, rounds go on from the registered snapshot instead of stopping.
     */
    @Test
    void testRollbackToTheRegisteredSnapshotDropsALostRound() throws Exception {
        createTable(3);
        long registered;
        try (IcebergLakeCommitter committer =
                new IcebergLakeCommitter(catalogProvider, tablePath)) {
            registered = commitRound(committer, -1, new HashMap<>());
        }
        long lost;
        try (IcebergLakeCommitter committer =
                new IcebergLakeCommitter(catalogProvider, tablePath)) {
            lost = commitRound(committer, registered, new HashMap<>());
            assertThat(committer.getMissingLakeSnapshot(registered))
                    .isNotNull()
                    .extracting(CommittedLakeSnapshot::getLakeSnapshotId)
                    .isEqualTo(lost);
        }

        loadTable().manageSnapshots().rollbackTo(registered).commit();

        try (IcebergLakeCommitter committer =
                new IcebergLakeCommitter(catalogProvider, tablePath)) {
            assertThat(committer.getMissingLakeSnapshot(registered)).isNull();
            checkDescendsFrom(registered);
            long next = commitRound(committer, registered, new HashMap<>());
            assertThat(refreshed(loadTable()).snapshot(next).parentId()).isEqualTo(registered);
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {2, 3})
    void testDeleteFilesWrittenBeforeAFailedWriteAreDeleted(int formatVersion) throws Exception {
        Table table = createTable(formatVersion);
        long first = commitRows(0, 3);
        long second = commitRows(3, 3);
        String intact = fileName(addedDataFile(refreshed(table), first));
        String broken = fileName(addedDataFile(table, second));
        long withDeletes = commitDeletes(Collections.singletonList(broken), 0, second);
        // the delete file of the second data file is lost
        List<DeleteFile> deletes = liveDeleteFiles(refreshed(table));
        assertThat(deletes).hasSize(1);
        File lostFile = new File(java.net.URI.create(deletes.get(0).location()).getPath());
        assertThat(lostFile.delete()).isTrue();
        new File(lostFile.getParentFile(), "." + lostFile.getName() + ".crc").delete();
        Set<String> filesBefore = filesOnDisk();

        // the intact file's deletes come first, so they are written before the failure
        Map<String, long[]> deleted = new java.util.LinkedHashMap<>();
        deleted.put(intact, new long[] {1L});
        deleted.put(broken, new long[] {1L});
        assertThatThrownBy(() -> prepare(noData(), withDeletes, deleted))
                .isInstanceOf(Exception.class);
        assertThat(refreshed(table).currentSnapshot().snapshotId()).isEqualTo(withDeletes);
        assertThat(filesOnDisk()).isEqualTo(filesBefore);
    }

    /** The tag costs no catalog commit of its own, and the table keeps one such tag. */
    @Test
    void testRoundCommitTagsItsSnapshotInTheSameCatalogCommit() throws Exception {
        Table table = createTable(3);
        long base = commitRows(0, 3);
        int metadataFiles = metadataFiles(table);

        long first = roundCommit(base, false);
        assertThat(metadataFiles(table)).isEqualTo(metadataFiles + 1);
        assertThat(refreshed(table).refs().get(IcebergLakeCommitter.REGISTERED_TAG).snapshotId())
                .isEqualTo(first);
        long second = roundCommit(first, false);
        assertThat(metadataFiles(table)).isEqualTo(metadataFiles + 2);
        assertThat(refreshed(table).refs().get(IcebergLakeCommitter.REGISTERED_TAG).snapshotId())
                .isEqualTo(second);
        assertThat(refreshed(table).refs().values().stream().filter(SnapshotRef::isTag).count())
                .isEqualTo(1);
    }

    /** A re-indexed rewrite gets the tag when the next round checks that nothing is missing. */
    @Test
    void testRegisteredRewriteIsTaggedWhenTheNextRoundStarts() throws Exception {
        Table table = createTable(3);
        long first = commitRows(0, 3);
        long round = roundCommit(commitRows(3, 3), false);
        long rewrite = rewriteDataFile(refreshed(table), addedDataFile(refreshed(table), first));

        try (IcebergLakeCommitter committer =
                new IcebergLakeCommitter(
                        catalogProvider, tablePath, true, false, new IcebergCommitterState(0))) {
            assertThat(committer.getMissingLakeSnapshot(rewrite)).isNull();
        }
        assertThat(refreshed(table).refs().get(IcebergLakeCommitter.REGISTERED_TAG).snapshotId())
                .isEqualTo(rewrite);
        assertThat(refreshed(table).snapshot(round)).isNotNull();
    }

    /** The tag keeps the registered snapshot past the table's retention. */
    @Test
    void testExpiryAfterARoundKeepsTheRegisteredSnapshot() throws Exception {
        Table table = createTable(3);
        table.updateProperties()
                .set(org.apache.iceberg.TableProperties.MAX_SNAPSHOT_AGE_MS, "1")
                .set(org.apache.iceberg.TableProperties.MIN_SNAPSHOTS_TO_KEEP, "1")
                .commit();
        long older = commitRows(0, 3);
        long base = commitRows(3, 3);
        waitUntilOlderThanAMillisecond(base);

        long round = roundCommit(base, true);

        table = refreshed(table);
        assertThat(table.snapshot(older)).isNull();
        assertThat(table.snapshot(base)).isNull();
        assertThat(table.snapshot(round)).isNotNull();
        assertThat(table.refs().get(IcebergLakeCommitter.REGISTERED_TAG).snapshotId())
                .isEqualTo(round);
        assertThat(countRows(table)).isEqualTo(6);
    }

    /**
     * Like Iceberg's expiry: nothing younger than five days, then the last {@code
     * history.expire.min-snapshots-to-keep}, then one once the table unsets it. Deleting applies
     * the same retention as picking.
     */
    @Test
    void testExpiryKeepsWhatTheTableRetentionKeeps() throws Exception {
        Table table = createTable(3);
        long base = -1;
        for (int key = 0; key < 12; key++) {
            base = commitRows(key, 1);
        }
        long round = roundCommit(base, true);
        assertThat(Iterables.size(refreshed(table).snapshots())).isEqualTo(13);

        refreshed(table)
                .updateProperties()
                .set(org.apache.iceberg.TableProperties.MAX_SNAPSHOT_AGE_MS, "1")
                .set(org.apache.iceberg.TableProperties.MIN_SNAPSHOTS_TO_KEEP, "5")
                .commit();
        waitUntilOlderThanAMillisecond(round);
        round = roundCommit(round, true);
        assertThat(Iterables.size(refreshed(table).snapshots())).isEqualTo(5);

        refreshed(table)
                .updateProperties()
                .remove(org.apache.iceberg.TableProperties.MIN_SNAPSHOTS_TO_KEEP)
                .commit();
        waitUntilOlderThanAMillisecond(round);
        round = roundCommit(round, true);
        table = refreshed(table);
        assertThat(table.snapshots()).extracting(Snapshot::snapshotId).containsExactly(round);
        assertThat(countRows(table)).isEqualTo(12);
    }

    /**
     * Iceberg's incremental clean-up would delete the shared Puffin file once the snapshot that
     * replaced one of its deletion vectors expires.
     */
    @Test
    void testExpiryKeepsAPuffinFileOtherDeletionVectorsStillUse() throws Exception {
        Table table = createTable(3);
        table.updateProperties()
                .set(org.apache.iceberg.TableProperties.MAX_SNAPSHOT_AGE_MS, "1")
                .set(org.apache.iceberg.TableProperties.MIN_SNAPSHOTS_TO_KEEP, "1")
                .commit();
        List<String> names = commitFiles(table, 2, 5);
        long shared = commitDeletes(names, 1, refreshed(table).currentSnapshot().snapshotId());
        Set<String> puffins = new HashSet<>();
        for (DeleteFile delete : liveDeleteFiles(refreshed(table))) {
            puffins.add(delete.location());
        }
        assertThat(puffins).hasSize(1);
        String puffin = puffins.iterator().next();
        waitUntilOlderThanAMillisecond(shared);

        long replacing;
        long last;
        try (IcebergLakeCommitter committer =
                new IcebergLakeCommitter(
                        catalogProvider, tablePath, true, true, new IcebergCommitterState(0))) {
            replacing =
                    commitRound(
                            committer,
                            shared,
                            new HashMap<>(),
                            prepare(
                                    noData(),
                                    shared,
                                    Collections.singletonMap(names.get(0), new long[] {2L})));
            waitUntilOlderThanAMillisecond(replacing);
            last = commitRound(committer, replacing, new HashMap<>());
        }

        table = refreshed(table);
        assertThat(table.snapshot(shared)).isNull();
        assertThat(table.snapshot(replacing)).isNull();
        assertThat(table.currentSnapshot().snapshotId()).isEqualTo(last);
        assertThat(liveDeleteFiles(table)).extracting(DeleteFile::location).contains(puffin);
        assertThat(table.io().newInputFile(puffin).exists()).isTrue();
        assertThat(countRows(table)).isEqualTo(7);
    }

    /**
     * Without the tag, maintenance expires the registered snapshot and a re-index takes another
     * engine's row into the index, so union reads would show a row Fluss never had.
     */
    @Test
    void testTagKeepsTheLineageCheckOfAnExpiredHistory() throws Exception {
        Table table = createTable(3);
        commitRows(0, 3);
        long registered = roundCommit(commitRows(3, 3), false);
        refreshed(table)
                .newAppend()
                .appendFile(writeExternalDataFile(refreshed(table), 1))
                .commit();
        expireAsAnotherEngine(table);
        assertThat(refreshed(table).snapshot(registered)).isNotNull();

        assertThatThrownBy(() -> checkDescendsFrom(registered))
                .isInstanceOf(LakeTableExternallyModifiedException.class);
        assertThatThrownBy(
                        () ->
                                new IcebergLakeSource(configuration, tablePath)
                                        .planFileChanges(registered, null))
                .isInstanceOf(LakeTableExternallyModifiedException.class);

        // the same maintenance without the tag
        refreshed(table).manageSnapshots().removeTag(IcebergLakeCommitter.REGISTERED_TAG).commit();
        refreshed(table)
                .newAppend()
                .appendFile(writeExternalDataFile(refreshed(table), 2))
                .commit();
        expireAsAnotherEngine(table);
        assertThat(refreshed(table).snapshot(registered)).isNull();
        checkDescendsFrom(registered);
        FileChangePlan<IcebergSplit> plan =
                new IcebergLakeSource(configuration, tablePath).planFileChanges(registered, null);
        // a full re-index of the current snapshot, the foreign files included
        assertThat(plan).isNotNull();
        assertThat(plan.getAddedFiles()).hasSize(dataFiles(refreshed(table)).size());
    }

    /** Another engine's expiry applies the table's max ref age to refs without their own. */
    @Test
    void testTagOfARoundOutlivesTheMaxRefAgeOfTheTable() throws Exception {
        Table table = createTable(3);
        table.updateProperties()
                .set(org.apache.iceberg.TableProperties.MAX_REF_AGE_MS, "1")
                .commit();
        commitRows(0, 3);
        long registered = roundCommit(commitRows(3, 3), false);
        refreshed(table)
                .newAppend()
                .appendFile(writeExternalDataFile(refreshed(table), 1))
                .commit();

        expireAsAnotherEngineAfterRefAge(table, registered);

        assertThat(refreshed(table).snapshot(registered)).isNotNull();
        assertThatThrownBy(() -> checkDescendsFrom(registered))
                .isInstanceOf(LakeTableExternallyModifiedException.class);
    }

    /** Like {@link #testTagOfARoundOutlivesTheMaxRefAgeOfTheTable} for a re-indexed rewrite. */
    @Test
    void testTagOfARegisteredRewriteOutlivesTheMaxRefAgeOfTheTable() throws Exception {
        Table table = createTable(3);
        table.updateProperties()
                .set(org.apache.iceberg.TableProperties.MAX_REF_AGE_MS, "1")
                .commit();
        long first = commitRows(0, 3);
        roundCommit(commitRows(3, 3), false);
        long rewrite = rewriteDataFile(refreshed(table), addedDataFile(refreshed(table), first));
        try (IcebergLakeCommitter committer =
                new IcebergLakeCommitter(
                        catalogProvider, tablePath, true, false, new IcebergCommitterState(0))) {
            assertThat(committer.getMissingLakeSnapshot(rewrite)).isNull();
        }
        refreshed(table)
                .newAppend()
                .appendFile(writeExternalDataFile(refreshed(table), 1))
                .commit();

        expireAsAnotherEngineAfterRefAge(table, rewrite);

        assertThat(refreshed(table).snapshot(rewrite)).isNotNull();
        assertThatThrownBy(() -> checkDescendsFrom(rewrite))
                .isInstanceOf(LakeTableExternallyModifiedException.class);
    }

    // ------------------------------------------------------------------------------------------

    /** Expires as another engine does once the snapshot is past the table's 1 ms max ref age. */
    private void expireAsAnotherEngineAfterRefAge(Table table, long snapshotId) {
        waitUntilOlderThanAMillisecond(snapshotId);
        expireAsAnotherEngine(table);
    }

    /** Waits until the snapshot is older than the 1 ms maximum ages the tests set. */
    private void waitUntilOlderThanAMillisecond(long snapshotId) {
        long committedAt = refreshed(loadTable()).snapshot(snapshotId).timestampMillis();
        CommonTestUtils.waitUntil(
                () -> System.currentTimeMillis() > committedAt + 1,
                Duration.ofSeconds(10),
                "The clock did not pass 1 ms after snapshot " + snapshotId + ".");
    }

    /** Commits an empty round on {@code base}; returns its snapshot. */
    private long roundCommit(long base, boolean autoExpire) throws Exception {
        try (IcebergLakeCommitter committer =
                new IcebergLakeCommitter(
                        catalogProvider,
                        tablePath,
                        true,
                        autoExpire,
                        new IcebergCommitterState(0))) {
            return commitRound(committer, base, new HashMap<>());
        }
    }

    /** The metadata files of the table: one per catalog commit. */
    private int metadataFiles(Table table) {
        return ((HasTableOperations) refreshed(table))
                .operations()
                .current()
                .previousFiles()
                .size();
    }

    /** Expires every snapshot but the current and the tagged ones, as another engine can. */
    private void expireAsAnotherEngine(Table table) {
        refreshed(table)
                .expireSnapshots()
                .expireOlderThan(System.currentTimeMillis() + 1)
                .retainLast(1)
                .commit();
    }

    /** The snapshot properties of a round on {@code base}, as the tiering committer sets them. */
    private static Map<String, String> roundProperties(long base) {
        Map<String, String> properties = new HashMap<>();
        properties.put(FLUSS_LAKE_SNAP_BASE_PROPERTY, String.valueOf(base));
        FormatVersions.putSnapshotVersion(properties);
        return properties;
    }

    /**
     * Tiers rows with keys [from, from + count) in one data file, committed with a timestamp {@code
     * skewMs} off the clock, and returns the snapshot.
     */
    private long commitRowsAt(int from, int count, long skewMs) throws Exception {
        List<IcebergWriteResult> writeResults = new ArrayList<>();
        try (LakeWriter<IcebergWriteResult> writer = createWriter()) {
            for (int key = from; key < from + count; key++) {
                writer.write(insert(key, key, "v" + key));
            }
            writeResults.add(writer.complete());
        }
        IcebergCatalogProvider skewing =
                new IcebergCatalogProvider(configuration) {
                    @Override
                    public Catalog get() {
                        return new SkewingCatalog();
                    }
                };
        try (IcebergLakeCommitter committer = new IcebergLakeCommitter(skewing, tablePath)) {
            return committer
                    .commit(
                            committer.toCommittable(writeResults),
                            new CommitContext(
                                    Collections.singletonMap(SKEW_MS, String.valueOf(skewMs)),
                                    Collections.emptyMap()))
                    .getCommittedSnapshotId();
        }
    }

    private Table createTable(int formatVersion) throws Exception {
        tablePath = TablePath.of("iceberg", "derived_commit_v" + formatVersion);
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
                        .customProperty("iceberg.format-version", String.valueOf(formatVersion))
                        .build();
        try (IcebergLakeCatalog catalog = new IcebergLakeCatalog(configuration)) {
            catalog.createTable(tablePath, descriptor, new TestingLakeCatalogContext());
        }
        tableInfo = TableInfo.of(tablePath, 0, 1, descriptor, DEFAULT_REMOTE_DATA_DIR, 1L, 1L);
        return catalogProvider.get().loadTable(toIceberg(tablePath));
    }

    /** Tiers rows with keys [from, from + count) in one data file and returns the snapshot. */
    private long commitRows(int from, int count) throws Exception {
        int[] keys = new int[count];
        for (int i = 0; i < count; i++) {
            keys[i] = from + i;
        }
        return commitKeys(keys);
    }

    /** Tiers rows with the keys in one data file and returns the snapshot. */
    private long commitKeys(int... keys) throws Exception {
        List<IcebergWriteResult> writeResults = new ArrayList<>();
        try (LakeWriter<IcebergWriteResult> writer = createWriter()) {
            for (int key : keys) {
                writer.write(insert(key, key, "v" + key));
            }
            writeResults.add(writer.complete());
        }
        try (IcebergLakeCommitter committer =
                new IcebergLakeCommitter(catalogProvider, tablePath)) {
            return committer
                    .commit(
                            committer.toCommittable(writeResults),
                            new CommitContext(Collections.emptyMap(), Collections.emptyMap()))
                    .getCommittedSnapshotId();
        }
    }

    private Table loadTable() {
        return catalogProvider.get().loadTable(toIceberg(tablePath));
    }

    /** A catalog provider whose tables run the hooks of {@link CommitHookCatalog}. */
    private IcebergCatalogProvider hookCatalogProvider() {
        return new IcebergCatalogProvider(configuration) {
            @Override
            public Catalog get() {
                CommitHookCatalog catalog = new CommitHookCatalog();
                catalog.setConf(new org.apache.hadoop.conf.Configuration());
                catalog.initialize("test", new HashMap<>(configuration.toMap()));
                return catalog;
            }
        };
    }

    /** The location of the one data file {@code snapshotId} added. */
    private static String addedDataFile(Table table, long snapshotId) {
        List<String> locations = new ArrayList<>();
        table.snapshot(snapshotId)
                .addedDataFiles(table.io())
                .forEach(f -> locations.add(f.location()));
        assertThat(locations).hasSize(1);
        return locations.get(0);
    }

    private static String fileName(String location) {
        return location.substring(location.lastIndexOf('/') + 1);
    }

    /** Rewrites the live rows of {@code location} into a new file; returns the snapshot. */
    private static long rewriteDataFile(Table table, String location) throws Exception {
        long baseSnapshotId = table.currentSnapshot().snapshotId();
        RewriteFiles rewrite = table.newRewrite().validateFromSnapshot(baseSnapshotId);
        try (TaskWriter<Record> writer = TaskWriterFactory.createTaskWriter(table, null, 0, true);
                CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
            for (FileScanTask task : tasks) {
                if (!task.file().location().equals(location)) {
                    continue;
                }
                rewrite.deleteFile(task.file());
                task.deletes().forEach(rewrite::deleteFile);
                try (CloseableIterable<Record> records =
                        new IcebergGenericReader(table.newScan(), true).open(task)) {
                    for (Record record : records) {
                        writer.write(record.copy());
                    }
                }
            }
            for (DataFile file : writer.complete().dataFiles()) {
                rewrite.addFile(file);
            }
        }
        rewrite.commit();
        table.refresh();
        return table.currentSnapshot().snapshotId();
    }

    /** Writes rows with keys [from, from + count) in one data file, uncommitted. */
    private List<IcebergWriteResult> writeRows(int from, int count) throws Exception {
        List<IcebergWriteResult> writeResults = new ArrayList<>();
        try (LakeWriter<IcebergWriteResult> writer = createWriter()) {
            for (int key = from; key < from + count; key++) {
                writer.write(insert(key, key, "v" + key));
            }
            writeResults.add(writer.complete());
        }
        return writeResults;
    }

    private static List<Integer> liveKeys(Table table) throws Exception {
        table.refresh();
        List<Integer> keys = new ArrayList<>();
        try (CloseableIterable<Record> records = IcebergGenerics.read(table).build()) {
            for (Record record : records) {
                keys.add((Integer) record.getField("c1"));
            }
        }
        return keys;
    }

    private Table refreshed(Table table) {
        table.refresh();
        return table;
    }

    private static String onlyDataFileName(Table table) throws IOException {
        table.refresh();
        List<String> names = new ArrayList<>();
        try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
            for (FileScanTask task : tasks) {
                String location = task.file().location();
                names.add(location.substring(location.lastIndexOf('/') + 1));
            }
        }
        assertThat(names).hasSize(1);
        return names.get(0);
    }

    private static DataFile writeExternalDataFile(Table table, int key) throws Exception {
        try (TaskWriter<Record> writer = TaskWriterFactory.createTaskWriter(table, null, 0, true)) {
            Record record = org.apache.iceberg.data.GenericRecord.create(table.schema());
            record.setField("c1", key);
            record.setField("c2", "external");
            writer.write(record);
            DataFile[] files = writer.complete().dataFiles();
            assertThat(files).hasSize(1);
            return files[0];
        }
    }

    /** Rewrites every live row into a new data file; returns the rewrite's snapshot. */
    private static long rewriteAllDataFilesKeepingDeletes(Table table, long baseSnapshotId)
            throws Exception {
        RewriteFiles rewrite = table.newRewrite().validateFromSnapshot(baseSnapshotId);
        try (TaskWriter<Record> writer = TaskWriterFactory.createTaskWriter(table, null, 0, true);
                CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
            for (FileScanTask task : tasks) {
                rewrite.deleteFile(task.file());
                // the reader applies the task's deletes
                try (CloseableIterable<Record> records =
                        new IcebergGenericReader(table.newScan(), true).open(task)) {
                    for (Record record : records) {
                        writer.write(record.copy());
                    }
                }
            }
            for (DataFile file : writer.complete().dataFiles()) {
                rewrite.addFile(file);
            }
        }
        rewrite.commit();
        table.refresh();
        return table.currentSnapshot().snapshotId();
    }

    /** All live delete files of the current snapshot, also those no data file matches. */
    private static List<DeleteFile> liveDeleteFiles(Table table) throws IOException {
        List<DeleteFile> deletes = new ArrayList<>();
        for (ManifestFile manifest : table.currentSnapshot().deleteManifests(table.io())) {
            try (ManifestReader<DeleteFile> reader =
                    ManifestFiles.readDeleteManifest(manifest, table.io(), table.specs())) {
                for (DeleteFile delete : reader) {
                    deletes.add(delete.copy());
                }
            }
        }
        return deletes;
    }

    private Set<String> filesOnDisk() throws IOException {
        try (Stream<Path> files = Files.walk(tempWarehouseDir.toPath())) {
            return files.filter(Files::isRegularFile)
                    .map(Path::toString)
                    .filter(p -> p.contains("/data/"))
                    .collect(Collectors.toSet());
        }
    }

    private static Set<String> filesOf(Set<String> paths, String marker) {
        Set<String> out = new HashSet<>();
        for (String p : paths) {
            if (p.contains(marker) && !p.endsWith(".crc")) {
                out.add(p.substring(p.lastIndexOf('/') + 1));
            }
        }
        return out;
    }

    private static int countRows(Table table) throws Exception {
        table.refresh();
        int count = 0;
        try (CloseableIterable<Record> records = IcebergGenerics.read(table).build()) {
            for (Record ignored : records) {
                count++;
            }
        }
        return count;
    }

    private LakeWriter<IcebergWriteResult> createWriter() throws Exception {
        return tieringFactory.createLakeWriter(
                dvWriterContext(new FsPath(tempWarehouseDir.toURI().toString(), "dv-index")));
    }

    /** The writer context Fluss gives a table with deletion vectors, here of {@code indexDir}. */
    private DeletionVectorWriterInitContext dvWriterContext(@Nullable FsPath indexDir) {
        WriterInitContext plain = plainWriterContext();
        return new DeletionVectorWriterInitContext() {
            @Override
            public FsPath positionIndexDir() {
                return indexDir;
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
                return plain.tablePath();
            }

            @Override
            public TableBucket tableBucket() {
                return plain.tableBucket();
            }

            @Nullable
            @Override
            public String partition() {
                return plain.partition();
            }

            @Override
            public TableInfo tableInfo() {
                return plain.tableInfo();
            }

            @Override
            public int bucketCount() {
                return plain.bucketCount();
            }
        };
    }

    /** The writer context Fluss gives a table without deletion vectors. */
    private WriterInitContext plainWriterContext() {
        return new WriterInitContext() {
            @Override
            public TablePath tablePath() {
                return tablePath;
            }

            @Override
            public TableBucket tableBucket() {
                return new TableBucket(0, 0);
            }

            @Nullable
            @Override
            public String partition() {
                return null;
            }

            @Override
            public TableInfo tableInfo() {
                return tableInfo;
            }

            @Override
            public int bucketCount() {
                return tableInfo.getNumBuckets();
            }
        };
    }

    private static LogRecord insert(long offset, int c1, String c2) {
        GenericRow row = new GenericRow(2);
        row.setField(0, c1);
        row.setField(1, BinaryString.fromString(c2));
        return new GenericRecord(offset, 1_000_000_000L + offset, ChangeType.INSERT, row);
    }

    /**
     * A Hadoop catalog that applies a commit whose snapshot has the {@link #FAIL_COMMIT} property
     * but then fails it with an unknown outcome, as when the response of a REST catalog is lost.
     */
    private final class FailingCatalog extends HadoopCatalog {

        private FailingCatalog() {
            setConf(new org.apache.hadoop.conf.Configuration());
            Map<String, String> properties = new HashMap<>(configuration.toMap());
            initialize("test", properties);
        }

        @Override
        protected TableOperations newTableOps(TableIdentifier identifier) {
            TableOperations delegate = super.newTableOps(identifier);
            return new TableOperations() {
                @Override
                public void commit(TableMetadata base, TableMetadata metadata) {
                    Snapshot pending = metadata.currentSnapshot();
                    if (pending != null
                            && "true".equals(pending.summary().get(FAIL_BEFORE_COMMIT))) {
                        throw new CommitStateUnknownException(new IOException("request lost"));
                    }
                    delegate.commit(base, metadata);
                    Snapshot snapshot = metadata.currentSnapshot();
                    if (snapshot != null
                            && (base == null
                                    || base.currentSnapshot() == null
                                    || base.currentSnapshot().snapshotId() != snapshot.snapshotId())
                            && "true".equals(snapshot.summary().get(FAIL_COMMIT))) {
                        throw new CommitStateUnknownException(new IOException("response lost"));
                    }
                }

                @Override
                public TableMetadata current() {
                    return delegate.current();
                }

                @Override
                public TableMetadata refresh() {
                    return delegate.refresh();
                }

                @Override
                public FileIO io() {
                    return delegate.io();
                }

                @Override
                public EncryptionManager encryption() {
                    return delegate.encryption();
                }

                @Override
                public String metadataFileLocation(String fileName) {
                    return delegate.metadataFileLocation(fileName);
                }

                @Override
                public LocationProvider locationProvider() {
                    return delegate.locationProvider();
                }

                @Override
                public TableOperations temp(TableMetadata uncommittedMetadata) {
                    return delegate.temp(uncommittedMetadata);
                }

                @Override
                public long newSnapshotId() {
                    return delegate.newSnapshotId();
                }

                @Override
                public boolean requireStrictCleanup() {
                    return delegate.requireStrictCleanup();
                }
            };
        }
    }

    /**
     * A Hadoop catalog that commits a snapshot with the {@link #SKEW_MS} property with its
     * timestamp moved by that many milliseconds, as a committer with a skewed clock does.
     */
    private final class SkewingCatalog extends HadoopCatalog {

        private SkewingCatalog() {
            setConf(new org.apache.hadoop.conf.Configuration());
            initialize("test", new HashMap<>(configuration.toMap()));
        }

        @Override
        protected TableOperations newTableOps(TableIdentifier identifier) {
            TableOperations delegate = super.newTableOps(identifier);
            return new TableOperations() {
                @Override
                public void commit(TableMetadata base, TableMetadata metadata) {
                    Snapshot snapshot = metadata.currentSnapshot();
                    String skew = snapshot == null ? null : snapshot.summary().get(SKEW_MS);
                    if (skew != null && base != null) {
                        metadata =
                                TableMetadata.buildFrom(base)
                                        .setBranchSnapshot(
                                                new SkewedSnapshot(snapshot, Long.parseLong(skew)),
                                                org.apache.iceberg.SnapshotRef.MAIN_BRANCH)
                                        .build();
                    }
                    delegate.commit(base, metadata);
                }

                @Override
                public TableMetadata current() {
                    return delegate.current();
                }

                @Override
                public TableMetadata refresh() {
                    return delegate.refresh();
                }

                @Override
                public FileIO io() {
                    return delegate.io();
                }

                @Override
                public EncryptionManager encryption() {
                    return delegate.encryption();
                }

                @Override
                public String metadataFileLocation(String fileName) {
                    return delegate.metadataFileLocation(fileName);
                }

                @Override
                public LocationProvider locationProvider() {
                    return delegate.locationProvider();
                }

                @Override
                public TableOperations temp(TableMetadata uncommittedMetadata) {
                    return delegate.temp(uncommittedMetadata);
                }

                @Override
                public long newSnapshotId() {
                    return delegate.newSnapshotId();
                }

                @Override
                public boolean requireStrictCleanup() {
                    return delegate.requireStrictCleanup();
                }
            };
        }
    }

    /** A snapshot with its timestamp moved. */
    private static final class SkewedSnapshot implements Snapshot {

        private static final long serialVersionUID = 1L;

        private final Snapshot delegate;
        private final long skewMs;

        private SkewedSnapshot(Snapshot delegate, long skewMs) {
            this.delegate = delegate;
            this.skewMs = skewMs;
        }

        @Override
        public long sequenceNumber() {
            return delegate.sequenceNumber();
        }

        @Override
        public long snapshotId() {
            return delegate.snapshotId();
        }

        @Override
        public Long parentId() {
            return delegate.parentId();
        }

        @Override
        public long timestampMillis() {
            return delegate.timestampMillis() + skewMs;
        }

        @Override
        public List<ManifestFile> allManifests(FileIO io) {
            return delegate.allManifests(io);
        }

        @Override
        public List<ManifestFile> dataManifests(FileIO io) {
            return delegate.dataManifests(io);
        }

        @Override
        public List<ManifestFile> deleteManifests(FileIO io) {
            return delegate.deleteManifests(io);
        }

        @Override
        public String operation() {
            return delegate.operation();
        }

        @Override
        public Map<String, String> summary() {
            return delegate.summary();
        }

        @Override
        public Iterable<DataFile> addedDataFiles(FileIO io) {
            return delegate.addedDataFiles(io);
        }

        @Override
        public Iterable<DataFile> removedDataFiles(FileIO io) {
            return delegate.removedDataFiles(io);
        }

        @Override
        public Iterable<DeleteFile> addedDeleteFiles(FileIO io) {
            return delegate.addedDeleteFiles(io);
        }

        @Override
        public Iterable<DeleteFile> removedDeleteFiles(FileIO io) {
            return delegate.removedDeleteFiles(io);
        }

        @Override
        public String manifestListLocation() {
            return delegate.manifestListLocation();
        }

        @Override
        public Integer schemaId() {
            return delegate.schemaId();
        }

        @Override
        public Long firstRowId() {
            return delegate.firstRowId();
        }

        @Override
        public Long addedRows() {
            return delegate.addedRows();
        }

        @Override
        public String keyId() {
            return delegate.keyId();
        }
    }
}
