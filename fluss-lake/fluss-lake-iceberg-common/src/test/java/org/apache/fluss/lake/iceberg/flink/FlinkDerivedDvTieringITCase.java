/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.fluss.lake.iceberg.flink;

import org.apache.fluss.client.ConnectionFactory;
import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.writer.UpsertWriter;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.MemorySize;
import org.apache.fluss.flink.tiering.committer.DerivedDvTestHooks;
import org.apache.fluss.flink.utils.LogCapture;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.lake.iceberg.source.IcebergSplitPlanner;
import org.apache.fluss.lake.iceberg.testutils.CommitHookCatalog;
import org.apache.fluss.lake.iceberg.testutils.ExternalWrites;
import org.apache.fluss.lake.iceberg.tiering.IcebergLakeCommitter;
import org.apache.fluss.lake.iceberg.tiering.IcebergLakeTieringFactory;
import org.apache.fluss.lake.iceberg.tiering.writer.TaskWriterFactory;
import org.apache.fluss.metadata.PartitionSpec;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.server.zk.data.lake.LakeTable;
import org.apache.fluss.utils.FlussPaths;

import org.apache.flink.core.execution.JobClient;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.RewriteFiles;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.data.IcebergGenericReader;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.TaskWriter;
import org.apache.iceberg.util.ContentFileUtil;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.UncheckedIOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Paths;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.fluss.flink.source.testutils.FlinkRowAssertionsUtils.assertResultsIgnoreOrder;
import static org.apache.fluss.lake.iceberg.utils.IcebergConversions.toIceberg;
import static org.apache.fluss.testutils.common.CommonTestUtils.waitUntil;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests for tiering tables with deletion vectors to Iceberg v2 and v3: every lake snapshot Fluss
 * commits has one live row per key. Union reads are in {@link FlinkUnionReadDerivedDvITCase}.
 */
class FlinkDerivedDvTieringITCase extends FlinkDerivedDvTestBase {

    // rounds past the 50 index changes after which a bucket checkpoints its index at the latest
    private static final int ROUNDS_PAST_A_CHECKPOINT = 50 + 15;
    // how long the trim tests keep writing rounds until a trim has seen the leaders' checkpoints
    private static final long TRIM_TIMEOUT_MS = 180_000;

    @AfterEach
    void trimAsInProduction() {
        DerivedDvTestHooks.trimAsInProduction();
    }

    /** Another engine compacts after every round; the next round, idle or not, re-indexes it. */
    @Test
    void testExternalCompactionBetweenRounds() throws Exception {
        JobClient jobClient = buildTieringJob(execEnv);
        try {
            String tableName = "derived_external_compaction";
            TablePath tablePath = TablePath.of(DEFAULT_DB, tableName);
            long tableId = createDerivedTable(tablePath, 3, false);
            Map<Integer, String> expected = new TreeMap<>();
            long rewriteSnapshotId = -1;
            for (int round = 0; round < 4; round++) {
                try (Table table = conn.getTable(tablePath)) {
                    UpsertWriter writer = table.newUpsert().createWriter();
                    for (int key = round * 5; key < round * 5 + 5; key++) {
                        writer.upsert(rowOf(key, "v_" + key, null));
                        expected.put(key, "v_" + key);
                    }
                    if (round > 0) {
                        // change rows that a previous rewrite moved to new files
                        int updated = (round - 1) * 5;
                        writer.upsert(rowOf(updated, "updated_" + round, null));
                        expected.put(updated, "updated_" + round);
                        int deleted = (round - 1) * 5 + 1;
                        writer.delete(rowOf(deleted, expected.remove(deleted), null));
                    }
                    writer.flush();
                }
                waitUntilAllTiered(tablePath, tableId);
                rewriteSnapshotId = rewriteAllDataFiles(tablePath);
            }
            long lastRewrite = rewriteSnapshotId;
            waitUntil(
                    () ->
                            admin.getReadableLakeSnapshot(tablePath).get().getSnapshotId()
                                    == lastRewrite,
                    Duration.ofMinutes(2),
                    Duration.ofMillis(200),
                    "readable snapshot of " + tablePath + " never moved to the last rewrite");

            List<String> rows = new ArrayList<>();
            expected.forEach((key, value) -> rows.add(rowString(key, value, null)));
            assertLakeRead(tableName, "c1, c2", rows);
        } finally {
            jobClient.cancel().get();
        }
    }

    /**
     * A rewrite of files the round's deletes don't reference passes Iceberg's validations. The base
     * fence fails the round's commit on top of it, so the round runs again and re-indexes it.
     */
    @ParameterizedTest
    @ValueSource(ints = {2, 3})
    void testRewriteCommittedDuringRound(int formatVersion) throws Exception {
        JobClient jobClient = buildTieringJob(execEnv, getCommitHookCatalogConf());
        String tableName = "derived_rewrite_in_round_v" + formatVersion;
        String lakeTableName = DEFAULT_DB + "." + tableName;
        try {
            TablePath tablePath = TablePath.of(DEFAULT_DB, tableName);
            long tableId = createDerivedTable(tablePath, formatVersion, false);
            Map<Integer, String> expected = new TreeMap<>();
            List<InternalRow> rows = new ArrayList<>();
            for (int i = 0; i < 30; i++) {
                rows.add(rowOf(i, "v_" + i, null));
                expected.put(i, "v_" + i);
            }
            writeRows(tablePath, rows, false);
            waitUntilAllTiered(tablePath, tableId);

            // right before the next round's commit, another engine rewrites every data file the
            // round's deletes don't reference
            List<Long> rewrites = new ArrayList<>();
            CommitHookCatalog.armOnce(
                    lakeTableName,
                    "fluss-dv-manifest",
                    (base, pending, io) -> {
                        Set<String> referenced = new HashSet<>();
                        for (DeleteFile delete : pending.currentSnapshot().addedDeleteFiles(io)) {
                            referenced.add(ContentFileUtil.referencedDataFileLocation(delete));
                        }
                        rewrites.add(rewriteDataFilesExcept(tablePath, referenced));
                    });
            try (Table table = conn.getTable(tablePath)) {
                UpsertWriter writer = table.newUpsert().createWriter();
                writer.upsert(rowOf(0, "updated_0", null));
                expected.put(0, "updated_0");
                writer.flush();
            }
            waitUntilAllTiered(tablePath, tableId);
            assertThat(CommitHookCatalog.isArmed(lakeTableName)).isFalse();
            assertThat(rewrites).hasSize(1);

            // most of these rows are in the rewritten files
            try (Table table = conn.getTable(tablePath)) {
                UpsertWriter writer = table.newUpsert().createWriter();
                for (int i = 1; i < 30; i++) {
                    if (i % 7 == 0) {
                        writer.delete(rowOf(i, expected.remove(i), null));
                    } else {
                        writer.upsert(rowOf(i, "updated_" + i, null));
                        expected.put(i, "updated_" + i);
                    }
                }
                writer.flush();
            }
            waitUntilAllTiered(tablePath, tableId);

            List<String> rowStrings = new ArrayList<>();
            expected.forEach((key, value) -> rowStrings.add(rowString(key, value, null)));
            assertLakeRead(tableName, "c1, c2", rowStrings);

            // Every round's commit has its base as parent, and one of these bases is the rewrite.
            org.apache.iceberg.Table lakeTable = icebergCatalog.loadTable(toIceberg(tablePath));
            Set<Long> parents = new HashSet<>();
            for (Snapshot snapshot : lakeTable.snapshots()) {
                String base = snapshot.summary().get("fluss-dv-base");
                if (snapshot.summary().containsKey("fluss-dv-manifest") && !"-1".equals(base)) {
                    assertThat(snapshot.parentId())
                            .as("parent of round snapshot %s", snapshot.snapshotId())
                            .isEqualTo(Long.parseLong(base));
                    parents.add(snapshot.parentId());
                }
            }
            assertThat(parents).contains(rewrites.get(0));
        } finally {
            CommitHookCatalog.disarm(lakeTableName);
            jobClient.cancel().get();
        }
    }

    /**
     * A partition dropped while a round with its rows is in flight keeps the previous round's rows;
     * its buckets are gone, so the index could not find rows or rewrites the round committed there.
     */
    @Test
    void testPartitionDroppedWhileARoundWithItsRowsIsInFlight() throws Exception {
        String tableName = "derived_drop_during_round";
        TablePath tablePath = TablePath.of(DEFAULT_DB, tableName);
        Map<String, String> properties = new HashMap<>();
        properties.put(ConfigOptions.TABLE_DATALAKE_AUTO_COMPACTION.key(), "true");
        long tableId = createDerivedTable(tablePath, 3, true, properties);
        Map<String, String> expected = new TreeMap<>();
        JobClient jobClient = buildTieringJob(execEnv);
        try (LogCapture committerLog = LogCapture.of("org.apache.fluss.flink.tiering.committer")) {
            // three rounds leave three small files in every bucket, which the next round's
            // writers compact
            for (int round = 0; round < 3; round++) {
                writeRound(tablePath, round, Arrays.asList("keep", "drop"), expected);
                waitUntilAllTiered(tablePath, tableId, true);
            }
            long droppedId = partitionId(tablePath, "drop");
            Map<String, String> beforeTheRound = new TreeMap<>(expected);
            int compactionsBefore = compactingRounds(committerLog, tablePath);
            try (LogCapture readerLog =
                            LogCapture.of(
                                    "org.apache.fluss.flink.tiering.source.TieringSplitReader");
                    LogCapture.Pause finishing =
                            readerLog.pauseAt(
                                    "Finish tier bucket TableBucket{tableId="
                                            + tableId
                                            + ", partitionId="
                                            + droppedId
                                            + ",")) {
                writeRound(tablePath, 3, Arrays.asList("keep", "drop"), expected);
                // the round wrote the partition's rows; drop the partition before it commits
                finishing.awaitReached(Duration.ofMinutes(2));
                admin.dropPartition(
                                tablePath,
                                new PartitionSpec(Collections.singletonMap("c3", "drop")),
                                false)
                        .get();
                waitUntil(
                        () -> admin.listPartitionInfos(tablePath).get().size() == 1,
                        Duration.ofMinutes(1),
                        Duration.ofMillis(200),
                        "partition 'drop' of " + tablePath + " not dropped");
            }
            for (Map.Entry<String, String> e : beforeTheRound.entrySet()) {
                if (e.getKey().endsWith("/drop")) {
                    expected.put(e.getKey(), e.getValue());
                }
            }
            waitUntilAllTiered(tablePath, tableId, true);
            // the round compacted, and committed the compaction with its data
            assertThat(compactingRounds(committerLog, tablePath)).isGreaterThan(compactionsBefore);

            List<String> rows = new ArrayList<>(expected.values());
            // the reads collect only as many rows as expected; the counts catch extra rows
            assertLakeRead(tableName, "c1, c2, c3", rows);
            assertCount(tableName + "$lake", rows.size());
        } finally {
            jobClient.cancel().get();
        }
    }

    /** The committed rounds of the table that compacted a bucket. */
    private static int compactingRounds(LogCapture committerLog, TablePath tablePath) {
        return committerLog.messagesWith("Committed the round of " + tablePath + ":").size()
                - committerLog
                        .messagesWith(
                                "Committed the round of " + tablePath + ":", "compacted buckets 0;")
                        .size();
    }

    /** Upserts keys 0 to 29 of every partition with values of the round. */
    private void writeRound(
            TablePath tablePath, int round, List<String> partitions, Map<String, String> expected)
            throws Exception {
        List<InternalRow> rows = new ArrayList<>();
        for (String p : partitions) {
            for (int i = 0; i < 30; i++) {
                String value = "r" + round + "_" + i;
                rows.add(rowOf(i, value, p));
                expected.put(i + "/" + p, rowString(i, value, p));
            }
        }
        writeRows(tablePath, rows, false);
    }

    /**
     * A rollback outside Fluss stops tiering without registering the rolled-back snapshot; undoing
     * it resumes tiering.
     */
    @Test
    void testRollbackOfLakeTableStopsTiering() throws Exception {
        JobClient jobClient = buildTieringJob(execEnv);
        try {
            String tableName = "derived_rollback";
            TablePath tablePath = TablePath.of(DEFAULT_DB, tableName);
            long tableId = createDerivedTable(tablePath, 3, false);
            Map<Integer, String> expected = new TreeMap<>();
            List<InternalRow> rows = new ArrayList<>();
            for (int i = 0; i < 10; i++) {
                rows.add(rowOf(i, "v_" + i, null));
                expected.put(i, "v_" + i);
            }
            writeRows(tablePath, rows, false);
            long first = waitUntilAllTiered(tablePath, tableId);
            try (Table table = conn.getTable(tablePath)) {
                UpsertWriter writer = table.newUpsert().createWriter();
                writer.upsert(rowOf(0, "updated_0", null));
                writer.delete(rowOf(1, "v_1", null));
                writer.flush();
            }
            expected.put(0, "updated_0");
            expected.remove(1);
            tickUntilReadableAdvances(tablePath, first, null);
            expected.put(-1, "tick");
            long second = waitUntilAllTiered(tablePath, tableId);

            org.apache.iceberg.Table lakeTable = icebergCatalog.loadTable(toIceberg(tablePath));
            int snapshots = snapshotCount(lakeTable);
            Set<String> offsetsFiles = offsetsFiles(tablePath, tableId);
            Set<String> dataFiles = filesUnder(lakeTable.location() + "/data");
            // As Spark's rollback_to_snapshot does.
            lakeTable.manageSnapshots().rollbackTo(first).commit();

            writeRows(tablePath, Collections.singletonList(rowOf(100, "v_100", null)), false);
            expected.put(100, "v_100");
            // Rounds keep being scheduled every second or so.
            Thread.sleep(10_000);

            assertThat(admin.getLatestLakeSnapshot(tablePath).get().getSnapshotId())
                    .isEqualTo(second);
            assertThat(admin.getReadableLakeSnapshot(tablePath).get().getSnapshotId())
                    .isEqualTo(second);
            lakeTable.refresh();
            assertThat(lakeTable.currentSnapshot().snapshotId()).isEqualTo(first);
            assertThat(snapshotCount(lakeTable)).isEqualTo(snapshots);
            assertThat(offsetsFiles(tablePath, tableId)).isEqualTo(offsetsFiles);
            // a refused round's files may be there until it deletes them; the table's are kept
            assertThat(filesUnder(lakeTable.location() + "/data")).containsAll(dataFiles);

            // Undone: tiering resumes on the registered snapshot.
            lakeTable.manageSnapshots().setCurrentSnapshot(second).commit();
            long resumed = waitUntilAllTiered(tablePath, tableId);
            assertThat(resumed).isNotEqualTo(second);
            List<String> rowStrings = new ArrayList<>();
            expected.forEach((key, value) -> rowStrings.add(rowString(key, value, null)));
            assertLakeRead(tableName, "c1, c2", rowStrings);
        } finally {
            jobClient.cancel().get();
        }
    }

    /**
     * An INSERT, a merge-on-read DELETE or a copy-on-write UPDATE by another engine stops tiering
     * until it is rolled back.
     */
    @ParameterizedTest
    @ValueSource(strings = {"append", "delete", "overwrite"})
    void testWriteByAnotherEngineStopsTiering(String operation) throws Exception {
        JobClient jobClient = buildTieringJob(execEnv);
        try {
            String tableName = "derived_external_" + operation;
            TablePath tablePath = TablePath.of(DEFAULT_DB, tableName);
            long tableId = createDerivedTable(tablePath, 3, false);
            Map<Integer, String> expected = new TreeMap<>();
            List<InternalRow> rows = new ArrayList<>();
            for (int i = 0; i < 10; i++) {
                rows.add(rowOf(i, "v_" + i, null));
                expected.put(i, "v_" + i);
            }
            writeRows(tablePath, rows, false);
            long registered = waitUntilAllTiered(tablePath, tableId);

            org.apache.iceberg.Table lakeTable = icebergCatalog.loadTable(toIceberg(tablePath));
            long write = ExternalWrites.write(lakeTable, operation);
            assertThat(lakeTable.snapshot(write).parentId()).isEqualTo(registered);
            int snapshots = snapshotCount(lakeTable);
            Set<String> offsetsFiles = offsetsFiles(tablePath, tableId);
            Set<String> dataFiles = filesUnder(lakeTable.location() + "/data");

            try (Table table = conn.getTable(tablePath)) {
                UpsertWriter writer = table.newUpsert().createWriter();
                writer.upsert(rowOf(0, "updated_0", null));
                writer.upsert(rowOf(100, "v_100", null));
                writer.flush();
            }
            expected.put(0, "updated_0");
            expected.put(100, "v_100");
            // Rounds keep being scheduled every second or so.
            Thread.sleep(10_000);

            assertThat(admin.getLatestLakeSnapshot(tablePath).get().getSnapshotId())
                    .isEqualTo(registered);
            lakeTable.refresh();
            assertThat(lakeTable.currentSnapshot().snapshotId()).isEqualTo(write);
            assertThat(snapshotCount(lakeTable)).isEqualTo(snapshots);
            assertThat(offsetsFiles(tablePath, tableId)).isEqualTo(offsetsFiles);
            // a refused round's files may be there until it deletes them; the table's are kept
            assertThat(filesUnder(lakeTable.location() + "/data")).containsAll(dataFiles);

            // Undone: tiering resumes on the registered snapshot.
            lakeTable.manageSnapshots().setCurrentSnapshot(registered).commit();
            long resumed = waitUntilAllTiered(tablePath, tableId);
            assertThat(resumed).isNotEqualTo(registered);
            List<String> rowStrings = new ArrayList<>();
            expected.forEach((key, value) -> rowStrings.add(rowString(key, value, null)));
            assertLakeRead(tableName, "c1, c2", rowStrings);
        } finally {
            jobClient.cancel().get();
        }
    }

    /**
     * A round failed by a conflicting write deletes its data files, deletion vectors, offsets files
     * and index change.
     */
    @Test
    void testFailedRoundsLeaveNoOrphanFiles() throws Exception {
        JobClient jobClient = buildTieringJob(execEnv, getCommitHookCatalogConf());
        try {
            String tableName = "derived_conflict";
            TablePath tablePath = TablePath.of(DEFAULT_DB, tableName);
            long tableId = createDerivedTable(tablePath, 3, false);
            Map<Integer, String> expected = new TreeMap<>();
            List<InternalRow> rows = new ArrayList<>();
            for (int i = 0; i < 10; i++) {
                rows.add(rowOf(i, "v_" + i, null));
                expected.put(i, "v_" + i);
            }
            writeRows(tablePath, rows, false);
            long base = waitUntilAllTiered(tablePath, tableId);

            // another engine appends while the next round commits; the round runs again, finds
            // the write and fails
            org.apache.iceberg.Table lakeTable = icebergCatalog.loadTable(toIceberg(tablePath));
            String lakeTableName = DEFAULT_DB + "." + tableName;
            CommitHookCatalog.armOnce(
                    lakeTableName,
                    "fluss-dv-manifest",
                    (b, pending, io) ->
                            ExternalWrites.append(
                                    icebergCatalog.loadTable(toIceberg(tablePath)),
                                    1000,
                                    "external"));

            try (Table table = conn.getTable(tablePath)) {
                UpsertWriter writer = table.newUpsert().createWriter();
                for (int i = 10; i < 15; i++) {
                    writer.upsert(rowOf(i, "v_" + i, null));
                    expected.put(i, "v_" + i);
                }
                writer.upsert(rowOf(0, "updated_0", null));
                expected.put(0, "updated_0");
                writer.flush();
            }
            waitUntil(
                    () -> !CommitHookCatalog.isArmed(lakeTableName),
                    Duration.ofMinutes(1),
                    Duration.ofMillis(200),
                    "no round of " + tablePath + " committed");
            // Rounds keep being scheduled every second or so.
            Thread.sleep(5_000);
            assertThat(admin.getLatestLakeSnapshot(tablePath).get().getSnapshotId())
                    .isEqualTo(base);

            // Undo the conflicting write, so a round commits and the rest are idle.
            lakeTable.refresh();
            lakeTable.manageSnapshots().rollbackTo(base).commit();
            long last = waitUntilAllTiered(tablePath, tableId);
            assertThat(last).isNotEqualTo(base);

            lakeTable.refresh();
            Set<String> referenced = new HashSet<>();
            Set<String> referencedOffsets = new HashSet<>();
            for (Snapshot snapshot : lakeTable.snapshots()) {
                snapshot.addedDataFiles(lakeTable.io())
                        .forEach(f -> referenced.add(fileName(f.location())));
                snapshot.addedDeleteFiles(lakeTable.io())
                        .forEach(f -> referenced.add(fileName(f.location())));
                String offsets = snapshot.summary().get("fluss-offsets");
                if (offsets != null) {
                    referencedOffsets.add(fileName(offsets));
                }
            }
            for (LakeTable.LakeSnapshotMetadata metadata :
                    FLUSS_CLUSTER_EXTENSION
                            .getZooKeeperClient()
                            .getLakeTable(tableId)
                            .get()
                            .getLakeSnapshotMetadatas()) {
                referencedOffsets.add(metadata.getTieredOffsetsFilePath().getName());
                if (metadata.getReadableOffsetsFilePath() != null) {
                    referencedOffsets.add(metadata.getReadableOffsetsFilePath().getName());
                }
            }
            Set<String> orphanDataFiles = new HashSet<>();
            for (String f : filesUnder(lakeTable.location() + "/data")) {
                if (!referenced.contains(fileName(f))) {
                    orphanDataFiles.add(f);
                }
            }
            assertThat(orphanDataFiles).isEmpty();
            Set<String> orphanOffsetsFiles = new HashSet<>();
            for (String f : offsetsFiles(tablePath, tableId)) {
                if (!referencedOffsets.contains(fileName(f))) {
                    orphanOffsetsFiles.add(f);
                }
            }
            assertThat(orphanOffsetsFiles).isEmpty();
            // Every index change left is registered in Fluss.
            String rowPos =
                    FlussPaths.remoteLakeTableSnapshotDir(
                                    FLUSS_CLUSTER_EXTENSION.getRemoteDataDir(), tablePath, tableId)
                            + "/rowPos";
            Set<String> registeredChanges = registeredChanges(tableId);
            Set<String> changes = new HashSet<>();
            for (String f : filesUnder(rowPos)) {
                String relative = f.substring(f.indexOf("/rowPos/") + "/rowPos/".length());
                String first = relative.split("/")[0];
                if (first.matches("\\d+")) {
                    changes.add(first);
                }
            }
            assertThat(registeredChanges).containsAll(changes);

            List<String> rowStrings = new ArrayList<>();
            expected.forEach((key, value) -> rowStrings.add(rowString(key, value, null)));
            assertLakeRead(tableName, "c1, c2", rowStrings);
        } finally {
            jobClient.cancel().get();
        }
    }

    /** Later changes of rows rewritten into several files per bucket supersede them. */
    @Test
    void testRewriteIntoManyFilesIsReindexedPerBucket() throws Exception {
        JobClient jobClient = buildTieringJob(execEnv);
        try {
            String tableName = "derived_many_files_rewrite";
            TablePath tablePath = TablePath.of(DEFAULT_DB, tableName);
            long tableId = createDerivedTable(tablePath, 3, false);
            Map<Integer, String> expected = new TreeMap<>();
            upsert(tablePath, expected, 0, 30, "v");
            waitUntilAllTiered(tablePath, tableId);
            upsert(tablePath, expected, 0, 5, "updated");
            waitUntilAllTiered(tablePath, tableId);

            long rewrite = rewriteAllDataFilesInto(tablePath, 4);
            waitUntil(
                    () -> admin.getReadableLakeSnapshot(tablePath).get().getSnapshotId() == rewrite,
                    Duration.ofMinutes(2),
                    Duration.ofMillis(200),
                    "readable snapshot of " + tablePath + " never moved to the rewrite");
            List<String> expectedRows = new ArrayList<>();
            expected.forEach((key, value) -> expectedRows.add(rowString(key, value, null)));
            // the rewrite left no deletes behind
            assertLakeRead(tableName, "c1, c2", expectedRows);

            // every rewritten file has keys that change now
            upsert(tablePath, expected, 0, 30, "again");
            try (Table table = conn.getTable(tablePath)) {
                UpsertWriter writer = table.newUpsert().createWriter();
                for (int key = 25; key < 30; key++) {
                    writer.delete(rowOf(key, expected.remove(key), null));
                }
                writer.flush();
            }
            waitUntilAllTiered(tablePath, tableId);
            expectedRows.clear();
            expected.forEach((key, value) -> expectedRows.add(rowString(key, value, null)));
            assertLakeRead(tableName, "c1, c2", expectedRows);
        } finally {
            jobClient.cancel().get();
        }
    }

    /**
     * An expired registered rewrite makes the next rounds re-index from the current snapshot. A
     * round tags the rewrite when it starts, so it can expire only before the next round with rows.
     */
    @Test
    void testExpiredRegisteredRewriteDoesNotStopTiering() throws Exception {
        JobClient jobClient = buildTieringJob(execEnv);
        try {
            String tableName = "derived_expired_rewrite";
            TablePath tablePath = TablePath.of(DEFAULT_DB, tableName);
            long tableId = createDerivedTable(tablePath, 3, false);
            Map<Integer, String> expected = new TreeMap<>();
            upsert(tablePath, expected, 0, 10, "v");
            waitUntilAllTiered(tablePath, tableId);
            upsert(tablePath, expected, 0, 4, "updated");
            waitUntilAllTiered(tablePath, tableId);

            long rewrite = rewriteAllDataFiles(tablePath);
            waitUntil(
                    () -> admin.getReadableLakeSnapshot(tablePath).get().getSnapshotId() == rewrite,
                    Duration.ofMinutes(2),
                    Duration.ofMillis(200),
                    "readable snapshot of " + tablePath + " never moved to the rewrite");
            org.apache.iceberg.Table lakeTable = icebergCatalog.loadTable(toIceberg(tablePath));

            // another engine commits on top without changing rows, and the rewrite expires
            // before a round tagged it
            lakeTable.newAppend().commit();
            lakeTable.expireSnapshots().expireOlderThan(System.currentTimeMillis() + 1).commit();
            assertThat(icebergCatalog.loadTable(toIceberg(tablePath)).snapshot(rewrite)).isNull();

            upsert(tablePath, expected, 4, 8, "updated");
            waitUntilAllTiered(tablePath, tableId);
            List<String> expectedRows = new ArrayList<>();
            expected.forEach((key, value) -> expectedRows.add(rowString(key, value, null)));
            assertLakeRead(tableName, "c1, c2", expectedRows);
        } finally {
            jobClient.cancel().get();
        }
    }

    /**
     * A trim drops older lake snapshot registrations with their offsets files and index changes, so
     * the table's ZooKeeper node doesn't grow by an entry every round.
     */
    @Test
    void testRegisteredLakeSnapshotsFollowTheTrimmedChain() throws Exception {
        // trims often, so the history is trimmed within the test's rounds
        DerivedDvTestHooks.trimEvery(5, 1);
        JobClient jobClient = buildTieringJob(execEnv);
        try {
            String tableName = "derived_bounded_registrations";
            TablePath tablePath = TablePath.of(DEFAULT_DB, tableName);
            long tableId = createDerivedTable(tablePath, 3, false);
            Map<Integer, String> expected = new TreeMap<>();
            // every round changes every bucket, so the leaders checkpoint their index at least
            // once per 50 index changes, which lets tiering trim the chain
            int rounds = ROUNDS_PAST_A_CHECKPOINT;
            for (int round = 0; round < rounds; round++) {
                upsert(tablePath, expected, 0, 12, "r" + round);
                waitUntilAllTiered(tablePath, tableId);
            }

            String rowPos =
                    FlussPaths.remoteLakeTableSnapshotDir(
                                    FLUSS_CLUSTER_EXTENSION.getRemoteDataDir(), tablePath, tableId)
                            + "/rowPos";
            // a leader exports its checkpoint up to 10 s after it is due and a trim runs only
            // after a round, so more rounds run until a trim sees the checkpoints
            long deadline = System.currentTimeMillis() + TRIM_TIMEOUT_MS;
            for (int round = rounds; chainSnapshots(tableId).size() >= rounds / 2; round++) {
                assertThat(System.currentTimeMillis()).isLessThan(deadline);
                upsert(tablePath, expected, 0, 12, "r" + round);
                waitUntilAllTiered(tablePath, tableId);
            }
            assertThat(historyTrimmed(tableId)).isTrue();
            List<Long> chain = chainSnapshots(tableId);
            assertThat(chain.size()).isLessThan(rounds / 2);
            // the trim found by a round drops registrations with a later one, and a later trim
            // deletes their changes: the changes left are the registered ones, and those of at
            // most one cut not deleted yet
            for (int round = 0; unregisteredChanges(tableId, rowPos).size() > rounds / 2; round++) {
                assertThat(System.currentTimeMillis()).isLessThan(deadline);
                upsert(tablePath, expected, 0, 12, "after" + round);
                waitUntilAllTiered(tablePath, tableId);
            }

            List<LakeTable.LakeSnapshotMetadata> registered =
                    FLUSS_CLUSTER_EXTENSION
                            .getZooKeeperClient()
                            .getLakeTable(tableId)
                            .get()
                            .getLakeSnapshotMetadatas();
            // the history, not one registration per round
            assertThat(registered.size()).isLessThan(rounds / 2);
            Set<String> referencedOffsets = new HashSet<>();
            for (LakeTable.LakeSnapshotMetadata metadata : registered) {
                referencedOffsets.add(metadata.getTieredOffsetsFilePath().getName());
                if (metadata.getReadableOffsetsFilePath() != null) {
                    referencedOffsets.add(metadata.getReadableOffsetsFilePath().getName());
                }
            }
            Set<String> offsetsFiles = new HashSet<>();
            for (String f : offsetsFiles(tablePath, tableId)) {
                offsetsFiles.add(fileName(f));
            }
            assertThat(offsetsFiles).isEqualTo(referencedOffsets);

            List<String> expectedRows = new ArrayList<>();
            expected.forEach((key, value) -> expectedRows.add(rowString(key, value, null)));
            assertLakeRead(tableName, "c1, c2", expectedRows);
        } finally {
            jobClient.cancel().get();
        }
    }

    /** The snapshots of a table's index history, oldest first. */
    private static List<Long> chainSnapshots(long tableId) throws Exception {
        List<Long> chain = new ArrayList<>();
        for (LakeTable.LakeSnapshotMetadata m :
                FLUSS_CLUSTER_EXTENSION
                        .getZooKeeperClient()
                        .getLakeTable(tableId)
                        .get()
                        .getIndexHistory()) {
            chain.add(m.getSnapshotId());
        }
        return chain;
    }

    /** Whether the index history of a table no longer starts at the empty lake. */
    private static boolean historyTrimmed(long tableId) throws Exception {
        List<LakeTable.LakeSnapshotMetadata> history =
                FLUSS_CLUSTER_EXTENSION
                        .getZooKeeperClient()
                        .getLakeTable(tableId)
                        .get()
                        .getIndexHistory();
        return history.get(0).getIndexRegistration().baseSnapshotId() >= 0;
    }

    /** The changes the index registrations of a table name, by change id. */
    private static Set<String> registeredChanges(long tableId) throws Exception {
        Set<String> registered = new HashSet<>();
        for (LakeTable.LakeSnapshotMetadata m :
                FLUSS_CLUSTER_EXTENSION
                        .getZooKeeperClient()
                        .getLakeTable(tableId)
                        .get()
                        .getIndexHistory()) {
            registered.add(new FsPath(m.getIndexRegistration().manifest()).getParent().getName());
        }
        return registered;
    }

    /** The lake snapshots Fluss has registered for a table. */
    private static List<Long> registeredSnapshots(long tableId) throws Exception {
        List<Long> ids = new ArrayList<>();
        for (LakeTable.LakeSnapshotMetadata metadata :
                FLUSS_CLUSTER_EXTENSION
                        .getZooKeeperClient()
                        .getLakeTable(tableId)
                        .get()
                        .getLakeSnapshotMetadatas()) {
            ids.add(metadata.getSnapshotId());
        }
        return ids;
    }

    /**
     * Buckets of a partition written only in the first rounds don't hold back the trim, and their
     * leaders still rebuild them after a restart.
     */
    @Test
    void testIdlePartitionDoesNotHoldTheIndexChain() throws Exception {
        // trims often, so the history is trimmed within the test's rounds
        DerivedDvTestHooks.trimEvery(5, 1);
        JobClient jobClient = buildTieringJob(execEnv);
        try {
            String tableName = "derived_idle_partition";
            TablePath tablePath = TablePath.of(DEFAULT_DB, tableName);
            long tableId = createDerivedTable(tablePath, 3, true);
            Map<String, String> expected = new TreeMap<>();
            for (int round = 0; round < 2; round++) {
                upsertPartition(tablePath, expected, "old", "o" + round);
                waitUntilAllTiered(tablePath, tableId, true);
            }
            int rounds = ROUNDS_PAST_A_CHECKPOINT;
            for (int round = 0; round < rounds; round++) {
                upsertPartition(tablePath, expected, "new", "n" + round);
                waitUntilAllTiered(tablePath, tableId, true);
            }

            String rowPos =
                    FlussPaths.remoteLakeTableSnapshotDir(
                                    FLUSS_CLUSTER_EXTENSION.getRemoteDataDir(), tablePath, tableId)
                            + "/rowPos";
            // more rounds until a trim has seen the checkpoints, see the test above
            long deadline = System.currentTimeMillis() + TRIM_TIMEOUT_MS;
            for (int round = rounds; chainSnapshots(tableId).size() >= rounds / 2; round++) {
                assertThat(System.currentTimeMillis()).isLessThan(deadline);
                upsertPartition(tablePath, expected, "new", "n" + round);
                waitUntilAllTiered(tablePath, tableId, true);
            }
            assertThat(historyTrimmed(tableId)).isTrue();
            assertThat(chainSnapshots(tableId).size()).isLessThan(rounds / 2);
            long oldPartition = partitionId(tablePath, "old");
            assertThat(filesUnder(rowPos + "/_ckpt/" + oldPartition))
                    .anyMatch(f -> f.endsWith("/_DONE"));

            // the old partition's leaders rebuild its buckets from the trimmed chain
            Set<Integer> leaders = new HashSet<>();
            for (int b = 0; b < BUCKETS; b++) {
                leaders.add(
                        FLUSS_CLUSTER_EXTENSION.waitAndGetLeader(
                                new TableBucket(tableId, oldPartition, b)));
            }
            for (int leader : leaders) {
                FLUSS_CLUSTER_EXTENSION.restartTabletServer(
                        leader, new org.apache.fluss.config.Configuration());
            }
            FLUSS_CLUSTER_EXTENSION.assertHasTabletServerNumber(3);
            assertLakeRead(tableName, "c1, c2, c3", new ArrayList<>(expected.values()));
        } finally {
            jobClient.cancel().get();
            // the shared client may still know the restarted servers' old endpoints, which would
            // stall the next tests' writes
            admin.close();
            conn.close();
            conn = ConnectionFactory.createConnection(clientConf);
            admin = conn.getAdmin();
        }
    }

    /** Upserts keys 0..11 of a partition with values {@code prefix_key}. */
    private void upsertPartition(
            TablePath tablePath, Map<String, String> expected, String partition, String prefix)
            throws Exception {
        try (Table table = conn.getTable(tablePath)) {
            UpsertWriter writer = table.newUpsert().createWriter();
            for (int key = 0; key < 12; key++) {
                writer.upsert(rowOf(key, prefix + "_" + key, partition));
                expected.put(key + "/" + partition, rowString(key, prefix + "_" + key, partition));
            }
            writer.flush();
        }
    }

    /**
     * Rounds larger than the write buffer the writers share spill sorted rows to disk and write
     * only the last version of each key. Their staged index parts are gone once they commit.
     */
    @ParameterizedTest
    @ValueSource(ints = {2, 3})
    void testRoundsLargerThanTheWriteBuffer(int formatVersion) throws Exception {
        String tableName = "derived_spilled_v" + formatVersion;
        TablePath tablePath = TablePath.of(DEFAULT_DB, tableName);
        long tableId = createDerivedTable(tablePath, formatVersion, false);
        org.apache.fluss.config.Configuration smallBuffer =
                new org.apache.fluss.config.Configuration();
        smallBuffer.set(
                ConfigOptions.LAKE_TIERING_DELETION_VECTORS_WRITE_BUFFER_SIZE,
                MemorySize.parse("32kb"));
        JobClient jobClient = buildTieringJob(execEnv, getIcebergCatalogConf(), smallBuffer);
        try {
            Map<Integer, String> expected = new TreeMap<>();
            upsert(tablePath, expected, 0, 3_000, "v");
            waitUntilAllTiered(tablePath, tableId);
            assertLakeExact(tableName, expected);

            // one round: hot keys changed many times, other keys updated, some deleted
            try (Table table = conn.getTable(tablePath)) {
                UpsertWriter writer = table.newUpsert().createWriter();
                for (int pass = 0; pass < 20; pass++) {
                    for (int key = 0; key < 30; key++) {
                        String value = "hot" + pass + "_" + key;
                        writer.upsert(rowOf(key, value, null));
                        expected.put(key, value);
                    }
                }
                for (int key = 30; key < 2_000; key++) {
                    writer.upsert(rowOf(key, "updated_" + key, null));
                    expected.put(key, "updated_" + key);
                }
                for (int key = 2_000; key < 2_300; key++) {
                    writer.delete(rowOf(key, "v_" + key, null));
                    expected.remove(key);
                }
                for (int key = 3_000; key < 3_200; key++) {
                    writer.upsert(rowOf(key, "new_" + key, null));
                    expected.put(key, "new_" + key);
                }
                writer.delete(rowOf(3_100, "new_3100", null));
                expected.remove(3_100);
                writer.flush();
            }
            waitUntilAllTiered(tablePath, tableId);
            assertLakeExact(tableName, expected);
            assertCount(tableName + "$lake", expected.size());

            // every change under rowPos is registered, so no staged part outlived its round
            String rowPos =
                    FlussPaths.remoteLakeTableSnapshotDir(
                                    FLUSS_CLUSTER_EXTENSION.getRemoteDataDir(), tablePath, tableId)
                            + "/rowPos";
            waitUntil(
                    () -> unregisteredChanges(tableId, rowPos).isEmpty(),
                    Duration.ofMinutes(1),
                    Duration.ofMillis(200),
                    "staged index parts of " + tablePath + " left behind");
        } finally {
            jobClient.cancel().get();
        }
    }

    /**
     * A first round from a KV snapshot larger than the write buffer writes rows as they come and
     * spills only keys and positions; the next round deletes what it supersedes from those files.
     */
    @ParameterizedTest
    @ValueSource(ints = {2, 3})
    void testFirstRoundFromAKvSnapshotLargerThanTheWriteBuffer(int formatVersion) throws Exception {
        String tableName = "derived_snapshot_v" + formatVersion;
        TablePath tablePath = TablePath.of(DEFAULT_DB, tableName);
        long tableId = createDerivedTable(tablePath, formatVersion, false);
        Map<Integer, String> expected = new TreeMap<>();
        upsert(tablePath, expected, 0, 5_000, "v");
        // the buckets were never tiered and have a KV snapshot: their first round reads it
        FLUSS_CLUSTER_EXTENSION.triggerAndWaitSnapshot(tablePath);
        org.apache.fluss.config.Configuration smallBuffer =
                new org.apache.fluss.config.Configuration();
        smallBuffer.set(
                ConfigOptions.LAKE_TIERING_DELETION_VECTORS_WRITE_BUFFER_SIZE,
                MemorySize.parse("16kb"));
        JobClient jobClient = buildTieringJob(execEnv, getIcebergCatalogConf(), smallBuffer);
        try {
            waitUntilAllTiered(tablePath, tableId);
            assertLakeExact(tableName, expected);

            upsert(tablePath, expected, 2_500, 5_500, "updated");
            try (Table table = conn.getTable(tablePath)) {
                UpsertWriter writer = table.newUpsert().createWriter();
                for (int key = 0; key < 100; key++) {
                    writer.delete(rowOf(key, "v_" + key, null));
                    expected.remove(key);
                }
                writer.flush();
            }
            waitUntilAllTiered(tablePath, tableId);
            assertLakeExact(tableName, expected);
            assertCount(tableName + "$lake", expected.size());
        } finally {
            jobClient.cancel().get();
        }
    }

    /** A backlog larger than a round's bound is tiered in several rounds, each snapshot exact. */
    @Test
    void testBacklogIsTieredInBoundedRounds() throws Exception {
        String tableName = "derived_bounded_rounds";
        TablePath tablePath = TablePath.of(DEFAULT_DB, tableName);
        long tableId = createDerivedTable(tablePath, 3, false);
        Map<Integer, String> expected = new TreeMap<>();
        int keys = 60;
        int keysPerBucket = 5;
        // the backlog is there before the tiering service starts
        upsert(tablePath, expected, 0, keys, "v");
        JobClient jobClient =
                buildTieringJobWithRoundBound(execEnv, getIcebergCatalogConf(), keysPerBucket);
        try {
            waitUntilAllTiered(tablePath, tableId);
            org.apache.iceberg.Table lakeTable = icebergCatalog.loadTable(toIceberg(tablePath));
            List<Long> addedPerRound = addedRecordsPerSnapshot(lakeTable);
            assertThat(addedPerRound.stream().mapToLong(Long::longValue).sum()).isEqualTo(keys);
            assertThat(addedPerRound).allMatch(added -> added <= (long) keysPerBucket * BUCKETS);
            assertThat(addedPerRound.size())
                    .isGreaterThanOrEqualTo(keys / (keysPerBucket * BUCKETS));

            // updates of every key, also in bounded rounds, each deleting what it supersedes
            upsert(tablePath, expected, 0, keys, "updated");
            waitUntilAllTiered(tablePath, tableId);
            lakeTable.refresh();
            assertThat(addedRecordsPerSnapshot(lakeTable))
                    .allMatch(added -> added <= (long) keysPerBucket * BUCKETS);
            List<String> expectedRows = new ArrayList<>();
            expected.forEach((key, value) -> expectedRows.add(rowString(key, value, null)));
            assertLakeRead(tableName, "c1, c2", expectedRows);
        } finally {
            jobClient.cancel().get();
        }
    }

    /**
     * Rounds that end at their bound, below the end of the log, delete only the rows their base
     * holds of the keys they changed and write only the versions live at their end.
     */
    @ParameterizedTest
    @ValueSource(ints = {2, 3})
    void testBoundedRoundsDeleteWhatTheySupersede(int formatVersion) throws Exception {
        String tableName = "derived_bounded_rounds_v" + formatVersion;
        TablePath tablePath = TablePath.of(DEFAULT_DB, tableName);
        long tableId = createDerivedTable(tablePath, formatVersion, false);
        Map<Integer, String> expected = new TreeMap<>();
        int keys = 40;
        int keysPerBucket = 3;
        JobClient jobClient =
                buildTieringJobWithRoundBound(execEnv, getIcebergCatalogConf(), keysPerBucket);
        try {
            for (int phase = 0; phase < 4; phase++) {
                // every key is written: an insert, an update, or the re-insert of a deleted key
                upsert(tablePath, expected, 0, keys, "v" + phase);
                try (Table table = conn.getTable(tablePath)) {
                    UpsertWriter writer = table.newUpsert().createWriter();
                    for (int key = 0; key < keys; key++) {
                        if (key % (phase + 2) == 0) {
                            writer.delete(rowOf(key, expected.remove(key), null));
                        } else if (key % (phase + 3) == 1) {
                            writer.upsert(rowOf(key, "u" + phase + "_" + key, null));
                            expected.put(key, "u" + phase + "_" + key);
                        }
                    }
                    writer.flush();
                }
                List<String> expectedRows = new ArrayList<>();
                expected.forEach((key, value) -> expectedRows.add(rowString(key, value, null)));
                assertUnionRead(tableName, expectedRows);

                waitUntilAllTiered(tablePath, tableId);
                assertLakeRead(tableName, "c1, c2", expectedRows);
                assertUnionRead(tableName, expectedRows);
            }
            org.apache.iceberg.Table lakeTable = icebergCatalog.loadTable(toIceberg(tablePath));
            List<Long> addedPerRound = addedRecordsPerSnapshot(lakeTable);
            assertThat(addedPerRound).allMatch(added -> added <= (long) keysPerBucket * BUCKETS);
            assertThat(addedPerRound.size()).isGreaterThan(keys / (keysPerBucket * BUCKETS));
        } finally {
            jobClient.cancel().get();
        }
    }

    private void assertUnionRead(String tableName, List<String> expected) throws Exception {
        CloseableIterator<Row> rows = batchTEnv.executeSql("select * from " + tableName).collect();
        assertResultsIgnoreOrder(rows, expected, true);
    }

    /** The change directories under rowPos that no registration of the table names. */
    private static Set<String> unregisteredChanges(long tableId, String rowPos) throws Exception {
        Set<String> registered = registeredChanges(tableId);
        Set<String> changes = new HashSet<>();
        for (String f : filesUnder(rowPos)) {
            String relative = f.substring(f.indexOf("/rowPos/") + "/rowPos/".length());
            String first = relative.split("/")[0];
            if (first.matches("\\d+")) {
                changes.add(first);
            }
        }
        changes.removeAll(registered);
        return changes;
    }

    /** The rows each snapshot of the lake table added, in commit order. */
    private static List<Long> addedRecordsPerSnapshot(org.apache.iceberg.Table lakeTable) {
        List<Long> added = new ArrayList<>();
        for (Snapshot snapshot : lakeTable.snapshots()) {
            String records = snapshot.summary().get("added-records");
            if (records != null) {
                added.add(Long.parseLong(records));
            }
        }
        return added;
    }

    /**
     * With {@code table.datalake.auto-expire-snapshot}, tiering keeps the tagged registered
     * snapshot: lake reads stay exact and another engine's rewrite is still re-indexed.
     */
    @Test
    void testAutoExpireSnapshotsKeepsWhatFlussNeeds() throws Exception {
        // expires the snapshots after every commit
        JobClient jobClient =
                buildTieringJob(
                        execEnv,
                        getIcebergCatalogConf(),
                        new org.apache.fluss.config.Configuration(),
                        new IcebergLakeTieringFactory(
                                org.apache.fluss.config.Configuration.fromMap(
                                        getIcebergCatalogConf()),
                                0));
        try {
            String tableName = "derived_auto_expire";
            TablePath tablePath = TablePath.of(DEFAULT_DB, tableName);
            long tableId =
                    createDerivedTable(
                            tablePath,
                            3,
                            false,
                            Collections.singletonMap(
                                    ConfigOptions.TABLE_DATALAKE_AUTO_EXPIRE_SNAPSHOT.key(),
                                    "true"));
            // expire every snapshot not kept otherwise
            icebergCatalog
                    .loadTable(toIceberg(tablePath))
                    .updateProperties()
                    .set("history.expire.max-snapshot-age-ms", "1")
                    .set("history.expire.min-snapshots-to-keep", "1")
                    .commit();
            Map<Integer, String> expected = new TreeMap<>();
            int rounds = ROUNDS_PAST_A_CHECKPOINT;
            for (int round = 0; round < rounds; round++) {
                upsert(tablePath, expected, 0, 12, "r" + round);
                waitUntilAllTiered(tablePath, tableId);
            }
            // more rounds until a trim has seen the checkpoints and expiry followed the chain,
            // see testRegisteredLakeSnapshotsFollowTheTrimmedChain
            long deadline = System.currentTimeMillis() + TRIM_TIMEOUT_MS;
            for (int round = rounds;
                    snapshotCount(icebergCatalog.loadTable(toIceberg(tablePath))) >= rounds / 2;
                    round++) {
                assertThat(System.currentTimeMillis()).isLessThan(deadline);
                upsert(tablePath, expected, 0, 12, "r" + round);
                waitUntilAllTiered(tablePath, tableId);
            }

            org.apache.iceberg.Table lakeTable = icebergCatalog.loadTable(toIceberg(tablePath));
            int snapshots = snapshotCount(lakeTable);
            assertThat(snapshots).isLessThan(rounds / 2);
            // the registered snapshot is tagged and still there
            long registered = admin.getLatestLakeSnapshot(tablePath).get().getSnapshotId();
            assertThat(lakeTable.refs().get(IcebergLakeCommitter.REGISTERED_TAG).snapshotId())
                    .isEqualTo(registered);
            assertThat(lakeTable.snapshot(registered)).isNotNull();
            List<String> expectedRows = new ArrayList<>();
            expected.forEach((key, value) -> expectedRows.add(rowString(key, value, null)));
            assertLakeRead(tableName, "c1, c2", expectedRows);

            // another engine's rewrite is still re-indexed
            long rewrite = rewriteAllDataFiles(tablePath);
            waitUntil(
                    () -> admin.getReadableLakeSnapshot(tablePath).get().getSnapshotId() == rewrite,
                    Duration.ofMinutes(2),
                    Duration.ofMillis(200),
                    "readable snapshot of " + tablePath + " never moved to the rewrite");
            upsert(tablePath, expected, 0, 6, "after_rewrite");
            waitUntilAllTiered(tablePath, tableId);
            expectedRows.clear();
            expected.forEach((key, value) -> expectedRows.add(rowString(key, value, null)));
            assertLakeRead(tableName, "c1, c2", expectedRows);
        } finally {
            jobClient.cancel().get();
        }
    }

    private void assertLakeExact(String tableName, Map<Integer, String> expected) throws Exception {
        List<String> rowStrings = new ArrayList<>();
        expected.forEach((key, value) -> rowStrings.add(rowString(key, value, null)));
        assertLakeRead(tableName, "c1, c2", rowStrings);
    }

    /** The Fluss offsets files of the table's lake snapshots. */
    private static Set<String> offsetsFiles(TablePath tablePath, long tableId) throws Exception {
        return filesUnder(
                FlussPaths.remoteLakeTableSnapshotDir(
                                FLUSS_CLUSTER_EXTENSION.getRemoteDataDir(), tablePath, tableId)
                        + "/metadata");
    }

    private static int snapshotCount(org.apache.iceberg.Table table) {
        int count = 0;
        for (Snapshot ignored : table.snapshots()) {
            count++;
        }
        return count;
    }

    /** The files under a directory, without checksum files. */
    private static Set<String> filesUnder(String dir) throws Exception {
        java.nio.file.Path path = Paths.get(new URI(dir.startsWith("/") ? "file://" + dir : dir));
        // a trim or a failed round's clean-up can delete a directory while it is walked
        for (int attempt = 1; ; attempt++) {
            if (!Files.exists(path)) {
                return Collections.emptySet();
            }
            try (Stream<java.nio.file.Path> files = Files.walk(path)) {
                return files.filter(Files::isRegularFile)
                        .map(java.nio.file.Path::toString)
                        .filter(f -> !f.endsWith(".crc"))
                        .collect(Collectors.toSet());
            } catch (UncheckedIOException e) {
                if (!(e.getCause() instanceof NoSuchFileException) || attempt == 3) {
                    throw e;
                }
            }
        }
    }

    private static String fileName(String path) {
        return path.substring(path.lastIndexOf('/') + 1);
    }

    /**
     * Rewrites every live data file of the unpartitioned lake table into {@code filesPerBucket}
     * files per bucket and drops the delete files, like another engine's compaction; returns the
     * rewrite's snapshot.
     */
    private long rewriteAllDataFilesInto(TablePath tablePath, int filesPerBucket) throws Exception {
        org.apache.iceberg.Table table = icebergCatalog.loadTable(toIceberg(tablePath));
        long baseSnapshotId = table.currentSnapshot().snapshotId();
        Function<FileScanTask, Integer> bucketOf = IcebergSplitPlanner.createBucketExtractor(table);
        RewriteFiles rewrite = table.newRewrite().validateFromSnapshot(baseSnapshotId);
        Map<Integer, List<Record>> liveByBucket = new TreeMap<>();
        try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
            for (FileScanTask task : tasks) {
                rewrite.deleteFile(task.file());
                task.deletes().forEach(rewrite::deleteFile);
                List<Record> live =
                        liveByBucket.computeIfAbsent(bucketOf.apply(task), k -> new ArrayList<>());
                // the reader applies the task's deletes
                try (CloseableIterable<Record> records =
                        new IcebergGenericReader(table.newScan(), true).open(task)) {
                    for (Record record : records) {
                        live.add(record.copy());
                    }
                }
            }
        }
        for (Map.Entry<Integer, List<Record>> e : liveByBucket.entrySet()) {
            List<Record> records = e.getValue();
            for (int f = 0; f < filesPerBucket; f++) {
                TaskWriter<Record> writer =
                        TaskWriterFactory.createTaskWriter(table, null, e.getKey(), true);
                for (int i = f; i < records.size(); i += filesPerBucket) {
                    writer.write(records.get(i));
                }
                for (DataFile file : writer.complete().dataFiles()) {
                    rewrite.addFile(file);
                }
            }
        }
        rewrite.commit();
        table.refresh();
        return table.currentSnapshot().snapshotId();
    }
}
