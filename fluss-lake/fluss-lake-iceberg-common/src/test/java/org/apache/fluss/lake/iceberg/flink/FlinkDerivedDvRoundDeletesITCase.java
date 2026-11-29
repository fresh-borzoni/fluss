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

package org.apache.fluss.lake.iceberg.flink;

import org.apache.fluss.client.ConnectionFactory;
import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.writer.UpsertWriter;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.flink.utils.LogCapture;
import org.apache.fluss.lake.iceberg.testutils.CommitHookCatalog;
import org.apache.fluss.metadata.TablePath;

import org.apache.flink.core.execution.JobClient;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.util.ContentFileUtil;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.fluss.lake.iceberg.utils.IcebergConversions.toIceberg;
import static org.apache.fluss.testutils.common.CommonTestUtils.waitUntil;
import static org.apache.fluss.utils.Preconditions.checkNotNull;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests for tiering rounds whose readers prepare the buckets' delete files from the deletes the
 * leaders serve, deletion vectors on v3 and position delete files on v2, and commit them with the
 * round's data and compaction in one lake commit.
 */
class FlinkDerivedDvRoundDeletesITCase extends FlinkDerivedDvTestBase {

    private static final String COMMITTER_LOGGER = "org.apache.fluss.flink.tiering.committer";
    private static final String LAKE_COMMITTER_LOGGER =
            "org.apache.fluss.lake.iceberg.tiering.IcebergLakeCommitter";
    private static final String READER_LOGGER =
            "org.apache.fluss.flink.tiering.source.TieringSplitReader";
    private static final Pattern COMMITTED_SNAPSHOT = Pattern.compile("-> snapshot (\\d+) ");
    private static final Pattern COMPACTED_BUCKETS = Pattern.compile("compacted buckets (\\d+);");

    /**
     * Every delete file the readers prepared is committed, one Puffin file per bucket on v3 and one
     * position delete file per data file on v2, and a data file has at most one delete file.
     */
    @ParameterizedTest
    @ValueSource(ints = {2, 3})
    void testRoundsCommitTheDeleteFilesTheirReadersPrepared(int formatVersion) throws Exception {
        String tableName = "round_deletes_prepared_v" + formatVersion;
        TablePath tablePath = TablePath.of(DEFAULT_DB, tableName);
        long tableId = createDerivedTable(tablePath, formatVersion, false);
        Map<Integer, String> expected = new TreeMap<>();
        JobClient jobClient = buildTieringJob(execEnv);
        try (LogCapture committerLog = LogCapture.of(COMMITTER_LOGGER)) {
            upsert(tablePath, expected, 0, 60, "r0");
            waitUntilAllTiered(tablePath, tableId);
            for (int round = 1; round <= 3; round++) {
                changeRound(tablePath, expected, round);
                waitUntilAllTiered(tablePath, tableId);
                assertLakeExact(tableName, expected);
            }
            if (formatVersion >= 3) {
                // a bucket's reader writes its deletion vectors into one Puffin file
                for (String round :
                        committerLog.messagesWith("Committed the round of " + tablePath + ":")) {
                    assertThat(puffinFilesAdded(tablePath, committedSnapshot(round)))
                            .as(round)
                            .isLessThanOrEqualTo(BUCKETS);
                }
            }
            assertOneDeleteFilePerDataFile(tablePath);
            assertNoOrphanDeleteFiles(tablePath);
        } finally {
            jobClient.cancel().get();
        }
    }

    /**
     * A round that compacts a bucket commits the rewrite with its data and deletes in one snapshot.
     *
     * <p>Two rounds that change one key leave a file whose only row is deleted, which the next
     * round rewrites alone. A bucket's reader may finish only in the next round, so the test counts
     * every round that tiers the change.
     */
    @ParameterizedTest
    @ValueSource(ints = {2, 3})
    void testOwnCompactionCommitsWithItsRound(int formatVersion) throws Exception {
        String tableName = "round_deletes_own_compaction_v" + formatVersion;
        TablePath tablePath = TablePath.of(DEFAULT_DB, tableName);
        Map<String, String> properties = new HashMap<>();
        properties.put(ConfigOptions.TABLE_DATALAKE_AUTO_COMPACTION.key(), "true");
        long tableId = createDerivedTable(tablePath, formatVersion, false, properties);
        Map<Integer, String> expected = new TreeMap<>();
        JobClient jobClient = buildTieringJob(execEnv);
        try (LogCapture committerLog = LogCapture.of(COMMITTER_LOGGER)) {
            upsert(tablePath, expected, 0, 60, "r0");
            waitUntilAllTiered(tablePath, tableId);
            for (int round = 1; round <= 2; round++) {
                upsert(tablePath, expected, 0, 1, "one" + round);
                waitUntilAllTiered(tablePath, tableId);
            }
            assertThat(compactedBuckets(committerLog, tablePath)).isZero();
            // the rounds so far, however many tiered the writes above
            long snapshotsBefore = snapshots(tablePath);
            int roundsBefore =
                    committerLog.messagesWith("Committed the round of " + tablePath).size();

            changeRound(tablePath, expected, 3);
            waitUntilAllTiered(tablePath, tableId);

            assertThat(compactedBuckets(committerLog, tablePath)).isEqualTo(1);
            List<String> rounds = committerLog.messagesWith("Committed the round of " + tablePath);
            String compacting = null;
            for (String round : rounds) {
                if (compactedBuckets(round) > 0) {
                    compacting = round;
                }
            }
            org.apache.iceberg.Table lake = icebergCatalog.loadTable(toIceberg(tablePath));
            Snapshot snapshot = lake.snapshot(committedSnapshot(checkNotNull(compacting)));
            // one snapshot of the round's data, deletes and rewrite
            assertThat(snapshot.operation()).isEqualTo("overwrite");
            assertThat(Long.parseLong(snapshot.summary().get("deleted-data-files"))).isEqualTo(1);
            assertThat(snapshots(tablePath) - snapshotsBefore)
                    .isEqualTo(rounds.size() - roundsBefore);
            assertLakeExact(tableName, expected);

            changeRound(tablePath, expected, 4);
            waitUntilAllTiered(tablePath, tableId);
            assertLakeExact(tableName, expected);
            assertNoOrphanDeleteFiles(tablePath);
        } finally {
            jobClient.cancel().get();
        }
    }

    /**
     * A rewrite right before the round's commit fails the round through the base fence, leaving
     * nothing of it. The next round re-indexes the rewrite, since the failed round's delete files
     * were prepared on the snapshot before.
     */
    @ParameterizedTest(name = "rewritten {0}")
    @ValueSource(strings = {"others", "bucket"})
    void testRewriteDuringTheRoundFailsTheRound(String rewritten) throws Exception {
        String tableName = "round_deletes_rewrite_" + rewritten;
        String lakeTableName = DEFAULT_DB + "." + tableName;
        TablePath tablePath = TablePath.of(DEFAULT_DB, tableName);
        long tableId = createDerivedTable(tablePath, 3, false);
        Map<Integer, String> expected = new TreeMap<>();
        JobClient jobClient =
                buildTieringJob(execEnv, getCommitHookCatalogConf(), new Configuration());
        boolean oneBucket = rewritten.equals("bucket");
        try (LogCapture lakeCommitterLog = LogCapture.of(LAKE_COMMITTER_LOGGER)) {
            upsert(tablePath, expected, 0, 60, "r0");
            waitUntilAllTiered(tablePath, tableId);
            changeRound(tablePath, expected, 1);
            waitUntilAllTiered(tablePath, tableId);

            List<Long> rewrites = new ArrayList<>();
            CommitHookCatalog.armOnce(
                    lakeTableName,
                    "fluss-dv-manifest",
                    (base, pending, io) -> {
                        if (oneBucket) {
                            rewrites.add(rewriteDataFilesOfBucket(tablePath, 0));
                            return;
                        }
                        // every file but those the round deletes rows in
                        Set<String> referenced = new HashSet<>();
                        for (DeleteFile delete : pending.currentSnapshot().addedDeleteFiles(io)) {
                            referenced.add(ContentFileUtil.referencedDataFileLocation(delete));
                        }
                        rewrites.add(rewriteDataFilesExcept(tablePath, referenced));
                    });
            changeRound(tablePath, expected, 2);
            waitUntilAllTiered(tablePath, tableId);
            assertThat(CommitHookCatalog.isArmed(lakeTableName)).isFalse();
            assertThat(rewrites).hasSize(1);
            assertLakeExact(tableName, expected);
            // the rewrite is the parent of a later round's commit
            org.apache.iceberg.Table lake = icebergCatalog.loadTable(toIceberg(tablePath));
            assertThat(lake.snapshot(rewrites.get(0))).isNotNull();
            assertThat(lakeCommitterLog.messagesWith("on base " + rewrites.get(0))).isNotEmpty();

            // the rows the rewrite moved are deleted by position in their new files
            changeRound(tablePath, expected, 3);
            waitUntilAllTiered(tablePath, tableId);
            assertLakeExact(tableName, expected);
            assertNoOrphanDeleteFiles(tablePath);
        } finally {
            CommitHookCatalog.disarm(lakeTableName);
            jobClient.cancel().get();
        }
    }

    /**
     * Delete files prepared before the tablet servers restart still hold at the commit, since the
     * deletes depend only on the round's snapshot and offsets.
     */
    @Test
    void testLeaderChangeBetweenTheFetchAndTheCommit() throws Exception {
        String tableName = "round_deletes_leader_change";
        TablePath tablePath = TablePath.of(DEFAULT_DB, tableName);
        long tableId = createDerivedTable(tablePath, 3, false);
        Map<Integer, String> expected = new TreeMap<>();
        JobClient jobClient = buildTieringJob(execEnv);
        try {
            upsert(tablePath, expected, 0, 60, "r0");
            waitUntilAllTiered(tablePath, tableId);
            try (LogCapture readerLog = LogCapture.of(READER_LOGGER);
                    LogCapture.Pause finishing =
                            readerLog.pauseAt(
                                    "Finish tier bucket TableBucket{tableId=" + tableId + ",")) {
                changeRound(tablePath, expected, 1);
                finishing.awaitReached(Duration.ofMinutes(2));
                restartTabletServers();
            }
            waitUntilAllTiered(tablePath, tableId);
            assertLakeExact(tableName, expected);

            changeRound(tablePath, expected, 2);
            waitUntilAllTiered(tablePath, tableId);
            assertLakeExact(tableName, expected);
        } finally {
            jobClient.cancel().get();
        }
    }

    /**
     * A new job after the old one stopped mid-round, at a reader or after the lake commit but
     * before its registration, keeps none of the stopped round's deletes.
     */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testJobRestartDuringTheRoundDropsItsDeletes(boolean atTheReader) throws Exception {
        String tableName = "round_deletes_restart_" + (atTheReader ? "reader" : "committer");
        TablePath tablePath = TablePath.of(DEFAULT_DB, tableName);
        long tableId = createDerivedTable(tablePath, 3, false);
        Map<Integer, String> expected = new TreeMap<>();
        JobClient jobClient = buildTieringJob(execEnv);
        try {
            upsert(tablePath, expected, 0, 60, "r0");
            waitUntilAllTiered(tablePath, tableId);
            String[] pauseAt =
                    atTheReader
                            ? new String[] {
                                "Finish tier bucket TableBucket{tableId=" + tableId + ","
                            }
                            : new String[] {"Committed snapshot", "delete files"};
            try (LogCapture log =
                            LogCapture.of(atTheReader ? READER_LOGGER : LAKE_COMMITTER_LOGGER);
                    LogCapture.Pause paused = log.pauseAt(pauseAt)) {
                changeRound(tablePath, expected, 1);
                paused.awaitReached(Duration.ofMinutes(2));
                jobClient.cancel().get();
            }
            jobClient = buildTieringJob(execEnv);
            waitUntilAllTiered(tablePath, tableId);
            assertLakeExact(tableName, expected);

            changeRound(tablePath, expected, 2);
            waitUntilAllTiered(tablePath, tableId);
            assertLakeExact(tableName, expected);
        } finally {
            jobClient.cancel().get();
        }
    }

    // ---- helpers --------------------------------------------------------------------------------

    /** Updates a third of the keys, deletes a few and adds new ones. */
    private void changeRound(TablePath tablePath, Map<Integer, String> expected, int round)
            throws Exception {
        try (Table table = conn.getTable(tablePath)) {
            UpsertWriter writer = table.newUpsert().createWriter();
            for (int key = round % 3; key < 60; key += 3) {
                if (!expected.containsKey(key)) {
                    continue;
                }
                if (key % 11 == round % 11) {
                    writer.delete(rowOf(key, expected.remove(key), null));
                } else {
                    String value = "r" + round + "_" + key;
                    writer.upsert(rowOf(key, value, null));
                    expected.put(key, value);
                }
            }
            for (int key = 60 + 5 * (round - 1); key < 60 + 5 * round; key++) {
                String value = "r" + round + "_" + key;
                writer.upsert(rowOf(key, value, null));
                expected.put(key, value);
            }
            writer.flush();
        }
    }

    private void assertLakeExact(String tableName, Map<Integer, String> expected) throws Exception {
        List<String> rows = new ArrayList<>();
        expected.forEach((key, value) -> rows.add(rowString(key, value, null)));
        // the read collects only as many rows as expected; the count catches extra rows
        assertLakeRead(tableName, "c1, c2", rows);
        assertCount(tableName + "$lake", rows.size());
    }

    /** The buckets the table's committed rounds compacted. */
    private static int compactedBuckets(LogCapture committerLog, TablePath tablePath) {
        int compacted = 0;
        for (String message :
                committerLog.messagesWith("Committed the round of " + tablePath + ":")) {
            compacted += compactedBuckets(message);
        }
        return compacted;
    }

    private static int compactedBuckets(String roundMessage) {
        Matcher m = COMPACTED_BUCKETS.matcher(roundMessage);
        assertThat(m.find()).as(roundMessage).isTrue();
        return Integer.parseInt(m.group(1));
    }

    private static long snapshots(TablePath tablePath) {
        org.apache.iceberg.Table table = icebergCatalog.loadTable(toIceberg(tablePath));
        long count = 0;
        for (Snapshot ignored : table.snapshots()) {
            count++;
        }
        return count;
    }

    private static long committedSnapshot(String roundMessage) {
        Matcher m = COMMITTED_SNAPSHOT.matcher(roundMessage);
        assertThat(m.find()).as(roundMessage).isTrue();
        return Long.parseLong(m.group(1));
    }

    /** The Puffin files of the deletion vectors snapshot {@code snapshotId} added. */
    private static long puffinFilesAdded(TablePath tablePath, long snapshotId) {
        org.apache.iceberg.Table table = icebergCatalog.loadTable(toIceberg(tablePath));
        Set<String> puffins = new HashSet<>();
        for (DeleteFile delete : table.snapshot(snapshotId).addedDeleteFiles(table.io())) {
            if (delete.format() == FileFormat.PUFFIN) {
                puffins.add(delete.location());
            }
        }
        return puffins.size();
    }

    private static String localPath(String location) {
        return Paths.get(location.startsWith("file:") ? URI.create(location).getPath() : location)
                .normalize()
                .toString();
    }

    /** Checks that every delete file in the lake table's directory is in one of its snapshots. */
    private static void assertNoOrphanDeleteFiles(TablePath tablePath) throws Exception {
        org.apache.iceberg.Table table = icebergCatalog.loadTable(toIceberg(tablePath));
        Set<String> committed = new HashSet<>();
        for (Snapshot snapshot : table.snapshots()) {
            for (DeleteFile delete : snapshot.addedDeleteFiles(table.io())) {
                committed.add(localPath(delete.location()));
            }
        }
        Set<String> written;
        try (Stream<java.nio.file.Path> files =
                Files.walk(Paths.get(localPath(table.location()), "data"))) {
            written =
                    files.map(java.nio.file.Path::toString)
                            .filter(f -> f.endsWith(".puffin") || f.contains("-deletes-"))
                            .filter(f -> !f.endsWith(".crc"))
                            .collect(Collectors.toSet());
        }
        assertThat(committed).containsAll(written);
    }

    /** Checks that no data file of the current snapshot has more than one delete file. */
    private static void assertOneDeleteFilePerDataFile(TablePath tablePath) throws Exception {
        org.apache.iceberg.Table table = icebergCatalog.loadTable(toIceberg(tablePath));
        try (org.apache.iceberg.io.CloseableIterable<org.apache.iceberg.FileScanTask> tasks =
                table.newScan().planFiles()) {
            for (org.apache.iceberg.FileScanTask task : tasks) {
                assertThat(task.deletes()).as(task.file().location()).hasSizeLessThanOrEqualTo(1);
            }
        }
    }

    private void restartTabletServers() throws Exception {
        for (int server = 0; server < 3; server++) {
            FLUSS_CLUSTER_EXTENSION.restartTabletServer(
                    server, new org.apache.fluss.config.Configuration());
        }
        FLUSS_CLUSTER_EXTENSION.assertHasTabletServerNumber(3);
        // the shared client would keep the restarted servers' old endpoints and stall writes
        admin.close();
        conn.close();
        conn = ConnectionFactory.createConnection(clientConf);
        admin = conn.getAdmin();
        waitUntil(
                () -> !admin.listTables(DEFAULT_DB).get().isEmpty(),
                Duration.ofMinutes(1),
                Duration.ofMillis(200),
                "the restarted cluster serves no metadata");
    }
}
