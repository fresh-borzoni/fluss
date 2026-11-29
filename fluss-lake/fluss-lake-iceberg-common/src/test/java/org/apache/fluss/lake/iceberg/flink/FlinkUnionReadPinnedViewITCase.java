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
import org.apache.fluss.client.admin.DvAdmin;
import org.apache.fluss.client.metadata.LakeSnapshot;
import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.writer.UpsertWriter;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.DeletionVectorsNotReadyException;
import org.apache.fluss.flink.source.testutils.UnionReadUnderWrites;
import org.apache.fluss.flink.utils.LogCapture;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.rpc.messages.GetDvSnapshotRequest;
import org.apache.fluss.rpc.messages.GetDvSnapshotResponse;
import org.apache.fluss.server.kv.dv.DerivedDvManager;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.utils.ExceptionUtils;

import org.apache.flink.core.execution.JobClient;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.apache.fluss.flink.source.testutils.UnionReadUnderWrites.DV_READ_LOGGER;
import static org.apache.fluss.flink.source.testutils.UnionReadUnderWrites.everyNth;
import static org.apache.fluss.flink.source.testutils.UnionReadUnderWrites.partsReadPerBucket;
import static org.apache.fluss.testutils.DataTestUtils.row;
import static org.apache.fluss.testutils.common.CommonTestUtils.waitUntil;
import static org.apache.fluss.testutils.common.CommonTestUtils.waitValue;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for union reads whose buckets are read in parts, one per lake file and one for the log, all
 * on the one view planning pinned on the bucket's leader.
 */
class FlinkUnionReadPinnedViewITCase extends FlinkUnionReadTestBase {

    private static final int BUCKETS = 3;
    private static final int ROUNDS = 3;
    private static final int KEYS_PER_ROUND = 300;
    // a release frees the views well before they would idle out
    private static final Duration RELEASE_WAIT = Duration.ofSeconds(30);
    // the view a part reads, in the message it logs when it starts
    private static final Pattern PART_VIEW =
            Pattern.compile(
                    "^Reading bucket TableBucket\\{[^}]*bucket=(\\d+)\\} \\([^)]*\\) as (?:MASKED|FOLDED)"
                            + " \\(snapshot (-?\\d+), \\d+ lake splits, masks up to log offset"
                            + " (-?\\d+)\\)");
    private static final Pattern PINNED = Pattern.compile("^Pinned the views (-?\\d+) of ");

    @BeforeAll
    protected static void beforeAll() {
        FlinkUnionReadTestBase.beforeAll();
        // the tiering job writes the position index under the remote data dir
        clientConf.set(ConfigOptions.REMOTE_DATA_DIR, FLUSS_CLUSTER_EXTENSION.getRemoteDataDir());
    }

    /**
     * A bucket's splits read the view planning pinned, and the planner releases it once the read
     * ends, long before the leaders would expire it.
     */
    @Test
    void testSplitsOfABucketShareOneView() throws Exception {
        TablePath tablePath = TablePath.of(DEFAULT_DB, "pinned_parts");
        long tableId = createDerivedTable(tablePath);
        Map<Integer, String> before = tierInRounds(tablePath, tableId);
        assertThat(pinnedCuts(tableId)).isZero();

        try (LogCapture log = LogCapture.of(DV_READ_LOGGER)) {
            new UnionReadUnderWrites(clientConf, tablePath)
                    .withMillisPerRow(2)
                    .readAndCheck(before, everyNth(before, 7), Duration.ofMinutes(5));

            assertThat(log.messagesWith("Pinned the views", "of " + BUCKETS + " buckets"))
                    .hasSize(1);
            assertEachBucketReadInParts(log.messages(), ROUNDS);
            viewsRead(log.messages())
                    .forEach(
                            (bucket, views) ->
                                    assertThat(views).as("views of bucket %s", bucket).hasSize(1));
            assertThat(log.messagesWith("deriving its masks")).isEmpty();

            long pinId = pinIdOf(log);
            waitUntil(
                    () ->
                            pinnedCuts(tableId) == 0
                                    && !log.messagesWith("Released the views " + pinId).isEmpty(),
                    RELEASE_WAIT,
                    "the views of the finished read were not released");
            assertThat(log.messagesWith("Released the views " + pinId + " of " + BUCKETS))
                    .hasSize(1);
            assertThat(log.messagesWith("releases failed")).isEmpty();
        }
    }

    /**
     * Splits whose view the leaders lost derive its masks from the log and their lake files. The
     * views are released right after planning, as a leader that lost them would answer.
     */
    @Test
    void testSplitsDeriveTheMasksOfALostView() throws Exception {
        TablePath tablePath = TablePath.of(DEFAULT_DB, "pinned_parts_lost_view");
        long tableId = createDerivedTable(tablePath);
        Map<Integer, String> before = tierInRounds(tablePath, tableId);

        try (LogCapture log = LogCapture.of(DV_READ_LOGGER)) {
            LogCapture.Pause planned = log.pauseAt("Pinned the views");
            CompletableFuture<Void> lose =
                    CompletableFuture.runAsync(
                            () -> {
                                try {
                                    planned.awaitReached(Duration.ofMinutes(2));
                                    release(tablePath, tableId, pinIdOf(log));
                                } catch (Exception e) {
                                    throw new CompletionException(e);
                                } finally {
                                    planned.close();
                                }
                            });
            new UnionReadUnderWrites(clientConf, tablePath)
                    .withMillisPerRow(2)
                    .readAndCheck(before, everyNth(before, 7), Duration.ofMinutes(5));
            lose.get();

            assertEachBucketReadInParts(log.messages(), ROUNDS);
            // every part derived, as none fetched its masks before the views were lost
            assertThat(log.messagesWith("deriving its masks"))
                    .hasSize(
                            partsReadPerBucket(log.messages()).values().stream()
                                    .mapToInt(Set::size)
                                    .sum());
            viewsRead(log.messages())
                    .forEach(
                            (bucket, views) ->
                                    assertThat(views).as("views of bucket %s", bucket).hasSize(1));
        }
    }

    /**
     * Reads while tiering registers snapshots and leaders switch. A read that doesn't wait may read
     * a bucket below the writes before it; both are exact.
     */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testReadWhileTieringRegistersSnapshots(boolean waitForLatest) throws Exception {
        TablePath tablePath = TablePath.of(DEFAULT_DB, "pinned_parts_tiering_" + waitForLatest);
        long tableId = createDerivedTable(tablePath);
        Map<Integer, String> before = tierInRounds(tablePath, tableId);

        JobClient tiering = buildTieringJob(execEnv);
        try (LogCapture log = LogCapture.of(DV_READ_LOGGER)) {
            UnionReadUnderWrites read =
                    new UnionReadUnderWrites(clientConf, tablePath).withMillisPerRow(2);
            if (waitForLatest) {
                read.readAndCheck(before, everyNth(before, 7), Duration.ofMinutes(5));
            } else {
                read.readWithoutWaitingAndCheck(everyNth(before, 7), Duration.ofMinutes(5));
            }
            assertThat(log.messagesWith("deriving its masks")).isEmpty();
        } finally {
            tiering.cancel().get();
        }
    }

    /**
     * While leaders can't switch to the latest registered snapshot, pins are served at once on the
     * one before, and reads that wait or not are exact. Once switches resume, reads use the new
     * snapshot.
     */
    @Test
    void testReadsWhileLeadersSwitch() throws Exception {
        TablePath tablePath = TablePath.of(DEFAULT_DB, "pinned_parts_switching");
        long tableId = createDerivedTable(tablePath);
        Map<Integer, String> before = tierInRounds(tablePath, tableId);
        long previous = admin.getReadableLakeSnapshot(tablePath).get().getSnapshotId();
        waitUntilLeadersCover(tableId, previous);

        CountDownLatch switches = new CountDownLatch(1);
        FLUSS_CLUSTER_EXTENSION.holdDvSwitches(switches);
        long next;
        try {
            // a round tiers the log tail into a new snapshot, which the leaders do not switch to
            JobClient tiering = buildTieringJob(execEnv);
            try {
                next = waitUntilAllTiered(tablePath, tableId);
            } finally {
                tiering.cancel().get();
            }
            assertThat(next).isNotEqualTo(previous);
            for (int bucket = 0; bucket < BUCKETS; bucket++) {
                GetDvSnapshotResponse view = pinWithoutWaiting(tablePath, tableId, bucket);
                assertThat(view.getReadableSnapshotId()).isEqualTo(previous);
                assertThat(view.getLogEndOffset()).isGreaterThan(view.getSnapshotStartOffset());
            }

            // acknowledged writes, then a read that waits sees each of them
            Map<Integer, String> after = new TreeMap<>(before);
            try (Table table = conn.getTable(tablePath)) {
                UpsertWriter writer = table.newUpsert().createWriter();
                for (int key = 1; key < ROUNDS * KEYS_PER_ROUND; key += 17) {
                    if (after.containsKey(key)) {
                        writer.upsert(row(key, "w_" + key));
                        after.put(key, "w_" + key);
                    }
                }
                writer.flush();
            }
            try (LogCapture log = LogCapture.of(DV_READ_LOGGER)) {
                assertThat(readTable(tablePath)).isEqualTo(after);
                assertThat(snapshotsRead(log.messages())).containsOnly(previous);
            }

            try (LogCapture log = LogCapture.of(DV_READ_LOGGER)) {
                new UnionReadUnderWrites(clientConf, tablePath)
                        .readWithoutWaitingAndCheck(everyNth(after, 7), Duration.ofMinutes(5));
                assertThat(log.messagesWith("on lake snapshots [" + previous + "]")).hasSize(1);
                assertThat(snapshotsRead(log.messages())).containsOnly(previous);
            }
        } finally {
            FLUSS_CLUSTER_EXTENSION.holdDvSwitches(null);
            switches.countDown();
        }

        waitUntilLeadersCover(tableId, next);
        try (LogCapture log = LogCapture.of(DV_READ_LOGGER)) {
            new UnionReadUnderWrites(clientConf, tablePath)
                    .readWithoutWaitingAndCheck(everyNth(before, 7), Duration.ofMinutes(5));
            assertThat(snapshotsRead(log.messages())).containsOnly(next);
        }
    }

    /**
     * While new leaders rebuild after a restart, a read that doesn't wait fails at once with a
     * retriable error; a read that waits gets their masks.
     */
    @Test
    void testReadsWhileLeadersRebuild() throws Exception {
        TablePath tablePath = TablePath.of(DEFAULT_DB, "pinned_parts_rebuilding");
        long tableId = createDerivedTable(tablePath);
        Map<Integer, String> before = tierInRounds(tablePath, tableId);

        CountDownLatch rebuilds = new CountDownLatch(1);
        FLUSS_CLUSTER_EXTENSION.holdDvRebuilds(rebuilds);
        // the lines of mask requests are logged at DEBUG
        try (LogCapture leaders =
                LogCapture.ofDebug(DerivedDvManager.class.getPackage().getName())) {
            restartTabletServers(new Configuration());
            for (int b = 0; b < BUCKETS; b++) {
                getLeaderReplica(new TableBucket(tableId, b));
            }
            // the job's failure carries the planner's error by its class name
            assertThatThrownBy(() -> readTable(tablePath, false))
                    .hasStackTraceContaining(DeletionVectorsNotReadyException.class.getName());
            // a new leader is not ready while it takes the bucket over or rebuilds
            List<String> notReady =
                    leaders.messagesWith(
                            "Served the deletion vector masks of", "kind=pin", "result=not_ready");
            assertThat(notReady).isNotEmpty();
            assertThat(notReady)
                    .allSatisfy(
                            line ->
                                    assertThat(line)
                                            .containsAnyOf("cause=takeover", "cause=rebuild"));
        } finally {
            FLUSS_CLUSTER_EXTENSION.holdDvRebuilds(null);
            rebuilds.countDown();
        }
        assertThat(pinnedCuts(tableId)).isZero();

        try (LogCapture read = LogCapture.ofDebug(DV_READ_LOGGER)) {
            new UnionReadUnderWrites(clientConf, tablePath)
                    .readAndCheck(before, everyNth(before, 7), Duration.ofMinutes(5));
            assertThat(read.messagesWith("Read a deletion vector union read part", "mode=MASKED"))
                    .isNotEmpty();
            assertThat(read.messagesWith("Read a deletion vector union read part", "mode=FOLDED"))
                    .isEmpty();
        }
    }

    /** The table as a bounded union read reads it, by key. */
    private Map<Integer, String> readTable(TablePath tablePath) throws Exception {
        return readTable(tablePath, true);
    }

    private Map<Integer, String> readTable(TablePath tablePath, boolean waitForLatest)
            throws Exception {
        String query =
                String.format(
                        "select c1, c2 from %s /*+ OPTIONS('%s' = '%s') */",
                        tablePath.getTableName(),
                        ConfigOptions.CLIENT_SCANNER_DELETION_VECTORS_WAIT_FOR_LATEST.key(),
                        waitForLatest);
        Map<Integer, String> rows = new TreeMap<>();
        try (CloseableIterator<Row> read = batchTEnv.executeSql(query).collect()) {
            while (read.hasNext()) {
                Row row = read.next();
                assertThat(rows.put((Integer) row.getField(0), (String) row.getField(1)))
                        .as("key %s read twice", row.getField(0))
                        .isNull();
            }
        }
        return rows;
    }

    /**
     * Pins a view of {@code bucket} without waiting, as a planner does, and releases it. Retries
     * while the leader is not ready.
     */
    private GetDvSnapshotResponse pinWithoutWaiting(TablePath tablePath, long tableId, int bucket)
            throws Exception {
        long pinId = 1_000L + bucket;
        long deadline = System.nanoTime() + Duration.ofMinutes(1).toNanos();
        try {
            while (true) {
                try {
                    return DvAdmin.of(admin)
                            .getDvSnapshot(
                                    tablePath,
                                    new GetDvSnapshotRequest()
                                            .setTableId(tableId)
                                            .setBucketId(bucket)
                                            .setPinId(pinId)
                                            .setPin(true)
                                            .setWaitForLatest(false))
                            .get();
                } catch (Exception e) {
                    if (!ExceptionUtils.findThrowable(e, DeletionVectorsNotReadyException.class)
                                    .isPresent()
                            || System.nanoTime() > deadline) {
                        throw e;
                    }
                    Thread.sleep(100);
                }
            }
        } finally {
            releaseView(tablePath, tableId, bucket, pinId);
        }
    }

    /** Releases the views {@code pinId} of the table's buckets on their leaders. */
    private void release(TablePath tablePath, long tableId, long pinId) throws Exception {
        for (int b = 0; b < BUCKETS; b++) {
            releaseView(tablePath, tableId, b, pinId);
        }
    }

    private void releaseView(TablePath tablePath, long tableId, int bucket, long pinId)
            throws Exception {
        DvAdmin.of(admin)
                .getDvSnapshot(
                        tablePath,
                        new GetDvSnapshotRequest()
                                .setTableId(tableId)
                                .setBucketId(bucket)
                                .setPinId(pinId)
                                .setRelease(true))
                .get();
    }

    /** The id of the views the read logged it pinned. */
    private static long pinIdOf(LogCapture log) {
        List<String> pinned = log.messagesWith("Pinned the views");
        assertThat(pinned).hasSize(1);
        Matcher m = PINNED.matcher(pinned.get(0));
        assertThat(m.find()).as("pin id in %s", pinned.get(0)).isTrue();
        return Long.parseLong(m.group(1));
    }

    private void waitUntilLeadersCover(long tableId, long snapshotId) {
        waitUntil(
                () -> {
                    for (int b = 0; b < BUCKETS; b++) {
                        DerivedDvManager dv =
                                getLeaderReplica(new TableBucket(tableId, b))
                                        .getKvTablet()
                                        .getDvManager();
                        if (dv.getReadableSnapshotId() != snapshotId) {
                            return false;
                        }
                    }
                    return true;
                },
                Duration.ofMinutes(2),
                "the leaders do not cover snapshot " + snapshotId);
    }

    /** The lake snapshots the parts of a read were read on, from the read's log messages. */
    private static Set<Long> snapshotsRead(List<String> messages) {
        Set<Long> snapshots = new TreeSet<>();
        viewsRead(messages)
                .values()
                .forEach(
                        views ->
                                views.forEach(
                                        view -> snapshots.add(Long.parseLong(view.split("@")[0]))));
        return snapshots;
    }

    /** The {@code snapshot@cut} views each bucket's parts were read with, from the log messages. */
    private static Map<Integer, Set<String>> viewsRead(List<String> messages) {
        Map<Integer, Set<String>> views = new HashMap<>();
        for (String message : messages) {
            Matcher read = PART_VIEW.matcher(message);
            if (read.find()) {
                views.computeIfAbsent(Integer.parseInt(read.group(1)), b -> new TreeSet<>())
                        .add(read.group(2) + "@" + read.group(3));
            }
        }
        return views;
    }

    /** The cuts the table's bucket leaders keep for pinned views. */
    private int pinnedCuts(long tableId) {
        int cuts = 0;
        for (int b = 0; b < BUCKETS; b++) {
            cuts +=
                    getLeaderReplica(new TableBucket(tableId, b))
                            .getKvTablet()
                            .getDvManager()
                            .pinnedCutCount();
        }
        return cuts;
    }

    /** Each bucket was read by {@code files} or more lake file parts and one log part. */
    private static void assertEachBucketReadInParts(List<String> messages, int files) {
        Map<Integer, Set<String>> read = partsReadPerBucket(messages);
        assertThat(read).as("parts read per bucket").hasSize(BUCKETS);
        read.forEach(
                (bucket, parts) ->
                        assertThat(parts)
                                .as("parts of bucket %s", bucket)
                                .contains("log", "files 0")
                                .hasSizeGreaterThanOrEqualTo(files + 1));
    }

    /**
     * Writes {@link #ROUNDS} rounds of new keys, each tiered into its own lake file per bucket,
     * then a log tail of updates and deletes; returns the table's rows.
     */
    private Map<Integer, String> tierInRounds(TablePath tablePath, long tableId) throws Exception {
        Map<Integer, String> rows = new TreeMap<>();
        JobClient tiering = buildTieringJob(execEnv);
        try {
            for (int round = 0; round < ROUNDS; round++) {
                List<InternalRow> written = new ArrayList<>();
                for (int key = round * KEYS_PER_ROUND; key < (round + 1) * KEYS_PER_ROUND; key++) {
                    written.add(row(key, "v_" + key));
                    rows.put(key, "v_" + key);
                }
                writeRows(tablePath, written, false);
                waitUntilAllTiered(tablePath, tableId);
            }
        } finally {
            tiering.cancel().get();
        }
        // a log tail, so the masks hide the tiered versions of its keys
        List<InternalRow> updates = new ArrayList<>();
        for (int key = 0; key < ROUNDS * KEYS_PER_ROUND; key += 11) {
            updates.add(row(key, "u_" + key));
            rows.put(key, "u_" + key);
        }
        writeRows(tablePath, updates, false);
        try (Table table = conn.getTable(tablePath)) {
            UpsertWriter writer = table.newUpsert().createWriter();
            for (int key = 5; key < ROUNDS * KEYS_PER_ROUND; key += 13) {
                writer.delete(row(key, "x"));
                rows.remove(key);
            }
            writer.flush();
        }
        return rows;
    }

    private long waitUntilAllTiered(TablePath tablePath, long tableId) {
        return waitValue(
                () -> {
                    LakeSnapshot snapshot;
                    try {
                        snapshot = admin.getReadableLakeSnapshot(tablePath).get();
                    } catch (Exception e) {
                        Thread.sleep(200); // nothing readable yet
                        return Optional.empty();
                    }
                    for (int b = 0; b < BUCKETS; b++) {
                        TableBucket tb = new TableBucket(tableId, b);
                        long highWatermark = getLeaderReplica(tb).getLogHighWatermark();
                        if (snapshot.getTableBucketsOffset().getOrDefault(tb, 0L) < highWatermark) {
                            Thread.sleep(200);
                            return Optional.empty();
                        }
                    }
                    return Optional.of(snapshot.getSnapshotId());
                },
                Duration.ofMinutes(2),
                "writes of " + tablePath + " not all tiered");
    }

    private long createDerivedTable(TablePath tablePath) throws Exception {
        return createTable(
                tablePath,
                TableDescriptor.builder()
                        .schema(
                                Schema.newBuilder()
                                        .column("c1", DataTypes.INT())
                                        .column("c2", DataTypes.STRING())
                                        .primaryKey("c1")
                                        .build())
                        .distributedBy(BUCKETS)
                        .property(ConfigOptions.TABLE_DATALAKE_ENABLED.key(), "true")
                        .property(ConfigOptions.TABLE_DATALAKE_FRESHNESS, Duration.ofMillis(500))
                        .property(
                                ConfigOptions.TABLE_DATALAKE_DELETION_VECTORS_ENABLED.key(), "true")
                        .customProperty("iceberg.format-version", "3")
                        .build());
    }

    private static void restartTabletServers(Configuration overrides) throws Exception {
        for (int server = 0; server < 3; server++) {
            FLUSS_CLUSTER_EXTENSION.restartTabletServer(server, overrides);
        }
        FLUSS_CLUSTER_EXTENSION.assertHasTabletServerNumber(3);
        // the shared client would keep the restarted servers' old endpoints and stall writes
        admin.close();
        conn.close();
        conn = ConnectionFactory.createConnection(clientConf);
        admin = conn.getAdmin();
    }
}
