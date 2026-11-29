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

import org.apache.fluss.client.Connection;
import org.apache.fluss.client.ConnectionFactory;
import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.writer.UpsertWriter;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.lake.iceberg.tiering.writer.TaskWriterFactory;
import org.apache.fluss.metadata.PartitionInfo;
import org.apache.fluss.metadata.PartitionSpec;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.server.replica.ReplicaManager;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.utils.IOUtils;
import org.apache.fluss.utils.function.ThrowingConsumer;

import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.SinkFunction;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.RewriteFiles;
import org.apache.iceberg.data.IcebergGenericReader;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.TaskWriter;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import javax.annotation.Nullable;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.apache.fluss.flink.FlinkConnectorOptions.BOOTSTRAP_SERVERS;
import static org.apache.fluss.lake.iceberg.utils.IcebergConversions.toIceberg;
import static org.apache.fluss.testutils.DataTestUtils.row;
import static org.apache.fluss.testutils.common.CommonTestUtils.waitUntil;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for bounded union reads of a partition dropped from Fluss mid-read: the read ends or fails
 * with a clear error instead of waiting for a log that is gone.
 */
class FlinkUnionReadDroppedPartitionITCase extends FlinkUnionReadTestBase {

    // what the read emitted, and the partition the test dropped during it
    private static final List<String> EMITTED = new CopyOnWriteArrayList<>();
    private static volatile String droppedPartition;
    private static volatile TablePath readTable;
    private static volatile long readTableId;

    @BeforeAll
    protected static void beforeAll() {
        FlinkUnionReadTestBase.beforeAll();
        clientConf.set(ConfigOptions.REMOTE_DATA_DIR, FLUSS_CLUSTER_EXTENSION.getRemoteDataDir());
    }

    /** The partition read second is dropped before its bucket is read: only its lake rows come. */
    @Test
    void testPartitionDroppedBeforeItsBucketIsRead() throws Exception {
        String tableName = "dropped_before_read";
        prepareTable(tableName);

        runRead(tableName, false);

        String kept = droppedPartition.equals("a") ? "b" : "a";
        List<String> expected = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            expected.add(rowString(i, i < 5 ? "u_" + i : "v_" + i, kept));
            // the dropped partition's updates were in its log only
            expected.add(rowString(i, "v_" + i, droppedPartition));
        }
        assertThat(EMITTED).containsExactlyInAnyOrderElementsOf(expected);
    }

    /**
     * The partition is dropped after its rows were emitted with masks of its log. The read fails
     * with a clear error, as finishing without that log would lose the masked keys.
     */
    @Test
    void testPartitionDroppedWhileItsMaskedBucketIsRead() throws Exception {
        String tableName = "dropped_during_read";
        prepareTable(tableName);

        assertThatThrownBy(() -> runRead(tableName, true))
                .hasStackTraceContaining("was dropped while a union read was reading the log");
    }

    /**
     * Before a recreated partition is tiered, the dropped one's lake files are not part of its
     * bucket, so a key written again is read once. Its first round removes those files.
     */
    @Test
    void testRecreatedPartitionReadsItsOwnRowsOnly() throws Exception {
        String tableName = "recreated_partition";
        TablePath tablePath = TablePath.of(DEFAULT_DB, tableName);
        prepareTable(tableName);
        recreatePartition(tablePath, "a");
        writeOnNewConnection(
                tablePath,
                writer -> {
                    writer.upsert(row(0, "w_0", "a"));
                    writer.upsert(row(1, "w_1", "a"));
                    flush(writer);
                });

        List<String> partitionB = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            partitionB.add(rowString(i, i < 5 ? "u_" + i : "v_" + i, "b"));
        }
        List<String> beforeTiering = read("select * from " + tableName);
        assertThat(beforeTiering)
                .filteredOn(r -> r.endsWith(",a"))
                .containsExactlyInAnyOrder("0,w_0,a", "1,w_1,a");
        assertThat(beforeTiering).filteredOn(r -> r.endsWith(",b")).hasSize(10);

        long partitionId = -1;
        for (PartitionInfo info : admin.listPartitionInfos(tablePath).get()) {
            if (info.getPartitionName().equals("a")) {
                partitionId = info.getPartitionId();
            }
        }
        TableBucket recreated = new TableBucket(readTableId, partitionId, 0);
        // the batch reads made the shared environment a batch one
        StreamExecutionEnvironment tieringEnv =
                StreamExecutionEnvironment.getExecutionEnvironment();
        tieringEnv.setRuntimeMode(RuntimeExecutionMode.STREAMING);
        tieringEnv.setParallelism(2);
        JobClient tiering = buildTieringJob(tieringEnv);
        try {
            waitUntilTiered(tablePath, recreated);
        } finally {
            tiering.cancel().get();
        }

        List<String> expected = new ArrayList<>(partitionB);
        expected.add("0,w_0,a");
        expected.add("1,w_1,a");
        assertThat(read("select * from " + tableName))
                .containsExactlyInAnyOrderElementsOf(expected);
        assertThat(read("select c1, c2, c3 from " + tableName + "$lake where c3 = 'a'"))
                .containsExactlyInAnyOrder("0,w_0,a", "1,w_1,a");
    }

    /**
     * Another engine's rewrite of a dropped partition is not indexed for the recreated one, whose
     * first round removes it. With row TTL, a later insert of a dropped key is tiered like any
     * other.
     */
    @Test
    void testRewriteOfADroppedPartitionBeforeItsSuccessorIsTiered() throws Exception {
        String tableName = "recreated_after_rewrite";
        TablePath tablePath = TablePath.of(DEFAULT_DB, tableName);
        prepareTable(tableName, Duration.ofDays(1));
        recreatePartition(tablePath, "a");
        rewriteLakeFilesOfPartition(tablePath, "a");
        TableBucket recreated = bucketOf(tablePath, "a");

        StreamExecutionEnvironment tieringEnv =
                StreamExecutionEnvironment.getExecutionEnvironment();
        tieringEnv.setRuntimeMode(RuntimeExecutionMode.STREAMING);
        tieringEnv.setParallelism(2);
        JobClient tiering = buildTieringJob(tieringEnv);
        try {
            writeOnNewConnection(
                    tablePath,
                    writer -> {
                        writer.upsert(row(0, "w_0", "a"));
                        flush(writer);
                        waitUntilTiered(tablePath, recreated);
                        // a key of the dropped partition, which the first round did not write
                        writer.upsert(row(1, "w_1", "a"));
                        flush(writer);
                        waitUntilTiered(tablePath, recreated);
                    });
        } finally {
            tiering.cancel().get();
        }

        assertThat(read("select c1, c2, c3 from " + tableName + "$lake where c3 = 'a'"))
                .containsExactlyInAnyOrder("0,w_0,a", "1,w_1,a");
        assertThat(read("select * from " + tableName + " where c3 = 'a'"))
                .containsExactlyInAnyOrder("0,w_0,a", "1,w_1,a");
    }

    private TableBucket bucketOf(TablePath tablePath, String partitionName) throws Exception {
        for (PartitionInfo info : admin.listPartitionInfos(tablePath).get()) {
            if (info.getPartitionName().equals(partitionName)) {
                return new TableBucket(readTableId, info.getPartitionId(), 0);
            }
        }
        throw new AssertionError("No partition " + partitionName + " of " + tablePath);
    }

    /**
     * Drops partition {@code name}, creates it again once no tablet server holds its replicas, and
     * waits until every server names the new one: a writer resolving the name earlier would send to
     * the dropped partition for good.
     */
    private void recreatePartition(TablePath tablePath, String name) throws Exception {
        PartitionSpec spec = new PartitionSpec(Collections.singletonMap("c3", name));
        TableBucket dropped = bucketOf(tablePath, name);
        admin.dropPartition(tablePath, spec, false).get();
        waitUntil(
                () ->
                        FLUSS_CLUSTER_EXTENSION.getTabletServers().stream()
                                .allMatch(
                                        server ->
                                                server.getReplicaManager().getReplica(dropped)
                                                        instanceof ReplicaManager.NoneReplica),
                Duration.ofMinutes(1),
                "replicas of " + dropped + " not deleted");
        admin.createPartition(tablePath, spec, false).get();
        long partitionId = bucketOf(tablePath, name).getPartitionId();
        PhysicalTablePath path = PhysicalTablePath.of(tablePath, name);
        waitUntil(
                () ->
                        FLUSS_CLUSTER_EXTENSION.getTabletServers().stream()
                                .allMatch(
                                        server ->
                                                server.getMetadataCache()
                                                        .getPartitionMetadata(path)
                                                        .map(p -> p.getPartitionId() == partitionId)
                                                        .orElse(false)),
                Duration.ofMinutes(1),
                "tablet servers do not name partition " + partitionId + " " + path);
    }

    /**
     * Runs {@code writes} on a new connection, since the shared one still names the dropped
     * partition. Its close waits for the writer's records, so it is bounded too.
     */
    private void writeOnNewConnection(
            TablePath tablePath, ThrowingConsumer<UpsertWriter, Exception> writes)
            throws Exception {
        Connection connection = ConnectionFactory.createConnection(clientConf);
        boolean failed = true;
        try {
            writes.accept(connection.getTable(tablePath).newUpsert().createWriter());
            failed = false;
        } finally {
            CompletableFuture<Void> closed =
                    CompletableFuture.runAsync(
                            () -> IOUtils.closeQuietly(connection, "connection"));
            try {
                closed.get(1, TimeUnit.MINUTES);
            } catch (TimeoutException e) {
                // after a failed write the failure is reported, not the close
                if (!failed) {
                    throw new AssertionError("The connection did not close.", e);
                }
            }
        }
    }

    /** Flushes the writer, failing instead of waiting for a partition that no longer exists. */
    private static void flush(UpsertWriter writer) throws Exception {
        CompletableFuture.runAsync(writer::flush).get(1, TimeUnit.MINUTES);
    }

    /** Rewrites the live lake rows of a partition into a new file, as another engine does. */
    private void rewriteLakeFilesOfPartition(TablePath tablePath, String partition)
            throws Exception {
        org.apache.iceberg.Table table = icebergCatalog.loadTable(toIceberg(tablePath));
        RewriteFiles rewrite =
                table.newRewrite().validateFromSnapshot(table.currentSnapshot().snapshotId());
        try (TaskWriter<Record> writer =
                        TaskWriterFactory.createTaskWriter(table, partition, 0, true);
                CloseableIterable<FileScanTask> tasks =
                        table.newScan().filter(Expressions.equal("c3", partition)).planFiles()) {
            for (FileScanTask task : tasks) {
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
    }

    private List<String> read(String query) throws Exception {
        List<String> read = new ArrayList<>();
        try (CloseableIterator<Row> rows = batchTEnv.executeSql(query).collect()) {
            rows.forEachRemaining(
                    r ->
                            read.add(
                                    rowString(
                                            (Integer) r.getField(0),
                                            String.valueOf(r.getField(1)),
                                            String.valueOf(r.getField(2)))));
        }
        return read;
    }

    /** Waits until the readable lake snapshot holds {@code bucket} up to its high watermark. */
    private void waitUntilTiered(TablePath tablePath, TableBucket bucket) {
        long highWatermark = getLeaderReplica(bucket).getLogHighWatermark();
        waitUntil(
                () -> {
                    try {
                        return admin.getReadableLakeSnapshot(tablePath)
                                        .get()
                                        .getTableBucketsOffset()
                                        .getOrDefault(bucket, 0L)
                                >= highWatermark;
                    } catch (Exception e) {
                        return false;
                    }
                },
                Duration.ofMinutes(3),
                bucket + " of " + tablePath + " not tiered");
    }

    /** Ten keys tiered in partitions a and b, then the first five updated in the log only. */
    private void prepareTable(String tableName) throws Exception {
        prepareTable(tableName, null);
    }

    private void prepareTable(String tableName, @Nullable Duration rowTtl) throws Exception {
        TablePath tablePath = TablePath.of(DEFAULT_DB, tableName);
        Map<String, String> properties = new HashMap<>();
        if (rowTtl != null) {
            properties.put(ConfigOptions.TABLE_KV_TTL.key(), rowTtl.toMillis() + "ms");
        }
        long tableId =
                createTable(
                        tablePath,
                        TableDescriptor.builder()
                                .properties(properties)
                                .schema(
                                        Schema.newBuilder()
                                                .column("c1", DataTypes.INT())
                                                .column("c2", DataTypes.STRING())
                                                .column("c3", DataTypes.STRING())
                                                .primaryKey("c1", "c3")
                                                .build())
                                .partitionedBy("c3")
                                .distributedBy(1)
                                .property(ConfigOptions.TABLE_DATALAKE_ENABLED.key(), "true")
                                .property(
                                        ConfigOptions.TABLE_DATALAKE_FRESHNESS,
                                        Duration.ofMillis(500))
                                .property(
                                        ConfigOptions.TABLE_DATALAKE_DELETION_VECTORS_ENABLED.key(),
                                        "true")
                                .customProperty("iceberg.format-version", "3")
                                .build());
        List<InternalRow> rows = new ArrayList<>();
        for (String p : Arrays.asList("a", "b")) {
            for (int i = 0; i < 10; i++) {
                rows.add(row(i, "v_" + i, p));
            }
        }
        writeRows(tablePath, rows, false);
        JobClient tiering = buildTieringJob(execEnv);
        try {
            waitUntilReadable(tablePath, tableId);
        } finally {
            tiering.cancel().get();
        }
        try (Table table = conn.getTable(tablePath)) {
            UpsertWriter writer = table.newUpsert().createWriter();
            for (String p : Arrays.asList("a", "b")) {
                for (int i = 0; i < 5; i++) {
                    writer.upsert(row(i, "u_" + i, p));
                }
            }
            writer.flush();
        }
        readTable = tablePath;
        readTableId = tableId;
    }

    /**
     * Reads the table with one reader and drops the partition read second once the other
     * partition's first row is emitted, or, with {@code dropAfterItsFirstRow}, once its own is.
     */
    private void runRead(String tableName, boolean dropAfterItsFirstRow) throws Exception {
        EMITTED.clear();
        droppedPartition = null;
        // a failed read is not retried: a retry would read the dropped partition's lake only
        Configuration conf = new Configuration();
        conf.set(RestartStrategyOptions.RESTART_STRATEGY, "none");
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment(conf);
        env.setRuntimeMode(RuntimeExecutionMode.BATCH);
        env.setParallelism(1);
        StreamTableEnvironment tEnv =
                StreamTableEnvironment.create(env, EnvironmentSettings.inBatchMode());
        tEnv.executeSql(
                String.format(
                        "create catalog %s with ('type' = 'fluss', '%s' = '%s')",
                        CATALOG_NAME,
                        BOOTSTRAP_SERVERS.key(),
                        String.join(",", clientConf.get(ConfigOptions.BOOTSTRAP_SERVERS))));
        tEnv.executeSql("use catalog " + CATALOG_NAME);
        tEnv.executeSql("use " + DEFAULT_DB);
        tEnv.toDataStream(tEnv.from(tableName))
                .map(new DroppingGate(dropAfterItsFirstRow))
                .returns(Types.STRING)
                .addSink(
                        new SinkFunction<String>() {
                            @Override
                            public void invoke(String value, Context context) {
                                EMITTED.add(value);
                            }
                        });
        JobClient job = env.executeAsync("union read with a dropped partition");
        try {
            job.getJobExecutionResult().get(3, TimeUnit.MINUTES);
        } catch (TimeoutException e) {
            job.cancel().get();
            throw new AssertionError("The read waits for the log of the dropped partition", e);
        }
    }

    /** Drops a partition from Fluss when the read gets to it. */
    private static class DroppingGate extends RichMapFunction<Row, String> {
        private static final long serialVersionUID = 1L;

        private final boolean dropAfterItsFirstRow;
        @Nullable private String firstPartition;

        DroppingGate(boolean dropAfterItsFirstRow) {
            this.dropAfterItsFirstRow = dropAfterItsFirstRow;
        }

        @Override
        public String map(Row row) throws Exception {
            String partition = String.valueOf(row.getField(2));
            if (droppedPartition == null) {
                if (firstPartition == null) {
                    firstPartition = partition;
                    if (!dropAfterItsFirstRow) {
                        drop(partition.equals("a") ? "b" : "a");
                    }
                } else if (dropAfterItsFirstRow && !partition.equals(firstPartition)) {
                    drop(partition);
                }
            }
            return rowString((Integer) row.getField(0), String.valueOf(row.getField(1)), partition);
        }

        private static void drop(String partition) throws Exception {
            long partitionId = -1;
            for (PartitionInfo info : admin.listPartitionInfos(readTable).get()) {
                if (info.getPartitionName().equals(partition)) {
                    partitionId = info.getPartitionId();
                }
            }
            admin.dropPartition(
                            readTable,
                            new PartitionSpec(Collections.singletonMap("c3", partition)),
                            false)
                    .get();
            // the partition's log is gone once no tablet server holds its replica
            TableBucket bucket = new TableBucket(readTableId, partitionId, 0);
            waitUntil(
                    () ->
                            FLUSS_CLUSTER_EXTENSION.getTabletServers().stream()
                                    .allMatch(
                                            server ->
                                                    server.getReplicaManager().getReplica(bucket)
                                                            instanceof ReplicaManager.NoneReplica),
                    Duration.ofMinutes(1),
                    "replicas of " + bucket + " not deleted");
            droppedPartition = partition;
        }
    }

    /**
     * Waits until the rows written so far are readable from the lake, in one lake file per bucket,
     * so each bucket is read by one split.
     */
    private void waitUntilReadable(TablePath tablePath, long tableId) throws Exception {
        Map<TableBucket, Long> written = new HashMap<>();
        for (PartitionInfo partition : admin.listPartitionInfos(tablePath).get()) {
            TableBucket tb = new TableBucket(tableId, partition.getPartitionId(), 0);
            written.put(tb, getLeaderReplica(tb).getLogHighWatermark());
        }
        assertThat(written).hasSize(2);
        waitUntil(
                () -> {
                    try {
                        Map<TableBucket, Long> readable =
                                admin.getReadableLakeSnapshot(tablePath)
                                        .get()
                                        .getTableBucketsOffset();
                        return written.entrySet().stream()
                                .allMatch(
                                        e -> readable.getOrDefault(e.getKey(), 0L) >= e.getValue());
                    } catch (Exception e) {
                        return false; // nothing readable yet
                    }
                },
                Duration.ofMinutes(3),
                "rows of " + tablePath + " not readable");
    }

    private static String rowString(int key, String value, String partition) {
        return String.format("%d,%s,%s", key, value, partition);
    }
}
