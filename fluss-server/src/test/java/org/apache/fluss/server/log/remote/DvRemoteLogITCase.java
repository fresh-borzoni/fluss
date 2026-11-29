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

package org.apache.fluss.server.log.remote;

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.MemorySize;
import org.apache.fluss.exception.DeletionVectorsNotReadyException;
import org.apache.fluss.metadata.DataLakeFormat;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.KvRecord;
import org.apache.fluss.record.KvRecordTestUtils;
import org.apache.fluss.row.encode.KeyEncoder;
import org.apache.fluss.rpc.gateway.TabletServerGateway;
import org.apache.fluss.rpc.messages.PutKvResponse;
import org.apache.fluss.server.kv.dv.DerivedDvManager;
import org.apache.fluss.server.kv.dv.DvSnapshot;
import org.apache.fluss.server.kv.dv.DvTestReads;
import org.apache.fluss.server.log.LogTablet;
import org.apache.fluss.server.replica.Replica;
import org.apache.fluss.server.testutils.FlussClusterExtension;
import org.apache.fluss.server.utils.RoaringBitmapUtils;
import org.apache.fluss.utils.ExceptionUtils;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.roaringbitmap.longlong.Roaring64Bitmap;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;

import static org.apache.fluss.record.TestData.DATA1_ROW_TYPE;
import static org.apache.fluss.record.TestData.DATA1_SCHEMA_PK;
import static org.apache.fluss.record.TestData.DEFAULT_SCHEMA_ID;
import static org.apache.fluss.server.testutils.RpcMessageTestUtils.createTable;
import static org.apache.fluss.server.testutils.RpcMessageTestUtils.newPutKvRequest;
import static org.apache.fluss.testutils.DataTestUtils.row;
import static org.apache.fluss.testutils.common.CommonTestUtils.retry;
import static org.apache.fluss.testutils.common.CommonTestUtils.waitValue;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The log a new leader of a bucket with deletion vectors replays to rebuild them, read from remote
 * storage once the replicas dropped their local copies.
 */
class DvRemoteLogITCase {

    private static final int KEYS = 30;
    private static final int ROUNDS = 30;

    @RegisterExtension
    public static final FlussClusterExtension FLUSS_CLUSTER_EXTENSION =
            FlussClusterExtension.builder()
                    .setNumOfTabletServers(3)
                    .setClusterConf(clusterConf())
                    .build();

    private static Configuration clusterConf() {
        Configuration conf = new Configuration();
        conf.setInt(ConfigOptions.DEFAULT_BUCKET_NUMBER, 1);
        conf.setInt(ConfigOptions.DEFAULT_REPLICATION_FACTOR, 3);
        conf.set(ConfigOptions.REMOTE_LOG_TASK_INTERVAL_DURATION, Duration.ofSeconds(1));
        conf.set(ConfigOptions.LOG_RETENTION_CHECK_INTERVAL, Duration.ofSeconds(1));
        conf.set(ConfigOptions.LOG_SEGMENT_FILE_SIZE, MemorySize.parse("1kb"));
        conf.set(ConfigOptions.LOG_REPLICA_MAX_LAG_TIME, Duration.ofSeconds(5));
        conf.setString(ConfigOptions.DATALAKE_FORMAT.key(), DataLakeFormat.ICEBERG.toString());
        return conf;
    }

    /**
     * Once the replicas keep only the log's tail locally, a new leader replays the empty lake's
     * change list from offset 0 out of remote storage and serves the masks the old leader served.
     */
    @Test
    void testNewLeaderRebuildsTheMasksFromTheRemoteLog() throws Exception {
        TablePath tablePath = TablePath.of("fluss", "dv_remote_log_rebuild");
        long tableId =
                createTable(
                        FLUSS_CLUSTER_EXTENSION,
                        tablePath,
                        TableDescriptor.builder()
                                .schema(DATA1_SCHEMA_PK)
                                .distributedBy(1, "a")
                                .property(ConfigOptions.TABLE_DATALAKE_ENABLED, true)
                                .property(
                                        ConfigOptions.TABLE_DATALAKE_DELETION_VECTORS_ENABLED, true)
                                .build());
        TableBucket tb = new TableBucket(tableId, 0);
        FLUSS_CLUSTER_EXTENSION.waitUntilAllReplicaReady(tb);
        int leaderId = FLUSS_CLUSTER_EXTENSION.waitAndGetLeader(tb);
        TabletServerGateway leader = FLUSS_CLUSTER_EXTENSION.newTabletServerClientForNode(leaderId);
        for (int round = 0; round < ROUNDS; round++) {
            put(leader, tableId, "v" + round);
        }
        Replica leaderReplica = FLUSS_CLUSTER_EXTENSION.waitAndGetLeaderReplica(tb);
        LogTablet leaderLog = leaderReplica.getLogTablet();
        long logEnd = leaderLog.localLogEndOffset();
        retry(
                Duration.ofMinutes(1),
                () -> assertThat(leaderLog.getHighWatermark()).isEqualTo(logEnd));
        // every version but the last of each key is superseded
        DvSnapshot served = unionReadOfTheEmptyLake(leaderReplica);
        List<Long> masked = offsets(served);
        assertThat(masked).hasSize(KEYS * (ROUNDS - 1));
        assertThat(served.getLogEndOffset()).isEqualTo(logEnd);

        // the replicas drop their local copies of what is in remote storage once a KV snapshot
        // lets them
        FLUSS_CLUSTER_EXTENSION.waitUntilSomeLogSegmentsCopyToRemote(tb);
        FLUSS_CLUSTER_EXTENSION.triggerAndWaitSnapshot(tb);
        List<Integer> followers = new ArrayList<>();
        for (int id = 0; id < 3; id++) {
            if (id != leaderId) {
                followers.add(id);
                LogTablet followerLog =
                        FLUSS_CLUSTER_EXTENSION.waitAndGetFollowerReplica(tb, id).getLogTablet();
                retry(
                        Duration.ofMinutes(2),
                        () -> assertThat(followerLog.localLogStartOffset()).isPositive());
            }
        }

        // the new leader replays from offset 0, not from the restored KV snapshot's offset
        FLUSS_CLUSTER_EXTENSION.ignoreRestoredDvChangeLists(true);
        FLUSS_CLUSTER_EXTENSION.stopTabletServer(leaderId);
        try {
            int newLeaderId =
                    waitValue(
                            () -> {
                                int id = FLUSS_CLUSTER_EXTENSION.waitAndGetLeader(tb);
                                return id == leaderId ? Optional.empty() : Optional.of(id);
                            },
                            Duration.ofMinutes(1),
                            "no new leader for " + tb);
            assertThat(followers).contains(newLeaderId);
            Replica newLeader =
                    FLUSS_CLUSTER_EXTENSION
                            .getTabletServerById(newLeaderId)
                            .getReplicaManager()
                            .getReplicaOrException(tb);
            assertThat(newLeader.getLogTablet().localLogStartOffset()).isPositive();

            DvSnapshot rebuilt = unionReadOfTheEmptyLake(newLeader);

            assertThat(offsets(rebuilt)).isEqualTo(masked);
            assertThat(rebuilt.getLogEndOffset()).isEqualTo(logEnd);
            assertThat(newLeader.getKvTablet().getDvManager().lastRebuildCheckpointFields())
                    .contains("ckpt=off", "replay_from=0");
        } finally {
            FLUSS_CLUSTER_EXTENSION.ignoreRestoredDvChangeLists(false);
            // restart the stopped server so other tests are not affected
            FLUSS_CLUSTER_EXTENSION.startTabletServer(leaderId);
            FLUSS_CLUSTER_EXTENSION.waitUntilAllReplicaReady(tb);
        }
    }

    /** The masks of a union read of the empty lake, once the bucket replayed its log. */
    private static DvSnapshot unionReadOfTheEmptyLake(Replica leader) {
        return waitValue(
                () -> {
                    DerivedDvManager dv =
                            leader.getKvTablet() == null
                                    ? null
                                    : leader.getKvTablet().getDvManager();
                    if (dv == null) {
                        return Optional.empty();
                    }
                    try {
                        return Optional.of(DvTestReads.unionRead(dv, -1));
                    } catch (DeletionVectorsNotReadyException e) {
                        return Optional.empty();
                    } catch (Exception e) {
                        if (ExceptionUtils.findThrowable(e, DeletionVectorsNotReadyException.class)
                                .isPresent()) {
                            return Optional.empty();
                        }
                        throw e;
                    }
                },
                Duration.ofMinutes(2),
                "the masks of the empty lake are not rebuilt");
    }

    private static void put(TabletServerGateway gateway, long tableId, String value)
            throws Exception {
        // keys encoded for the Iceberg lake, as clients do and the deletion vectors expect
        KeyEncoder keyEncoder =
                KeyEncoder.of(
                        DATA1_ROW_TYPE, Collections.singletonList("a"), DataLakeFormat.ICEBERG);
        KvRecordTestUtils.KvRecordFactory records =
                KvRecordTestUtils.KvRecordFactory.of(DATA1_ROW_TYPE);
        List<KvRecord> batch = new ArrayList<>();
        for (int k = 0; k < KEYS; k++) {
            Object[] row = new Object[] {k, value};
            batch.add(records.ofRecord(keyEncoder.encodeKey(row(row)), row));
        }
        PutKvResponse response =
                gateway.putKv(
                                newPutKvRequest(
                                        tableId,
                                        0,
                                        -1,
                                        KvRecordTestUtils.KvRecordBatchFactory.of(DEFAULT_SCHEMA_ID)
                                                .ofRecords(batch)))
                        .get();
        assertThat(response.getBucketsRespsList()).hasSize(1);
        assertThat(response.getBucketsRespsList().get(0).hasErrorCode()).isFalse();
    }

    private static List<Long> offsets(DvSnapshot masks) throws Exception {
        Roaring64Bitmap bitmap = new Roaring64Bitmap();
        byte[] bytes = masks.getLogDvBitmap();
        if (bytes != null) {
            RoaringBitmapUtils.deserializeRoaringBitmap64(bitmap, bytes);
        }
        List<Long> out = new ArrayList<>();
        bitmap.forEach(out::add);
        return out;
    }
}
