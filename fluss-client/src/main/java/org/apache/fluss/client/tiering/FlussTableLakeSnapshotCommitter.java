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

package org.apache.fluss.client.tiering;

import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.client.metadata.MetadataUpdater;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.ApiException;
import org.apache.fluss.exception.FencedTieringEpochException;
import org.apache.fluss.lake.committer.LakeCommitResult;
import org.apache.fluss.lake.dv.index.IndexRegistration;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.metrics.registry.MetricRegistry;
import org.apache.fluss.rpc.GatewayClientProxy;
import org.apache.fluss.rpc.RpcClient;
import org.apache.fluss.rpc.gateway.CoordinatorGateway;
import org.apache.fluss.rpc.messages.CommitLakeTableSnapshotRequest;
import org.apache.fluss.rpc.messages.LakeTieringHeartbeatRequest;
import org.apache.fluss.rpc.messages.LakeTieringHeartbeatResponse;
import org.apache.fluss.rpc.messages.PbBucketOffset;
import org.apache.fluss.rpc.messages.PbCommitLakeTableSnapshotRespForTable;
import org.apache.fluss.rpc.messages.PbHeartbeatRespForTable;
import org.apache.fluss.rpc.messages.PbLakeTableOffsetForBucket;
import org.apache.fluss.rpc.messages.PbLakeTableSnapshotInfo;
import org.apache.fluss.rpc.messages.PbLakeTableSnapshotMetadata;
import org.apache.fluss.rpc.messages.PbPrepareLakeTableRespForTable;
import org.apache.fluss.rpc.messages.PbTableOffsets;
import org.apache.fluss.rpc.messages.PrepareLakeTableSnapshotRequest;
import org.apache.fluss.rpc.messages.PrepareLakeTableSnapshotResponse;
import org.apache.fluss.rpc.metrics.ClientMetricGroup;
import org.apache.fluss.rpc.protocol.ApiError;
import org.apache.fluss.utils.ExceptionUtils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import static org.apache.fluss.utils.Preconditions.checkNotNull;
import static org.apache.fluss.utils.Preconditions.checkState;

/**
 * Committer to commit lake table snapshots to Fluss cluster.
 *
 * <p>This committer implements a two-phase commit protocol to record lake table snapshot
 * information in Fluss:
 *
 * <ul>
 *   <li><b>Prepare phase</b> ({@link #prepareLakeSnapshot}): Sends log end offsets to the Fluss
 *       cluster, which merges them with the previous log end offsets and stores the merged snapshot
 *       data in a file. Returns the file path where the snapshot metadata is stored.
 *   <li><b>Commit phase</b> ({@link #commit}): Sends the lake snapshot metadata (including snapshot
 *       ID and file paths) to the coordinator to finalize the commit. Also includes log end offsets
 *       and max tiered timestamps for metrics reporting to tablet servers.
 * </ul>
 */
public class FlussTableLakeSnapshotCommitter implements AutoCloseable {

    private static final Logger LOG =
            LoggerFactory.getLogger(FlussTableLakeSnapshotCommitter.class);

    private final Configuration flussConf;

    // per table, the epoch of its current round: commits carry it, so the coordinator rejects a
    // round whose table it handed to another tiering service. A table without one commits unfenced
    private final Map<Long, Long> tieringEpochs = new ConcurrentHashMap<>();

    private CoordinatorGateway coordinatorGateway;
    private RpcClient rpcClient;

    public FlussTableLakeSnapshotCommitter(Configuration flussConf) {
        this.flussConf = flussConf;
    }

    public void open() {
        // init coordinator gateway
        String clientId = flussConf.getString(ConfigOptions.CLIENT_ID);
        MetricRegistry metricRegistry = MetricRegistry.create(flussConf, null);
        // don't care about metrics, but pass a ClientMetricGroup to make compiler happy
        rpcClient = RpcClient.create(flussConf, new ClientMetricGroup(metricRegistry, clientId));
        MetadataUpdater metadataUpdater = new MetadataUpdater(flussConf, rpcClient);
        this.coordinatorGateway =
                GatewayClientProxy.createGatewayProxy(
                        metadataUpdater::getCoordinatorServer, rpcClient, CoordinatorGateway.class);
    }

    /**
     * Fences the commits of table {@code tableId} on {@code tieringEpoch} from now on, or on none
     * if it is {@link TieringSplit#UNKNOWN_TIERING_EPOCH}. The coordinator rejects them with a
     * {@link FencedTieringEpochException} once the table stops being tiered under the epoch. A
     * table has one round at a time, and the round sets this before it commits anything.
     */
    public void fenceOnTieringEpoch(long tableId, long tieringEpoch) {
        if (tieringEpoch == TieringSplit.UNKNOWN_TIERING_EPOCH) {
            tieringEpochs.remove(tableId);
        } else {
            tieringEpochs.put(tableId, tieringEpoch);
        }
    }

    /**
     * Throws a {@link FencedTieringEpochException}, wrapped in an {@link IOException}, if table
     * {@code tableId} stopped being tiered under its fenced epoch. A round checks this right before
     * its lake commit, which the coordinator cannot reject, so a round of a table handed to another
     * service does not commit on top of that service's rounds. Does nothing for an unfenced table.
     */
    public void checkTieringEpoch(long tableId) throws IOException {
        Long tieringEpoch = tieringEpochs.get(tableId);
        if (tieringEpoch == null) {
            return;
        }
        LakeTieringHeartbeatRequest request = new LakeTieringHeartbeatRequest();
        request.addCheckedTable().setTableId(tableId).setTieringEpoch(tieringEpoch);
        LakeTieringHeartbeatResponse response;
        try {
            response = coordinatorGateway.lakeTieringHeartbeat(request).get();
        } catch (Exception e) {
            throw new IOException(
                    String.format(
                            "Fail to check the tiering epoch %d of table %d.",
                            tieringEpoch, tableId),
                    ExceptionUtils.stripExecutionException(e));
        }
        for (PbHeartbeatRespForTable resp : response.getCheckedTableRespsList()) {
            if (resp.getTableId() == tableId && resp.hasError()) {
                ApiException error = ApiError.fromErrorMessage(resp.getError()).exception();
                LOG.info(
                        "Table {} is no longer tiered under epoch {}, so its round stops: {}",
                        tableId,
                        tieringEpoch,
                        error.getMessage());
                throw new IOException(
                        String.format(
                                "Table %d is no longer tiered under epoch %d.",
                                tableId, tieringEpoch),
                        error);
            }
        }
    }

    /** Commits the initial lake snapshot of a Fluss table without any Fluss log offsets. */
    public void commitInitialSnapshot(long tableId, TablePath tablePath, long snapshotId)
            throws IOException {
        Map<TableBucket, Long> emptyOffsets = Collections.emptyMap();
        String offsetsPath = prepareLakeSnapshot(tableId, tablePath, emptyOffsets);
        commit(
                tableId,
                tablePath,
                LakeCommitResult.committedIsReadable(snapshotId),
                offsetsPath,
                emptyOffsets,
                Collections.emptyMap());
    }

    @VisibleForTesting
    public String prepareLakeSnapshot(
            long tableId, TablePath tablePath, Map<TableBucket, Long> logEndOffsets)
            throws IOException {
        return prepareLakeSnapshot(tableId, tablePath, logEndOffsets, false);
    }

    /**
     * Prepares the offsets file of a snapshot from the offsets of all its buckets, without merging
     * in the previous snapshot's: buckets left out, like those of dropped partitions, are dropped.
     */
    public String prepareCompleteLakeSnapshot(
            long tableId, TablePath tablePath, Map<TableBucket, Long> bucketOffsets)
            throws IOException {
        return prepareLakeSnapshot(tableId, tablePath, bucketOffsets, true);
    }

    /**
     * Prepares a complete offset map for the readable snapshot without inheriting newer offsets.
     */
    private String prepareReadableSnapshotOffsets(
            long tableId, TablePath tablePath, Map<TableBucket, Long> snapshotOffsets)
            throws IOException {
        return prepareLakeSnapshot(tableId, tablePath, snapshotOffsets, true);
    }

    private String prepareLakeSnapshot(
            long tableId,
            TablePath tablePath,
            Map<TableBucket, Long> logEndOffsets,
            boolean ignorePreviousOffsets)
            throws IOException {
        PbPrepareLakeTableRespForTable prepareResp;
        try {
            PrepareLakeTableSnapshotRequest prepareLakeTableSnapshotRequest =
                    toPrepareLakeTableSnapshotRequest(tableId, tablePath, logEndOffsets);
            prepareLakeTableSnapshotRequest.setIgnorePreviousTableOffsets(ignorePreviousOffsets);
            PrepareLakeTableSnapshotResponse prepareLakeTableSnapshotResponse =
                    coordinatorGateway
                            .prepareLakeTableSnapshot(prepareLakeTableSnapshotRequest)
                            .get();
            List<PbPrepareLakeTableRespForTable> pbPrepareLakeTableRespForTables =
                    prepareLakeTableSnapshotResponse.getPrepareLakeTableRespsList();
            checkState(pbPrepareLakeTableRespForTables.size() == 1);
            prepareResp = pbPrepareLakeTableRespForTables.get(0);
            checkState(
                    prepareResp.getTableId() == tableId,
                    "TableId does not match, table id in request is %s, but got %s in response.",
                    tableId,
                    prepareResp.getTableId());
            if (prepareResp.hasErrorCode()) {
                throw ApiError.fromErrorMessage(prepareResp).exception();
            } else {
                return checkNotNull(prepareResp).getLakeTableOffsetsPath();
            }
        } catch (Exception e) {
            throw new IOException(
                    String.format(
                            "Fail to prepare commit table lake snapshot for %s to Fluss.",
                            tablePath),
                    ExceptionUtils.stripExecutionException(e));
        }
    }

    public void commit(
            long tableId,
            TablePath tablePath,
            LakeCommitResult lakeCommitResult,
            String lakeBucketTieredOffsetsPath,
            Map<TableBucket, Long> logEndOffsets,
            Map<TableBucket, Long> logMaxTieredTimestamps)
            throws IOException {
        Long earliestSnapshotIDToKeep = lakeCommitResult.getEarliestSnapshotIDToKeep();
        if (lakeCommitResult.committedIsReadable()) {
            // The committed snapshot is fully readable, so both views use its tiered offset file.
            commit(
                    tableId,
                    lakeCommitResult.getCommittedSnapshotId(),
                    lakeBucketTieredOffsetsPath,
                    lakeBucketTieredOffsetsPath,
                    logEndOffsets,
                    logMaxTieredTimestamps,
                    earliestSnapshotIDToKeep);
        } else {
            LakeCommitResult.ReadableSnapshot readableSnapshot =
                    lakeCommitResult.getReadableSnapshot();
            if (readableSnapshot == null) {
                // Readable offsets are unknown; register the committed snapshot as tiered-only.
                commit(
                        tableId,
                        lakeCommitResult.getCommittedSnapshotId(),
                        lakeBucketTieredOffsetsPath,
                        null,
                        logEndOffsets,
                        logMaxTieredTimestamps,
                        earliestSnapshotIDToKeep);
            } else {
                // The readable snapshot can be this commit's snapshot or an older one.
                boolean readableIsCommitted =
                        readableSnapshot.getReadableSnapshotId()
                                == lakeCommitResult.getCommittedSnapshotId();
                // The current tiered file can serve as the readable file only when the snapshot
                // IDs and offset maps both match.
                String readableSnapshotReadableOffsetsPath =
                        readableIsCommitted
                                        && readableSnapshot
                                                .getReadableLogEndOffsets()
                                                .equals(readableSnapshot.getTieredLogEndOffsets())
                                ? lakeBucketTieredOffsetsPath
                                : prepareReadableSnapshotOffsets(
                                        tableId,
                                        tablePath,
                                        readableSnapshot.getReadableLogEndOffsets());
                // An older readable snapshot needs its own tiered offsets. It must not inherit
                // offsets from the newer committed snapshot.
                String readableSnapshotTieredOffsetsPath =
                        readableIsCommitted
                                ? lakeBucketTieredOffsetsPath
                                : prepareReadableSnapshotOffsets(
                                        tableId,
                                        tablePath,
                                        readableSnapshot.getTieredLogEndOffsets());
                // Register the readable snapshot. When it is also the committed snapshot, this
                // call includes the current log offsets and timestamps.
                commit(
                        tableId,
                        readableSnapshot.getReadableSnapshotId(),
                        readableSnapshotTieredOffsetsPath,
                        readableSnapshotReadableOffsetsPath,
                        readableIsCommitted ? logEndOffsets : Collections.emptyMap(),
                        readableIsCommitted ? logMaxTieredTimestamps : Collections.emptyMap(),
                        earliestSnapshotIDToKeep);

                // Only an older readable snapshot leaves the new committed snapshot unregistered.
                // Register that new snapshot separately with tiered offsets only.
                if (!readableIsCommitted) {
                    commit(
                            tableId,
                            lakeCommitResult.getCommittedSnapshotId(),
                            lakeBucketTieredOffsetsPath,
                            null,
                            logEndOffsets,
                            logMaxTieredTimestamps,
                            earliestSnapshotIDToKeep);
                }
            }
        }
    }

    /**
     * Registers a lake snapshot and its bucket offsets in Fluss.
     *
     * @param tableId the Fluss table ID
     * @param snapshotId the lake snapshot ID
     * @param lakeBucketTieredOffsetsPath the file containing tiered bucket offsets
     * @param readableLakeBucketTieredOffsetsPath the file containing readable bucket offsets, or
     *     {@code null} if the snapshot is not readable
     * @param logEndOffsets the tiered log end offsets used for metrics reporting
     * @param logMaxTieredTimestamps the maximum tiered timestamps used for metrics reporting
     * @param earliestSnapshotIDToKeep the earliest snapshot ID to retain; {@code null} retains only
     *     the latest snapshot, and {@link LakeCommitResult#KEEP_ALL_PREVIOUS} retains all previous
     *     snapshots
     * @throws IOException if the snapshot cannot be committed to Fluss
     */
    public void commit(
            long tableId,
            long snapshotId,
            String lakeBucketTieredOffsetsPath,
            @Nullable String readableLakeBucketTieredOffsetsPath,
            Map<TableBucket, Long> logEndOffsets,
            Map<TableBucket, Long> logMaxTieredTimestamps,
            @Nullable Long earliestSnapshotIDToKeep)
            throws IOException {
        commit(
                tableId,
                snapshotId,
                lakeBucketTieredOffsetsPath,
                readableLakeBucketTieredOffsetsPath,
                logEndOffsets,
                logMaxTieredTimestamps,
                earliestSnapshotIDToKeep,
                null);
    }

    /**
     * Registers a lake snapshot of a table with deletion vectors, readable at its tiered offsets,
     * with the position index change that leads to it. The coordinator registers it only on top of
     * the latest registered snapshot, the change's base; registering it again with the same change
     * does nothing.
     *
     * @param earliestSnapshotIDToKeep the earliest registered snapshot to keep, {@link
     *     LakeCommitResult#KEEP_ALL_PREVIOUS} to keep all
     */
    public void commitIndexed(
            long tableId,
            long snapshotId,
            String lakeBucketTieredOffsetsPath,
            IndexRegistration indexRegistration,
            Long earliestSnapshotIDToKeep,
            Map<TableBucket, Long> logEndOffsets,
            Map<TableBucket, Long> logMaxTieredTimestamps)
            throws IOException {
        commit(
                tableId,
                snapshotId,
                lakeBucketTieredOffsetsPath,
                lakeBucketTieredOffsetsPath,
                logEndOffsets,
                logMaxTieredTimestamps,
                earliestSnapshotIDToKeep,
                indexRegistration);
    }

    private void commit(
            long tableId,
            long snapshotId,
            String lakeBucketTieredOffsetsPath,
            @Nullable String readableLakeBucketTieredOffsetsPath,
            Map<TableBucket, Long> logEndOffsets,
            Map<TableBucket, Long> logMaxTieredTimestamps,
            @Nullable Long earliestSnapshotIDToKeep,
            @Nullable IndexRegistration indexRegistration)
            throws IOException {
        try {
            CommitLakeTableSnapshotRequest request =
                    toCommitLakeTableSnapshotRequest(
                            tableId,
                            snapshotId,
                            lakeBucketTieredOffsetsPath,
                            readableLakeBucketTieredOffsetsPath,
                            logEndOffsets,
                            logMaxTieredTimestamps,
                            earliestSnapshotIDToKeep,
                            indexRegistration);
            List<PbCommitLakeTableSnapshotRespForTable> commitLakeTableSnapshotRespForTables =
                    coordinatorGateway.commitLakeTableSnapshot(request).get().getTableRespsList();
            checkState(commitLakeTableSnapshotRespForTables.size() == 1);
            PbCommitLakeTableSnapshotRespForTable commitLakeTableSnapshotRes =
                    commitLakeTableSnapshotRespForTables.get(0);
            if (commitLakeTableSnapshotRes.hasErrorCode()) {
                throw ApiError.fromErrorMessage(commitLakeTableSnapshotRes).exception();
            }
        } catch (Exception exception) {
            throw new IOException(
                    String.format(
                            "Fail to commit table lake snapshot id %d of table %d to Fluss.",
                            snapshotId, tableId),
                    ExceptionUtils.stripExecutionException(exception));
        }
    }

    /**
     * Converts the prepare commit parameters to a {@link PrepareLakeTableSnapshotRequest}.
     *
     * @param tableId the table ID
     * @param tablePath the table path
     * @param logEndOffsets the log end offsets for each bucket
     * @return the prepared commit request
     */
    private PrepareLakeTableSnapshotRequest toPrepareLakeTableSnapshotRequest(
            long tableId, TablePath tablePath, Map<TableBucket, Long> logEndOffsets) {
        PrepareLakeTableSnapshotRequest prepareLakeTableSnapshotRequest =
                new PrepareLakeTableSnapshotRequest();
        PbTableOffsets pbTableOffsets = prepareLakeTableSnapshotRequest.addBucketOffset();
        pbTableOffsets.setTableId(tableId);
        pbTableOffsets
                .setTablePath()
                .setDatabaseName(tablePath.getDatabaseName())
                .setTableName(tablePath.getTableName());

        for (Map.Entry<TableBucket, Long> logEndOffsetEntry : logEndOffsets.entrySet()) {
            PbBucketOffset pbBucketOffset = pbTableOffsets.addBucketOffset();
            TableBucket tableBucket = logEndOffsetEntry.getKey();
            if (tableBucket.getPartitionId() != null) {
                pbBucketOffset.setPartitionId(tableBucket.getPartitionId());
            }
            pbBucketOffset.setBucketId(tableBucket.getBucket());
            pbBucketOffset.setLogEndOffset(logEndOffsetEntry.getValue());
        }
        return prepareLakeTableSnapshotRequest;
    }

    /**
     * Converts the commit parameters to a {@link CommitLakeTableSnapshotRequest}.
     *
     * <p>This method creates a request that includes:
     *
     * <ul>
     *   <li>Lake table snapshot metadata (snapshot ID, table ID, file paths)
     *   <li>PbLakeTableSnapshotInfo for metrics reporting (log end offsets and max tiered
     *       timestamps)
     * </ul>
     *
     * @param tableId the table ID
     * @param snapshotId the lake snapshot ID
     * @param tieredBucketOffsetsPath the file path where the tiered bucket offsets is stored
     * @param readableBucketTieredOffsetsPath the file path where the readable bucket offsets is
     *     stored
     * @param logEndOffsets the log end offsets for each bucket
     * @param logMaxTieredTimestamps the max tiered timestamps for each bucket
     * @param earliestSnapshotIDToKeep the earliest snapshot ID to keep. Null means keep only the
     *     latest (discard all previous). -1 ({@link LakeCommitResult#KEEP_ALL_PREVIOUS}) means keep
     *     all previous snapshots (infinite retention).
     * @param indexRegistration the position index change of a table with deletion vectors, or null
     * @return the commit request
     */
    private CommitLakeTableSnapshotRequest toCommitLakeTableSnapshotRequest(
            long tableId,
            long snapshotId,
            String tieredBucketOffsetsPath,
            @Nullable String readableBucketTieredOffsetsPath,
            Map<TableBucket, Long> logEndOffsets,
            Map<TableBucket, Long> logMaxTieredTimestamps,
            @Nullable Long earliestSnapshotIDToKeep,
            @Nullable IndexRegistration indexRegistration) {
        CommitLakeTableSnapshotRequest commitLakeTableSnapshotRequest =
                new CommitLakeTableSnapshotRequest();

        // Add lake table snapshot metadata
        PbLakeTableSnapshotMetadata pbLakeTableSnapshotMetadata =
                commitLakeTableSnapshotRequest.addLakeTableSnapshotMetadata();
        pbLakeTableSnapshotMetadata.setSnapshotId(snapshotId);
        pbLakeTableSnapshotMetadata.setTableId(tableId);
        // Keep the tiered offsets path separate from the optional readable offsets path.
        pbLakeTableSnapshotMetadata.setTieredBucketOffsetsFilePath(tieredBucketOffsetsPath);
        if (readableBucketTieredOffsetsPath != null) {
            pbLakeTableSnapshotMetadata.setReadableBucketOffsetsFilePath(
                    readableBucketTieredOffsetsPath);
        }
        if (earliestSnapshotIDToKeep != null) {
            pbLakeTableSnapshotMetadata.setEarliestSnapshotIdToKeep(earliestSnapshotIDToKeep);
        }
        Long tieringEpoch = tieringEpochs.get(tableId);
        if (tieringEpoch != null) {
            pbLakeTableSnapshotMetadata.setTieringEpoch(tieringEpoch);
        }
        if (indexRegistration != null) {
            pbLakeTableSnapshotMetadata
                    .setIndexRegistration()
                    .setManifest(indexRegistration.manifest())
                    .setBaseSnapshotId(indexRegistration.baseSnapshotId())
                    .setMaxFileId(indexRegistration.maxFileId());
        }

        // Add PbLakeTableSnapshotInfo for metrics reporting (to notify tablet servers about
        // synchronized log end offsets and max timestamps)
        if (!logEndOffsets.isEmpty()) {
            commitLakeTableSnapshotRequest =
                    addLogEndOffsets(
                            commitLakeTableSnapshotRequest,
                            tableId,
                            snapshotId,
                            logEndOffsets,
                            logMaxTieredTimestamps);
        }
        return commitLakeTableSnapshotRequest;
    }

    @VisibleForTesting
    CommitLakeTableSnapshotRequest addLogEndOffsets(
            CommitLakeTableSnapshotRequest commitLakeTableSnapshotRequest,
            long tableId,
            long snapshotId,
            Map<TableBucket, Long> logEndOffsets,
            Map<TableBucket, Long> logMaxTieredTimestamps) {
        PbLakeTableSnapshotInfo pbLakeTableSnapshotInfo =
                commitLakeTableSnapshotRequest.addTablesReq();
        pbLakeTableSnapshotInfo.setTableId(tableId);
        pbLakeTableSnapshotInfo.setSnapshotId(snapshotId);
        for (Map.Entry<TableBucket, Long> logEndOffsetEntry : logEndOffsets.entrySet()) {
            TableBucket tableBucket = logEndOffsetEntry.getKey();
            PbLakeTableOffsetForBucket pbLakeTableOffsetForBucket =
                    pbLakeTableSnapshotInfo.addBucketsReq();

            if (tableBucket.getPartitionId() != null) {
                pbLakeTableOffsetForBucket.setPartitionId(tableBucket.getPartitionId());
            }
            pbLakeTableOffsetForBucket.setBucketId(tableBucket.getBucket());
            pbLakeTableOffsetForBucket.setLogEndOffset(logEndOffsetEntry.getValue());

            Long maxTimestamp = logMaxTieredTimestamps.get(tableBucket);
            if (maxTimestamp != null) {
                pbLakeTableOffsetForBucket.setMaxTimestamp(maxTimestamp);
            }
        }
        return commitLakeTableSnapshotRequest;
    }

    @VisibleForTesting
    CoordinatorGateway getCoordinatorGateway() {
        return coordinatorGateway;
    }

    @Override
    public void close() throws Exception {
        if (rpcClient != null) {
            rpcClient.close();
        }
    }
}
