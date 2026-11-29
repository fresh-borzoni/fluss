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

package org.apache.fluss.flink.lake;

import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.client.admin.DvAdmin;
import org.apache.fluss.client.initializer.NoStoppingOffsetsInitializer;
import org.apache.fluss.client.initializer.OffsetsInitializer;
import org.apache.fluss.client.metadata.LakeSnapshot;
import org.apache.fluss.client.table.scanner.batch.dv.DvBucketPart;
import org.apache.fluss.client.table.scanner.batch.dv.DvBucketPlanner;
import org.apache.fluss.client.table.scanner.batch.dv.DvPinnedViews;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.exception.LakeTableSnapshotNotExistException;
import org.apache.fluss.flink.lake.split.DvBucketSplit;
import org.apache.fluss.flink.lake.split.LakeSnapshotAndFlussLogSplit;
import org.apache.fluss.flink.lake.split.LakeSnapshotSplit;
import org.apache.fluss.flink.source.split.LogSplit;
import org.apache.fluss.flink.source.split.SourceSplitBase;
import org.apache.fluss.lake.source.LakeSource;
import org.apache.fluss.lake.source.LakeSplit;
import org.apache.fluss.metadata.PartitionInfo;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.utils.ExceptionUtils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.apache.fluss.client.table.scanner.log.LogScanner.EARLIEST_OFFSET;
import static org.apache.fluss.flink.source.split.LogSplit.NO_STOPPING_OFFSET;
import static org.apache.fluss.metadata.ResolvedPartitionSpec.PARTITION_SPEC_SEPARATOR;
import static org.apache.fluss.utils.PartitionUtils.HISTORICAL_PARTITION_VALUE;

/** A generator for lake splits. */
public class LakeSplitGenerator {

    private static final Logger LOG = LoggerFactory.getLogger(LakeSplitGenerator.class);

    private final TableInfo tableInfo;
    private final Admin flussAdmin;
    private final OffsetsInitializer.BucketOffsetsRetriever bucketOffsetsRetriever;
    private final OffsetsInitializer stoppingOffsetInitializer;
    private final int bucketCount;
    private final Supplier<Set<PartitionInfo>> listPartitionSupplier;
    private final boolean dvEnabled;

    private final LakeSource<LakeSplit> lakeSource;

    private boolean waitForLatest =
            ConfigOptions.CLIENT_SCANNER_DELETION_VECTORS_WAIT_FOR_LATEST.defaultValue();
    private Duration requestTimeout = ConfigOptions.CLIENT_REQUEST_TIMEOUT.defaultValue();
    // owned by the caller
    @Nullable private DvPinnedViews pinnedViews;

    public LakeSplitGenerator(
            TableInfo tableInfo,
            Admin flussAdmin,
            LakeSource<LakeSplit> lakeSource,
            OffsetsInitializer.BucketOffsetsRetriever bucketOffsetsRetriever,
            OffsetsInitializer stoppingOffsetInitializer,
            int bucketCount,
            Supplier<Set<PartitionInfo>> listPartitionSupplier) {
        this.tableInfo = tableInfo;
        this.flussAdmin = flussAdmin;
        this.lakeSource = lakeSource;
        this.bucketOffsetsRetriever = bucketOffsetsRetriever;
        this.stoppingOffsetInitializer = stoppingOffsetInitializer;
        this.bucketCount = bucketCount;
        this.listPartitionSupplier = listPartitionSupplier;
        this.dvEnabled = tableInfo.getTableConfig().isDeletionVectorsEnabled();
    }

    /**
     * Return A list of hybrid lake snapshot {@link LakeSnapshotSplit}, {@link
     * LakeSnapshotAndFlussLogSplit} and the corresponding Fluss {@link LogSplit} based on the lake
     * snapshot. Return null if no lake snapshot exists.
     *
     * <p>A bounded read of a primary key table with deletion vectors gets {@link DvBucketSplit}s on
     * views pinned on the buckets' leaders, which the caller owns ({@link #pinnedViews()}).
     */
    @Nullable
    public List<SourceSplitBase> generateHybridLakeFlussSplits() throws Exception {
        if (dvEnabled
                && tableInfo.hasPrimaryKey()
                && stoppingOffsetInitializer instanceof NoStoppingOffsetsInitializer) {
            // Masked reads stop at the masks' cut, so only bounded reads can use them. A
            // streaming read needs the ordered changelog of the KV snapshot and log splits.
            LOG.info(
                    "Streaming read of deletion-vector table {}: reading Fluss KV snapshot and"
                            + " changelog instead of lake splits with masks.",
                    tableInfo.getTablePath());
            return null;
        }
        if (isBatchReadWithDeletionVectors()) {
            return generateDvSplits();
        }
        LakeSnapshot lakeSnapshotInfo;
        try {
            lakeSnapshotInfo = flussAdmin.getReadableLakeSnapshot(tableInfo.getTablePath()).get();
        } catch (Exception exception) {
            if (!(ExceptionUtils.stripExecutionException(exception)
                    instanceof LakeTableSnapshotNotExistException)) {
                throw exception;
            }
            return null;
        }
        long snapshotId = lakeSnapshotInfo.getSnapshotId();

        boolean isLogTable = !tableInfo.hasPrimaryKey();
        boolean isPartitioned = tableInfo.isPartitioned();

        Map<String, Map<Integer, List<LakeSplit>>> lakeSplits =
                groupLakeSplits(
                        lakeSource
                                .createPlanner((LakeSource.PlannerContext) () -> snapshotId)
                                .plan());

        Map<TableBucket, Long> tableBucketsOffset = lakeSnapshotInfo.getTableBucketsOffset();

        Set<PartitionInfo> partitionInfos = null;
        Map<TableBucket, Long> allStoppingOffsets = new HashMap<>();

        if (isPartitioned) {
            partitionInfos = listPartitionSupplier.get();
            for (PartitionInfo partitionInfo : partitionInfos) {
                // partitions may have their own bucket count
                Map<Integer, Long> offsets =
                        stoppingOffsetInitializer.getBucketOffsets(
                                partitionInfo.getPartitionName(),
                                IntStream.range(0, partitionInfo.getBucketCount())
                                        .boxed()
                                        .collect(Collectors.toList()),
                                bucketOffsetsRetriever);
                for (Map.Entry<Integer, Long> offsetEntry : offsets.entrySet()) {
                    allStoppingOffsets.put(
                            new TableBucket(
                                    tableInfo.getTableId(),
                                    partitionInfo.getPartitionId(),
                                    offsetEntry.getKey()),
                            offsetEntry.getValue());
                }
            }
        } else {
            Map<Integer, Long> offsets =
                    stoppingOffsetInitializer.getBucketOffsets(
                            null,
                            IntStream.range(0, bucketCount).boxed().collect(Collectors.toList()),
                            bucketOffsetsRetriever);
            for (Map.Entry<Integer, Long> offsetEntry : offsets.entrySet()) {
                allStoppingOffsets.put(
                        new TableBucket(tableInfo.getTableId(), null, offsetEntry.getKey()),
                        offsetEntry.getValue());
            }
        }

        List<SourceSplitBase> splits;
        if (isPartitioned) {
            splits =
                    generatePartitionTableSplit(
                            lakeSplits,
                            isLogTable,
                            tableBucketsOffset,
                            partitionInfos,
                            allStoppingOffsets);
        } else {
            Map<Integer, List<LakeSplit>> nonPartitionLakeSplits =
                    lakeSplits.isEmpty() ? null : lakeSplits.values().iterator().next();
            // non-partitioned table
            splits =
                    generateNoPartitionedTableSplit(
                            nonPartitionLakeSplits,
                            isLogTable,
                            tableBucketsOffset,
                            allStoppingOffsets);
        }
        return splits;
    }

    /**
     * Sets whether the views of a read with deletion vectors go up to the high watermark, so the
     * read sees every write acknowledged before it, or are the leaders' newest complete views.
     */
    public void setWaitForLatest(boolean waitForLatest) {
        this.waitForLatest = waitForLatest;
    }

    /** Sets how long pinning a bucket's view waits for its leader's answer. */
    public void setRequestTimeout(Duration requestTimeout) {
        this.requestTimeout = requestTimeout;
    }

    /**
     * The views the splits of a read with deletion vectors read, once they were generated: the
     * caller renews them while the read runs and releases them when it ends. Null for other reads.
     */
    @Nullable
    public DvPinnedViews pinnedViews() {
        return pinnedViews;
    }

    /**
     * The splits of a bounded read with deletion vectors: one per bucket of the Fluss partitions,
     * and plain lake splits of partitions only the lake has, which no leader's index covers.
     */
    private List<SourceSplitBase> generateDvSplits() throws Exception {
        LakeSnapshot readable;
        try {
            readable = flussAdmin.getReadableLakeSnapshot(tableInfo.getTablePath()).get();
        } catch (Exception exception) {
            if (!(ExceptionUtils.stripExecutionException(exception)
                    instanceof LakeTableSnapshotNotExistException)) {
                throw exception;
            }
            // nothing tiered yet: the leaders' views are of the empty lake
            readable = null;
        }
        List<LakeSplit> plannedLakeSplits =
                readable == null
                        ? Collections.emptyList()
                        : lakeSource
                                .createPlanner((LakeSource.PlannerContext) readable::getSnapshotId)
                                .plan();
        Map<String, Map<Integer, List<LakeSplit>>> lakeSplits = groupLakeSplits(plannedLakeSplits);

        List<SourceSplitBase> splits = new ArrayList<>();
        Map<TableBucket, String> buckets = new LinkedHashMap<>();
        if (tableInfo.isPartitioned()) {
            Map<String, PartitionInfo> flussPartitions = new HashMap<>();
            for (PartitionInfo partition : listPartitionSupplier.get()) {
                flussPartitions.put(partition.getPartitionName(), partition);
                for (int bucket = 0; bucket < partition.getBucketCount(); bucket++) {
                    buckets.put(
                            new TableBucket(
                                    tableInfo.getTableId(), partition.getPartitionId(), bucket),
                            partition.getPartitionName());
                }
            }
            // partitions only the lake has get ids of their own, below those of Fluss, so
            // different partitions go to different tasks
            long lakeOnlyPartitionId = -1L;
            for (Map.Entry<String, Map<Integer, List<LakeSplit>>> partition :
                    lakeSplits.entrySet()) {
                if (!flussPartitions.containsKey(partition.getKey())) {
                    splits.addAll(
                            toLakeSnapshotSplits(
                                    partition.getValue(),
                                    partition.getKey(),
                                    lakeOnlyPartitionId--));
                }
            }
        } else {
            for (int bucket = 0; bucket < bucketCount; bucket++) {
                buckets.put(new TableBucket(tableInfo.getTableId(), bucket), null);
            }
        }

        DvBucketPlanner planner =
                new DvBucketPlanner(DvAdmin.of(flussAdmin), tableInfo.getTablePath(), lakeSource)
                        .withWaitForLatest(waitForLatest)
                        .withRequestTimeout(requestTimeout);
        if (readable != null) {
            planner.withPlannedSnapshot(readable.getSnapshotId(), plannedLakeSplits);
        }
        DvBucketPlanner.Plan plan = planner.plan(buckets);
        pinnedViews = plan.views();
        for (DvBucketPart part : plan.parts()) {
            splits.add(new DvBucketSplit(part));
        }
        return splits;
    }

    private Map<String, Map<Integer, List<LakeSplit>>> groupLakeSplits(List<LakeSplit> lakeSplits) {
        Map<String, Map<Integer, List<LakeSplit>>> result = new HashMap<>();
        for (LakeSplit split : lakeSplits) {
            String partition = String.join(PARTITION_SPEC_SEPARATOR, split.partition());
            int bucket = split.bucket();
            // Get or create the partition group
            Map<Integer, List<LakeSplit>> bucketMap =
                    result.computeIfAbsent(partition, k -> new HashMap<>());
            List<LakeSplit> splitList = bucketMap.computeIfAbsent(bucket, k -> new ArrayList<>());
            splitList.add(split);
        }
        return result;
    }

    /** Returns whether this is a bounded read of a primary key table with deletion vectors. */
    private boolean isBatchReadWithDeletionVectors() {
        return dvEnabled
                && tableInfo.hasPrimaryKey()
                && !(stoppingOffsetInitializer instanceof NoStoppingOffsetsInitializer);
    }

    private List<SourceSplitBase> generatePartitionTableSplit(
            Map<String, Map<Integer, List<LakeSplit>>> lakeSplits,
            boolean isLogTable,
            Map<TableBucket, Long> tableBucketSnapshotLogOffset,
            Set<PartitionInfo> partitionInfos,
            Map<TableBucket, Long> allStoppingOffsets) {
        List<SourceSplitBase> splits = new ArrayList<>();
        Map<String, PartitionInfo> flussPartitionByName =
                partitionInfos.stream()
                        .collect(
                                Collectors.toMap(
                                        PartitionInfo::getPartitionName,
                                        partitionInfo -> partitionInfo,
                                        (existing, replacement) -> existing,
                                        LinkedHashMap::new));
        long lakeSplitPartitionId = -1L;
        // Primary-key tables must emit a key's snapshot row before its later updates/deletes.
        // Group their lake splits with the historical log to preserve this order.
        // Log tables only append records, so their lake splits can be read independently.
        boolean groupHistoricalLakeSplits =
                !isLogTable && flussPartitionByName.containsKey(HISTORICAL_PARTITION_VALUE);
        Map<Integer, List<LakeSplit>> historicalLakeSplits = new HashMap<>();

        // iterate lake splits
        for (Map.Entry<String, Map<Integer, List<LakeSplit>>> lakeSplitEntry :
                lakeSplits.entrySet()) {
            String partitionName = lakeSplitEntry.getKey();
            Map<Integer, List<LakeSplit>> lakeSplitsOfPartition = lakeSplitEntry.getValue();
            PartitionInfo flussPartition = flussPartitionByName.remove(partitionName);
            if (flussPartition != null) {
                // mean the partition also exist in fluss partition
                splits.addAll(
                        generateSplit(
                                lakeSplitsOfPartition,
                                flussPartition.getPartitionId(),
                                partitionName,
                                flussPartition.getBucketCount(),
                                isLogTable,
                                tableBucketSnapshotLogOffset,
                                allStoppingOffsets));

            } else if (groupHistoricalLakeSplits) {
                // Expired business partitions still have data in the lake, but share the
                // historical partition for later writes. Lake data and historical writes use the
                // same bucket IDs, so collect all expired partitions' lake splits for each bucket.
                // A single hybrid split will read these snapshots before that bucket's log.
                lakeSplitsOfPartition.forEach(
                        (bucket, bucketSplits) -> {
                            historicalLakeSplits
                                    .computeIfAbsent(bucket, ignored -> new ArrayList<>())
                                    .addAll(bucketSplits);
                        });
            } else {
                // only lake data
                splits.addAll(
                        toLakeSnapshotSplits(
                                lakeSplitsOfPartition,
                                partitionName,
                                // now, we can't get partition id for the partition only
                                // in lake, set them to a arbitrary partition id, but
                                // make sure different partition have different partition id
                                // to enable different partition can be distributed to different
                                // tasks
                                lakeSplitPartitionId--));
            }
        }

        // iterate remain fluss splits
        for (PartitionInfo flussPartition : flussPartitionByName.values()) {
            String partitionName = flussPartition.getPartitionName();
            boolean historical =
                    groupHistoricalLakeSplits && HISTORICAL_PARTITION_VALUE.equals(partitionName);
            splits.addAll(
                    generateSplit(
                            historical ? historicalLakeSplits : null,
                            flussPartition.getPartitionId(),
                            partitionName,
                            flussPartition.getBucketCount(),
                            isLogTable,
                            // Lake splits may be pruned while the partition still has tiered
                            // offsets.
                            tableBucketSnapshotLogOffset,
                            allStoppingOffsets));
        }
        return splits;
    }

    private List<SourceSplitBase> generateSplit(
            @Nullable Map<Integer, List<LakeSplit>> lakeSplits,
            @Nullable Long partitionId,
            @Nullable String partitionName,
            int numBuckets,
            boolean isLogTable,
            Map<TableBucket, Long> tableBucketSnapshotLogOffset,
            Map<TableBucket, Long> allStoppingOffsets) {
        List<SourceSplitBase> splits = new ArrayList<>();
        if (isLogTable) {
            if (lakeSplits != null) {
                splits.addAll(toLakeSnapshotSplits(lakeSplits, partitionName, partitionId));
            }
            for (int bucket = 0; bucket < numBuckets; bucket++) {
                TableBucket tableBucket =
                        new TableBucket(tableInfo.getTableId(), partitionId, bucket);
                Long snapshotLogOffset = tableBucketSnapshotLogOffset.get(tableBucket);
                Long stoppingOffset = allStoppingOffsets.get(tableBucket);
                if (stoppingOffset == null) {
                    stoppingOffset = NO_STOPPING_OFFSET;
                }
                if (snapshotLogOffset == null) {
                    // no data committed to lake for this bucket, scan from fluss log
                    if (stoppingOffset == NO_STOPPING_OFFSET || stoppingOffset > 0) {
                        splits.add(
                                new LogSplit(
                                        tableBucket,
                                        partitionName,
                                        EARLIEST_OFFSET,
                                        stoppingOffset));
                    }
                } else {
                    // need to read remain fluss log
                    if (stoppingOffset == NO_STOPPING_OFFSET
                            || snapshotLogOffset < stoppingOffset) {
                        splits.add(
                                new LogSplit(
                                        tableBucket,
                                        partitionName,
                                        snapshotLogOffset,
                                        stoppingOffset));
                    }
                }
            }
        } else {
            // it's primary key table
            if (lakeSplits != null) {
                // Pairing below only visits buckets in [0, numBuckets), so any lake split with a
                // bucket id outside that range would otherwise be lost from the union read.
                List<Integer> outOfRangeBuckets =
                        lakeSplits.keySet().stream()
                                .filter(bucket -> bucket >= numBuckets)
                                .sorted()
                                .collect(Collectors.toList());
                if (!outOfRangeBuckets.isEmpty()) {
                    throw new IllegalStateException(
                            String.format(
                                    "Lake snapshot of table %s partition %s contains buckets %s "
                                            + "outside the enumerated range [0, %d); refusing to "
                                            + "generate union-read splits that would silently "
                                            + "drop lake data.",
                                    tableInfo.getTablePath(),
                                    partitionName,
                                    outOfRangeBuckets,
                                    numBuckets));
                }
            }
            for (int bucket = 0; bucket < numBuckets; bucket++) {
                TableBucket tableBucket =
                        new TableBucket(tableInfo.getTableId(), partitionId, bucket);
                Long snapshotLogOffset = tableBucketSnapshotLogOffset.get(tableBucket);
                Long stoppingOffset = allStoppingOffsets.get(tableBucket);
                if (stoppingOffset == null) {
                    stoppingOffset = NO_STOPPING_OFFSET;
                }
                splits.add(
                        generateSplitForPrimaryKeyTableBucket(
                                lakeSplits != null ? lakeSplits.get(bucket) : null,
                                tableBucket,
                                partitionName,
                                snapshotLogOffset,
                                stoppingOffset));
            }
        }

        return splits;
    }

    private List<SourceSplitBase> toLakeSnapshotSplits(
            Map<Integer, List<LakeSplit>> lakeSplits,
            @Nullable String partitionName,
            @Nullable Long partitionId) {
        List<SourceSplitBase> splits = new ArrayList<>();
        // we may have multiple table buckets; so we need to
        // introduce an index to make split unique
        int index = 0;
        for (LakeSplit lakeSplit :
                lakeSplits.values().stream().flatMap(List::stream).collect(Collectors.toList())) {
            TableBucket tableBucket =
                    new TableBucket(tableInfo.getTableId(), partitionId, lakeSplit.bucket());
            splits.add(new LakeSnapshotSplit(tableBucket, partitionName, lakeSplit, index++));
        }
        return splits;
    }

    private SourceSplitBase generateSplitForPrimaryKeyTableBucket(
            @Nullable List<LakeSplit> lakeSplits,
            TableBucket tableBucket,
            @Nullable String partitionName,
            @Nullable Long snapshotLogOffset,
            long stoppingOffset) {
        if (snapshotLogOffset != null && snapshotLogOffset >= 0) {
            // Read the lake snapshot, then continue from its corresponding log offset.
            return new LakeSnapshotAndFlussLogSplit(
                    tableBucket, partitionName, lakeSplits, snapshotLogOffset, stoppingOffset);
        }

        if (HISTORICAL_PARTITION_VALUE.equals(partitionName)) {
            // Rows may have been tiered before their business partition expired, while no
            // historical writes have been tiered yet. Keep those lake rows and read the
            // historical log from earliest; the historical log alone cannot recover those rows.
            return new LakeSnapshotAndFlussLogSplit(
                    tableBucket, partitionName, lakeSplits, EARLIEST_OFFSET, stoppingOffset);
        }

        // Without a snapshot offset, we cannot tell where an ordinary partition's lake snapshot
        // ends in its log. Fall back to reading only the retained log to avoid overlapping reads.
        return new LakeSnapshotAndFlussLogSplit(
                tableBucket, partitionName, null, EARLIEST_OFFSET, stoppingOffset);
    }

    private List<SourceSplitBase> generateNoPartitionedTableSplit(
            @Nullable Map<Integer, List<LakeSplit>> lakeSplits,
            boolean isLogTable,
            Map<TableBucket, Long> tableBucketSnapshotLogOffset,
            Map<TableBucket, Long> allStoppingOffsets) {
        return generateSplit(
                lakeSplits,
                null,
                null,
                bucketCount,
                isLogTable,
                tableBucketSnapshotLogOffset,
                allStoppingOffsets);
    }
}
