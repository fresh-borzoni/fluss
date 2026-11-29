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

package org.apache.fluss.client.table.scanner.batch.dv;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.client.admin.DvAdmin;
import org.apache.fluss.client.metadata.LakeSnapshot;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.exception.LakeTableSnapshotNotExistException;
import org.apache.fluss.lake.source.LakeSource;
import org.apache.fluss.lake.source.LakeSplit;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.utils.ExceptionUtils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import java.util.concurrent.ThreadLocalRandom;

import static org.apache.fluss.metadata.ResolvedPartitionSpec.PARTITION_SPEC_SEPARATOR;

/**
 * Plans the parts of a bounded union read of a table with deletion vectors. It pins a view of every
 * bucket on its leader ({@link DvPinnedViews}), which picks the view's lake snapshot, plans each
 * snapshot once, and splits a bucket into one part per lake split and one for the log, all reading
 * the view. A bucket with at most one lake split is read by one part.
 *
 * <p>The caller owns the views ({@link Plan#views()}): it renews them while the read runs and
 * releases them when it ends.
 */
@Internal
public class DvBucketPlanner {

    private static final Logger LOG = LoggerFactory.getLogger(DvBucketPlanner.class);

    private final DvAdmin admin;
    private final TablePath tablePath;
    private final LakeSource<LakeSplit> lakeSource;
    private boolean waitForLatest =
            ConfigOptions.CLIENT_SCANNER_DELETION_VECTORS_WAIT_FOR_LATEST.defaultValue();
    private long requestTimeoutMs = ConfigOptions.CLIENT_REQUEST_TIMEOUT.defaultValue().toMillis();
    private DvMaskFetcher.Sleeper sleeper = Thread::sleep;
    // the lake splits of each snapshot planned, by partition name and bucket
    private final Map<Long, Map<String, Map<Integer, List<LakeSplit>>>> plannedSnapshots =
            new HashMap<>();

    public DvBucketPlanner(DvAdmin admin, TablePath tablePath, LakeSource<LakeSplit> lakeSource) {
        this.admin = admin;
        this.tablePath = tablePath;
        this.lakeSource = lakeSource;
        // a lake without the capability cannot read deletion vectors: refused right away
        DvLakeCalls.fileChangePlanning(lakeSource, tablePath);
    }

    /**
     * Sets whether a view goes up to the high watermark, and its pin waits for it ({@link
     * ConfigOptions#CLIENT_SCANNER_DELETION_VECTORS_WAIT_FOR_LATEST}).
     */
    public DvBucketPlanner withWaitForLatest(boolean waitForLatest) {
        this.waitForLatest = waitForLatest;
        return this;
    }

    /** Sets how long a request waits for its leader's answer ({@code client.request-timeout}). */
    public DvBucketPlanner withRequestTimeout(Duration requestTimeout) {
        this.requestTimeoutMs = requestTimeout.toMillis();
        return this;
    }

    /** Waits between the retries of a pin with {@code sleeper}. */
    @VisibleForTesting
    DvBucketPlanner withSleeper(DvMaskFetcher.Sleeper sleeper) {
        this.sleeper = sleeper;
        return this;
    }

    /**
     * Uses {@code lakeSplits}, a plan of lake snapshot {@code snapshotId} the caller made already,
     * instead of planning the snapshot again.
     */
    public DvBucketPlanner withPlannedSnapshot(long snapshotId, List<LakeSplit> lakeSplits) {
        plannedSnapshots.put(snapshotId, group(lakeSplits));
        return this;
    }

    /** The parts of a read and the views they read, which the caller owns. */
    public static final class Plan {
        private final List<DvBucketPart> parts;
        private final DvPinnedViews views;

        private Plan(List<DvBucketPart> parts, DvPinnedViews views) {
            this.parts = parts;
            this.views = views;
        }

        public List<DvBucketPart> parts() {
            return parts;
        }

        /** The views the parts read: the caller renews them and releases them at the read's end. */
        public DvPinnedViews views() {
            return views;
        }
    }

    /**
     * Pins a view of each bucket and plans the parts that read them; {@code buckets} maps each to
     * its partition name, null if the table is not partitioned. A bucket of a partition dropped
     * before the pin is read from its lake files in the coordinator's readable snapshot only, and a
     * bucket with nothing tiered in its view's snapshot from its log only. A bucket with neither
     * has no part. If planning fails, the views pinned so far are released.
     */
    public Plan plan(Map<TableBucket, String> buckets) throws Exception {
        long pinId = ThreadLocalRandom.current().nextLong();
        DvPinnedViews views =
                DvPinnedViews.pin(
                        admin,
                        tablePath,
                        pinId,
                        new ArrayList<>(buckets.keySet()),
                        waitForLatest,
                        requestTimeoutMs,
                        sleeper);
        try {
            List<DvBucketPart> parts = new ArrayList<>();
            TreeSet<Long> snapshots = new TreeSet<>();
            int dropped = 0;
            for (Map.Entry<TableBucket, String> bucket : buckets.entrySet()) {
                TableBucket tableBucket = bucket.getKey();
                String partitionName = bucket.getValue();
                DvView view = views.view(tableBucket);
                if (view == null) {
                    dropped++;
                    parts.addAll(lakeOnly(tableBucket, partitionName));
                    continue;
                }
                snapshots.add(view.snapshotId);
                // nothing tiered in the snapshot: the bucket reads its whole log, and lake files
                // under its partition name are of a dropped partition of that name
                List<LakeSplit> lakeSplits =
                        view.snapshotId < 0 || view.startOffset <= 0
                                ? null
                                : lakeSplits(view.snapshotId, partitionName, tableBucket);
                parts.addAll(split(tableBucket, partitionName, pinId, view, lakeSplits));
            }
            LOG.info(
                    "Pinned the views {} of {} buckets of {} on lake snapshots {}; {} buckets of"
                            + " dropped partitions are read from their lake files only. They are"
                            + " read in {} parts.",
                    pinId,
                    buckets.size() - dropped,
                    tablePath,
                    snapshots,
                    dropped,
                    parts.size());
            return new Plan(parts, views);
        } catch (Exception e) {
            views.release();
            throw e;
        }
    }

    /**
     * The parts of a bucket's view: one part per lake split and one for the log, or one part for a
     * bucket with at most one lake split. None for a bucket with neither lake files nor log.
     */
    private static List<DvBucketPart> split(
            TableBucket bucket,
            @Nullable String partitionName,
            long pinId,
            DvView view,
            @Nullable List<LakeSplit> lakeSplits) {
        boolean hasLog = view.startOffset < view.logEndOffset;
        int files = lakeSplits == null ? 0 : lakeSplits.size();
        List<DvBucketPart> parts = new ArrayList<>();
        if (files <= 1) {
            if (files == 1 || hasLog) {
                parts.add(
                        part(
                                bucket,
                                partitionName,
                                pinId,
                                view,
                                files == 1 ? lakeSplits : null,
                                DvBucketPart.WHOLE_BUCKET));
            }
            return parts;
        }
        for (int i = 0; i < lakeSplits.size(); i++) {
            parts.add(
                    part(
                            bucket,
                            partitionName,
                            pinId,
                            view,
                            Collections.singletonList(lakeSplits.get(i)),
                            i));
        }
        if (hasLog) {
            parts.add(part(bucket, partitionName, pinId, view, null, DvBucketPart.BUCKET_LOG));
        }
        return parts;
    }

    private static DvBucketPart part(
            TableBucket bucket,
            @Nullable String partitionName,
            long pinId,
            DvView view,
            @Nullable List<LakeSplit> lakeSplits,
            int fileGroup) {
        return DvBucketPart.ofView(
                bucket,
                partitionName,
                pinId,
                view.snapshotId,
                view.startOffset,
                view.logEndOffset,
                lakeSplits == null ? null : new ArrayList<>(lakeSplits),
                fileGroup);
    }

    /**
     * The part of a bucket whose partition was dropped: its lake files in the coordinator's
     * readable snapshot, read unmasked. None if nothing is readable.
     */
    private List<DvBucketPart> lakeOnly(TableBucket bucket, @Nullable String partitionName)
            throws Exception {
        LakeSnapshot readable;
        try {
            readable =
                    admin.await(
                            admin.readableLakeSnapshot(tablePath),
                            requestTimeoutMs,
                            () ->
                                    String.format(
                                            "No answer for the readable lake snapshot of %s"
                                                    + " within %d ms.",
                                            tablePath, requestTimeoutMs));
        } catch (Exception e) {
            if (ExceptionUtils.findThrowable(e, LakeTableSnapshotNotExistException.class)
                    .isPresent()) {
                return Collections.emptyList();
            }
            throw e;
        }
        List<LakeSplit> lakeSplits = lakeSplits(readable.getSnapshotId(), partitionName, bucket);
        return lakeSplits == null
                ? Collections.emptyList()
                : Collections.singletonList(
                        DvBucketPart.lakeOnly(
                                bucket, partitionName, readable.getSnapshotId(), lakeSplits));
    }

    /** The lake splits of a bucket in a lake snapshot; plans each snapshot once. */
    @Nullable
    private List<LakeSplit> lakeSplits(
            long snapshotId, @Nullable String partitionName, TableBucket bucket) throws Exception {
        Map<String, Map<Integer, List<LakeSplit>>> planned = plannedSnapshots.get(snapshotId);
        if (planned == null) {
            planned =
                    group(
                            lakeSource
                                    .createPlanner((LakeSource.PlannerContext) () -> snapshotId)
                                    .plan());
            plannedSnapshots.put(snapshotId, planned);
        }
        Map<Integer, List<LakeSplit>> buckets =
                planned.get(partitionName == null ? "" : partitionName);
        return buckets == null ? null : buckets.get(bucket.getBucket());
    }

    private static Map<String, Map<Integer, List<LakeSplit>>> group(List<LakeSplit> lakeSplits) {
        Map<String, Map<Integer, List<LakeSplit>>> grouped = new HashMap<>();
        for (LakeSplit split : lakeSplits) {
            // a split of a non-partitioned table names no partition: an empty list or null
            List<String> partition = split.partition();
            grouped.computeIfAbsent(
                            partition == null
                                    ? ""
                                    : String.join(PARTITION_SPEC_SEPARATOR, partition),
                            k -> new HashMap<>())
                    .computeIfAbsent(split.bucket(), k -> new ArrayList<>())
                    .add(split);
        }
        return grouped;
    }
}
