/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.fluss.lake.dv.index;

import org.apache.fluss.lake.dv.index.PositionIndexStore.BucketData;
import org.apache.fluss.lake.dv.index.PositionIndexStore.ChainEntry;
import org.apache.fluss.lake.dv.index.PositionIndexStore.Checkpoint;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.utils.FileUtils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.apache.fluss.lake.dv.index.IndexSsts.mergeIndex;

/**
 * Trims the chain of the {@link FlussPositionIndexStore}: finds the registrations no bucket with
 * data needs, and deletes the checkpoints newer ones make redundant.
 *
 * <p>Each bucket holds the chain at its newest complete checkpoint on it, so it stays rebuildable
 * from that checkpoint and the registrations after it. The trim deletes only checkpoints it listed
 * ({@link IndexCheckpoints#deleteLeftBehind}), so it leaves alone anything written after its
 * listing. It deletes no change: the caller first drops the registrations before the cut in Fluss,
 * which only the table's tiering service can.
 */
final class IndexTrimmer {

    // A bucket whose checkpoint and last change are this many chain entries old is idle. Its
    // index server catches up only when a round writes the bucket, so the trim checkpoints it.
    static final int IDLE_ENTRIES = 50;
    // Builds run on a round's commit thread, so a trim builds at most this many and starts none
    // after this long; later trims build the rest.
    static final int MAX_CHECKPOINT_BUILDS = 256;
    static final long MAX_CHECKPOINT_BUILD_MILLIS = 60_000;

    // the store's logger
    private static final Logger LOG = LoggerFactory.getLogger(FlussPositionIndexStore.class);

    private final IndexLayout layout;
    // the store's hooks: the reads of complete metadata
    private final FlussPositionIndexStore store;
    private final IndexChangeReader reader;
    private final IndexCheckpoints checkpoints;
    // local directory for temporary files, or null for the JVM's
    @Nullable private final File localTmpDir;

    IndexTrimmer(
            IndexLayout layout,
            FlussPositionIndexStore store,
            IndexChangeReader reader,
            IndexCheckpoints checkpoints,
            @Nullable File localTmpDir) {
        this.layout = layout;
        this.store = store;
        this.reader = reader;
        this.checkpoints = checkpoints;
        this.localTmpDir = localTmpDir;
    }

    /** See {@link PositionIndexStore#trim}. */
    PositionIndexStore.TrimResult trim(
            List<ChainEntry> chain,
            Collection<TableBucket> bucketsWithData,
            PositionIndexStore.BucketsWithData heldBeforeChain,
            int keepExtra,
            PositionIndexStore.DroppedPartitions dropped,
            long now)
            throws IOException {
        if (bucketsWithData.isEmpty() || chain.isEmpty()) {
            return new PositionIndexStore.TrimResult(
                    null, Collections.emptyList(), chain.size(), 0, 0);
        }
        Set<Long> listedPartitions = new HashSet<>();
        boolean partitioned = true;
        for (TableBucket tb : bucketsWithData) {
            if (tb.getPartitionId() == null) {
                partitioned = false;
            } else {
                listedPartitions.add(tb.getPartitionId());
            }
        }
        List<Long> checkpointed =
                partitioned ? checkpoints.partitions() : Collections.<Long>emptyList();
        int last = chain.size() - 1;
        Map<Long, Integer> indexOf = new HashMap<>();
        for (int i = 0; i < chain.size(); i++) {
            indexOf.put(layout.changeIdOf(chain.get(i).manifest), i);
        }
        // every bucket asks every registration's manifest, which is read once
        Map<String, RecoveryManifest> manifests = new HashMap<>();
        Map<TableBucket, List<IndexCheckpoints.Listed>> listed = new LinkedHashMap<>();
        Map<TableBucket, Coverage> coverage = new LinkedHashMap<>();
        for (TableBucket tb : bucketsWithData) {
            List<IndexCheckpoints.Listed> l = checkpoints.list(tb);
            listed.put(tb, l);
            coverage.put(
                    tb, coverage(tb, chain, IndexCheckpoints.newest(l, indexOf, chain), manifests));
        }
        checkNoBucketLost(chain, coverage, heldBeforeChain);
        // A bucket without a checkpoint, or idle, would hold the chain for good, so its
        // checkpoint is built here at the chain's end, furthest back first. Building one no further
        // back than a bucket its server checkpoints would not move the cut.
        int heldByOthers = last;
        List<Map.Entry<TableBucket, Coverage>> toBuild = new ArrayList<>();
        for (Map.Entry<TableBucket, Coverage> e : coverage.entrySet()) {
            Coverage c = e.getValue();
            int held = c.held();
            if (held >= last) {
                continue;
            }
            if (c.checkpoint == null
                    || (held <= last - IDLE_ENTRIES && c.lastTouch <= last - IDLE_ENTRIES)) {
                toBuild.add(e);
            } else {
                heldByOthers = Math.min(heldByOthers, held);
            }
        }
        toBuild.sort(Comparator.comparingInt(e -> e.getValue().held()));
        long buildStart = System.currentTimeMillis();
        int built = 0;
        int failed = 0;
        for (Map.Entry<TableBucket, Coverage> e : toBuild) {
            if (e.getValue().held() >= heldByOthers
                    || built >= MAX_CHECKPOINT_BUILDS
                    || System.currentTimeMillis() - buildStart > MAX_CHECKPOINT_BUILD_MILLIS) {
                break;
            }
            TableBucket tb = e.getKey();
            try {
                long changeId = buildCheckpoint(tb, chain, e.getValue(), manifests);
                built++;
                coverage.put(
                        tb,
                        new Coverage(
                                new Checkpoint(last, chain.get(last).snapshotId, changeId, null),
                                e.getValue().lastTouch));
            } catch (IOException ex) {
                failed++;
                LOG.warn(
                        "Could not build the position index checkpoint of {}; it holds the chain"
                                + " until a later trim builds it.",
                        tb,
                        ex);
            }
        }
        if (built > 0) {
            LOG.info(
                    "Built the position index checkpoints of {} idle buckets of {} in {} ms.",
                    built,
                    layout.lakeTableDir,
                    System.currentTimeMillis() - buildStart);
        }
        // The cut stays below every bucket's newest checkpoint, which this trim never deletes.
        int cut = Integer.MAX_VALUE;
        for (Coverage c : coverage.values()) {
            cut = Math.min(cut, c.held() - keepExtra);
        }
        cut = Math.max(0, cut);
        // Ask about every dropped partition before deleting anything, so a failed lookup deletes
        // nothing. Never one the caller lists: the cut relies on its checkpoints.
        List<Long> droppedWithCheckpoints = new ArrayList<>();
        for (long partitionId : checkpointed) {
            if (!listedPartitions.contains(partitionId) && dropped.isDropped(partitionId)) {
                droppedWithCheckpoints.add(partitionId);
            }
        }
        for (Map.Entry<TableBucket, Coverage> e : coverage.entrySet()) {
            checkpoints.deleteLeftBehind(
                    listed.get(e.getKey()), indexOf, cut, e.getValue().checkpoint, now);
        }
        deleteDroppedPartitions(droppedWithCheckpoints);
        int holding = toBuild.size() - built;
        return new PositionIndexStore.TrimResult(
                cut == 0 ? null : chain.get(cut).snapshotId,
                new ArrayList<>(chain.subList(0, cut)),
                chain.size() - cut,
                holding,
                failed);
    }

    /**
     * Throws if a bucket has no checkpoint on a chain that does not start at the empty lake, and
     * had rows at the chain's first snapshot: registrations dropped before the chain may hold them,
     * so neither the trim nor its leader can rebuild it from the chain.
     */
    private void checkNoBucketLost(
            List<ChainEntry> chain,
            Map<TableBucket, Coverage> coverage,
            PositionIndexStore.BucketsWithData heldBeforeChain)
            throws IOException {
        if (chain.get(0).parentSnapshotId == IndexRegistration.EMPTY_LAKE) {
            return;
        }
        Set<TableBucket> held = null;
        List<TableBucket> lost = new ArrayList<>();
        for (Map.Entry<TableBucket, Coverage> e : coverage.entrySet()) {
            if (e.getValue().checkpoint != null) {
                continue;
            }
            if (held == null) {
                held = new HashSet<>(heldBeforeChain.get());
            }
            if (held.contains(e.getKey())) {
                lost.add(e.getKey());
            }
        }
        if (!lost.isEmpty()) {
            // Their rows are only in the lake now. Nothing here can index a single bucket from the
            // lake, so the trim stops loudly instead of building an index without those rows.
            throw new IOException(
                    String.format(
                            "The position index buckets %s of %s have no checkpoint, but changes"
                                    + " dropped from the chain hold their rows, so they cannot be"
                                    + " rebuilt from the chain, and their leaders refuse to"
                                    + " rebuild them. The chain is not trimmed until each has a"
                                    + " checkpoint again: restore the bucket's last checkpoint"
                                    + " directory under %s (for example from object-store"
                                    + " versioning), or tier the table into a new table.",
                            lost, layout.lakeTableDir, layout.path(IndexLayout.CKPT_DIR)));
        }
    }

    /** Deletes the checkpoints of the dropped partitions, which no reader needs again. */
    private void deleteDroppedPartitions(List<Long> partitionIds) throws IOException {
        for (long partitionId : partitionIds) {
            int deleted = checkpoints.deletePartition(partitionId);
            LOG.info(
                    "Deleted {} position index checkpoints of the dropped partition {} of {}.",
                    deleted,
                    partitionId,
                    layout.lakeTableDir);
        }
    }

    /** A bucket's newest checkpoint on the chain, and the last change that touches it. */
    private static final class Coverage {
        // the newest complete checkpoint on the chain, or null
        @Nullable final Checkpoint checkpoint;
        // the last chain index whose change touches the bucket, -1 if none does
        final int lastTouch;

        Coverage(@Nullable Checkpoint checkpoint, int lastTouch) {
            this.checkpoint = checkpoint;
            this.lastTouch = lastTouch;
        }

        /** The chain index the bucket holds the chain at: its checkpoint's, or -1 without one. */
        int held() {
            return checkpoint == null ? -1 : checkpoint.chainIndex;
        }
    }

    private Coverage coverage(
            TableBucket bucket,
            List<ChainEntry> chain,
            @Nullable Checkpoint checkpoint,
            Map<String, RecoveryManifest> manifests) {
        int lastTouch = -1;
        for (int i = 0; i < chain.size(); i++) {
            if (touches(chain.get(i), bucket, manifests)) {
                lastTouch = i;
            }
        }
        return new Coverage(checkpoint, lastTouch);
    }

    /**
     * Whether a registered change touches the bucket; true if that cannot be told. Keeps the
     * manifests it read in {@code manifests}.
     */
    private boolean touches(
            ChainEntry entry, TableBucket bucket, Map<String, RecoveryManifest> manifests) {
        try {
            RecoveryManifest manifest = manifests.get(entry.manifest);
            if (manifest == null) {
                manifest = store.recoveryManifest(entry.manifest);
                manifests.put(entry.manifest, manifest);
            }
            return manifest.touches(bucket);
        } catch (IOException | RuntimeException e) {
            LOG.debug("Cannot tell the buckets of index change {}.", entry, e);
            return true;
        }
    }

    /**
     * Builds the bucket's checkpoint at the end of the chain, as its index server would: its latest
     * checkpoint, then every change since that touches it, in commit order, without the entries of
     * removed files. Returns the change of the registration it is at.
     */
    private long buildCheckpoint(
            TableBucket bucket,
            List<ChainEntry> chain,
            Coverage coverage,
            Map<String, RecoveryManifest> manifests)
            throws IOException {
        int target = chain.size() - 1;
        File dir = IndexFiles.createTempDirectory(localTmpDir, "fluss-pkidx-ckpt-");
        try {
            List<BucketData> parts = new ArrayList<>();
            int from = 0;
            if (coverage.checkpoint != null) {
                parts.add(
                        checkpoints.readCheckpoint(
                                coverage.checkpoint, bucket, new File(dir, "ckpt")));
                from = coverage.checkpoint.chainIndex + 1;
            }
            for (int i = from; i <= target; i++) {
                if (touches(chain.get(i), bucket, manifests)) {
                    parts.add(
                            reader.readChange(chain.get(i), bucket, new File(dir, "change-" + i)));
                }
            }
            File sst = new File(dir, "index.sst");
            Map<Integer, String> fileDict = new HashMap<>();
            long entries = mergeIndex(parts, new File(dir, "db"), sst, fileDict);
            long changeId = layout.changeIdOf(chain.get(target).manifest);
            checkpoints.writeCheckpoint(changeId, bucket, entries > 0 ? sst : null, fileDict);
            return changeId;
        } finally {
            FileUtils.deleteDirectoryQuietly(dir);
        }
    }
}
