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

package org.apache.fluss.server.kv.dv;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.server.kv.snapshot.CompletedSnapshot;
import org.apache.fluss.server.kv.snapshot.DvChangeListHandle;
import org.apache.fluss.server.kv.snapshot.KvSnapshotDataDownloader;
import org.apache.fluss.utils.CloseableRegistry;
import org.apache.fluss.utils.FileUtils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.File;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import java.util.function.ToLongFunction;

/**
 * The change list a new leader restored with its KV snapshot, and a view of the KV at the
 * snapshot's offset X, until a load uses them or they are released. The leader downloads the
 * checkpoint before its KV tablet opens ({@link #download}).
 *
 * <p>A load with readable offset o uses them only if the change list is of a readable version, ends
 * at X and its checkpoint opened, the view is live, and {@code max(from, validFrom) <= o <= X}
 * ({@link #decide}). It keeps the changes in [o, X) and replays the log from X; otherwise it
 * replays from o. Correctness never depends on the checkpoint.
 *
 * <p>With row TTL, compaction may drop from the KV snapshot a version a later write supersedes.
 * While o is at least the offset the TTL filter was capped for ({@link DvRowTtlGuard}), nothing
 * written since o has expired, so the KV at X names every version the replay asks for. Below it,
 * the bucket's TTL state is corrupt and it serves no masks.
 *
 * <p>Thread-safe: the bucket's loads, its close and the expiry timer call it.
 */
@Internal
public final class DvRestoredChangeList {

    private static final Logger LOG = LoggerFactory.getLogger(DvRestoredChangeList.class);

    /** How long the view is kept after its link or its last use, while no load uses it. */
    static final long VIEW_MAX_AGE_MS = TimeUnit.MINUTES.toMillis(15);

    /** Why a load uses the checkpoint, or why not; the {@code ckpt} field of the rebuild line. */
    enum Reason {
        USED("used"),
        // a test makes new leaders replay from the readable offset
        OFF("off"),
        // the KV snapshot has no change list, or the bucket restored none
        NONE("none"),
        // the change list is of a version this build does not read
        VERSION("version"),
        // the change list does not end at the KV snapshot's offset
        END_MISMATCH("end_mismatch"),
        // the view of the restored KV could not be linked
        KV_VIEW("kv_view"),
        // no load used the view within VIEW_MAX_AGE_MS of its link or last use
        VIEW_EXPIRED("view_expired"),
        // the view could not be opened or read: the load replays from the readable offset
        VIEW_FAILED("view_failed"),
        // the readable offset is past the KV snapshot's: a replay from it is short anyway
        LAKE_AHEAD("lake_ahead"),
        // the readable offset is below what the change list covers exactly
        RANGE("range"),
        // the checkpoint could not be downloaded
        MISSING("missing"),
        // the checkpoint could not be opened or read
        CORRUPT("corrupt"),
        // a change list was installed or adopted: the bucket replays its own
        RELEASED("released"),
        // the bucket closed
        CLOSED("closed");

        final String field;

        Reason(String field) {
            this.field = field;
        }
    }

    // names the bucket in log lines
    private final String bucket;
    private final long kvSnapshotId;
    private final long kvSnapshotOffset;
    @Nullable private final DvChangeListHandle changeList;
    // the reason a load cannot use it whatever its readable offset, or null
    @Nullable private final Reason fixedReason;
    private final long kvViewMs;
    @Nullable private DvKvView view;
    @Nullable private Reason releasedAs;
    // how long the view was held when it was released, or -1
    private long viewHeldMs = -1;
    // the loads reading the view, and when the last one stopped
    private int viewUsers;
    private long viewLastUseMs;
    // a load adopted the change list: no later load uses it, whatever became of that load
    private boolean adopted;

    private DvRestoredChangeList(
            String bucket,
            long kvSnapshotId,
            long kvSnapshotOffset,
            @Nullable DvChangeListHandle changeList,
            @Nullable Reason fixedReason,
            @Nullable DvKvView view,
            long kvViewMs) {
        this.bucket = bucket;
        this.kvSnapshotId = kvSnapshotId;
        this.kvSnapshotOffset = kvSnapshotOffset;
        this.changeList = changeList;
        this.fixedReason = fixedReason;
        this.view = view;
        this.kvViewMs = kvViewMs;
    }

    /**
     * What the new leader of {@code bucket} restored: the change list saved with KV snapshot {@code
     * kvSnapshotId} at {@code kvSnapshotOffset}, or null, and the view linked for it, or null if
     * none could be. The view is closed here at once if no load may use it.
     */
    static DvRestoredChangeList restored(
            String bucket,
            long kvSnapshotId,
            long kvSnapshotOffset,
            @Nullable DvChangeListHandle changeList,
            @Nullable DvKvView view,
            long kvViewMs) {
        Reason fixed = fixedReason(changeList, kvSnapshotOffset, view != null);
        if (fixed != null && view != null) {
            view.close();
            view = null;
        }
        return new DvRestoredChangeList(
                bucket, kvSnapshotId, kvSnapshotOffset, changeList, fixed, view, kvViewMs);
    }

    /** Nothing restored: the leader restored no KV snapshot, or one without a change list. */
    static DvRestoredChangeList none(String bucket) {
        return new DvRestoredChangeList(
                bucket, -1, -1, null, fixedReason(null, -1, false), null, -1);
    }

    // ---- what a new leader's replica calls, around the restore of its KV ----

    /** A view of the restored KV linked at the leader's start. */
    @Internal
    public static final class LinkedView {
        private final Path dir;
        private final long bytes;
        private final long linkedAtMs;
        private final long linkMs;

        private LinkedView(Path dir, long bytes, long linkedAtMs, long linkMs) {
            this.dir = dir;
            this.bytes = bytes;
            this.linkedAtMs = linkedAtMs;
            this.linkMs = linkMs;
        }

        /** Deletes the view's files, as the KV init that linked it failed before handing it on. */
        public void discard() {
            FileUtils.deleteDirectoryQuietly(dir.toFile());
        }
    }

    /** The directories of views under a replica's log directory start with this. */
    static final String VIEW_DIR_PREFIX = "deletion-vectors-kv-view-";

    /**
     * Links the view of the restored KV in {@code dbDir} if the change list of {@code snapshot} may
     * be used: call it after the snapshot is downloaded and before the KV opens it. Removes the
     * views earlier leaderships left under {@code logDir}. Returns null if the change list may not
     * be used or the view could not be linked; {@link #restored} then tells why.
     */
    @Nullable
    public static LinkedView linkIfUsable(
            @Nullable CompletedSnapshot snapshot, Path dbDir, File logDir) {
        File[] stale = logDir.listFiles((dir, name) -> name.startsWith(VIEW_DIR_PREFIX));
        if (stale != null) {
            for (File dir : stale) {
                FileUtils.deleteDirectoryQuietly(dir);
            }
        }
        if (snapshot == null
                || fixedReason(
                                snapshot.getKvSnapshotHandle().getDvChangeList(),
                                snapshot.getLogOffset(),
                                true)
                        != null) {
            return null;
        }
        long start = System.currentTimeMillis();
        Path dir =
                new File(
                                logDir,
                                VIEW_DIR_PREFIX
                                        + snapshot.getSnapshotID()
                                        + "-"
                                        + System.nanoTime())
                        .toPath();
        long bytes = DvKvView.link(dbDir, dir);
        long end = System.currentTimeMillis();
        return bytes < 0 ? null : new LinkedView(dir, bytes, end, end - start);
    }

    /**
     * Downloads the change list checkpoint of {@code snapshot} into {@code changeListDir} ({@link
     * DvRocksDB#changeListDir}) and marks it for the RocksDB to open; call it after {@link
     * #linkIfUsable} linked a view and before the KV tablet opens. A failure leaves nothing behind,
     * and the change list is replayed.
     */
    public static void download(
            CompletedSnapshot snapshot,
            File changeListDir,
            KvSnapshotDataDownloader downloader,
            CloseableRegistry closeableRegistry) {
        DvChangeListHandle changeList = snapshot.getKvSnapshotHandle().getDvChangeList();
        if (changeList == null || !changeList.isSupported()) {
            return;
        }
        long start = System.currentTimeMillis();
        try {
            FileUtils.deleteDirectoryQuietly(changeListDir);
            downloader.transferAllDataToDirectory(
                    changeList.downloadSpec(changeListDir.toPath()), closeableRegistry);
            DvChangeListStore.markRestored(
                    changeListDir, snapshot.getSnapshotID(), changeList.listId());
            LOG.info(
                    "Downloaded the deletion vector change list of KV snapshot {} into {}:"
                            + " files={} bytes={} ms={}",
                    snapshot.getSnapshotID(),
                    changeListDir,
                    changeList.sharedFiles().size() + changeList.privateFiles().size(),
                    changeList.bytes(),
                    System.currentTimeMillis() - start);
        } catch (Exception e) {
            LOG.warn(
                    "Could not download the deletion vector change list of KV snapshot {}; the"
                            + " change list is replayed from the readable offset.",
                    snapshot.getSnapshotID(),
                    e);
            FileUtils.deleteDirectoryQuietly(changeListDir);
        }
    }

    /**
     * What the new leader of the bucket named {@code bucket} in logs restored with {@code
     * snapshot}, or with none, and the view {@link #linkIfUsable} linked for it, or null. Its
     * values' version offsets are read with {@code versionOffset}.
     */
    public static DvRestoredChangeList restored(
            String bucket,
            @Nullable CompletedSnapshot snapshot,
            @Nullable LinkedView linked,
            ToLongFunction<byte[]> versionOffset) {
        if (snapshot == null) {
            if (linked != null) {
                FileUtils.deleteDirectoryQuietly(linked.dir.toFile());
            }
            return none(bucket);
        }
        return restored(
                bucket,
                snapshot.getSnapshotID(),
                snapshot.getLogOffset(),
                snapshot.getKvSnapshotHandle().getDvChangeList(),
                linked == null
                        ? null
                        : DvKvView.of(linked.dir, linked.bytes, linked.linkedAtMs, versionOffset),
                linked == null ? -1 : linked.linkMs);
    }

    @Nullable
    private static Reason fixedReason(
            @Nullable DvChangeListHandle changeList, long kvSnapshotOffset, boolean viewLinked) {
        if (changeList == null) {
            return Reason.NONE;
        }
        if (!changeList.isSupported()) {
            return Reason.VERSION;
        }
        if (changeList.end() != kvSnapshotOffset) {
            return Reason.END_MISMATCH;
        }
        if (!viewLinked) {
            return Reason.KV_VIEW;
        }
        return null;
    }

    /**
     * The rule of {@link #decide} for a change list that passed the fixed checks: whether a load
     * with {@code readableOffset} may use it.
     */
    static Reason rangeRule(DvChangeListHandle changeList, long readableOffset) {
        if (readableOffset > changeList.end()) {
            return Reason.LAKE_AHEAD;
        }
        if (readableOffset < Math.max(changeList.from(), changeList.validFrom())) {
            return Reason.RANGE;
        }
        return Reason.USED;
    }

    /**
     * Whether a load whose readable offset is {@code readableOffset} uses the change list, at
     * {@code nowMs}. An expired view is released here.
     */
    synchronized Reason decide(long readableOffset, long nowMs) {
        if (fixedReason != null) {
            return fixedReason;
        }
        if (releasedAs != null) {
            return releasedAs;
        }
        if (adopted) {
            return Reason.RELEASED;
        }
        if (expireIfDue(nowMs)) {
            return Reason.VIEW_EXPIRED;
        }
        return rangeRule(changeList, readableOffset);
    }

    /**
     * A load adopted the change list: the change-list RocksDB keeps only its changes now, so no
     * later load uses it. The view stays until the load ends with it.
     */
    synchronized void adopted() {
        adopted = true;
    }

    /**
     * Releases the view if no load uses it and none did for {@link #VIEW_MAX_AGE_MS} since its link
     * or its last use; returns whether it did now. The expiry timer and {@link #decide} call it.
     */
    synchronized boolean expireIfDue(long nowMs) {
        if (view != null && viewUsers == 0 && nowMs - lastUse() >= VIEW_MAX_AGE_MS) {
            release(Reason.VIEW_EXPIRED);
            return true;
        }
        return false;
    }

    /** How long the expiry timer waits before it looks again, or -1 once the view is gone. */
    synchronized long nextExpiryCheckMs(long nowMs) {
        if (view == null) {
            return -1;
        }
        return viewUsers > 0 ? VIEW_MAX_AGE_MS : Math.max(1, lastUse() + VIEW_MAX_AGE_MS - nowMs);
    }

    private long lastUse() {
        return Math.max(viewLastUseMs, view == null ? 0 : view.linkedAtMs());
    }

    /**
     * A load starts reading the view, which does not expire until it {@link #endUse ends}; null if
     * the view is gone.
     */
    @Nullable
    synchronized DvKvView beginUse(long nowMs) {
        if (view == null) {
            return null;
        }
        viewUsers++;
        viewLastUseMs = nowMs;
        return view;
    }

    synchronized void endUse(long nowMs) {
        viewUsers = Math.max(0, viewUsers - 1);
        viewLastUseMs = nowMs;
    }

    /** Why loads replay without the change list now, or null while one may use it. */
    @Nullable
    synchronized Reason releasedAs() {
        return fixedReason != null ? fixedReason : releasedAs;
    }

    /**
     * Releases the view, and later loads replay without the change list for {@code why}. Later
     * calls do nothing.
     */
    synchronized void release(Reason why) {
        if (releasedAs != null || fixedReason != null) {
            return;
        }
        releasedAs = why;
        DvKvView v = view;
        view = null;
        if (v != null) {
            viewHeldMs = v.heldMs();
            LOG.info(
                    "Released the restored KV view of the deletion vectors of {}: kv_snapshot={}"
                            + " kv_offset={} reason={} bytes_held={} held_ms={}",
                    bucket,
                    kvSnapshotId,
                    kvSnapshotOffset,
                    why.field,
                    v.linkedBytes(),
                    v.heldMs());
            v.close();
        }
    }

    /** How long the view was held until its release, or -1 if none was released. */
    synchronized long viewHeldMs() {
        return viewHeldMs;
    }

    /** The view of the KV at {@link #kvSnapshotOffset()}, while not released. */
    @Nullable
    synchronized DvKvView view() {
        return view;
    }

    @Nullable
    DvChangeListHandle changeList() {
        return changeList;
    }

    long kvSnapshotId() {
        return kvSnapshotId;
    }

    /** The KV snapshot's log offset X: where a load that uses the change list replays from. */
    long kvSnapshotOffset() {
        return kvSnapshotOffset;
    }

    /** How long linking the view took at the leader's start, in ms, or -1. */
    long kvViewMs() {
        return kvViewMs;
    }
}
