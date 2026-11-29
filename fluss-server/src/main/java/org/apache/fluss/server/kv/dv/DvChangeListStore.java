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

package org.apache.fluss.server.kv.dv;

import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.server.utils.ResourceGuard;
import org.apache.fluss.utils.FileUtils;

import io.github.fluss_contrib.rocksdb.BlockBasedTableConfig;
import io.github.fluss_contrib.rocksdb.Cache;
import io.github.fluss_contrib.rocksdb.ColumnFamilyDescriptor;
import io.github.fluss_contrib.rocksdb.ColumnFamilyHandle;
import io.github.fluss_contrib.rocksdb.ColumnFamilyOptions;
import io.github.fluss_contrib.rocksdb.CompressionType;
import io.github.fluss_contrib.rocksdb.DBOptions;
import io.github.fluss_contrib.rocksdb.LRUCache;
import io.github.fluss_contrib.rocksdb.ReadOptions;
import io.github.fluss_contrib.rocksdb.RocksDB;
import io.github.fluss_contrib.rocksdb.RocksDBException;
import io.github.fluss_contrib.rocksdb.RocksIterator;
import io.github.fluss_contrib.rocksdb.Snapshot;
import io.github.fluss_contrib.rocksdb.WriteBatch;
import io.github.fluss_contrib.rocksdb.WriteBufferManager;
import io.github.fluss_contrib.rocksdb.WriteOptions;
import org.roaringbitmap.longlong.Roaring64Bitmap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.Closeable;
import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.TreeMap;
import java.util.function.Predicate;

/**
 * The change lists of a bucket, in a RocksDB of their own next to the bucket's DV RocksDB. A change
 * is keyed by its list's 8-byte id and its offset, so a replay can build a new list while the
 * installed one serves, and a switch trims a list with one range delete. Written without a WAL: the
 * log has every change.
 *
 * <p>A KV snapshot checkpoints the whole RocksDB ({@link DvOwnerChangeListExport}), and a new
 * leader opens that checkpoint ({@link #markRestored}). The files of removed changes are dropped
 * once no RocksDB snapshot may read them ({@link #dropDeletedFiles}), so a checkpoint carries few
 * dead changes.
 */
public class DvChangeListStore implements Closeable {

    private static final Logger LOG = LoggerFactory.getLogger(DvChangeListStore.class);

    private static final int PREFIX_BYTES = Long.BYTES;
    // names the KV snapshot whose checkpoint a new leader downloaded, and its saved change list
    static final String RESTORED_MARKER = "fluss-restored-kv-snapshot";

    private static final int MAX_OPEN_FILES = 64;
    private static final long WRITE_BUFFER_BYTES = 4L << 20;
    private static final long OWN_BLOCK_CACHE_BYTES = 8L << 20;

    private final RocksDB db;
    private final DBOptions dbOptions;
    private final ColumnFamilyOptions cfOptions;
    private final WriteOptions writeOptions;
    private final ColumnFamilyHandle cfHandle;
    @Nullable private final Cache ownBlockCache;
    // the checkpoints take a lease of it; the bucket's leases of its DV RocksDB guard the close
    private final ResourceGuard resourceGuard = new ResourceGuard();
    // the KV snapshot whose checkpoint this RocksDB opened, or -1
    private final long restoredFrom;
    // why a checkpoint a new leader downloaded could not be opened, or null
    @Nullable private final String restoreFailure;
    // the highest change list id of the restored checkpoint, saved or stored: new ids are higher
    private final long maxListIdAtOpen;
    // guarded by this
    private boolean restoredDropped;

    // the open RocksDB snapshots' counts by sequence number; guarded by this
    private final TreeMap<Long, Integer> openSnapshots = new TreeMap<>();
    // removed ranges whose files are not dropped yet; guarded by this
    private final List<DeletedRange> deleted = new ArrayList<>();
    // told when a range is removed, so its files are dropped later
    private volatile Runnable onRangeDeleted = () -> {};
    private boolean closed;

    private DvChangeListStore(
            RocksDB db,
            DBOptions dbOptions,
            ColumnFamilyOptions cfOptions,
            WriteOptions writeOptions,
            ColumnFamilyHandle cfHandle,
            @Nullable Cache ownBlockCache,
            long restoredFrom,
            long restoredListId,
            @Nullable String restoreFailure)
            throws RocksDBException {
        this.db = db;
        this.dbOptions = dbOptions;
        this.cfOptions = cfOptions;
        this.writeOptions = writeOptions;
        this.cfHandle = cfHandle;
        this.ownBlockCache = ownBlockCache;
        this.restoredFrom = restoredFrom;
        this.restoreFailure = restoreFailure;
        // the saved change list may hold no change, and so no key
        this.maxListIdAtOpen = Math.max(restoredListId, lastListId());
    }

    /**
     * Opens the change lists in {@code dir}: the marked checkpoint a new leader downloaded if its
     * checksums verify, else an empty RocksDB. Blocks go to {@code sharedBlockCache} and memtables
     * count against {@code sharedWriteBufferManager}, if given.
     */
    static DvChangeListStore open(
            File dir,
            @Nullable Cache sharedBlockCache,
            @Nullable WriteBufferManager sharedWriteBufferManager)
            throws IOException {
        long[] marker = readMarker(dir);
        if (marker != null) {
            try {
                return open(
                        dir,
                        sharedBlockCache,
                        sharedWriteBufferManager,
                        marker[0],
                        marker[1],
                        null);
            } catch (IOException e) {
                LOG.warn(
                        "Could not open the deletion vector change list checkpoint of KV snapshot"
                                + " {} in {}; the change list is replayed from the log.",
                        marker[0],
                        dir,
                        e);
                FileUtils.deleteDirectoryQuietly(dir);
                return open(dir, sharedBlockCache, sharedWriteBufferManager, -1, 0, e.toString());
            }
        }
        FileUtils.deleteDirectoryQuietly(dir);
        return open(dir, sharedBlockCache, sharedWriteBufferManager, -1, 0, null);
    }

    private static DvChangeListStore open(
            File dir,
            @Nullable Cache sharedBlockCache,
            @Nullable WriteBufferManager sharedWriteBufferManager,
            long restoredFrom,
            long restoredListId,
            @Nullable String restoreFailure)
            throws IOException {
        Files.createDirectories(dir.toPath());
        DBOptions dbOptions =
                new DBOptions()
                        // a checkpoint without its RocksDB must fail to open, not open empty
                        .setCreateIfMissing(restoredFrom < 0)
                        .setMaxOpenFiles(MAX_OPEN_FILES)
                        .setKeepLogFileNum(2)
                        .setMaxLogFileSize(1 << 20);
        if (sharedWriteBufferManager != null) {
            dbOptions.setWriteBufferManager(sharedWriteBufferManager);
        }
        Cache ownBlockCache = sharedBlockCache == null ? new LRUCache(OWN_BLOCK_CACHE_BYTES) : null;
        // read by offset ranges only, so no filter; LZ4 like the KV
        ColumnFamilyOptions cfOptions =
                new ColumnFamilyOptions()
                        .setWriteBufferSize(WRITE_BUFFER_BYTES)
                        .setMaxWriteBufferNumber(2)
                        .setCompressionType(CompressionType.LZ4_COMPRESSION)
                        .setTableFormatConfig(
                                new BlockBasedTableConfig()
                                        .setBlockCache(
                                                sharedBlockCache != null
                                                        ? sharedBlockCache
                                                        : ownBlockCache)
                                        .setCacheIndexAndFilterBlocks(true)
                                        .setCacheIndexAndFilterBlocksWithHighPriority(true));
        WriteOptions writeOptions = new WriteOptions().setDisableWAL(true);
        RocksDB db = null;
        List<ColumnFamilyHandle> handles = new ArrayList<>();
        try {
            db =
                    RocksDB.open(
                            dbOptions,
                            dir.getPath(),
                            Collections.singletonList(
                                    new ColumnFamilyDescriptor(
                                            RocksDB.DEFAULT_COLUMN_FAMILY, cfOptions)),
                            handles);
            if (restoredFrom >= 0) {
                // a corrupt block found later would stop the RocksDB's writes
                db.verifyChecksum();
            }
            return new DvChangeListStore(
                    db,
                    dbOptions,
                    cfOptions,
                    writeOptions,
                    handles.get(0),
                    ownBlockCache,
                    restoredFrom,
                    restoredListId,
                    restoreFailure);
        } catch (RocksDBException e) {
            for (ColumnFamilyHandle h : handles) {
                h.close();
            }
            if (db != null) {
                db.close();
            }
            writeOptions.close();
            cfOptions.close();
            dbOptions.close();
            if (ownBlockCache != null) {
                ownBlockCache.close();
            }
            throw new IOException("Failed to open the deletion vector change lists at " + dir, e);
        }
    }

    /**
     * Marks the checkpoint downloaded into {@code dir} as the one of KV snapshot {@code
     * kvSnapshotId}, which saved change list {@code listId}, for the next {@link #open} to open it.
     */
    static void markRestored(File dir, long kvSnapshotId, long listId) throws IOException {
        Files.write(
                new File(dir, RESTORED_MARKER).toPath(),
                (kvSnapshotId + " " + listId).getBytes(StandardCharsets.UTF_8));
    }

    /**
     * The KV snapshot and the saved change list's id of the marked checkpoint in {@code dir}, or
     * null; removes the mark.
     */
    @Nullable
    private static long[] readMarker(File dir) {
        File marker = new File(dir, RESTORED_MARKER);
        if (!marker.isFile()) {
            return null;
        }
        try {
            String[] fields =
                    new String(Files.readAllBytes(marker.toPath()), StandardCharsets.UTF_8)
                            .trim()
                            .split(" ");
            return new long[] {Long.parseLong(fields[0]), Long.parseLong(fields[1])};
        } catch (IOException | RuntimeException e) {
            LOG.warn("Could not read the restored change list mark in {}.", dir, e);
            return null;
        } finally {
            if (!marker.delete()) {
                LOG.warn("Could not remove the restored change list mark in {}.", dir);
            }
        }
    }

    private long lastListId() throws RocksDBException {
        try (RocksIterator it = db.newIterator(cfHandle)) {
            it.seekToLast();
            if (!it.isValid()) {
                it.status();
                return 0;
            }
            return ByteBuffer.wrap(it.key()).getLong();
        }
    }

    /** The KV snapshot whose change list checkpoint this RocksDB opened, or -1. */
    long restoredFrom() {
        return restoredFrom;
    }

    /** Why a downloaded checkpoint could not be opened, or null. */
    @Nullable
    String restoreFailure() {
        return restoreFailure;
    }

    /**
     * The highest change list id of the restored checkpoint, 0 without one: new change lists take
     * higher ones.
     */
    long maxListIdAtOpen() {
        return maxListIdAtOpen;
    }

    /** The RocksDB, for its checkpoints. */
    RocksDB db() {
        return db;
    }

    ResourceGuard resourceGuard() {
        return resourceGuard;
    }

    /** Runs {@code listener} after each range removal; any thread. */
    void onRangeDeleted(Runnable listener) {
        this.onRangeDeleted = listener;
    }

    void drop(long listId) throws IOException {
        deleteRange(prefix(listId), prefix(listId + 1));
    }

    /**
     * Removes the change lists of the restored checkpoint, but {@code keepListId}; later calls do
     * nothing. A list a leader created after the open is never touched.
     */
    void dropRestoredExcept(long keepListId) throws IOException {
        synchronized (this) {
            if (restoredDropped || maxListIdAtOpen == 0) {
                return;
            }
            restoredDropped = true;
        }
        if (keepListId > maxListIdAtOpen) {
            deleteRange(prefix(0), prefix(maxListIdAtOpen + 1));
        } else {
            deleteRange(prefix(0), prefix(keepListId));
            deleteRange(prefix(keepListId + 1), prefix(maxListIdAtOpen + 1));
        }
    }

    /**
     * Keeps of the restored checkpoint only the changes of list {@code listId} in [{@code from},
     * {@code end}). The files of its changes from {@code end} on are not dropped: a replay writes
     * the list from there again, and the drop would take the replay's files too.
     */
    void trimTo(long listId, long from, long end) throws IOException {
        synchronized (this) {
            restoredDropped = true;
        }
        deleteRange(prefix(0), pendingKey(listId, from));
        deleteRange(pendingKey(listId, end), prefix(listId + 1), false);
        deleteRange(prefix(listId + 1), prefix(Math.max(listId, maxListIdAtOpen) + 1));
    }

    private void deleteRange(byte[] begin, byte[] end) throws IOException {
        deleteRange(begin, end, true);
    }

    /**
     * Removes the changes in [{@code begin}, {@code end}), and drops their files later if {@code
     * dropFiles}: only for a range no change is written to again.
     */
    private void deleteRange(byte[] begin, byte[] end, boolean dropFiles) throws IOException {
        if (compareUnsigned(begin, end) >= 0) {
            return;
        }
        try {
            db.deleteRange(cfHandle, writeOptions, begin, end);
        } catch (RocksDBException e) {
            throw new IOException("Failed to remove changes of a change list", e);
        }
        if (!dropFiles) {
            return;
        }
        synchronized (this) {
            deleted.add(new DeletedRange(begin, end, db.getLatestSequenceNumber()));
        }
        onRangeDeleted.run();
    }

    // ---- The pending changes of a change list, keyed by their offset. ----

    void writePending(long listId, List<DvChangeList.Pending> changes) throws IOException {
        if (changes.isEmpty()) {
            return;
        }
        try (WriteBatch batch = new WriteBatch()) {
            for (DvChangeList.Pending c : changes) {
                batch.put(cfHandle, pendingKey(listId, c.offset), pendingValue(c));
            }
            db.write(writeOptions, batch);
        } catch (RocksDBException e) {
            throw new IOException("Failed to write a change list", e);
        }
    }

    void deletePendingBelow(long listId, long offset) throws IOException {
        deleteRange(prefix(listId), pendingKey(listId, offset));
    }

    // ---- RocksDB snapshots, and dropping the files of removed changes ----

    /** Takes a RocksDB snapshot; release it with {@link #releaseSnapshot}. */
    synchronized Snapshot snapshot() {
        // taken and counted at once, so no file drop runs in between
        Snapshot s = db.getSnapshot();
        openSnapshots.merge(s.getSequenceNumber(), 1, Integer::sum);
        return s;
    }

    void releaseSnapshot(Snapshot snapshot) {
        synchronized (this) {
            openSnapshots.computeIfPresent(
                    snapshot.getSequenceNumber(), (seq, n) -> n == 1 ? null : n - 1);
        }
        db.releaseSnapshot(snapshot);
    }

    /** Whether removed ranges wait for their files to be dropped. */
    synchronized boolean hasDeletedRanges() {
        return !deleted.isEmpty();
    }

    /**
     * Drops the files holding only removed changes, once no open snapshot may read them. A file
     * that also holds live changes keeps the removed ones until a compaction; one here would
     * rewrite files the next checkpoint could reuse. Returns whether ranges are left for later.
     */
    boolean dropDeletedFiles() throws IOException {
        List<DeletedRange> ready = new ArrayList<>();
        synchronized (this) {
            long oldest = openSnapshots.isEmpty() ? Long.MAX_VALUE : openSnapshots.firstKey();
            for (DeletedRange r : deleted) {
                if (r.seq <= oldest) {
                    ready.add(r);
                }
            }
            deleted.removeAll(ready);
        }
        if (ready.isEmpty()) {
            return hasDeletedRanges();
        }
        List<byte[]> ranges = new ArrayList<>(2 * ready.size());
        for (DeletedRange r : ready) {
            ranges.add(r.begin);
            ranges.add(r.end);
        }
        try {
            db.deleteFilesInRanges(cfHandle, ranges, false);
        } catch (RocksDBException e) {
            synchronized (this) {
                // the drop after the next removal tries them again
                deleted.addAll(ready);
            }
            throw new IOException("Failed to drop the files of removed changes", e);
        }
        return hasDeletedRanges();
    }

    @VisibleForTesting
    long liveSstBytes() throws IOException {
        try {
            return Long.parseLong(db.getProperty(cfHandle, "rocksdb.live-sst-files-size"));
        } catch (RocksDBException e) {
            throw new IOException(e);
        }
    }

    @VisibleForTesting
    synchronized int openSnapshots() {
        int n = 0;
        for (int c : openSnapshots.values()) {
            n += c;
        }
        return n;
    }

    /**
     * Iterates the pending changes of change list {@code listId} at offsets in [{@code fromOffset},
     * {@code toOffset}) as of {@code snapshot} (the latest if null); the caller closes it.
     */
    PendingCursor pendingCursor(
            long listId, @Nullable Snapshot snapshot, long fromOffset, long toOffset) {
        return new PendingCursor(listId, snapshot, fromOffset, toOffset);
    }

    /** Receives the changes of a change list in offset order. */
    interface EntrySink {
        void accept(long offset, long superseded, byte[] key) throws IOException;
    }

    /** The pending changes of one change list, a chunk at a time. */
    final class PendingCursor implements Closeable {
        private final byte[] end;
        private final ReadOptions readOptions = new ReadOptions();
        private final RocksIterator it;

        private PendingCursor(
                long listId, @Nullable Snapshot snapshot, long fromOffset, long toOffset) {
            this.end =
                    toOffset == Long.MAX_VALUE ? prefix(listId + 1) : pendingKey(listId, toOffset);
            if (snapshot != null) {
                readOptions.setSnapshot(snapshot);
            }
            this.it = db.newIterator(cfHandle, readOptions);
            it.seek(fromOffset <= 0 ? prefix(listId) : pendingKey(listId, fromOffset));
        }

        /**
         * Reads the next at most {@code max} changes and adds the keys of those whose superseded
         * version is below {@code startOffset}, whose lake rows are masked, to {@code out}. Returns
         * false once there are no changes left.
         */
        boolean nextLakeKeys(int max, long startOffset, List<byte[]> out) throws IOException {
            return nextLakeKeys(max, startOffset, null, out);
        }

        /** As {@link #nextLakeKeys(int, long, List)}, only the keys {@code filter} accepts. */
        boolean nextLakeKeys(
                int max, long startOffset, @Nullable Predicate<byte[]> filter, List<byte[]> out)
                throws IOException {
            return read(max, Integer.MAX_VALUE, startOffset, filter, out) > 0;
        }

        /**
         * As {@link #nextLakeKeys(int, long, List)}, and stops once it added {@code maxKeys} keys.
         * Returns the number of changes read, 0 once there are none left.
         */
        int nextLakeKeys(int max, int maxKeys, long startOffset, List<byte[]> out)
                throws IOException {
            return read(max, maxKeys, startOffset, null, out);
        }

        private int read(
                int max,
                int maxKeys,
                long startOffset,
                @Nullable Predicate<byte[]> filter,
                List<byte[]> out)
                throws IOException {
            int read = 0;
            int keys = 0;
            while (read < max && keys < maxKeys && it.isValid()) {
                if (compareUnsigned(it.key(), end) >= 0) {
                    break;
                }
                byte[] value = it.value();
                if (ByteBuffer.wrap(value).getLong() < startOffset) {
                    byte[] key = Arrays.copyOfRange(value, Long.BYTES, value.length);
                    if (filter == null || filter.test(key)) {
                        out.add(key);
                        keys++;
                    }
                }
                read++;
                it.next();
            }
            checkStatus();
            return read;
        }

        /**
         * Reads the next at most {@code max} changes and adds the versions they supersede at or
         * after {@code startOffset}, which are in the log, to {@code out}. Returns the number of
         * changes read, 0 once there are none left.
         */
        int nextLogVersions(int max, long startOffset, Roaring64Bitmap out) throws IOException {
            int read = 0;
            while (read < max && it.isValid()) {
                if (compareUnsigned(it.key(), end) >= 0) {
                    break;
                }
                long previous = ByteBuffer.wrap(it.value()).getLong();
                if (previous >= startOffset) {
                    out.addLong(previous);
                }
                read++;
                it.next();
            }
            checkStatus();
            return read;
        }

        /**
         * Reads the next at most {@code max} changes whole, in offset order: offset, superseded
         * version and key. Returns false once there are no changes left.
         */
        boolean next(int max, EntrySink sink) throws IOException {
            int read = 0;
            while (read < max && it.isValid()) {
                byte[] storeKey = it.key();
                if (compareUnsigned(storeKey, end) >= 0) {
                    break;
                }
                byte[] value = it.value();
                sink.accept(
                        ByteBuffer.wrap(storeKey, PREFIX_BYTES, Long.BYTES).getLong(),
                        ByteBuffer.wrap(value).getLong(),
                        Arrays.copyOfRange(value, Long.BYTES, value.length));
                read++;
                it.next();
            }
            checkStatus();
            return read > 0;
        }

        private void checkStatus() throws IOException {
            try {
                it.status();
            } catch (RocksDBException e) {
                throw new IOException("Failed to iterate a change list", e);
            }
        }

        /**
         * The offset of the next change the cursor reads, or {@link Long#MAX_VALUE} if it read them
         * all; a later cursor from there continues where this one stopped.
         */
        long nextOffset() {
            if (!it.isValid() || compareUnsigned(it.key(), end) >= 0) {
                return Long.MAX_VALUE;
            }
            return ByteBuffer.wrap(it.key(), PREFIX_BYTES, Long.BYTES).getLong();
        }

        @Override
        public void close() {
            it.close();
            readOptions.close();
        }
    }

    /** The bytes a pending change takes on disk, before compression. */
    static long storedPendingBytes(byte[] key) {
        return PREFIX_BYTES + 2L * Long.BYTES + key.length;
    }

    /** Stops the RocksDB's flushes and compactions; only for a RocksDB about to close. */
    void stopBackgroundWork() {
        db.cancelAllBackgroundWork(false);
    }

    /** Closes the RocksDB; repeated calls do nothing. */
    @Override
    public synchronized void close() {
        if (closed) {
            return;
        }
        closed = true;
        resourceGuard.close();
        cfHandle.close();
        db.close();
        writeOptions.close();
        cfOptions.close();
        dbOptions.close();
        if (ownBlockCache != null) {
            ownBlockCache.close();
        }
    }

    /** A removed range of keys and the sequence number of its removal. */
    private static final class DeletedRange {
        final byte[] begin;
        final byte[] end;
        final long seq;

        DeletedRange(byte[] begin, byte[] end, long seq) {
            this.begin = begin;
            this.end = end;
            this.seq = seq;
        }
    }

    private static byte[] prefix(long listId) {
        return ByteBuffer.allocate(PREFIX_BYTES).putLong(listId).array();
    }

    private static byte[] pendingKey(long listId, long offset) {
        return ByteBuffer.allocate(PREFIX_BYTES + Long.BYTES)
                .putLong(listId)
                .putLong(offset)
                .array();
    }

    private static byte[] pendingValue(DvChangeList.Pending change) {
        return ByteBuffer.allocate(Long.BYTES + change.key.length)
                .putLong(change.previous)
                .put(change.key)
                .array();
    }

    static int compareUnsigned(byte[] a, byte[] b) {
        int n = Math.min(a.length, b.length);
        for (int i = 0; i < n; i++) {
            int c = (a[i] & 0xFF) - (b[i] & 0xFF);
            if (c != 0) {
                return c;
            }
        }
        return a.length - b.length;
    }
}
