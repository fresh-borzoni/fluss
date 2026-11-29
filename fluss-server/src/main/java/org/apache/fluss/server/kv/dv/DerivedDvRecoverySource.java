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

import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.lake.dv.index.IndexRegistration;
import org.apache.fluss.lake.dv.index.PositionIndexStore;
import org.apache.fluss.metadata.SchemaGetter;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.record.ChangeType;
import org.apache.fluss.record.LogRecord;
import org.apache.fluss.record.LogRecordBatch;
import org.apache.fluss.record.LogRecordReadContext;
import org.apache.fluss.record.LogRecords;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.row.encode.KeyEncoder;
import org.apache.fluss.server.kv.RemoteLogFetcher;
import org.apache.fluss.server.log.FetchIsolation;
import org.apache.fluss.server.log.LogTablet;
import org.apache.fluss.server.log.remote.RemoteLogManager;
import org.apache.fluss.server.zk.ZooKeeperClient;
import org.apache.fluss.server.zk.data.lake.LakeTable;
import org.apache.fluss.server.zk.data.lake.LakeTableSnapshot;
import org.apache.fluss.shaded.arrow.org.apache.arrow.memory.ChunkedAllocationManager;
import org.apache.fluss.utils.CloseableIterator;
import org.apache.fluss.utils.FileUtils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.apache.fluss.utils.Preconditions.checkNotNull;

/** A {@link DerivedDvManager.RecoverySource} over ZooKeeper, the index store and the log. */
public class DerivedDvRecoverySource implements DerivedDvManager.RecoverySource {

    private static final Logger LOG = LoggerFactory.getLogger(DerivedDvRecoverySource.class);
    private static final int FETCH_BYTES = 8 * 1024 * 1024;

    private final TableInfo tableInfo;
    private final TableBucket tableBucket;
    private final LogTablet logTablet;
    private final RemoteLogManager remoteLogManager;
    private final ZooKeeperClient zkClient;
    private final SchemaGetter schemaGetter;
    private final DerivedDvMetadataCache cache;
    private final PositionIndexStore store;
    // the registrations as the last read of ZooKeeper had them, so a plan's chain is the one of
    // the snapshot it read
    @Nullable private volatile LakeTable lastRead;
    private final File localTmp;
    private final int remoteLogPrefetchNum;
    private final int remoteLogDownloadThreads;
    // the change list the new leader restored with its KV snapshot, if any
    @Nullable private volatile DvRestoredChangeList restored;

    public DerivedDvRecoverySource(
            String remoteDataDir,
            TableInfo tableInfo,
            TableBucket tableBucket,
            LogTablet logTablet,
            RemoteLogManager remoteLogManager,
            ZooKeeperClient zkClient,
            SchemaGetter schemaGetter,
            File localTmp,
            int remoteLogPrefetchNum,
            int remoteLogDownloadThreads,
            DerivedDvMetadataCache cache) {
        this.tableInfo = tableInfo;
        this.tableBucket = tableBucket;
        this.logTablet = logTablet;
        this.remoteLogManager = remoteLogManager;
        this.zkClient = zkClient;
        this.schemaGetter = schemaGetter;
        this.cache = cache;
        this.store =
                cache.store(
                        checkNotNull(remoteDataDir, "remote data dir"),
                        tableInfo.getTablePath(),
                        tableInfo.getTableId());
        this.localTmp = localTmp;
        // removes downloads that an earlier leadership of the bucket left, like on a crash
        FileUtils.deleteDirectoryQuietly(localTmp);
        this.remoteLogPrefetchNum = remoteLogPrefetchNum;
        this.remoteLogDownloadThreads = remoteLogDownloadThreads;
    }

    /**
     * Gives the source the change list the new leader restored with its KV snapshot, which its
     * first load uses if it may; before the recovery starts.
     */
    public DerivedDvRecoverySource withRestoredChangeList(DvRestoredChangeList restored) {
        this.restored = restored;
        return this;
    }

    @Nullable
    @Override
    public DvRestoredChangeList restoredChangeList() {
        return restored;
    }

    @Override
    @Nullable
    public long[] readableSnapshot() throws Exception {
        LakeTable table = readLakeTable();
        LakeTableSnapshot s =
                table != null ? table.getOrReadLatestReadableTableSnapshot(this::offsets) : null;
        if (s == null) {
            return null;
        }
        Long off = s.getBucketLogEndOffset().get(tableBucket);
        return new long[] {s.getSnapshotId(), off == null ? 0L : off};
    }

    /**
     * Returns the bucket's readable offset in the snapshot, where its log tail starts, or null
     * until the snapshot is registered as readable. A lake snapshot is readable at its tiered
     * offsets.
     */
    @Override
    @Nullable
    public Long snapshotOffset(long snapshotId) throws Exception {
        LakeTable table = readLakeTable();
        LakeTableSnapshot s =
                table != null
                        ? table.getOrReadReadableTableSnapshot(snapshotId, this::offsets)
                        : null;
        if (s == null) {
            return null;
        }
        Long off = s.getBucketLogEndOffset().get(tableBucket);
        return off == null ? 0L : off;
    }

    /** Reads the table's registrations from ZooKeeper; null if it has none. */
    @Nullable
    private LakeTable readLakeTable() throws Exception {
        LakeTable table = zkClient.getLakeTable(tableBucket.getTableId()).orElse(null);
        lastRead = table;
        return table;
    }

    /** The offsets of a readable registration, read once per tablet server. */
    private Map<TableBucket, Long> offsets(FsPath offsetsFile) throws IOException {
        return cache.offsets(offsetsFile);
    }

    /**
     * Returns the registrations of the index, oldest first, as of the read of ZooKeeper that found
     * the snapshot a plan covers. Throws if they do not link up.
     */
    @Override
    public List<PositionIndexStore.ChainEntry> chain() throws Exception {
        LakeTable table = lastRead;
        if (table == null) {
            table = readLakeTable();
        }
        return chainOf(table);
    }

    @VisibleForTesting
    static List<PositionIndexStore.ChainEntry> chainOf(@Nullable LakeTable table) {
        List<PositionIndexStore.ChainEntry> chain = new ArrayList<>();
        if (table == null) {
            return chain;
        }
        for (LakeTable.LakeSnapshotMetadata m : table.getIndexHistory()) {
            IndexRegistration index = m.getIndexRegistration();
            PositionIndexStore.ChainEntry e =
                    new PositionIndexStore.ChainEntry(
                            index.baseSnapshotId(), m.getSnapshotId(), index.manifest());
            if (!chain.isEmpty() && e.parentSnapshotId != chain.get(chain.size() - 1).snapshotId) {
                throw new IllegalStateException(
                        "The position index registrations are broken: "
                                + e
                                + " follows "
                                + chain.get(chain.size() - 1));
            }
            chain.add(e);
        }
        return chain;
    }

    @Override
    public PositionIndexStore.BucketData readChange(PositionIndexStore.ChainEntry entry)
            throws IOException {
        // A fresh directory per read, since ingestion moves the files away.
        return store.readChange(entry, tableBucket, freshDir("change-" + entry.snapshotId));
    }

    @Override
    @Nullable
    public PositionIndexStore.Checkpoint latestCheckpoint(
            List<PositionIndexStore.ChainEntry> chain, int upTo) throws IOException {
        return store.latestCheckpoint(tableBucket, chain, upTo);
    }

    @Override
    public PositionIndexStore.BucketData readCheckpoint(PositionIndexStore.Checkpoint cp)
            throws IOException {
        return store.readCheckpoint(cp, tableBucket, freshDir("ckpt-" + cp.snapshotId));
    }

    /**
     * Stores the checkpoint under the registration of {@code snapshotId}, as the last read of
     * ZooKeeper has it, or a fresh one if that does not have it yet.
     */
    @Override
    public void uploadCheckpoint(
            long snapshotId, @Nullable String localSst, Map<Integer, String> fileDict)
            throws Exception {
        PositionIndexStore.ChainEntry entry = registration(chain(), snapshotId);
        if (entry == null) {
            entry = registration(chainOf(readLakeTable()), snapshotId);
        }
        if (entry == null) {
            throw new IOException(
                    "Lake snapshot "
                            + snapshotId
                            + " is no longer registered; its checkpoint is not needed.");
        }
        store.writeCheckpoint(
                entry, tableBucket, localSst == null ? null : new File(localSst), fileDict);
    }

    @Nullable
    private static PositionIndexStore.ChainEntry registration(
            List<PositionIndexStore.ChainEntry> chain, long snapshotId) {
        for (int i = chain.size() - 1; i >= 0; i--) {
            if (chain.get(i).snapshotId == snapshotId) {
                return chain.get(i);
            }
        }
        return null;
    }

    /**
     * Returns a new directory to download into. Also removes the empty download directories of
     * earlier reads, whose files ingestion has moved away. Reads of a bucket run one at a time.
     */
    private File freshDir(String prefix) {
        File[] dirs = localTmp.listFiles(File::isDirectory);
        if (dirs != null) {
            for (File dir : dirs) {
                String[] left = dir.list();
                if (left != null && left.length == 0 && !dir.delete()) {
                    LOG.debug("Could not delete the deletion vector download directory {}.", dir);
                }
            }
        }
        return new File(localTmp, prefix + "-" + System.nanoTime());
    }

    @Override
    public long logEndOffset() {
        return logTablet.localLogEndOffset();
    }

    @Override
    public long replayLog(long fromOffset, long toOffset, DerivedDvManager.ChangeConsumer consumer)
            throws Exception {
        KeyEncoder keyEncoder =
                KeyEncoder.ofPrimaryKeyEncoder(
                        tableInfo.getRowType(),
                        tableInfo.getPhysicalPrimaryKeys(),
                        tableInfo.getTableConfig(),
                        tableInfo.isDefaultBucketKey());
        long next = fromOffset;
        RemoteLogFetcher remote = null;
        // keeps freed chunks of direct memory for reuse until it is closed
        ChunkedAllocationManager.ChunkedFactory chunks =
                new ChunkedAllocationManager.ChunkedFactory();
        try (LogRecordReadContext readContext =
                LogRecordReadContext.createReadContext(
                        tableInfo,
                        false,
                        LogRecordReadContext.SchemaResolution.TARGET,
                        null,
                        schemaGetter,
                        chunks)) {
            while (next < toOffset) {
                long localStart = logTablet.localLogStartOffset();
                Iterable<LogRecordBatch> batches;
                if (next < localStart) {
                    // the offsets are in remote storage; read them there, as KV recovery does
                    if (remote == null) {
                        remote =
                                new RemoteLogFetcher(
                                        remoteLogManager,
                                        tableBucket,
                                        localTmp,
                                        remoteLogPrefetchNum,
                                        remoteLogDownloadThreads);
                    }
                    batches = remote.fetch(next, localStart);
                } else {
                    LogRecords records =
                            logTablet
                                    .read(
                                            next,
                                            FETCH_BYTES,
                                            FetchIsolation.LOG_END,
                                            true,
                                            null,
                                            null)
                                    .getRecords();
                    if (records == MemoryLogRecords.EMPTY) {
                        break;
                    }
                    batches = records.batches();
                }
                long before = next;
                for (LogRecordBatch batch : batches) {
                    if (batch.nextLogOffset() <= next) {
                        continue;
                    }
                    if (batch.baseLogOffset() > next) {
                        // a gap would let superseded versions through, so fail instead
                        throw new IllegalStateException(
                                String.format(
                                        "Cannot rebuild the deletion vectors of %s: the log has no offsets %d"
                                                + " to %d.",
                                        tableBucket, next, batch.baseLogOffset() - 1));
                    }
                    try (CloseableIterator<LogRecord> it = batch.records(readContext)) {
                        while (it.hasNext()) {
                            LogRecord r = it.next();
                            if (r.logOffset() < next
                                    || r.getChangeType() == ChangeType.UPDATE_BEFORE) {
                                continue;
                            }
                            byte[] key = keyEncoder.encodeKey(r.getRow());
                            long v = r.getChangeType() == ChangeType.DELETE ? -1 : r.logOffset();
                            // only a change of a key without a live version writes +I
                            consumer.accept(
                                    Arrays.copyOf(key, key.length),
                                    r.logOffset(),
                                    v,
                                    r.getChangeType() == ChangeType.INSERT);
                        }
                    }
                    next = batch.nextLogOffset();
                }
                if (next == before) {
                    if (before < localStart) {
                        throw new IllegalStateException(
                                String.format(
                                        "Cannot rebuild the deletion vectors of %s: the remote log has no"
                                                + " offset %d.",
                                        tableBucket, before));
                    }
                    break;
                }
            }
        } finally {
            if (remote != null) {
                remote.close();
            }
            // after the read context, which releases its buffers into the chunks
            chunks.close();
        }
        return next;
    }
}
