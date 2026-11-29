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

package org.apache.fluss.lake.iceberg.tiering;

import org.apache.fluss.exception.LakeTableTieringStoppedException;
import org.apache.fluss.lake.dv.PreparedDeletionVectors;
import org.apache.fluss.lake.iceberg.maintenance.RewriteDataFileResult;
import org.apache.fluss.lake.iceberg.tiering.writer.PositionDeleteFilesWriter;
import org.apache.fluss.lake.iceberg.utils.IcebergConversions;
import org.apache.fluss.lake.writer.CompactionJoinMismatchException;
import org.apache.fluss.lake.writer.DeletionVectorPreparer;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.utils.concurrent.ExecutorThreadFactory;

import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableUtil;
import org.apache.iceberg.deletes.Deletes;
import org.apache.iceberg.deletes.PositionDeleteIndex;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.DeleteWriteResult;
import org.apache.iceberg.util.ContentFileUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;
import javax.annotation.concurrent.GuardedBy;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.PrimitiveIterator;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * Prepares the delete files of a bucket's round on the tiering readers of an Iceberg table with
 * deletion vectors ({@link DeletionVectorPreparer}): one per data file, a deletion vector on format
 * version 3 or a file-scoped position delete file on version 2, merging the file's current deletes.
 *
 * <p>Deletes in data files the round's own compaction replaced are dropped: the compaction kept
 * those rows, and the bucket's writer found them by key ({@link
 * IcebergWriteResult#deletesOnRewrite()}). Both counts must match.
 */
final class IcebergDeletionVectorPreparer implements DeletionVectorPreparer<IcebergWriteResult> {

    private static final Logger LOG = LoggerFactory.getLogger(IcebergDeletionVectorPreparer.class);

    // the threads that load the current deletes of a round's data files, and the most bytes of
    // them loaded at once; the others are loaded one by one while the delete files are written
    private static final int LOAD_THREADS = 8;
    private static final long LOAD_AHEAD_BYTES = 32L << 20;

    // the table, which the preparers of the TaskManager share with its catalog
    private final SharedIcebergTables.Handle tableHandle;
    private final Table table;
    // the live files of the TaskManager's tables, which its committer shares
    private final LiveFilesIndex.Cache liveFiles;
    private final PositionDeletesLoader loader;
    // advances the live files to the snapshots rounds start on, while the rounds are read
    @Nullable private ExecutorService prefetcher;
    private long prefetched = -1L;

    IcebergDeletionVectorPreparer(
            SharedIcebergTables.Handle tableHandle, LiveFilesIndex.Cache liveFiles) {
        this.tableHandle = tableHandle;
        this.table = tableHandle.table();
        this.liveFiles = liveFiles;
        this.loader = new PositionDeletesLoader(table, LOAD_THREADS, LOAD_AHEAD_BYTES);
    }

    @Override
    public Preparation<IcebergWriteResult> start(
            TableBucket bucket, long snapshotId, long startOffset, long endOffset) {
        prefetch(snapshotId);
        return new RoundPreparation(
                bucket, new PreparedDeletionVectors(snapshotId, startOffset, endOffset));
    }

    /**
     * Advances the TaskManager's live files to the snapshot in the background, so the round's
     * preparations find the manifests read.
     */
    private synchronized void prefetch(long snapshotId) {
        if (snapshotId == prefetched) {
            return;
        }
        prefetched = snapshotId;
        if (prefetcher == null) {
            prefetcher =
                    Executors.newSingleThreadExecutor(
                            new ExecutorThreadFactory("fluss-iceberg-prefetch"));
        }
        prefetcher.execute(
                () -> {
                    try {
                        refreshTo(snapshotId);
                        LiveFilesIndex.read(liveFiles, table, snapshotId, live -> null);
                    } catch (Exception e) {
                        LOG.debug(
                                "Could not read the live files of {} on snapshot {} ahead.",
                                table.name(),
                                snapshotId,
                                e);
                    }
                });
    }

    @Override
    public void close() throws Exception {
        synchronized (this) {
            if (prefetcher != null) {
                prefetcher.shutdownNow();
            }
        }
        tableHandle.close();
    }

    /** Refreshes the table if it does not know the snapshot yet. */
    private void refreshTo(long snapshotId) {
        if (table.snapshot(snapshotId) == null) {
            synchronized (table) {
                if (table.snapshot(snapshotId) == null) {
                    tableHandle.refresh();
                }
            }
        }
    }

    /** Refreshes the table unless it was refreshed after {@code refreshes} refreshes. */
    private void refreshSince(long refreshes) {
        if (tableHandle.refreshes() == refreshes) {
            synchronized (table) {
                if (tableHandle.refreshes() == refreshes) {
                    tableHandle.refresh();
                }
            }
        }
    }

    /** The deletes of one bucket's round, merged as they come, until the round's writer is done. */
    private final class RoundPreparation implements Preparation<IcebergWriteResult> {

        private final TableBucket bucket;
        private final PreparedDeletionVectors round;
        // the table's refreshes when the round started
        private final long refreshesAtStart = tableHandle.refreshes();
        // by data file name, the positions the round deletes there; the thread that adds deletes
        // hands them to the one that finishes
        private final Map<String, PositionDeleteIndex> deletes = new HashMap<>();
        // whether the preparation was discarded, and the delete files a finish wrote
        private volatile boolean closed;

        @GuardedBy("this")
        @Nullable
        private List<DeleteFile> finishedFiles;

        private RoundPreparation(TableBucket bucket, PreparedDeletionVectors round) {
            this.bucket = bucket;
            this.round = round;
        }

        @Override
        public void delete(String dataFile, PrimitiveIterator.OfLong positions) throws IOException {
            if (closed) {
                throw new IOException("The preparation of the round of " + bucket + " is closed.");
            }
            PositionDeleteIndex index = deletes.get(dataFile);
            if (index == null) {
                index = emptyIndex();
                deletes.put(dataFile, index);
            }
            while (positions.hasNext()) {
                index.delete(positions.nextLong());
            }
        }

        @Override
        public IcebergWriteResult finish(IcebergWriteResult writeResult) throws IOException {
            RewriteDataFileResult rewrite = writeResult.rewriteDataFileResult();
            Map<String, DataFile> rewritten = new HashMap<>();
            long deletedInReplaced = 0;
            if (rewrite != null) {
                for (DataFile replaced : rewrite.deletedDataFiles()) {
                    PositionDeleteIndex dropped =
                            deletes.remove(IcebergConversions.fileName(replaced.location()));
                    deletedInReplaced += dropped == null ? 0 : dropped.cardinality();
                }
                for (DataFile added : rewrite.addedDataFiles()) {
                    rewritten.put(IcebergConversions.fileName(added.location()), added);
                }
            }
            long deletedInRewritten = 0;
            for (PositionDeleteIndex index : writeResult.deletesOnRewrite().values()) {
                deletedInRewritten += index.cardinality();
            }
            if (deletedInReplaced != deletedInRewritten) {
                throw new CompactionJoinMismatchException(
                        String.format(
                                "The compaction join of the round of bucket %s of %s on snapshot"
                                        + " %d does not match: its leader deletes %d rows in the"
                                        + " files the compaction replaced, but %d of the round's"
                                        + " keys are among the rows the compaction kept; the round"
                                        + " is tiered again.",
                                bucket,
                                table.name(),
                                round.snapshotId(),
                                deletedInReplaced,
                                deletedInRewritten));
            }
            deletes.values().removeIf(PositionDeleteIndex::isEmpty);
            BaseFiles base = baseFiles();
            DeleteWriteResult written;
            try (PositionDeleteFilesWriter writer =
                    PositionDeleteFilesWriter.of(
                            table,
                            bucket.getBucket(),
                            loader.loadAhead(base.previous),
                            path -> base.previous.getOrDefault(path, Collections.emptyList()))) {
                for (Map.Entry<String, DataFile> e : base.files.entrySet()) {
                    // each file's positions go to the writer, which holds them from now on
                    writer.delete(e.getValue(), deletes.remove(e.getKey()));
                }
                for (Map.Entry<String, PositionDeleteIndex> e :
                        writeResult.deletesOnRewrite().entrySet()) {
                    DataFile file = rewritten.get(e.getKey());
                    if (file == null) {
                        throw new IOException(
                                String.format(
                                        "The writer of bucket %s of %s found rows of the round's"
                                                + " keys in %s, which its compaction did not"
                                                + " write.",
                                        bucket, table.name(), e.getKey()));
                    }
                    writer.delete(file, e.getValue());
                }
                written = writer.complete();
            }
            synchronized (this) {
                if (closed) {
                    deleteFiles(written.deleteFiles());
                    throw new IOException(
                            "The preparation of the round of " + bucket + " was discarded.");
                }
                finishedFiles = written.deleteFiles();
            }
            LOG.debug(
                    "Prepared {} delete files of the round of bucket {} on snapshot {}, {} of"
                            + " them on files its compaction wrote.",
                    written.deleteFiles().size(),
                    bucket,
                    round.snapshotId(),
                    writeResult.deletesOnRewrite().size());
            return writeResult.withPrepared(round, written);
        }

        @Override
        public void close() {
            List<DeleteFile> discarded;
            synchronized (this) {
                closed = true;
                discarded = finishedFiles;
                finishedFiles = null;
            }
            if (discarded != null) {
                deleteFiles(discarded);
            }
        }

        /**
         * The base's data files the deletes name, by name, and their current position deletes by
         * location. Fails for good on a file the base does not have, or deletes the lake format
         * does not allow, and for this attempt if the base is gone.
         */
        private BaseFiles baseFiles() throws IOException {
            long snapshotId = round.snapshotId();
            refreshTo(snapshotId);
            // The table may have changed without a new snapshot, like an upgrade of its format
            // version, which a round prepared again on the same base must see.
            refreshSince(refreshesAtStart);
            if (table.snapshot(snapshotId) == null) {
                throw new IOException(
                        String.format(
                                "Base snapshot %d of %s is gone; the round is tiered again on the"
                                        + " table's current snapshot.",
                                snapshotId, table.name()));
            }
            Map<String, DataFile> files = new HashMap<>();
            Map<String, List<DeleteFile>> previous = new HashMap<>();
            boolean deletionVectors = TableUtil.formatVersion(table) >= 3;
            LiveFilesIndex.readWithFiles(
                    liveFiles,
                    table,
                    snapshotId,
                    deletes.keySet(),
                    live -> {
                        for (String name : deletes.keySet()) {
                            DataFile file = live.file(name);
                            if (file == null) {
                                throw stopped(
                                        String.format(
                                                "the leader of bucket %s names rows in data file"
                                                        + " %s, which the snapshot does not have",
                                                bucket, name),
                                        "rewrite the bucket's data files, e.g. with Spark's"
                                                + " rewrite_data_files, which Fluss re-indexes");
                            }
                            files.put(name, file);
                            List<DeleteFile> current =
                                    PositionDeletesLoader.positionDeletesOf(
                                            live.deletesOf(file.location()));
                            checkMergeable(file, current, deletionVectors);
                            if (!current.isEmpty()) {
                                previous.put(file.location(), current);
                            }
                        }
                        return null;
                    });
            return new BaseFiles(files, previous);
        }

        /**
         * Checks that the current deletes of a data file can be merged into one new delete file: at
         * most one deletion vector, and none on format version 2.
         */
        private void checkMergeable(DataFile file, List<DeleteFile> current, boolean dvTable) {
            int vectors = 0;
            for (DeleteFile delete : current) {
                if (ContentFileUtil.isDV(delete)) {
                    vectors++;
                }
            }
            if (vectors > 1 || (vectors > 0 && !dvTable)) {
                throw stopped(
                        String.format(
                                "data file %s of bucket %s has %d deletion vectors on format"
                                        + " version %d, which cannot be merged into one delete"
                                        + " file",
                                file.location(), bucket, vectors, TableUtil.formatVersion(table)),
                        "rewrite the data file, e.g. with Spark's rewrite_data_files");
            }
        }

        /** The failure every later attempt of the round would meet too, which stops tiering. */
        private LakeTableTieringStoppedException stopped(String cause, String repair) {
            return LakeTableTieringStoppedException.of(
                    table.name(), round.snapshotId(), cause, repair);
        }
    }

    /** Deletes delete files, several of which may share one Puffin file. */
    private void deleteFiles(List<DeleteFile> files) {
        List<String> locations = new ArrayList<>();
        for (DeleteFile file : files) {
            if (!locations.contains(file.location())) {
                locations.add(file.location());
            }
        }
        CatalogUtil.deleteFiles(table.io(), locations, "delete file", true);
    }

    private static PositionDeleteIndex emptyIndex() {
        return Deletes.toPositionIndex(CloseableIterable.withNoopClose(new ArrayList<>()));
    }

    /** The base's data files a round's deletes name, and their current position deletes. */
    private static final class BaseFiles {
        // by name
        final Map<String, DataFile> files;
        // by data file location
        final Map<String, List<DeleteFile>> previous;

        BaseFiles(Map<String, DataFile> files, Map<String, List<DeleteFile>> previous) {
            this.files = files;
            this.previous = previous;
        }
    }
}
