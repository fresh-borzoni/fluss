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

import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.lake.iceberg.maintenance.CompactionHandOff;
import org.apache.fluss.lake.iceberg.maintenance.CompactionIndexWriter;
import org.apache.fluss.lake.iceberg.maintenance.IcebergRewriteDataFiles;
import org.apache.fluss.lake.iceberg.maintenance.RewriteDataFileResult;
import org.apache.fluss.lake.iceberg.maintenance.TieredCompactionPolicy;
import org.apache.fluss.lake.iceberg.tiering.writer.AppendOnlyTaskWriter;
import org.apache.fluss.lake.iceberg.tiering.writer.DeltaTaskWriter;
import org.apache.fluss.lake.iceberg.tiering.writer.DerivedDvRecordWriter;
import org.apache.fluss.lake.iceberg.tiering.writer.TaskWriterFactory;
import org.apache.fluss.lake.iceberg.utils.IcebergUtils;
import org.apache.fluss.lake.writer.DeletionVectorWriterInitContext;
import org.apache.fluss.lake.writer.LakeWriter;
import org.apache.fluss.lake.writer.RoundMaskMismatchException;
import org.apache.fluss.lake.writer.WriterInitContext;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.LogRecord;
import org.apache.fluss.utils.FileUtils;
import org.apache.fluss.utils.concurrent.ExecutorThreadFactory;

import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.io.TaskWriter;
import org.apache.iceberg.io.WriteResult;
import org.apache.iceberg.util.PropertyUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;
import javax.annotation.concurrent.GuardedBy;

import java.io.Closeable;
import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.apache.fluss.lake.iceberg.utils.IcebergConversions.toIceberg;

/** Implementation of {@link LakeWriter} for Iceberg. */
public class IcebergLakeWriter implements LakeWriter<IcebergWriteResult> {

    protected static final Logger LOG = LoggerFactory.getLogger(IcebergLakeWriter.class);

    private final Catalog icebergCatalog;
    private final Table icebergTable;
    private final RecordWriter recordWriter;

    @Nullable private final ExecutorService compactionExecutor;
    @Nullable private CompletableFuture<RewriteDataFileResult> compactionFuture;
    // the compaction of a table with deletion vectors, which a round waits for only so long
    @Nullable private IcebergRewriteDataFiles boundedRewriter;
    private final TableBucket tableBucket;
    // the round's base snapshot of a table with deletion vectors, or -1
    private final long roundSnapshotId;
    // the result of the compaction of a table with deletion vectors until its round takes it, and
    // whether the round gave up on it; what a compaction writes is deleted unless a round takes it
    private final Object compactionLock = new Object();

    @GuardedBy("compactionLock")
    @Nullable
    private RewriteDataFileResult compactionResult;

    @GuardedBy("compactionLock")
    private boolean compactionAbandoned;

    /** How long a round with deletion vectors waits for its compaction after writing its data. */
    @VisibleForTesting public static final long COMPACTION_MAX_WAIT_MS = 10_000;
    // a stopped compaction finishes its index hand-off within this
    private static final long COMPACTION_STOP_WAIT_MS = 60_000;

    public IcebergLakeWriter(
            IcebergCatalogProvider icebergCatalogProvider, WriterInitContext writerInitContext)
            throws IOException {
        if (writerInitContext.tableInfo().isDeletionVectorsEnabled()) {
            // before the catalog is opened and the data writer opens a file
            DerivedDvRecordWriter.checkContext(writerInitContext);
        }
        this.tableBucket = writerInitContext.tableBucket();
        this.icebergCatalog = icebergCatalogProvider.get();
        this.icebergTable = getTable(writerInitContext.tableInfo().getLakeTablePath());
        IcebergPartitionSpecValidator.validate(icebergTable, writerInitContext.tableInfo());
        if (writerInitContext.tableInfo().isDeletionVectorsEnabled()) {
            if (IcebergUtils.isLegacyTable(icebergTable.schema())) {
                throw new IOException(
                        String.format(
                                "Iceberg table %s has the legacy layout (Fluss system columns),"
                                        + " which does not support deletion vectors.",
                                writerInitContext.tableInfo().getLakeTablePath()));
            }
            IcebergLakeTieringFactory.checkDeletesByPosition(
                    icebergTable, writerInitContext.tableInfo());
        }

        // Create a record writer
        this.recordWriter = createRecordWriter(writerInitContext);

        // FIP-27: auto compaction relies on the per-bucket __bucket predicate to give each writer
        // an exclusive file set. Clean tables have no __bucket column, so different buckets'
        // compaction jobs would plan overlapping files and race on rewrite/commit. Only schedule
        // compaction for legacy tables until a bucket-scoped ownership model for clean tables
        // exists. Tables with deletion vectors are compacted on the clean layout: each writer
        // rewrites only its own bucket's partition, and row order does not matter, as each key has
        // one live row.
        boolean autoCompaction =
                writerInitContext.tableInfo().getTableConfig().isDataLakeAutoCompaction();
        boolean isLegacyTable = IcebergUtils.isLegacyTable(icebergTable.schema());
        boolean dvEnabled = writerInitContext.tableInfo().isDeletionVectorsEnabled();
        // A round of a table with deletion vectors compacts the files of its base, which its
        // deletes are relative to; the table's first round has none.
        this.roundSnapshotId =
                writerInitContext instanceof DeletionVectorWriterInitContext
                        ? ((DeletionVectorWriterInitContext) writerInitContext).roundSnapshotId()
                        : -1L;
        if (autoCompaction && (isLegacyTable || (dvEnabled && roundSnapshotId > 0))) {
            this.compactionExecutor =
                    Executors.newSingleThreadExecutor(
                            new ExecutorThreadFactory(
                                    "iceberg-compact-" + writerInitContext.tableBucket()));
            scheduleCompaction(writerInitContext);
        } else {
            // a round of a table with deletion vectors without a base has nothing to compact
            if (autoCompaction && !dvEnabled) {
                // A clean-schema table (FIP-27) cannot be safely compacted by the tiering service
                // yet, so the enabled auto-compaction is a no-op. Warn instead of silently ignoring
                // it, so operators do not assume small-file maintenance is happening.
                LOG.warn(
                        "Table {} has '{}' enabled, but tiering-managed compaction is not supported "
                                + "for clean-schema Iceberg tables and will not run. Please use "
                                + "external Iceberg compaction for this table.",
                        writerInitContext.tablePath(),
                        ConfigOptions.TABLE_DATALAKE_AUTO_COMPACTION.key());
            }
            this.compactionExecutor = null;
        }
    }

    private RecordWriter createRecordWriter(WriterInitContext writerInitContext) {
        boolean dvEnabled = writerInitContext.tableInfo().isDeletionVectorsEnabled();
        List<Integer> equalityFieldIds =
                new ArrayList<>(icebergTable.schema().identifierFieldIds());
        TaskWriter<Record> taskWriter =
                TaskWriterFactory.createTaskWriter(
                        icebergTable,
                        writerInitContext.partition(),
                        writerInitContext.tableBucket().getBucket(),
                        dvEnabled);
        if (dvEnabled) {
            return new DerivedDvRecordWriter(icebergTable, writerInitContext, taskWriter);
        } else if (equalityFieldIds.isEmpty()) {
            return new AppendOnlyTaskWriter(icebergTable, writerInitContext, taskWriter);
        } else {
            return new DeltaTaskWriter(icebergTable, writerInitContext, taskWriter);
        }
    }

    @Override
    public void write(LogRecord record) throws IOException {
        try {
            recordWriter.write(record);
        } catch (Exception e) {
            throw new IOException("Failed to write Fluss record to Iceberg.", e);
        }
    }

    @Override
    public IcebergWriteResult complete() throws IOException {
        try {
            if (recordWriter instanceof DerivedDvRecordWriter) {
                return completeWithDeletionVectors((DerivedDvRecordWriter) recordWriter);
            }
            WriteResult writeResult = recordWriter.complete();

            RewriteDataFileResult rewriteDataFileResult = null;
            if (compactionFuture != null) {
                rewriteDataFileResult = compactionFuture.get();
            }
            return new IcebergWriteResult(writeResult, icebergTable.specs(), rewriteDataFileResult);
        } catch (RoundMaskMismatchException e) {
            // the tiering service discards the attempt and reads the round again
            throw e;
        } catch (Exception e) {
            throw new IOException("Failed to complete Iceberg write.", e);
        }
    }

    @Override
    public void close() throws IOException {
        try {
            if (boundedRewriter != null) {
                // cancel() does not interrupt a running compaction: it stops at the next row, and
                // what it wrote is deleted, as no round takes it
                boundedRewriter.requestStop();
                abandonCompaction();
            }
            if (compactionFuture != null && !compactionFuture.isDone()) {
                compactionFuture.cancel(true);
            }

            if (compactionExecutor != null) {
                compactionExecutor.shutdown();
                if (!compactionExecutor.awaitTermination(30, TimeUnit.SECONDS)) {
                    LOG.warn("Fail to close compactionExecutor.");
                }
            }

            if (recordWriter != null) {
                recordWriter.close();
            }
            if (icebergCatalog != null && icebergCatalog instanceof Closeable) {
                ((Closeable) icebergCatalog).close();
            }
        } catch (Exception e) {
            throw new IOException("Failed to close IcebergLakeWriter.", e);
        }
    }

    /**
     * Completes the round of a table with deletion vectors. The bucket's compaction is part of the
     * round; one that handed nothing over or read another snapshot than the base is dropped.
     */
    private IcebergWriteResult completeWithDeletionVectors(DerivedDvRecordWriter writer)
            throws Exception {
        RewriteDataFileResult rewrite =
                boundedRewriter == null ? null : awaitBoundedCompaction(boundedRewriter);
        if (rewrite != null) {
            CompactionHandOff handOff = rewrite.handOff();
            if (handOff != null && handOff.readSnapshotId() == roundSnapshotId) {
                writer.handOver(handOff);
            } else {
                LOG.info(
                        "The round of {} on snapshot {} drops its compaction of snapshot {}, which"
                                + " handed {} positions over.",
                        tableBucket,
                        roundSnapshotId,
                        rewrite.snapshotId(),
                        handOff == null ? "no" : "its");
                dropCompaction(rewrite);
                rewrite = null;
            }
        }
        try {
            WriteResult writeResult = writer.complete();
            return new IcebergWriteResult(
                    writeResult,
                    icebergTable.specs(),
                    rewrite,
                    writer.stagedIndexPart(),
                    writer.deletesOnRewrite());
        } catch (Exception e) {
            if (rewrite != null) {
                dropCompaction(rewrite);
            }
            throw e;
        }
    }

    /**
     * Returns the result of a compaction of a table with deletion vectors for its round to take, or
     * drops it if the round gave up on it meanwhile.
     */
    @Nullable
    private RewriteDataFileResult keepUnlessAbandoned(@Nullable RewriteDataFileResult result) {
        if (result == null) {
            return null;
        }
        synchronized (compactionLock) {
            if (!compactionAbandoned) {
                compactionResult = result;
                return result;
            }
        }
        dropCompaction(result);
        return null;
    }

    /**
     * Gives up on the compaction of a table with deletion vectors that its round did not take: what
     * it wrote is deleted, now or once it finishes.
     */
    private void abandonCompaction() {
        RewriteDataFileResult produced;
        synchronized (compactionLock) {
            compactionAbandoned = true;
            produced = compactionResult;
            compactionResult = null;
        }
        if (produced != null) {
            dropCompaction(produced);
        }
    }

    /** Deletes the files a compaction wrote that no round commits. */
    private void dropCompaction(RewriteDataFileResult rewrite) {
        if (rewrite.handOff() != null) {
            rewrite.handOff().close();
        }
        List<String> written = new ArrayList<>();
        rewrite.addedDataFiles().forEach(f -> written.add(f.location()));
        CatalogUtil.deleteFiles(icebergTable.io(), written, "data file", true);
    }

    private Table getTable(TablePath tablePath) throws IOException {
        try {
            return icebergCatalog.loadTable(toIceberg(tablePath));
        } catch (Exception e) {
            throw new IOException("Failed to get table " + tablePath + " in Iceberg.", e);
        }
    }

    /**
     * Waits at most {@link #COMPACTION_MAX_WAIT_MS} for the bucket's compaction, then stops it and
     * takes the file groups it finished. Deferring the rest would fail its commit once the round's
     * deletes reach its files.
     */
    @Nullable
    private RewriteDataFileResult awaitBoundedCompaction(IcebergRewriteDataFiles rewriter)
            throws Exception {
        long start = System.currentTimeMillis();
        try {
            RewriteDataFileResult result =
                    awaitBounded(
                            compactionFuture,
                            rewriter::requestStop,
                            COMPACTION_MAX_WAIT_MS,
                            COMPACTION_STOP_WAIT_MS);
            if (result == null) {
                // a compaction that did not stop in time drops what it wrote once it finishes
                abandonCompaction();
                return null;
            }
            synchronized (compactionLock) {
                // the round owns the compaction's files from now on
                compactionResult = null;
            }
            return result;
        } finally {
            LOG.info(
                    "Waited {} ms for the compaction of {} after the round's data was written.",
                    System.currentTimeMillis() - start,
                    tableBucket);
        }
    }

    /**
     * Waits at most {@code maxWaitMs} for {@code future}, then runs {@code stop}, which makes the
     * future complete with what it has. Waits at most {@code stopWaitMs} more, then gives up on the
     * future and returns null.
     */
    @Nullable
    @VisibleForTesting
    static <T> T awaitBounded(
            CompletableFuture<T> future, Runnable stop, long maxWaitMs, long stopWaitMs)
            throws Exception {
        try {
            return future.get(maxWaitMs, TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            stop.run();
            try {
                return future.get(stopWaitMs, TimeUnit.MILLISECONDS);
            } catch (TimeoutException stuck) {
                future.cancel(true);
                LOG.warn("A compaction did not stop in time; the round commits without it.");
                return null;
            }
        }
    }

    private void scheduleCompaction(WriterInitContext writerInitContext) {
        Table table = icebergTable;
        IcebergRewriteDataFiles rewriter;
        try {
            rewriter =
                    new IcebergRewriteDataFiles(
                                    table,
                                    writerInitContext.partition(),
                                    writerInitContext.tableBucket())
                            .targetSizeInBytes(compactionTargetSize(table));
        } catch (Exception e) {
            // a compaction never fails the write path
            LOG.info("Fail to compact iceberg data files.", e);
            return;
        }
        if (writerInitContext.tableInfo().isDeletionVectorsEnabled()) {
            // rows climb size tiers instead of re-merging one growing file with every batch of new
            // small files; the round's deletes are relative to its base, so its files are compacted
            rewriter.tiered(TieredCompactionPolicy.MIN_SMALL_FILES).onSnapshot(roundSnapshotId);
            // the rewrite hands its rows' new positions to the round's index part, so the round
            // needs no re-index of the rewritten files
            rewriter.handOffPositions(
                    new CompactionIndexWriter(
                            writerInitContext.tableInfo(),
                            writerInitContext.tableBucket(),
                            localTmpDir(writerInitContext.ioTmpDirs())));
            this.boundedRewriter = rewriter;
        }
        compactionFuture =
                CompletableFuture.supplyAsync(
                        () -> {
                            try {
                                RewriteDataFileResult result = rewriter.execute();
                                return boundedRewriter == null
                                        ? result
                                        : keepUnlessAbandoned(result);
                            } catch (Exception e) {
                                LOG.info("Fail to compact iceberg data files.", e);
                                // Swallow and return null to avoid failing the write path
                                return null;
                            }
                        },
                        compactionExecutor);
    }

    @Nullable
    private static File localTmpDir(@Nullable String[] ioTmpDirs) {
        return FileUtils.randomTmpDir(ioTmpDirs, "dv");
    }

    private static long compactionTargetSize(Table icebergTable) {
        long splitSize =
                PropertyUtil.propertyAsLong(
                        icebergTable.properties(),
                        TableProperties.SPLIT_SIZE,
                        TableProperties.SPLIT_SIZE_DEFAULT);
        long targetFileSize =
                PropertyUtil.propertyAsLong(
                        icebergTable.properties(),
                        TableProperties.WRITE_TARGET_FILE_SIZE_BYTES,
                        TableProperties.WRITE_TARGET_FILE_SIZE_BYTES_DEFAULT);
        return Math.min(splitSize, targetFileSize);
    }
}
