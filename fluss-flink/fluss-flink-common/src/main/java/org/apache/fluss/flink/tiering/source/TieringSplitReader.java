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

package org.apache.fluss.flink.tiering.source;

import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.client.Connection;
import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.client.admin.DvRequestRetries;
import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.scanner.ScanRecord;
import org.apache.fluss.client.table.scanner.log.ArrowScanRecords;
import org.apache.fluss.client.table.scanner.log.LogScanner;
import org.apache.fluss.client.table.scanner.log.LogScannerImpl;
import org.apache.fluss.client.table.scanner.log.ScanRecords;
import org.apache.fluss.client.tiering.DeletionVectorTieringWriterInitContext;
import org.apache.fluss.client.tiering.DvRoundRequests;
import org.apache.fluss.client.tiering.TableBucketWriteResult;
import org.apache.fluss.client.tiering.TableBucketWriteResult.PreparationFailureKind;
import org.apache.fluss.client.tiering.TieringLogSplit;
import org.apache.fluss.client.tiering.TieringRowPosSplit;
import org.apache.fluss.client.tiering.TieringSnapshotSplit;
import org.apache.fluss.client.tiering.TieringSplit;
import org.apache.fluss.client.tiering.TieringWriterInitContext;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.FlussConfigUtils;
import org.apache.fluss.exception.FlussRuntimeException;
import org.apache.fluss.exception.LakeTableTieringStoppedException;
import org.apache.fluss.exception.PartitionNotExistException;
import org.apache.fluss.exception.TableNotExistException;
import org.apache.fluss.exception.UnknownTableOrBucketException;
import org.apache.fluss.flink.source.reader.BoundedSplitReader;
import org.apache.fluss.flink.source.reader.RecordAndPos;
import org.apache.fluss.flink.tiering.source.metrics.TieringMetrics;
import org.apache.fluss.flink.tiering.source.split.FlinkTieringSplit;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.lake.batch.ArrowRecordBatch;
import org.apache.fluss.lake.dv.DeletionVectorCapabilities;
import org.apache.fluss.lake.dv.FilePos;
import org.apache.fluss.lake.dv.RowPosSstIndex;
import org.apache.fluss.lake.dv.index.PositionIndexStore;
import org.apache.fluss.lake.dv.index.SpillingPositionSorter;
import org.apache.fluss.lake.serializer.SimpleVersionedSerializer;
import org.apache.fluss.lake.source.LakeSource;
import org.apache.fluss.lake.source.LakeSplit;
import org.apache.fluss.lake.source.RecordReaders;
import org.apache.fluss.lake.source.RowPosResult;
import org.apache.fluss.lake.source.RowWithPosResult;
import org.apache.fluss.lake.writer.CompactionJoinMismatchException;
import org.apache.fluss.lake.writer.DeletionVectorPreparer;
import org.apache.fluss.lake.writer.LakeTieringFactory;
import org.apache.fluss.lake.writer.LakeWriter;
import org.apache.fluss.lake.writer.RoundMaskMismatchException;
import org.apache.fluss.lake.writer.SupportsRecordBatchWrite;
import org.apache.fluss.lake.writer.WriterMemoryPool;
import org.apache.fluss.metadata.DataLakeFormat;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.metadata.PartitionInfo;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.ArrowBatchData;
import org.apache.fluss.row.encode.KeyEncoder;
import org.apache.fluss.types.RowType;
import org.apache.fluss.utils.CloseableIterator;
import org.apache.fluss.utils.ExceptionUtils;
import org.apache.fluss.utils.FileUtils;
import org.apache.fluss.utils.IOUtils;
import org.apache.fluss.utils.concurrent.ExecutorThreadFactory;
import org.apache.fluss.utils.function.SupplierWithException;

import org.apache.flink.connector.base.source.reader.RecordsWithSplitIds;
import org.apache.flink.connector.base.source.reader.splitreader.SplitReader;
import org.apache.flink.connector.base.source.reader.splitreader.SplitsAddition;
import org.apache.flink.connector.base.source.reader.splitreader.SplitsChange;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.File;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;

import static org.apache.fluss.utils.Preconditions.checkArgument;
import static org.apache.fluss.utils.Preconditions.checkNotNull;
import static org.apache.fluss.utils.Preconditions.checkState;

/** The {@link SplitReader} implementation which will read Fluss and write to lake. */
public class TieringSplitReader<WriteResult>
        implements SplitReader<TableBucketWriteResult<WriteResult>, FlinkTieringSplit> {

    private static final Logger LOG = LoggerFactory.getLogger(TieringSplitReader.class);

    public static final Duration DEFAULT_POLL_TIMEOUT = Duration.ofMillis(10_000L);

    // unknown bucket timestamp for empty split or snapshot split
    private static final long UNKNOWN_BUCKET_TIMESTAMP = -1;

    // unknown bucket offset for empty split or snapshot split
    private static final long UNKNOWN_BUCKET_OFFSET = -1;

    private static final long OVERDUE_ROUNDS_CHECK_INTERVAL_MS = 1_000;
    // past the time limit, a planned round that got nothing for this long ends without writing
    private static final long STALLED_ROUND_TIMEOUT_MS = 120_000;
    private static final int MASK_FETCH_THREADS = 4;
    // A leader change between two parts of a mask is the normal cause of a mismatch, and the next
    // attempt settles it. One that persists fails the reader rather than commit an unchecked round.
    @VisibleForTesting static final int MAX_ROUND_ATTEMPTS = 3;
    private static final int DELETES_FETCH_THREADS = 4;
    private static final int DELETES_PREPARE_THREADS = 4;

    private final LakeTieringFactory<WriteResult, ?> lakeTieringFactory;
    private final Configuration lakeTieringConfig;

    private final Duration pollTimeout;

    // the id for the pending tables to be tiered
    private final Queue<Long> pendingTieringTables;
    // the table_id to the pending splits
    private final Map<Long, Set<TieringSplit>> pendingTieringSplits;

    private final Set<Long> reachTieringMaxDurationTables;
    private long nextOverdueRoundsCheckMs;

    private final Map<TableBucket, LakeWriter<WriteResult>> lakeWriters;
    private final Connection connection;

    @Nullable private Long currentTableId;
    @Nullable private TablePath currentTablePath;
    @Nullable private LogScanner currentLogScanner;
    @Nullable private Table currentTable;

    private final Queue<TieringSnapshotSplit> currentPendingSnapshotSplits;
    @Nullable private BoundedSplitReader currentSnapshotSplitReader;
    @Nullable private TieringSnapshotSplit currentSnapshotSplit;
    @Nullable private Integer currentTableNumberOfSplits;
    // whether the current table uses the Arrow record batch path for tiering
    @Nullable private Boolean currentTableUseRecordBatchPath;

    // map from table bucket to split id
    private final Map<TableBucket, TieringSplit> currentTableSplitsByBucket;
    private final Map<TableBucket, Long> currentTableStoppingOffsets;

    // partition id -> actual bucket count for the current table's partitions
    private final Map<Long, Integer> currentTablePartitionBucketCounts = new HashMap<>();

    private final Map<TableBucket, LogOffsetAndTimestamp> currentTableTieredOffsetAndTimestamp;

    private final Set<TieringSplit> currentEmptySplits;

    private final TieringMetrics tieringMetrics;
    private final boolean unshadedArrowAvailable;
    @Nullable private final String[] ioTmpDirs;
    private final Queue<TieringRowPosSplit> pendingRowPosSplits;

    // shared by this reader's lake writers
    private final WriterMemoryPool writerMemoryPool;
    // heap limit of the log masks of the rounds being read, on top of the writers'
    private final long maskMemory;
    // the current table's planned rounds, in arrival order
    private final Map<TableBucket, PlannedRound> plannedRounds = new LinkedHashMap<>();
    @Nullable private ExecutorService maskFetchers;
    private long stalledRoundTimeoutMs = STALLED_ROUND_TIMEOUT_MS;
    private final Set<TableBucket> subscribedBuckets = new HashSet<>();
    // as long as a deletes fetch may wait for a leader that is not ready
    private long deletesTimeoutMs = DvRoundRequests.MAX_NOT_READY_WAIT_MS;
    // held until the round's delete files are written
    private final RoundDeletesMemory deletesMemory;
    @Nullable private ExecutorService deletesFetchers;
    @Nullable private ExecutorService deletesPreparers;
    private final Map<TableBucket, AwaitingDeletes> awaitingDeletes = new LinkedHashMap<>();
    // completed by wakeUp() to end a wait for masks or deletes
    private volatile CompletableFuture<Void> wokenUp = new CompletableFuture<>();
    // the source reader's, or owned when ownsPreparers
    private final DeletionVectorPreparers<WriteResult> preparers;
    private final boolean ownsPreparers;

    public TieringSplitReader(
            Connection connection,
            LakeTieringFactory<WriteResult, ?> lakeTieringFactory,
            ClassLoader userClassLoader,
            TieringMetrics tieringMetrics) {
        this(connection, lakeTieringFactory, userClassLoader, tieringMetrics, new Configuration());
    }

    public TieringSplitReader(
            Connection connection,
            LakeTieringFactory<WriteResult, ?> lakeTieringFactory,
            ClassLoader userClassLoader,
            TieringMetrics tieringMetrics,
            Configuration lakeTieringConfig) {
        this(
                connection,
                lakeTieringFactory,
                userClassLoader,
                DEFAULT_POLL_TIMEOUT,
                tieringMetrics,
                null,
                lakeTieringConfig);
    }

    /** Creates a reader; {@code lake.tiering.*} options come from {@code lakeTieringConfig}. */
    @VisibleForTesting
    protected TieringSplitReader(
            Connection connection,
            LakeTieringFactory<WriteResult, ?> lakeTieringFactory,
            ClassLoader userClassLoader,
            Duration pollTimeout,
            TieringMetrics tieringMetrics,
            @Nullable String[] ioTmpDirs,
            Configuration lakeTieringConfig) {
        this(
                connection,
                lakeTieringFactory,
                userClassLoader,
                pollTimeout,
                tieringMetrics,
                ioTmpDirs,
                lakeTieringConfig,
                null);
    }

    /** Uses the source reader's {@code preparers}, or its own if null. */
    TieringSplitReader(
            Connection connection,
            LakeTieringFactory<WriteResult, ?> lakeTieringFactory,
            ClassLoader userClassLoader,
            Duration pollTimeout,
            TieringMetrics tieringMetrics,
            @Nullable String[] ioTmpDirs,
            Configuration lakeTieringConfig,
            @Nullable DeletionVectorPreparers<WriteResult> preparers) {
        this.ownsPreparers = preparers == null;
        this.preparers = preparers == null ? new DeletionVectorPreparers<>() : preparers;
        this.lakeTieringFactory = lakeTieringFactory;
        // owned by TieringSourceReader
        this.connection = connection;
        this.pendingTieringTables = new ArrayDeque<>();
        this.pendingTieringSplits = new HashMap<>();
        this.currentTableStoppingOffsets = new HashMap<>();
        this.currentTableTieredOffsetAndTimestamp = new HashMap<>();
        this.currentEmptySplits = new HashSet<>();
        this.currentTableSplitsByBucket = new HashMap<>();
        this.lakeWriters = new HashMap<>();
        this.currentPendingSnapshotSplits = new ArrayDeque<>();
        this.reachTieringMaxDurationTables = new HashSet<>();
        this.pollTimeout = pollTimeout;
        this.tieringMetrics = tieringMetrics;
        this.unshadedArrowAvailable = checkUnshadedArrowAvailable(userClassLoader);
        this.ioTmpDirs = ioTmpDirs;
        this.pendingRowPosSplits = new ArrayDeque<>();
        long writeBufferSize =
                lakeTieringConfig
                        .get(ConfigOptions.LAKE_TIERING_DELETION_VECTORS_WRITE_BUFFER_SIZE)
                        .getBytes();
        checkArgument(
                writeBufferSize > 0,
                "%s must be positive.",
                ConfigOptions.LAKE_TIERING_DELETION_VECTORS_WRITE_BUFFER_SIZE.key());
        this.writerMemoryPool = new WriterMemoryPool(writeBufferSize);
        this.maskMemory = writeBufferSize;
        // a limit the first round may exceed, so its deletes always fit
        this.deletesMemory = new RoundDeletesMemory(Math.max(1, writeBufferSize / 2));
        this.lakeTieringConfig = lakeTieringConfig;
    }

    @Override
    public RecordsWithSplitIds<TableBucketWriteResult<WriteResult>> fetch() throws IOException {
        TableBucketWriteResultWithSplitIds withDeletes = resultsDoneWaitingForDeletes();
        if (withDeletes != null) {
            return withDeletes;
        }
        if (!pendingRowPosSplits.isEmpty()) {
            return processRowPosSplit(pendingRowPosSplits.poll());
        }

        // check empty splits
        if (!currentEmptySplits.isEmpty()) {
            LOG.info("Empty split(s) {} finished.", currentEmptySplits);
            TableBucketWriteResultWithSplitIds records = forEmptySplits(currentEmptySplits);
            currentEmptySplits.forEach(
                    split -> currentTableSplitsByBucket.remove(split.getTableBucket()));
            mayFinishCurrentTable();
            currentEmptySplits.clear();
            return records;
        }
        checkSplitOrStartNext();

        // may read snapshot firstly
        if (currentSnapshotSplitReader != null) {
            // for snapshot split, we don't force to complete it
            // since we rely on the log offset for the snapshot to
            // do next tiering, if force to complete, we can't get the log offset
            CloseableIterator<RecordAndPos> recordIterator = currentSnapshotSplitReader.readBatch();
            if (recordIterator == null) {
                LOG.info("Split {} is finished", currentSnapshotSplit.splitId());
                return finishCurrentSnapshotSplit();
            } else {
                return forSnapshotSplitRecords(
                        currentSnapshotSplit.getTableBucket(), recordIterator);
            }
        } else {
            if (currentLogScanner != null) {
                Map<TableBucket, String> gone = subscribeRoundsWithMasks();
                if (!gone.isEmpty()) {
                    return endRoundsWithoutWriting(gone);
                }
                // force to complete records
                if (reachTieringMaxDurationTables.contains(currentTableId)
                        && System.currentTimeMillis() >= nextOverdueRoundsCheckMs) {
                    return forceCompleteTieringLogRecords();
                }
                if (subscribedBuckets.isEmpty()) {
                    // every round of the table waits for its mask: nothing to read yet
                    waitForAMask();
                    return emptyTableBucketWriteResultWithSplitIds();
                }
                Duration timeout = nextPollTimeout();
                if (useRecordBatchPath()) {
                    try (ArrowScanRecords arrowScanRecords =
                            ((LogScannerImpl) currentLogScanner).pollRecordBatch(timeout)) {
                        return processLogRecords(
                                arrowScanRecords.buckets(),
                                arrowScanRecords::records,
                                this::handleArrowBatchRecords,
                                arrowScanRecords::consumedUpToOffset,
                                bucket -> Collections.emptyList());
                    }
                } else {
                    ScanRecords scanRecords = currentLogScanner.poll(timeout);
                    return processLogRecords(
                            scanRecords.buckets(),
                            scanRecords::records,
                            this::handleLogRecords,
                            scanRecords::consumedUpToOffset,
                            scanRecords::offsetsWithoutRecords);
                }
            } else {
                if (!awaitingDeletes.isEmpty()) {
                    awaitAny(Collections.emptyList());
                }
                return emptyTableBucketWriteResultWithSplitIds();
            }
        }
    }

    @Override
    public void handleSplitsChanges(SplitsChange<FlinkTieringSplit> splitsChange) {
        if (!(splitsChange instanceof SplitsAddition)) {
            throw new UnsupportedOperationException(
                    String.format(
                            "The SplitChange type of %s is not supported.",
                            splitsChange.getClass()));
        }
        for (FlinkTieringSplit flinkSplit : splitsChange.splits()) {
            TieringSplit split = flinkSplit.unwrap();
            LOG.info("add split {}", split.splitId());
            if (split.isTieringRowPosSplit()) {
                pendingRowPosSplits.add(split.asTieringRowPosSplit());
                continue;
            }
            if (split.shouldSkipCurrentRound()) {
                // if the split is forced to ignore,
                // mark it as empty
                LOG.info(
                        "ignore split {} since the split is set to skip the current round of tiering.",
                        split.splitId());
                currentEmptySplits.add(split);
                continue;
            }
            long tableId = split.getTableBucket().getTableId();
            // the split belongs to the current table
            if (currentTableId != null && currentTableId == tableId) {
                addSplitToCurrentTable(split);
            } else {
                Set<TieringSplit> alreadyPendingSplits = pendingTieringSplits.get(tableId);
                if (alreadyPendingSplits != null) {
                    // add to the already pending splits
                    alreadyPendingSplits.add(split);
                } else {
                    Set<TieringSplit> pendingSplits = new HashSet<>();
                    pendingSplits.add(split);
                    pendingTieringSplits.put(tableId, pendingSplits);
                    pendingTieringTables.add(tableId);
                }
            }
        }
    }

    private void addSplitToCurrentTable(TieringSplit split) {
        this.currentTableSplitsByBucket.put(split.getTableBucket(), split);
        if (split.isTieringSnapshotSplit()) {
            this.currentPendingSnapshotSplits.add((TieringSnapshotSplit) split);
        } else if (split.isTieringLogSplit()) {
            subscribeLog((TieringLogSplit) split);
        }
    }

    private void checkSplitOrStartNext() {
        if (currentSnapshotSplitReader != null) {
            return;
        }

        // may poll next snapshot split to read
        TieringSnapshotSplit nextSnapshotSplit = currentPendingSnapshotSplits.poll();
        if (nextSnapshotSplit != null) {
            Table table = getOrMoveToTable(nextSnapshotSplit);
            currentSnapshotSplit = nextSnapshotSplit;
            currentSnapshotSplitReader =
                    new BoundedSplitReader(
                            table.newScan()
                                    .createBatchScanner(
                                            currentSnapshotSplit.getTableBucket(),
                                            currentSnapshotSplit.getSnapshotId()),
                            0);
            return;
        }

        // use current log scanner to read
        if (currentLogScanner != null) {
            return;
        }

        // may poll next table to read
        Long pendingTableId = pendingTieringTables.poll();
        if (pendingTableId == null) {
            return;
        }

        Set<TieringSplit> pendingSplits = pendingTieringSplits.remove(pendingTableId);
        for (TieringSplit split : pendingSplits) {
            getOrMoveToTable(split);
            addSplitToCurrentTable(split);
        }
    }

    private Table getOrMoveToTable(TieringSplit split) {
        if (currentTable == null) {
            TablePath tablePath = split.getTablePath();
            currentTable = connection.getTable(tablePath);
            currentTablePath = tablePath;
            currentTableId = split.getTableBucket().getTableId();
            currentTableNumberOfSplits = split.getNumberOfSplits();
            TableInfo currentTableInfo = checkNotNull(currentTable).getTableInfo();
            // check currentTable's id for the table path is same with table id of the tiering
            // split, if not, it means the tiering split is for a previous dropped table. let's fail
            // directly
            // todo: we should skip and notify enumerator that the table id is not tiering now
            // instead of fail directly
            checkArgument(
                    currentTableInfo.getTableId() == split.getTableBucket().getTableId(),
                    "The current table id %s for table path %s is different from the table id %s in TieringSplit split.",
                    currentTableInfo.getTableId(),
                    tablePath,
                    split.getTableBucket().getTableId());
            // Snapshot each partition's actual bucket count so lake writers can stamp per-partition
            // bucket layouts correctly after an ALTER bucket.num.
            if (currentTableInfo.isPartitioned()) {
                try {
                    // the admin is a shared per-connection instance, so it must not be closed here
                    Admin admin = connection.getAdmin();
                    for (PartitionInfo partitionInfo :
                            admin.listPartitionInfos(tablePath, true).get()) {
                        currentTablePartitionBucketCounts.put(
                                partitionInfo.getPartitionId(), partitionInfo.getBucketCount());
                    }
                } catch (Exception e) {
                    throw new FlussRuntimeException(
                            "Failed to list partition infos for table " + tablePath, e);
                }
            }
            LOG.info("Start to tier table {} with table id {}.", currentTablePath, currentTableId);
        }
        return currentTable;
    }

    private void mayCreateLogScanner() {
        if (currentLogScanner == null) {
            currentLogScanner = checkNotNull(currentTable).newScan().createLogScanner();
        }
    }

    private RecordsWithSplitIds<TableBucketWriteResult<WriteResult>>
            forceCompleteTieringLogRecords() throws IOException {
        Map<TableBucket, TableBucketWriteResult<WriteResult>> writeResults = new HashMap<>();
        Map<TableBucket, String> finishedSplitIds = new HashMap<>();

        // Force finish all splits but planned rounds: a round's mask is exact only at its planned
        // end, so it ends early only without writing.
        Map<TableBucket, String> ended = plannedRoundsToEnd();
        boolean plannedRoundsLeft = false;
        Iterator<Map.Entry<TableBucket, TieringSplit>> currentTieringSplitsIterator =
                currentTableSplitsByBucket.entrySet().iterator();
        while (currentTieringSplitsIterator.hasNext()) {
            Map.Entry<TableBucket, TieringSplit> entry = currentTieringSplitsIterator.next();
            TableBucket bucket = entry.getKey();
            TieringSplit split = entry.getValue();
            String why = ended.get(bucket);
            if (why != null) {
                writeResults.put(
                        bucket,
                        endRoundWithoutWriting(
                                split.asTieringLogSplit(), "it is past the time limit and " + why));
                finishedSplitIds.put(bucket, split.splitId());
                currentTieringSplitsIterator.remove();
                continue;
            }
            if (split != null
                    && split.isTieringLogSplit()
                    && split.asTieringLogSplit().isPlannedRound()) {
                plannedRoundsLeft = true;
            }
            if (split != null
                    && split.isTieringLogSplit()
                    && !split.asTieringLogSplit().isPlannedRound()) {
                // get the current offset, timestamp that tiered so far
                LogOffsetAndTimestamp logOffsetAndTimestamp =
                        currentTableTieredOffsetAndTimestamp.get(bucket);
                long logEndOffset =
                        logOffsetAndTimestamp == null
                                ? UNKNOWN_BUCKET_OFFSET
                                // logEndOffset is equal to offset tiered + 1
                                : logOffsetAndTimestamp.logOffset + 1;
                long timestamp =
                        logOffsetAndTimestamp == null
                                ? UNKNOWN_BUCKET_TIMESTAMP
                                : logOffsetAndTimestamp.timestamp;
                TableBucketWriteResult<WriteResult> bucketWriteResult =
                        completeLakeWriter(
                                bucket,
                                split.getPartitionName(),
                                split.asTieringLogSplit().getStartingOffset(),
                                logEndOffset,
                                timestamp,
                                false);

                if (logEndOffset == UNKNOWN_BUCKET_OFFSET) {
                    // when the log end offset is unknown, the write result must be
                    // null, otherwise, we should throw exception directly to avoid data
                    // inconsistent
                    checkState(
                            bucketWriteResult.writeResult() == null,
                            "bucketWriteResult must be null when log end offset is unknown when tiering "
                                    + split);
                }

                writeResults.put(bucket, bucketWriteResult);
                finishedSplitIds.put(bucket, split.splitId());
                // the records polled for it from now on belong to no split
                currentTableStoppingOffsets.remove(bucket);
                LOG.info(
                        "Split {} is forced to be finished due to tiering reach max duration, "
                                + "write result {}, logEndOffset {}, timestamp {}",
                        split.splitId(),
                        bucketWriteResult,
                        logEndOffset,
                        timestamp);
                currentTieringSplitsIterator.remove();
            }
        }
        if (plannedRoundsLeft) {
            nextOverdueRoundsCheckMs =
                    System.currentTimeMillis() + OVERDUE_ROUNDS_CHECK_INTERVAL_MS;
        } else {
            reachTieringMaxDurationTables.remove(this.currentTableId);
        }
        mayFinishCurrentTable();
        return new TableBucketWriteResultWithSplitIds(writeResults, finishedSplitIds);
    }

    /**
     * The planned rounds past the time limit to end without writing, and why. A bucket whose
     * existence cannot be checked counts as existing.
     */
    private Map<TableBucket, String> plannedRoundsToEnd() {
        Map<TableBucket, String> ended = new HashMap<>();
        TieringLogSplit any = null;
        long now = System.currentTimeMillis();
        for (Map.Entry<TableBucket, TieringSplit> e : currentTableSplitsByBucket.entrySet()) {
            TieringSplit split = e.getValue();
            if (split == null
                    || !split.isTieringLogSplit()
                    || !split.asTieringLogSplit().isPlannedRound()) {
                continue;
            }
            any = split.asTieringLogSplit();
            PlannedRound round = plannedRounds.get(e.getKey());
            if (round == null || round.waitsToFetch()) {
                // one waiting for memory for its mask waits for rounds that run or end
                continue;
            }
            Throwable failure = round.failure();
            if (failure != null) {
                ended.put(
                        e.getKey(),
                        "its log mask could not be fetched: "
                                + ExceptionUtils.stripExecutionException(failure).getMessage());
            } else if (now - round.lastProgressMs() >= stalledRoundTimeoutMs) {
                ended.put(
                        e.getKey(),
                        String.format(
                                "it read nothing for %d ms; its bucket may have no leader",
                                now - round.lastProgressMs()));
            }
        }
        if (any == null) {
            return ended;
        }
        String dropped = "its table or partition was dropped";
        if (isDropped(any)) {
            for (Map.Entry<TableBucket, TieringSplit> e : currentTableSplitsByBucket.entrySet()) {
                if (plannedRounds.containsKey(e.getKey())) {
                    ended.put(e.getKey(), dropped);
                }
            }
            return ended;
        }
        if (any.getTableBucket().getPartitionId() == null) {
            return ended;
        }
        Set<Long> partitions = new HashSet<>();
        try {
            for (PartitionInfo partition :
                    connection.getAdmin().listPartitionInfos(any.getTablePath()).get()) {
                partitions.add(partition.getPartitionId());
            }
        } catch (Exception e) {
            LOG.info(
                    "Could not list the partitions of {} to check its planned rounds; checking"
                            + " again later.",
                    any.getTablePath(),
                    e);
            return ended;
        }
        for (TableBucket bucket : plannedRounds.keySet()) {
            if (!partitions.contains(bucket.getPartitionId())) {
                ended.put(bucket, dropped);
            }
        }
        return ended;
    }

    /** Ends a planned round without writing: closing its writer drops its files. */
    private TableBucketWriteResult<WriteResult> endRoundWithoutWriting(
            TieringLogSplit split, String why) {
        TableBucket bucket = split.getTableBucket();
        PlannedRound round = plannedRounds.remove(bucket);
        if (round != null) {
            round.release();
        }
        IOUtils.closeQuietly(lakeWriters.remove(bucket), "lake writer for bucket " + bucket);
        currentTableStoppingOffsets.remove(bucket);
        unsubscribe(bucket);
        LOG.warn(
                "The round of bucket {} of {} up to offset {} ends without writing, as {}; split {}"
                        + " tiers nothing.",
                bucket,
                split.getTablePath(),
                split.getStoppingOffset(),
                why,
                split.splitId());
        return toTableBucketWriteResult(
                split.getTablePath(),
                bucket,
                split.getPartitionName(),
                null,
                UNKNOWN_BUCKET_OFFSET,
                UNKNOWN_BUCKET_TIMESTAMP,
                split.getNumberOfSplits());
    }

    /** How long a planned round past the time limit may get nothing before it ends. */
    @VisibleForTesting
    void setStalledRoundTimeout(long timeoutMs) {
        this.stalledRoundTimeoutMs = timeoutMs;
    }

    /**
     * Determines whether the current table should use the Arrow record batch path for tiering. The
     * batch path is used when the table is an ARROW format append-only (log) table and the lake
     * writer supports batch writing.
     */
    private boolean useRecordBatchPath() {
        if (currentTableUseRecordBatchPath != null) {
            return currentTableUseRecordBatchPath;
        }
        TableInfo tableInfo = checkNotNull(currentTable).getTableInfo();

        currentTableUseRecordBatchPath =
                unshadedArrowAvailable
                        && !tableInfo.hasPrimaryKey()
                        && tableInfo.getTableConfig().getLogFormat() == LogFormat.ARROW
                        && tableInfo.getTableConfig().getDataLakeFormat().orElse(null)
                                == DataLakeFormat.PAIMON;
        return currentTableUseRecordBatchPath;
    }

    /**
     * Generic template method for processing tiering log records. Encapsulates the shared workflow
     * of bucket traversal, stopping offset checks, LakeWriter management, offset/timestamp
     * tracking, split completion, and table completion.
     *
     * @param buckets the set of buckets that have records
     * @param recordsExtractor function to extract records for a given bucket
     * @param handler callback for processing records within a single bucket
     * @param consumedUpToOffsetExtractor function to extract the consumed-up-to offset for a given
     *     bucket. The offset is used for progress tracking and split completion even when records
     *     are empty.
     * @param <R> the record type
     * @return the write results and finished split IDs
     * @throws IOException if an I/O error occurs during processing
     */
    private <R> RecordsWithSplitIds<TableBucketWriteResult<WriteResult>> processLogRecords(
            Set<TableBucket> buckets,
            Function<TableBucket, List<R>> recordsExtractor,
            BucketRecordsHandler<R> handler,
            Function<TableBucket, Long> consumedUpToOffsetExtractor,
            Function<TableBucket, List<long[]>> offsetsWithoutRecordsExtractor)
            throws IOException {
        Map<TableBucket, TableBucketWriteResult<WriteResult>> writeResults = new HashMap<>();
        Map<TableBucket, String> finishedSplitIds = new HashMap<>();
        boolean splitsEnded = false;

        // Iterate every polled bucket, including those that only advanced their offset.
        for (TableBucket bucket : buckets) {
            Long stoppingOffset = currentTableStoppingOffsets.get(bucket);
            if (stoppingOffset == null) {
                continue;
            }

            List<R> records = recordsExtractor.apply(bucket);

            // consumedUpToOffset is an exclusive upper bound: all offsets before it have been
            // consumed by the scanner in this poll round. It may advance even when records is
            // empty, e.g. when FIRST_ROW filters duplicate upserts into empty WAL batches.
            Long consumedUpToOffset = consumedUpToOffsetExtractor.apply(bucket);
            checkState(
                    consumedUpToOffset != null,
                    "Missing consumed-up-to offset for polled bucket %s.",
                    bucket);

            // Write records to the lake; returns the last written timestamp,
            // or UNKNOWN_BUCKET_TIMESTAMP if no records were actually written.
            long lastWrittenTimestamp;
            try {
                lastWrittenTimestamp =
                        handler.handleRecords(
                                bucket,
                                records,
                                () -> {
                                    TieringSplit split =
                                            checkNotNull(currentTableSplitsByBucket.get(bucket));
                                    return getOrCreateLakeWriter(
                                            bucket,
                                            split.getPartitionName(),
                                            split.getSplitIndex(),
                                            split.getTieringRoundTimestamp());
                                },
                                stoppingOffset);
            } catch (RoundMaskMismatchException e) {
                attemptAgain(bucket, e);
                continue;
            }
            // The split owns offsets before stoppingOffset only. If the scanner consumed past
            // the split boundary, cap the tiered progress at stoppingOffset so the next split
            // still owns later data.
            long tieredLogEndOffset = Math.min(consumedUpToOffset, stoppingOffset);
            long tieredTimestamp;
            if (lastWrittenTimestamp >= 0) {
                tieredTimestamp = lastWrittenTimestamp;
            } else {
                LogOffsetAndTimestamp latest = currentTableTieredOffsetAndTimestamp.get(bucket);
                tieredTimestamp = latest != null ? latest.timestamp : UNKNOWN_BUCKET_TIMESTAMP;
            }
            currentTableTieredOffsetAndTimestamp.put(
                    bucket, new LogOffsetAndTimestamp(tieredLogEndOffset - 1, tieredTimestamp));

            PlannedRound round = plannedRounds.get(bucket);
            if (round != null) {
                for (long[] range : offsetsWithoutRecordsExtractor.apply(bucket)) {
                    round.readWithoutRecords(range[0], range[1]);
                }
                round.consumed(consumedUpToOffset, System.currentTimeMillis());
            }
            // The split owns offsets below stoppingOffset. If the scanner has not consumed up
            // to that exclusive bound yet, keep the split active.
            if (consumedUpToOffset < stoppingOffset) {
                continue;
            }
            TieringSplit currentTieringSplit = checkNotNull(currentTableSplitsByBucket.get(bucket));
            // the bound cut the round below the high watermark; the next round starts at once
            boolean capped = currentTieringSplit.asTieringLogSplit().isRoundCapped();
            RoundDeletesPreparation<WriteResult> deletes = null;
            TableBucketWriteResult<WriteResult> writeResult;
            if (round != null) {
                // an attempt read in part, or with a mismatching mask, commits nothing
                try {
                    String notReadWhole = round.notReadWhole();
                    if (notReadWhole != null) {
                        throw new RoundMaskMismatchException(
                                String.format(
                                        "The round of bucket %s was not read whole: %s.",
                                        bucket, notReadWhole));
                    }
                    checkNotNull(round.mask()).finish();
                    // the writer finds a key whose version the mask missed as it completes
                    writeResult =
                            completeLakeWriter(
                                    currentTieringSplit, stoppingOffset, tieredTimestamp, capped);
                } catch (RoundMaskMismatchException e) {
                    attemptAgain(bucket, e);
                    continue;
                }
                plannedRounds.remove(bucket);
                deletes = round.takeDeletes();
                round.release();
            } else {
                writeResult =
                        completeLakeWriter(
                                currentTieringSplit, stoppingOffset, tieredTimestamp, capped);
            }

            currentTableStoppingOffsets.remove(bucket);
            if (bucket.getPartitionId() != null || round != null) {
                unsubscribe(bucket);
            } else {
                // todo: should unsubscribe the log split if unsubscribe bucket for
                // un-partitioned table is supported
            }
            currentTableSplitsByBucket.remove(bucket);
            String currentSplitId = currentTieringSplit.splitId();
            splitsEnded = true;
            CompletableFuture<TableBucketWriteResult<WriteResult>> prepared =
                    prepare(writeResult, deletes);
            if (prepared.isDone()) {
                writeResults.put(bucket, prepared.join());
                finishedSplitIds.put(bucket, currentSplitId);
            } else {
                awaitDeletes(writeResult, currentSplitId, checkNotNull(deletes), prepared);
            }
            if (capped) {
                LOG.info(
                        "Finish tier bucket {} for table {}, split: {}, at the end the round's"
                                + " bound set; the next round tiers the rest.",
                        bucket,
                        currentTablePath,
                        currentSplitId);
            } else {
                LOG.info(
                        "Finish tier bucket {} for table {}, split: {}.",
                        bucket,
                        currentTablePath,
                        currentSplitId);
            }
        }

        if (splitsEnded) {
            mayFinishCurrentTable();
        }

        return new TableBucketWriteResultWithSplitIds(writeResults, finishedSplitIds);
    }

    /**
     * Handles row-based ScanRecord writing for the log path.
     *
     * @return the timestamp of the last written record, or -1 if no records were written
     */
    private long handleLogRecords(
            TableBucket bucket,
            List<ScanRecord> records,
            SupplierWithException<LakeWriter<?>, IOException> lakeWriterSupplier,
            long stoppingOffset)
            throws IOException {
        long lastWrittenTimestamp = UNKNOWN_BUCKET_TIMESTAMP;
        LakeWriter<?> lakeWriter = null;
        PlannedRound round = plannedRounds.get(bucket);
        RoundMask mask = round == null ? null : round.mask();
        long now = System.currentTimeMillis();
        for (ScanRecord record : records) {
            if (record.logOffset() < stoppingOffset) {
                if (round != null) {
                    round.read(record.logOffset(), now);
                }
                if (mask != null && !mask.pass(record.logOffset(), record.getChangeType())) {
                    // tiered all the same: the round's end covers it
                    lastWrittenTimestamp = record.timestamp();
                    if (record.getSizeInBytes() > 0) {
                        tieringMetrics.recordBytesRead(record.getSizeInBytes());
                    }
                    continue;
                }
                if (lakeWriter == null) {
                    lakeWriter = lakeWriterSupplier.get();
                }
                lakeWriter.write(record);
                lastWrittenTimestamp = record.timestamp();
                if (record.getSizeInBytes() > 0) {
                    tieringMetrics.recordBytesRead(record.getSizeInBytes());
                }
            }
        }
        return lastWrittenTimestamp;
    }

    /** A temp directory under one of the IO directories, or null for the JVM's. */
    @Nullable
    private File localTmpDir(String name) {
        return FileUtils.randomTmpDir(ioTmpDirs, name);
    }

    /**
     * Handles Arrow batch writing for the record batch path.
     *
     * @return the timestamp of the last written batch, or -1 if no batches were written
     */
    private long handleArrowBatchRecords(
            TableBucket bucket,
            List<ArrowBatchData> batches,
            SupplierWithException<LakeWriter<?>, IOException> lakeWriterSupplier,
            long stoppingOffset)
            throws IOException {
        SupportsRecordBatchWrite batchWriter = null;
        long lastWrittenTimestamp = UNKNOWN_BUCKET_TIMESTAMP;
        for (ArrowBatchData batch : batches) {
            long batchBaseOffset = batch.getBaseLogOffset();
            long batchRecordCount = batch.getRecordCount();
            long batchTimestamp = batch.getTimestamp();
            if (batchBaseOffset >= stoppingOffset) {
                batch.close();
                continue;
            }

            long writableRowCount = stoppingOffset - batchBaseOffset;
            int writableRows = (int) Math.min(batchRecordCount, writableRowCount);
            if (writableRows <= 0) {
                batch.close();
                continue;
            }

            if (batchWriter == null) {
                LakeWriter<?> lakeWriter = lakeWriterSupplier.get();
                if (!(lakeWriter instanceof SupportsRecordBatchWrite)) {
                    throw new IOException(
                            "LakeWriter does not support RecordBatch writes: "
                                    + lakeWriter.getClass().getName());
                }
                batchWriter = (SupportsRecordBatchWrite) lakeWriter;
            }

            ArrowBatchData batchToWrite = batch;
            if (writableRows < batchRecordCount) {
                batchToWrite = batch.truncateAndTransferOwnership(writableRows);
            }
            long batchSizeInBytes = batchToWrite.getSizeInBytes();
            try (ArrowRecordBatch arrowRecordBatch = new ArrowRecordBatch(batchToWrite)) {
                batchWriter.write(arrowRecordBatch);
            }
            if (batchSizeInBytes > 0) {
                tieringMetrics.recordBytesRead(batchSizeInBytes);
            }
            lastWrittenTimestamp = batchTimestamp;
        }
        return lastWrittenTimestamp;
    }

    /** Returns the bucket's lake writer, created on its first record. */
    private LakeWriter<WriteResult> getOrCreateLakeWriter(
            TableBucket bucket,
            @Nullable String partitionName,
            int splitIndex,
            long tieringRoundTimestamp)
            throws IOException {
        LakeWriter<WriteResult> lakeWriter = lakeWriters.get(bucket);
        if (lakeWriter == null) {
            Integer partitionBucketCount =
                    bucket.getPartitionId() != null
                            ? currentTablePartitionBucketCounts.get(bucket.getPartitionId())
                            : null;
            TableInfo tableInfo = currentTable.getTableInfo();
            TieringWriterInitContext context =
                    tableInfo.isDeletionVectorsEnabled()
                            ? new DeletionVectorTieringWriterInitContext(
                                    currentTablePath,
                                    bucket,
                                    partitionName,
                                    tableInfo,
                                    splitIndex,
                                    tieringRoundTimestamp,
                                    partitionBucketCount,
                                    ioTmpDirs,
                                    positionIndexDir(tableInfo),
                                    writerMemoryPool,
                                    roundSnapshotId(bucket))
                            : new TieringWriterInitContext(
                                    currentTablePath,
                                    bucket,
                                    partitionName,
                                    tableInfo,
                                    splitIndex,
                                    tieringRoundTimestamp,
                                    partitionBucketCount,
                                    ioTmpDirs);
            lakeWriter = lakeTieringFactory.createLakeWriter(context);
            lakeWriters.put(bucket, lakeWriter);
        }
        return lakeWriter;
    }

    /** The position index directory, resolved as the committer and the tablet servers do. */
    private FsPath positionIndexDir(TableInfo tableInfo) throws IOException {
        try {
            return PositionIndexStore.lakeTableDirOf(
                    tableInfo,
                    () -> FlussConfigUtils.getDefaultRemoteDataDir(connection.getConfiguration()));
        } catch (RuntimeException e) {
            throw new IOException(
                    String.format(
                            "Cannot resolve the position index directory of %s, so its lake"
                                    + " writers cannot be created.",
                            tableInfo.getTablePath()),
                    e);
        }
    }

    /** Completes the lake writer of a log split read up to {@code logEndOffset}. */
    private TableBucketWriteResult<WriteResult> completeLakeWriter(
            TieringSplit split, long logEndOffset, long maxTimestamp, boolean moreToTier)
            throws IOException {
        return completeLakeWriter(
                split.getTableBucket(),
                split.getPartitionName(),
                split.asTieringLogSplit().getStartingOffset(),
                logEndOffset,
                maxTimestamp,
                moreToTier);
    }

    private TableBucketWriteResult<WriteResult> completeLakeWriter(
            TableBucket bucket,
            @Nullable String partitionName,
            long logStartOffset,
            long logEndOffset,
            long maxTimestamp,
            boolean moreToTier)
            throws IOException {
        LakeWriter<WriteResult> lakeWriter = lakeWriters.remove(bucket);
        WriteResult writeResult = null;
        if (lakeWriter != null) {
            try {
                writeResult = lakeWriter.complete();
            } catch (Exception e) {
                // make sure the lake writer is always closed to release resources
                // when complete fails, otherwise resources like arrow buffers leak
                IOUtils.closeQuietly(lakeWriter, "lake writer for bucket " + bucket);
                throw e;
            }
            lakeWriter.close();
        }
        return new TableBucketWriteResult<>(
                currentTablePath,
                bucket,
                partitionName,
                writeResult,
                logStartOffset,
                logEndOffset,
                maxTimestamp,
                checkNotNull(currentTableNumberOfSplits),
                null,
                moreToTier,
                TieringSplit.UNKNOWN_TIERING_EPOCH);
    }

    private TableBucketWriteResultWithSplitIds forEmptySplits(Set<TieringSplit> emptySplits) {
        Map<TableBucket, TableBucketWriteResult<WriteResult>> writeResults = new HashMap<>();
        Map<TableBucket, String> finishedSplitIds = new HashMap<>();
        for (TieringSplit tieringSplit : emptySplits) {
            TableBucket tableBucket = tieringSplit.getTableBucket();
            finishedSplitIds.put(tableBucket, tieringSplit.splitId());
            writeResults.put(
                    tableBucket,
                    toTableBucketWriteResult(
                            tieringSplit.getTablePath(),
                            tableBucket,
                            tieringSplit.getPartitionName(),
                            null,
                            UNKNOWN_BUCKET_OFFSET,
                            UNKNOWN_BUCKET_TIMESTAMP,
                            tieringSplit.getNumberOfSplits()));
        }
        return new TableBucketWriteResultWithSplitIds(writeResults, finishedSplitIds);
    }

    private void mayFinishCurrentTable() throws IOException {
        // no any pending splits for the table, just finish the table
        if (currentTableSplitsByBucket.isEmpty()) {
            finishCurrentTable();
        }
    }

    private TableBucketWriteResultWithSplitIds finishCurrentSnapshotSplit() throws IOException {
        TableBucket tableBucket = currentSnapshotSplit.getTableBucket();
        long logEndOffset = currentSnapshotSplit.getLogOffsetOfSnapshot();
        String splitId = currentTableSplitsByBucket.remove(tableBucket).splitId();
        TableBucketWriteResult<WriteResult> writeResult =
                completeLakeWriter(
                        tableBucket,
                        currentSnapshotSplit.getPartitionName(),
                        TableBucketWriteResult.UNKNOWN_LOG_START_OFFSET,
                        logEndOffset,
                        UNKNOWN_BUCKET_TIMESTAMP,
                        false);
        LOG.info(
                "Finish tier bucket {} for table {}, split: {}.",
                tableBucket,
                currentTablePath,
                splitId);
        closeCurrentSnapshotSplit();
        mayFinishCurrentTable();
        return new TableBucketWriteResultWithSplitIds(
                Collections.singletonMap(tableBucket, writeResult),
                Collections.singletonMap(tableBucket, splitId));
    }

    private TableBucketWriteResultWithSplitIds forSnapshotSplitRecords(
            TableBucket bucket, CloseableIterator<RecordAndPos> recordIterator) throws IOException {
        LakeWriter<WriteResult> lakeWriter = null;
        while (recordIterator.hasNext()) {
            ScanRecord scanRecord = recordIterator.next().record();
            if (lakeWriter == null) {
                lakeWriter =
                        getOrCreateLakeWriter(
                                bucket,
                                checkNotNull(currentSnapshotSplit).getPartitionName(),
                                currentSnapshotSplit.getSplitIndex(),
                                currentSnapshotSplit.getTieringRoundTimestamp());
            }
            lakeWriter.write(scanRecord);
            if (scanRecord.getSizeInBytes() > 0) {
                tieringMetrics.recordBytesRead(scanRecord.getSizeInBytes());
            }
        }
        recordIterator.close();
        return emptyTableBucketWriteResultWithSplitIds();
    }

    private TableBucketWriteResultWithSplitIds emptyTableBucketWriteResultWithSplitIds() {
        return new TableBucketWriteResultWithSplitIds();
    }

    private void closeCurrentSnapshotSplit() throws IOException {
        try {
            currentSnapshotSplitReader.close();
        } catch (Exception e) {
            throw new IOException("Fail to close current snapshot split reader.", e);
        }
        currentSnapshotSplitReader = null;
        currentSnapshotSplit = null;
    }

    private void finishCurrentTable() throws IOException {
        // defensive cleanup: lake writers should have been completed and closed when
        // their splits finished, close any residual writers before closing the log
        // scanner since their resources may be allocated from the scanner
        closeAllLakeWriters();
        try {
            if (currentLogScanner != null) {
                currentLogScanner.close();
                currentLogScanner = null;
            }

            if (currentSnapshotSplitReader != null) {
                currentSnapshotSplitReader.close();
                currentSnapshotSplitReader = null;
            }

            if (currentTable != null) {
                currentTable.close();
                currentTable = null;
            }
        } catch (Exception e) {
            throw new IOException("Fail to finish current table.", e);
        }
        reachTieringMaxDurationTables.remove(currentTableId);
        nextOverdueRoundsCheckMs = 0;
        subscribedBuckets.clear();
        // before switch to a new table, mark all as empty or null
        currentTableId = null;
        currentTablePath = null;
        currentTableNumberOfSplits = null;
        currentTableUseRecordBatchPath = null;
        currentPendingSnapshotSplits.clear();
        currentTableStoppingOffsets.clear();
        currentTableTieredOffsetAndTimestamp.clear();
        currentTableSplitsByBucket.clear();
        currentTablePartitionBucketCounts.clear();
        releasePlannedRounds();
    }

    /**
     * Handle a table reach max tiering duration. This will mark the current table as reaching max
     * duration, and it will be force completed in the next fetch cycle.
     */
    public void handleTableReachTieringMaxDuration(long tableId) {
        LOG.info(
                "handleTableReachTieringMaxDuration, currentTableId: {}, pendingTieringSplits: {}",
                currentTableId,
                pendingTieringSplits);
        if ((currentTableId != null && currentTableId.equals(tableId))
                || pendingTieringSplits.containsKey(tableId)) {
            LOG.info("Table {} reach tiering max duration, will force to complete.", tableId);
            reachTieringMaxDurationTables.add(tableId);
        }
    }

    @Override
    public void wakeUp() {
        wokenUp.complete(null);
        // also called by the fetches of round deletes, while the reader may close the scanner
        LogScanner scanner = currentLogScanner;
        if (scanner != null) {
            scanner.wakeup();
        }
    }

    @Override
    public void close() throws Exception {
        // lake writers must be closed before the log scanner since their resources
        // (e.g. arrow buffers) may be allocated from the scanner;
        // the connection is owned and closed by TieringSourceReader
        List<AutoCloseable> closeables = new ArrayList<>(lakeWriters.values());
        closeables.add(currentSnapshotSplitReader);
        closeables.add(currentLogScanner);
        closeables.add(currentTable);

        // clear the fields to make close() idempotent
        lakeWriters.clear();
        releasePlannedRounds();
        if (maskFetchers != null) {
            maskFetchers.shutdownNow();
            maskFetchers = null;
        }
        for (AwaitingDeletes awaiting : awaitingDeletes.values()) {
            awaiting.deletes.cancel();
        }
        awaitingDeletes.clear();
        if (deletesFetchers != null) {
            deletesFetchers.shutdownNow();
            deletesFetchers = null;
        }
        if (deletesPreparers != null) {
            deletesPreparers.shutdownNow();
            deletesPreparers = null;
        }
        if (ownsPreparers) {
            closeables.add(preparers);
        }
        currentSnapshotSplitReader = null;
        currentLogScanner = null;
        currentTable = null;

        IOUtils.closeAll(closeables);
    }

    private void closeAllLakeWriters() {
        if (lakeWriters.isEmpty()) {
            return;
        }
        LOG.warn(
                "{} lake writer(s) of table {} are still in-flight, closing them.",
                lakeWriters.size(),
                currentTablePath);
        for (Map.Entry<TableBucket, LakeWriter<WriteResult>> entry : lakeWriters.entrySet()) {
            IOUtils.closeQuietly(entry.getValue(), "lake writer for bucket " + entry.getKey());
        }
        lakeWriters.clear();

        // don't need to close connection, will be closed by TieringSourceReader
    }

    /**
     * Re-indexes the rewritten lake files of one bucket. A failure, or a dropped table, ends the
     * split with a result that fails only its table's held round.
     */
    @SuppressWarnings("unchecked")
    private TableBucketWriteResultWithSplitIds processRowPosSplit(TieringRowPosSplit rowPosSplit)
            throws IOException {
        TableInfo rowPosTableInfo;
        try (Table table = connection.getTable(rowPosSplit.getTablePath())) {
            rowPosTableInfo = table.getTableInfo();
        } catch (Exception e) {
            if (isDropped(rowPosSplit)) {
                return droppedTableResult(rowPosSplit);
            }
            return failedResult(
                    rowPosSplit,
                    new IOException(
                            "Failed to load table info for " + rowPosSplit.getTablePath(), e));
        }
        if (rowPosTableInfo.getTableId() != rowPosSplit.getTableBucket().getTableId()) {
            return droppedTableResult(rowPosSplit);
        }
        try {
            // the lake table may live under a custom lake table path
            LakeSource<?> lakeSource =
                    DeletionVectorCapabilities.tiering(
                                    lakeTieringFactory, rowPosSplit.getTablePath())
                            .createLakeSource(rowPosTableInfo.getLakeTablePath());
            return processRowPosSplitInternal(
                    rowPosSplit, (LakeSource<LakeSplit>) lakeSource, rowPosTableInfo);
        } catch (IOException | RuntimeException e) {
            // Dropping the table may drop its lake table too, while its files are read.
            if (isDropped(rowPosSplit)) {
                return droppedTableResult(rowPosSplit);
            }
            if (e instanceof InterruptedIOException || Thread.currentThread().isInterrupted()) {
                throw e; // the reader is closing
            }
            return failedResult(rowPosSplit, e);
        }
    }

    /**
     * A failed re-index result, which fails only the held round of the split's table. Failing the
     * reader would fail every table's round, and again on every retry if the data is at fault.
     */
    private TableBucketWriteResultWithSplitIds failedResult(
            TieringRowPosSplit rowPosSplit, Exception cause) {
        LOG.warn(
                "Re-index split {} of table {} failed; the round of the table fails.",
                rowPosSplit.splitId(),
                rowPosSplit.getTablePath(),
                cause);
        TableBucketWriteResult<WriteResult> result =
                new TableBucketWriteResult<>(
                        rowPosSplit.getTablePath(),
                        rowPosSplit.getTableBucket(),
                        rowPosSplit.getPartitionName(),
                        null,
                        -1,
                        -1,
                        rowPosSplit.getNumberOfSplits(),
                        RowPosResult.failed(
                                rowPosSplit.getChangeId(),
                                rowPosSplit.getSplit(),
                                ExceptionUtils.stringifyException(cause)));
        return new TableBucketWriteResultWithSplitIds(
                Collections.singletonMap(rowPosSplit.getTableBucket(), result),
                Collections.singletonMap(rowPosSplit.getTableBucket(), rowPosSplit.splitId()));
    }

    /** Whether the split's table was dropped, or dropped and created again under its path. */
    private boolean isDropped(TieringSplit split) {
        try {
            // the admin is a shared per-connection instance, so it must not be closed here
            TableInfo tableInfo = connection.getAdmin().getTableInfo(split.getTablePath()).get();
            return tableInfo.getTableId() != split.getTableBucket().getTableId();
        } catch (Exception e) {
            return ExceptionUtils.findThrowable(e, TableNotExistException.class).isPresent();
        }
    }

    /** An empty re-index result: the held round fails on the dropped table, not the job. */
    private TableBucketWriteResultWithSplitIds droppedTableResult(TieringRowPosSplit rowPosSplit) {
        LOG.info(
                "Table {} (id {}) was dropped; its re-index split {} ends without indexing.",
                rowPosSplit.getTablePath(),
                rowPosSplit.getTableBucket().getTableId(),
                rowPosSplit.splitId());
        TableBucketWriteResult<WriteResult> result =
                new TableBucketWriteResult<>(
                        rowPosSplit.getTablePath(),
                        rowPosSplit.getTableBucket(),
                        rowPosSplit.getPartitionName(),
                        null,
                        -1,
                        -1,
                        rowPosSplit.getNumberOfSplits(),
                        new RowPosResult(
                                rowPosSplit.getChangeId(),
                                rowPosSplit.getSplit(),
                                Collections.emptyMap(),
                                Collections.emptyList()));
        return new TableBucketWriteResultWithSplitIds(
                Collections.singletonMap(rowPosSplit.getTableBucket(), result),
                Collections.singletonMap(rowPosSplit.getTableBucket(), rowPosSplit.splitId()));
    }

    /**
     * Indexes the live rows of the bucket's rewritten files by encoded primary key, as tablet
     * servers look keys up, and writes the bucket's index part.
     */
    private <Split extends LakeSplit> TableBucketWriteResultWithSplitIds processRowPosSplitInternal(
            TieringRowPosSplit rowPosSplit, LakeSource<Split> lakeSource, TableInfo tableInfo)
            throws IOException {
        long t0 = System.currentTimeMillis();
        RowType rowType = tableInfo.getRowType();
        List<String> pkNames = tableInfo.getPhysicalPrimaryKeys();
        int[] pkIndexes = new int[pkNames.size()];
        int[][] projection = new int[pkNames.size()][];
        for (int i = 0; i < pkNames.size(); i++) {
            pkIndexes[i] = rowType.getFieldIndex(pkNames.get(i));
            projection[i] = new int[] {pkIndexes[i]};
        }
        lakeSource.withProject(projection);
        KeyEncoder keyEncoder =
                KeyEncoder.ofPrimaryKeyEncoder(
                        rowType.project(pkIndexes),
                        pkNames,
                        tableInfo.getTableConfig(),
                        tableInfo.isDefaultBucketKey());

        SimpleVersionedSerializer<Split> splitSerializer = lakeSource.getSplitSerializer();
        int[] fileIds = rowPosSplit.getFileIds();
        PositionIndexStore.ReindexPlan plan =
                PositionIndexStore.readReindexPlan(rowPosSplit.getPlanReference());
        if (plan.lakeSplits.size() != fileIds.length) {
            throw new IOException(
                    String.format(
                            "The re-index plan %s has %d files, but the split has %d file ids.",
                            rowPosSplit.getPlanReference(),
                            plan.lakeSplits.size(),
                            fileIds.length));
        }
        Map<Integer, String> newFileDictEntries = new HashMap<>();
        File localTmpDir = localTmpDir("dv-reindex");
        PositionIndexStore.BucketPart part;
        long rows;
        // spills since a bucket may not fit in the heap; two live rows of one key fail the split,
        // since picking one would leave the other unmasked
        try (SpillingPositionSorter entries =
                new SpillingPositionSorter(
                        localTmpDir,
                        SpillingPositionSorter.DEFAULT_MAX_BUFFERED,
                        (key, first, second) ->
                                new IllegalStateException(
                                        String.format(
                                                "DV re-index of %s bucket %s: two live rows of one"
                                                        + " key, in %s at %d and in %s at %d.",
                                                rowPosSplit.getTablePath(),
                                                rowPosSplit.getTableBucket(),
                                                newFileDictEntries.get(first.fileId()),
                                                first.rowPosition(),
                                                newFileDictEntries.get(second.fileId()),
                                                second.rowPosition())))) {
            for (int idx = 0; idx < fileIds.length; idx++) {
                Split lakeSplit =
                        splitSerializer.deserialize(
                                plan.splitSerializerVersion, plan.lakeSplits.get(idx));
                int fileId = fileIds[idx];
                newFileDictEntries.put(fileId, DeletionVectorCapabilities.onlyFileName(lakeSplit));
                try (CloseableIterator<RowWithPosResult> iter =
                        RecordReaders.readWithPos(lakeSource.createRecordReader(() -> lakeSplit))) {
                    while (iter.hasNext()) {
                        RowWithPosResult rwp = iter.next();
                        byte[] key = keyEncoder.encodeKey(rwp.getRow());
                        entries.add(
                                Arrays.copyOf(key, key.length), new FilePos(fileId, rwp.getPos()));
                    }
                }
            }
            rows = entries.size();
            // the committer commits and registers this part with the other buckets'
            part =
                    PositionIndexStore.forTable(
                                    new FsPath(rowPosSplit.getRemoteUploadBasePath()), localTmpDir)
                            .writeBucket(
                                    rowPosSplit.getChangeId(),
                                    rowPosSplit.getTableBucket(),
                                    entries.sorted());
        }
        List<RowPosResult.SstMeta> resultMetas = new ArrayList<>();
        for (RowPosSstIndex.SstFileEntry f : part.files) {
            resultMetas.add(new RowPosResult.SstMeta(f.getFileName(), f.getFileSize()));
        }
        LOG.info(
                "DV re-index of {} bucket {}: {} files, {} live rows in {} ms.",
                rowPosSplit.getTablePath(),
                rowPosSplit.getTableBucket(),
                fileIds.length,
                rows,
                System.currentTimeMillis() - t0);
        TableBucketWriteResult<WriteResult> result =
                new TableBucketWriteResult<>(
                        rowPosSplit.getTablePath(),
                        rowPosSplit.getTableBucket(),
                        rowPosSplit.getPartitionName(),
                        null,
                        -1,
                        -1,
                        rowPosSplit.getNumberOfSplits(),
                        new RowPosResult(
                                rowPosSplit.getChangeId(),
                                rowPosSplit.getSplit(),
                                newFileDictEntries,
                                resultMetas));
        return new TableBucketWriteResultWithSplitIds(
                Collections.singletonMap(rowPosSplit.getTableBucket(), result),
                Collections.singletonMap(rowPosSplit.getTableBucket(), rowPosSplit.splitId()));
    }

    private void subscribeLog(TieringLogSplit logSplit) {
        // assign bucket offset dynamically
        TableBucket tableBucket = logSplit.getTableBucket();
        long stoppingOffset = logSplit.getStoppingOffset();
        long startingOffset = logSplit.getStartingOffset();
        if (startingOffset >= stoppingOffset || stoppingOffset <= 0) {
            currentEmptySplits.add(logSplit);
            return;
        } else {
            currentTableStoppingOffsets.put(tableBucket, stoppingOffset);
        }
        mayCreateLogScanner();
        if (logSplit.isPlannedRound()) {
            PlannedRound round = new PlannedRound(logSplit, System.currentTimeMillis());
            // the bucket is subscribed once its round's mask came
            plannedRounds.put(tableBucket, round);
            return;
        }
        subscribe(tableBucket, startingOffset);
        LOG.info(
                "Subscribe to read log for split {} from starting offset {} to end offset {}.",
                logSplit.splitId(),
                startingOffset,
                stoppingOffset);
    }

    /**
     * Starts the mask fetches that fit in the masks' memory and subscribes the rounds whose masks
     * came. A fetch that failed for now is started again, unless past the time limit; any other
     * failure fails the reader. Returns the rounds of a dropped table or partition.
     */
    private Map<TableBucket, String> subscribeRoundsWithMasks() throws IOException {
        long maskBytes = 0;
        for (PlannedRound round : plannedRounds.values()) {
            maskBytes += round.maskBytes();
        }
        Map<TableBucket, String> gone = new HashMap<>();
        for (PlannedRound round : plannedRounds.values()) {
            if (round.subscribed()) {
                continue;
            }
            if (round.waitsToFetch()) {
                // a mask that does not fit waits for the rounds before it to end; one always fits
                long maxBytes = PlannedRound.maxMaskBytes(round.split());
                if (maskBytes > 0 && maskBytes + maxBytes > maskMemory) {
                    continue;
                }
                maskBytes += maxBytes;
                round.startFetch(fetchRoundMask(round.split()), System.currentTimeMillis());
            }
            Throwable failure = round.failure();
            if (failure != null) {
                TieringLogSplit split = round.split();
                if (bucketGone(failure) && bucketGone(split)) {
                    gone.put(
                            split.getTableBucket(),
                            "its table or partition was dropped: " + failure.getMessage());
                    continue;
                }
                if (!transientFailure(failure) && !bucketGone(failure)) {
                    throw new IOException(
                            String.format(
                                    "Failed to get the log mask of the round of bucket %s up to"
                                            + " offset %d.",
                                    split.getTableBucket(), split.getStoppingOffset()),
                            failure);
                }
                if (!reachTieringMaxDurationTables.contains(currentTableId)) {
                    LOG.info(
                            "The log mask of the round of bucket {} up to offset {} is fetched"
                                    + " again: {}",
                            split.getTableBucket(),
                            split.getStoppingOffset(),
                            failure.getMessage());
                    round.fetchAgain(fetchRoundMask(split));
                }
                continue;
            }
            subscribeRoundWithMask(round);
        }
        return gone;
    }

    /** Ends planned rounds of the current table without writing, for the given reasons. */
    private RecordsWithSplitIds<TableBucketWriteResult<WriteResult>> endRoundsWithoutWriting(
            Map<TableBucket, String> rounds) throws IOException {
        Map<TableBucket, TableBucketWriteResult<WriteResult>> writeResults = new HashMap<>();
        Map<TableBucket, String> finishedSplitIds = new HashMap<>();
        for (Map.Entry<TableBucket, String> e : rounds.entrySet()) {
            TieringSplit split = checkNotNull(currentTableSplitsByBucket.remove(e.getKey()));
            writeResults.put(
                    e.getKey(), endRoundWithoutWriting(split.asTieringLogSplit(), e.getValue()));
            finishedSplitIds.put(e.getKey(), split.splitId());
        }
        mayFinishCurrentTable();
        return new TableBucketWriteResultWithSplitIds(writeResults, finishedSplitIds);
    }

    private void subscribeRoundWithMask(PlannedRound round) throws IOException {
        TieringLogSplit split = round.split();
        try {
            if (!round.tryTakeMask(System.currentTimeMillis())) {
                return;
            }
        } catch (RoundMaskMismatchException e) {
            attemptAgain(split.getTableBucket(), e);
            return;
        }
        round.subscribed(true);
        subscribe(split.getTableBucket(), split.getStartingOffset());
        // the round's deletes depend on its snapshot and offsets only, not on its attempt; on the
        // empty lake it deletes nothing
        if (!round.deletesFetchStarted() && split.getRoundSnapshotId() > 0) {
            round.startDeletes(startDeletes(split));
        }
        RoundMask mask = checkNotNull(round.mask());
        LOG.info(
                "Subscribe to read log for split {} from starting offset {} to end offset {},"
                        + " through its leader's log mask of {} offsets in {} bytes.",
                split.splitId(),
                split.getStartingOffset(),
                split.getStoppingOffset(),
                mask.maskedOffsets(),
                mask.bytes());
    }

    /** Whether the split's table or partition was dropped, as the admin confirms. */
    private boolean bucketGone(TieringLogSplit split) {
        if (isDropped(split)) {
            return true;
        }
        Long partitionId = split.getTableBucket().getPartitionId();
        if (partitionId == null) {
            return false;
        }
        try {
            for (PartitionInfo partition :
                    connection.getAdmin().listPartitionInfos(split.getTablePath()).get()) {
                if (partition.getPartitionId() == partitionId) {
                    return false;
                }
            }
            return true;
        } catch (Exception e) {
            return ExceptionUtils.findThrowable(e, TableNotExistException.class).isPresent();
        }
    }

    /** Whether a mask fetch failed as the bucket's table or partition is gone. */
    private static boolean bucketGone(Throwable failure) {
        return ExceptionUtils.findThrowable(failure, PartitionNotExistException.class).isPresent()
                || ExceptionUtils.findThrowable(failure, TableNotExistException.class).isPresent()
                || ExceptionUtils.findThrowable(failure, UnknownTableOrBucketException.class)
                        .isPresent();
    }

    /** Whether a mask fetch failed only for now: the leader moved or was not ready long enough. */
    private static boolean transientFailure(Throwable failure) {
        return DvRequestRetries.isLeaderUnavailable(failure)
                || DvRequestRetries.isNotReady(failure);
    }

    /** Stops reading the bucket, if the log scanner reads it. */
    private void unsubscribe(TableBucket tableBucket) {
        if (!subscribedBuckets.remove(tableBucket)) {
            return;
        }
        Long partitionId = tableBucket.getPartitionId();
        if (partitionId != null) {
            checkNotNull(currentLogScanner).unsubscribe(partitionId, tableBucket.getBucket());
        } else {
            checkNotNull(currentLogScanner).unsubscribe(tableBucket.getBucket());
        }
    }

    private void subscribe(TableBucket tableBucket, long startingOffset) {
        Long partitionId = tableBucket.getPartitionId();
        int bucket = tableBucket.getBucket();
        checkNotNull(currentLogScanner, "current log scanner shouldn't be null.");
        subscribedBuckets.add(tableBucket);
        if (partitionId != null) {
            currentLogScanner.subscribe(partitionId, bucket, startingOffset);
        } else {
            // If no partition id, subscribe by bucket only.
            currentLogScanner.subscribe(bucket, startingOffset);
        }
    }

    /** Round requests of the table, waiting at most the client's request timeout for an answer. */
    private DvRoundRequests roundRequests(TablePath tablePath) {
        return new DvRoundRequests(
                connection.getAdmin(),
                tablePath,
                Thread::sleep,
                connection.getConfiguration().get(ConfigOptions.CLIENT_REQUEST_TIMEOUT).toMillis());
    }

    /** Fetches a planned round's log mask from its leader in the background. */
    @VisibleForTesting
    protected CompletableFuture<RoundMask.Fetched> fetchRoundMask(TieringLogSplit split) {
        DvRoundRequests requests = roundRequests(split.getTablePath());
        TableBucket tb = split.getTableBucket();
        long snapshotId = split.getRoundSnapshotId();
        long end = split.getStoppingOffset();
        CompletableFuture<RoundMask.Fetched> fetched = new CompletableFuture<>();
        if (maskFetchers == null) {
            ThreadPoolExecutor fetchers =
                    new ThreadPoolExecutor(
                            MASK_FETCH_THREADS,
                            MASK_FETCH_THREADS,
                            1,
                            TimeUnit.MINUTES,
                            new LinkedBlockingQueue<>(),
                            new ExecutorThreadFactory("fluss-tiering-round-masks"));
            fetchers.allowCoreThreadTimeOut(true);
            maskFetchers = fetchers;
        }
        maskFetchers.execute(
                () -> {
                    try {
                        fetched.complete(
                                RoundMask.fetch(
                                        (from, waitMs) ->
                                                requests.fetchMask(
                                                        tb, snapshotId, from, end, waitMs),
                                        split,
                                        DvRoundRequests.MAX_NOT_READY_WAIT_MS));
                    } catch (Throwable t) {
                        fetched.completeExceptionally(t);
                    }
                });
        return fetched;
    }

    /**
     * Waits up to a poll for a mask fetch; past the time limit, or with no fetch running, up to the
     * next overdue rounds check.
     */
    private void waitForAMask() throws IOException {
        List<CompletableFuture<?>> fetches = new ArrayList<>();
        for (PlannedRound round : plannedRounds.values()) {
            CompletableFuture<?> fetch = round.fetch();
            if (!round.subscribed() && fetch != null && !fetch.isDone()) {
                fetches.add(fetch);
            }
        }
        if (fetches.isEmpty() || reachTieringMaxDurationTables.contains(currentTableId)) {
            awaitAny(fetches, Math.min(pollTimeout.toMillis(), OVERDUE_ROUNDS_CHECK_INTERVAL_MS));
        } else {
            awaitAny(fetches);
        }
    }

    /**
     * Waits up to a poll, or the first deletes deadline, for one of {@code fetches} or the awaited
     * deletes.
     */
    private void awaitAny(List<CompletableFuture<?>> fetches) throws IOException {
        awaitAny(fetches, pollTimeout.toMillis());
    }

    private void awaitAny(List<CompletableFuture<?>> fetches, long maxWaitMs) throws IOException {
        CompletableFuture<Void> woken = wokenUp;
        List<CompletableFuture<?>> awaited = new ArrayList<>(fetches);
        awaited.add(woken);
        for (AwaitingDeletes awaiting : awaitingDeletes.values()) {
            awaited.add(awaiting.prepared);
        }
        long waitMs = Math.min(maxWaitMs, untilFirstDeletesDeadlineMs());
        try {
            CompletableFuture.anyOf(awaited.toArray(new CompletableFuture<?>[0]))
                    .get(waitMs, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted while waiting for a round's leader", e);
        } catch (ExecutionException | CancellationException | TimeoutException e) {
            // the next fetch looks at the masks and deletes again
        }
        if (woken.isDone()) {
            wokenUp = new CompletableFuture<>();
        }
    }

    /** The poll's timeout, cut to when the first write result waiting for deletes goes on. */
    private Duration nextPollTimeout() {
        long untilMs = untilFirstDeletesDeadlineMs();
        return untilMs < pollTimeout.toMillis() ? Duration.ofMillis(untilMs) : pollTimeout;
    }

    /** How long until the first write result waiting for its deletes stops waiting. */
    private long untilFirstDeletesDeadlineMs() {
        long untilMs = Long.MAX_VALUE;
        long now = System.currentTimeMillis();
        for (AwaitingDeletes awaiting : awaitingDeletes.values()) {
            untilMs = Math.min(untilMs, Math.max(0, awaiting.deadlineMs - now));
        }
        return untilMs;
    }

    /**
     * Starts preparing a planned round's delete files in the background while the round is read. A
     * preparation that cannot start fails the round once its writer completes.
     */
    private RoundDeletesPreparation<WriteResult> startDeletes(TieringLogSplit split) {
        TableBucket bucket = split.getTableBucket();
        DeletionVectorPreparer.Preparation<WriteResult> preparation;
        try {
            preparation =
                    preparer()
                            .start(
                                    bucket,
                                    split.getRoundSnapshotId(),
                                    split.getStartingOffset(),
                                    split.getStoppingOffset());
        } catch (Exception e) {
            return RoundDeletesPreparation.failed(bucket, e, deletesMemory);
        }
        return RoundDeletesPreparation.start(
                split,
                preparation,
                roundDeletesFetcher(split.getTablePath()),
                deletesMemory,
                deletesFetchers());
    }

    /** Fetches round deletes, waiting for a leader that is not ready up to the deletes timeout. */
    @VisibleForTesting
    protected DvRoundRequests.Fetcher roundDeletesFetcher(TablePath tablePath) {
        DvRoundRequests requests = roundRequests(tablePath);
        return (tb, snapshotId, from, end) ->
                requests.fetch(tb, snapshotId, from, end, deletesTimeoutMs);
    }

    /** How long a round's write result waits for its delete files once its writer completed. */
    @VisibleForTesting
    void setDeletesTimeout(long timeoutMs) {
        this.deletesTimeoutMs = timeoutMs;
    }

    /** The preparer of the delete files of the current table's rounds. */
    @SuppressWarnings("unchecked")
    private DeletionVectorPreparer<WriteResult> preparer() throws IOException {
        TableInfo tableInfo = checkNotNull(currentTable).getTableInfo();
        DeletionVectorPreparer<WriteResult> preparer = preparers.get(tableInfo.getTableId());
        if (preparer == null) {
            preparer =
                    (DeletionVectorPreparer<WriteResult>)
                            DeletionVectorCapabilities.tiering(
                                            lakeTieringFactory, tableInfo.getTablePath())
                                    .createDeletionVectorPreparer(tableInfo);
            preparers.put(tableInfo.getTableId(), preparer);
        }
        return preparer;
    }

    /**
     * The write result with its delete files once prepared. A failed preparation marks the result
     * failed, so the committer fails the round and deletes its files.
     */
    private CompletableFuture<TableBucketWriteResult<WriteResult>> prepare(
            TableBucketWriteResult<WriteResult> writeResult,
            @Nullable RoundDeletesPreparation<WriteResult> deletes) {
        if (deletes == null) {
            return CompletableFuture.completedFuture(writeResult);
        }
        if (writeResult.writeResult() == null) {
            // the round wrote nothing, so it commits nothing of the bucket
            deletes.cancel();
            return CompletableFuture.completedFuture(writeResult);
        }
        return deletes.finish(writeResult.writeResult(), deletesPreparers())
                .handle(
                        (prepared, failure) -> {
                            if (failure == null) {
                                return writeResult.withWriteResult(prepared);
                            }
                            // a late round was failed already when its preparation was canceled
                            return deletes.canceled()
                                    ? writeResult.withPreparationFailure(
                                            "canceled", PreparationFailureKind.RETRIABLE)
                                    : preparationFailed(
                                            writeResult,
                                            ExceptionUtils.stripCompletionException(failure));
                        });
    }

    /** Marks the write result of a round whose delete files could not be prepared. */
    private TableBucketWriteResult<WriteResult> preparationFailed(
            TableBucketWriteResult<WriteResult> writeResult, Throwable failure) {
        tieringMetrics.dvRoundPreparationFailed();
        Optional<LakeTableTieringStoppedException> stop =
                ExceptionUtils.findThrowable(failure, LakeTableTieringStoppedException.class);
        PreparationFailureKind kind;
        if (stop.isPresent()) {
            kind = PreparationFailureKind.STOPS_TIERING;
        } else if (failure instanceof CompactionJoinMismatchException) {
            tieringMetrics.dvCompactionJoinMismatch();
            kind = PreparationFailureKind.COMPACTION_JOIN_MISMATCH;
        } else {
            kind = PreparationFailureKind.RETRIABLE;
        }
        LOG.warn(
                "Could not prepare the delete files of the round of bucket {} of {} up to offset"
                        + " {}: {} The table's round fails and is tiered again.",
                writeResult.tableBucket(),
                writeResult.tablePath(),
                writeResult.logEndOffset(),
                failure.toString());
        // a stop keeps its own message, which names the table, the snapshot and the cause
        return writeResult.withPreparationFailure(
                stop.isPresent() ? stop.get().getMessage() : failure.toString(), kind);
    }

    /** The threads that fetch the deletes of planned rounds. */
    private ExecutorService deletesFetchers() {
        if (deletesFetchers == null) {
            deletesFetchers = executor(DELETES_FETCH_THREADS, "fluss-tiering-round-deletes");
        }
        return deletesFetchers;
    }

    /** The threads that write the delete files of planned rounds. */
    private ExecutorService deletesPreparers() {
        if (deletesPreparers == null) {
            deletesPreparers = executor(DELETES_PREPARE_THREADS, "fluss-tiering-delete-files");
        }
        return deletesPreparers;
    }

    private static ExecutorService executor(int threads, String name) {
        ThreadPoolExecutor executor =
                new ThreadPoolExecutor(
                        threads,
                        threads,
                        1,
                        TimeUnit.MINUTES,
                        new LinkedBlockingQueue<>(),
                        new ExecutorThreadFactory(name));
        executor.allowCoreThreadTimeOut(true);
        return executor;
    }

    /** Holds a completed round's write result, and its split, until its delete files are ready. */
    private void awaitDeletes(
            TableBucketWriteResult<WriteResult> writeResult,
            String splitId,
            RoundDeletesPreparation<WriteResult> deletes,
            CompletableFuture<TableBucketWriteResult<WriteResult>> prepared) {
        long now = System.currentTimeMillis();
        AwaitingDeletes replaced =
                awaitingDeletes.put(
                        writeResult.tableBucket(),
                        new AwaitingDeletes(
                                writeResult,
                                splitId,
                                deletes,
                                prepared,
                                now,
                                now + deletesTimeoutMs));
        checkState(
                replaced == null,
                "The write result of split %s waits for its delete files already.",
                replaced == null ? null : replaced.splitId);
        // a poll that waits for records returns once the delete files are prepared
        prepared.whenComplete((done, failure) -> wakeUp());
    }

    /** The write results done waiting for their delete files, late ones failed; null if none. */
    @Nullable
    private TableBucketWriteResultWithSplitIds resultsDoneWaitingForDeletes() {
        if (awaitingDeletes.isEmpty()) {
            return null;
        }
        Map<TableBucket, TableBucketWriteResult<WriteResult>> writeResults = new HashMap<>();
        Map<TableBucket, String> finishedSplitIds = new HashMap<>();
        long now = System.currentTimeMillis();
        Iterator<AwaitingDeletes> it = awaitingDeletes.values().iterator();
        while (it.hasNext()) {
            AwaitingDeletes awaiting = it.next();
            if (!awaiting.prepared.isDone() && now < awaiting.deadlineMs) {
                continue;
            }
            it.remove();
            TableBucket bucket = awaiting.writeResult.tableBucket();
            if (awaiting.prepared.isDone()) {
                LOG.info(
                        "The write result of the round of bucket {} waited {} ms for its delete"
                                + " files.",
                        bucket,
                        now - awaiting.sinceMs);
                writeResults.put(bucket, awaiting.prepared.join());
            } else {
                // late: what the preparation writes is deleted
                awaiting.deletes.cancel();
                writeResults.put(
                        bucket,
                        preparationFailed(
                                awaiting.writeResult,
                                new TimeoutException(
                                        String.format(
                                                "The delete files were not prepared within %d ms.",
                                                deletesTimeoutMs))));
            }
            finishedSplitIds.put(bucket, awaiting.splitId);
        }
        return writeResults.isEmpty()
                ? null
                : new TableBucketWriteResultWithSplitIds(writeResults, finishedSplitIds);
    }

    /**
     * The lake snapshot the bucket's planned round is tiered on, or -1. Also -1 for a round from
     * offset 0: files under its partition name there belong to an earlier partition of that name.
     */
    private long roundSnapshotId(TableBucket bucket) {
        PlannedRound round = plannedRounds.get(bucket);
        return round == null || round.split().getStartingOffset() == 0
                ? -1L
                : round.split().getRoundSnapshotId();
    }

    /**
     * Drops a mismatched attempt of a planned round with its files, and reads the round again from
     * its start with a new mask; fails the reader after {@link #MAX_ROUND_ATTEMPTS} attempts.
     */
    private void attemptAgain(TableBucket bucket, RoundMaskMismatchException mismatch)
            throws IOException {
        PlannedRound round = checkNotNull(plannedRounds.get(bucket));
        TieringLogSplit split = round.split();
        tieringMetrics.dvRoundMaskMismatch(split.getTablePath(), split.getPartitionName(), bucket);
        IOUtils.closeQuietly(lakeWriters.remove(bucket), "lake writer for bucket " + bucket);
        currentTableTieredOffsetAndTimestamp.remove(bucket);
        unsubscribe(bucket);
        if (round.attempt() >= MAX_ROUND_ATTEMPTS) {
            throw new IOException(
                    String.format(
                            "The round of bucket %s of %s from offset %d to %d on lake snapshot %d"
                                    + " did not match its leader's log mask in %d attempts; nothing"
                                    + " of it is committed. The last mismatch: %s",
                            bucket,
                            split.getTablePath(),
                            split.getStartingOffset(),
                            split.getStoppingOffset(),
                            split.getRoundSnapshotId(),
                            round.attempt(),
                            mismatch.getMessage()),
                    mismatch);
        }
        int attempt = round.attemptAgain(System.currentTimeMillis());
        LOG.warn(
                "{} The round of bucket {} of {} up to offset {} is read again from offset {} with"
                        + " its mask fetched again, attempt {} of {}; nothing of the attempt"
                        + " before is committed.",
                mismatch.getMessage(),
                bucket,
                split.getTablePath(),
                split.getStoppingOffset(),
                split.getStartingOffset(),
                attempt,
                MAX_ROUND_ATTEMPTS);
    }

    /** Ends the planned rounds of the current table, returning the memory of their masks. */
    private void releasePlannedRounds() {
        for (PlannedRound round : plannedRounds.values()) {
            round.release();
        }
        plannedRounds.clear();
    }

    private TableBucketWriteResult<WriteResult> toTableBucketWriteResult(
            TablePath tablePath,
            TableBucket tableBucket,
            @Nullable String partitionName,
            @Nullable WriteResult writeResult,
            long endLogOffset,
            long maxTimestamp,
            int numberOfSplits) {
        return new TableBucketWriteResult<>(
                tablePath,
                tableBucket,
                partitionName,
                writeResult,
                endLogOffset,
                maxTimestamp,
                numberOfSplits);
    }

    private class TableBucketWriteResultWithSplitIds
            implements RecordsWithSplitIds<TableBucketWriteResult<WriteResult>> {

        private final Iterator<TableBucket> bucketIterator;

        private final Map<TableBucket, TableBucketWriteResult<WriteResult>> bucketWriteResults;
        private final Map<TableBucket, String> bucketSplits;

        @Nullable private TableBucketWriteResult<WriteResult> writeResultForCurrentSplit;

        public TableBucketWriteResultWithSplitIds() {
            this(Collections.emptyMap(), Collections.emptyMap());
        }

        public TableBucketWriteResultWithSplitIds(
                Map<TableBucket, TableBucketWriteResult<WriteResult>> bucketWriteResults,
                Map<TableBucket, String> bucketSplits) {
            this.bucketIterator = bucketWriteResults.keySet().iterator();
            this.bucketWriteResults = bucketWriteResults;
            this.bucketSplits = bucketSplits;
        }

        @Nullable
        @Override
        public String nextSplit() {
            if (bucketIterator.hasNext()) {
                TableBucket currentBucket = bucketIterator.next();
                writeResultForCurrentSplit = bucketWriteResults.get(currentBucket);
                return bucketSplits.get(currentBucket);
            } else {
                writeResultForCurrentSplit = null;
                return null;
            }
        }

        @Nullable
        @Override
        public TableBucketWriteResult<WriteResult> nextRecordFromSplit() {
            if (writeResultForCurrentSplit != null) {
                TableBucketWriteResult<WriteResult> bucketWriteResult = writeResultForCurrentSplit;
                writeResultForCurrentSplit = null;
                return bucketWriteResult;
            } else {
                return null;
            }
        }

        @Override
        public Set<String> finishedSplits() {
            return new HashSet<>(bucketSplits.values());
        }
    }

    /**
     * Callback interface for processing records within a single bucket. Encapsulates the
     * differences in write strategy between the row-based (ScanRecord) and Arrow batch
     * (ArrowBatchData) paths.
     *
     * @param <R> the record type (ScanRecord or ArrowBatchData)
     */
    @FunctionalInterface
    private interface BucketRecordsHandler<R> {

        /**
         * Processes the records for a bucket and writes them to the lake.
         *
         * @param bucket the bucket
         * @param records the records for this bucket
         * @param lakeWriterSupplier supplier for lazily creating the lake writer
         * @param stoppingOffset the stopping offset for this bucket
         * @return the timestamp of the last written record, or -1 if no records were written
         * @throws IOException if an I/O error occurs during writing
         */
        long handleRecords(
                TableBucket bucket,
                List<R> records,
                SupplierWithException<LakeWriter<?>, IOException> lakeWriterSupplier,
                long stoppingOffset)
                throws IOException;
    }

    private static boolean checkUnshadedArrowAvailable(ClassLoader classLoader) {
        try {
            Class.forName("org.apache.arrow.vector.VectorSchemaRoot", false, classLoader);
            return true;
        } catch (ClassNotFoundException e) {
            return false;
        }
    }

    /** The write result of a round whose writer completed, waiting for its delete files. */
    private final class AwaitingDeletes {
        private final TableBucketWriteResult<WriteResult> writeResult;
        private final String splitId;
        private final RoundDeletesPreparation<WriteResult> deletes;
        // the write result with the delete files, or marked failed
        private final CompletableFuture<TableBucketWriteResult<WriteResult>> prepared;
        private final long sinceMs;
        private final long deadlineMs;

        private AwaitingDeletes(
                TableBucketWriteResult<WriteResult> writeResult,
                String splitId,
                RoundDeletesPreparation<WriteResult> deletes,
                CompletableFuture<TableBucketWriteResult<WriteResult>> prepared,
                long sinceMs,
                long deadlineMs) {
            this.writeResult = writeResult;
            this.splitId = splitId;
            this.deletes = deletes;
            this.prepared = prepared;
            this.sinceMs = sinceMs;
            this.deadlineMs = deadlineMs;
        }
    }

    private static final class LogOffsetAndTimestamp {

        private final long logOffset;
        private final long timestamp;

        public LogOffsetAndTimestamp(long logOffset, long timestamp) {
            this.logOffset = logOffset;
            this.timestamp = timestamp;
        }
    }
}
