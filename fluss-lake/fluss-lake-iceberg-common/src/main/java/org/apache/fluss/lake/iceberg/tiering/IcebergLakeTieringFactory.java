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
import org.apache.fluss.config.Configuration;
import org.apache.fluss.lake.committer.CommitterInitContext;
import org.apache.fluss.lake.committer.LakeCommitter;
import org.apache.fluss.lake.iceberg.source.IcebergLakeSource;
import org.apache.fluss.lake.serializer.SimpleVersionedSerializer;
import org.apache.fluss.lake.source.LakeSource;
import org.apache.fluss.lake.writer.DeletionVectorPreparer;
import org.apache.fluss.lake.writer.LakeTieringFactory;
import org.apache.fluss.lake.writer.LakeWriter;
import org.apache.fluss.lake.writer.SupportsDeletionVectorTiering;
import org.apache.fluss.lake.writer.TieringTableValidator;
import org.apache.fluss.lake.writer.WriterInitContext;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.utils.IOUtils;

import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableUtil;
import org.apache.iceberg.catalog.Catalog;

import javax.annotation.Nullable;

import java.io.IOException;

import static org.apache.fluss.lake.iceberg.utils.IcebergConversions.toIceberg;

/** Implementation of {@link LakeTieringFactory} for Iceberg. */
public class IcebergLakeTieringFactory
        implements LakeTieringFactory<IcebergWriteResult, IcebergCommittable>,
                TieringTableValidator,
                SupportsDeletionVectorTiering {

    private static final long serialVersionUID = 1L;

    // the live files of the tables tiered here, which the committer and the delete file preparers
    // of a TaskManager share: a round's preparations and commit index the same base
    private static final LiveFilesIndex.Cache LIVE_FILES = new LiveFilesIndex.Cache();

    private final Configuration icebergConfig;
    private final IcebergCatalogProvider icebergCatalogProvider;
    private final long expireIntervalMs;
    // what the job's committers keep across rounds, created where they run
    @Nullable private transient IcebergCommitterState committerState;

    public IcebergLakeTieringFactory(Configuration icebergConfig) {
        this(icebergConfig, IcebergCommitterState.DEFAULT_EXPIRE_INTERVAL_MS);
    }

    /** Creates a factory whose committers expire a table's snapshots at most this often. */
    @VisibleForTesting
    public IcebergLakeTieringFactory(Configuration icebergConfig, long expireIntervalMs) {
        this.icebergConfig = icebergConfig;
        this.icebergCatalogProvider = new IcebergCatalogProvider(icebergConfig);
        this.expireIntervalMs = expireIntervalMs;
    }

    @Override
    public LakeWriter<IcebergWriteResult> createLakeWriter(WriterInitContext writerInitContext)
            throws IOException {
        return new IcebergLakeWriter(icebergCatalogProvider, writerInitContext);
    }

    /** Creates the preparer of the delete files of a table with deletion vectors. */
    @Override
    public DeletionVectorPreparer<IcebergWriteResult> createDeletionVectorPreparer(
            TableInfo tableInfo) {
        // The preparers of the TaskManager share the table and its catalog.
        return new IcebergDeletionVectorPreparer(
                SharedIcebergTables.INSTANCE.acquire(
                        icebergCatalogProvider, toIceberg(tableInfo.getLakeTablePath())),
                LIVE_FILES);
    }

    @Override
    public void validateTable(TableInfo tableInfo) throws IOException {
        Catalog icebergCatalog = icebergCatalogProvider.get();
        try {
            Table icebergTable = icebergCatalog.loadTable(toIceberg(tableInfo.getLakeTablePath()));
            IcebergPartitionSpecValidator.validate(icebergTable, tableInfo);
            if (tableInfo.isDeletionVectorsEnabled()) {
                // a rollback or an external write fails the round's commit instead
                checkDeletesByPosition(icebergTable, tableInfo);
            }
        } finally {
            closeQuietly(icebergCatalog);
        }
    }

    /** Returns the id of the current snapshot of the Iceberg table, or -1 if it has none. */
    @Override
    public Long currentSnapshotId(TableInfo tableInfo) throws IOException {
        Catalog icebergCatalog = icebergCatalogProvider.get();
        try {
            Table icebergTable = icebergCatalog.loadTable(toIceberg(tableInfo.getLakeTablePath()));
            Snapshot current = icebergTable.currentSnapshot();
            return current == null ? -1L : current.snapshotId();
        } finally {
            closeQuietly(icebergCatalog);
        }
    }

    private static void closeQuietly(Catalog icebergCatalog) {
        if (icebergCatalog instanceof AutoCloseable) {
            IOUtils.closeQuietly((AutoCloseable) icebergCatalog, "iceberg-catalog-table-validator");
        }
    }

    /**
     * Refuses a table with deletion vectors whose lake table has Iceberg format version 1, which
     * has no deletes by position: every round would fail at its first delete.
     */
    static void checkDeletesByPosition(Table icebergTable, TableInfo tableInfo) throws IOException {
        int formatVersion = TableUtil.formatVersion(icebergTable);
        if (formatVersion < 2) {
            throw new IOException(
                    String.format(
                            "Iceberg table %s has format version %d, which has no deletes by"
                                    + " position, so the Fluss table %s with '%s' is not tiered."
                                    + " Upgrade the Iceberg table to format version 2 or 3.",
                            icebergTable.name(),
                            formatVersion,
                            tableInfo.getTablePath(),
                            ConfigOptions.TABLE_DATALAKE_DELETION_VECTORS_ENABLED.key()));
        }
    }

    @Override
    public SimpleVersionedSerializer<IcebergWriteResult> getWriteResultSerializer() {
        return new IcebergWriteResultSerializer();
    }

    @Override
    public LakeCommitter<IcebergWriteResult, IcebergCommittable> createLakeCommitter(
            CommitterInitContext committerInitContext) throws IOException {
        boolean deletionVectors = committerInitContext.tableInfo().isDeletionVectorsEnabled();
        return new IcebergLakeCommitter(
                icebergCatalogProvider,
                committerInitContext.tableInfo().getLakeTablePath(),
                deletionVectors,
                // Only the committer of a table with deletion vectors expires snapshots: those past
                // the table's Iceberg retention, never the registered one, which the
                // fluss-registered tag keeps. The engine expires the snapshots of other tables.
                deletionVectors
                        && (committerInitContext
                                        .tableInfo()
                                        .getTableConfig()
                                        .isDataLakeAutoExpireSnapshot()
                                || committerInitContext
                                        .lakeTieringConfig()
                                        .get(ConfigOptions.LAKE_TIERING_AUTO_EXPIRE_SNAPSHOT)),
                committerState());
    }

    private synchronized IcebergCommitterState committerState() {
        if (committerState == null) {
            committerState = new IcebergCommitterState(expireIntervalMs, LIVE_FILES);
        }
        return committerState;
    }

    @Override
    public SimpleVersionedSerializer<IcebergCommittable> getCommittableSerializer() {
        return new IcebergCommittableSerializer();
    }

    /** Creates the lake source of the Iceberg table at the given lake table path. */
    @Override
    public LakeSource<?> createLakeSource(TablePath lakeTablePath) {
        return new IcebergLakeSource(icebergConfig, lakeTablePath);
    }
}
