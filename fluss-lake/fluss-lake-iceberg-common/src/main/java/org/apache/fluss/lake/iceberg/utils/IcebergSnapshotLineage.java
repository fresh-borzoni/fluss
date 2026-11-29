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

package org.apache.fluss.lake.iceberg.utils;

import org.apache.fluss.exception.LakeTableExternallyModifiedException;
import org.apache.fluss.exception.LakeTableRolledBackException;

import org.apache.iceberg.DataOperations;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotSummary;
import org.apache.iceberg.Table;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.util.ContentFileUtil;

import javax.annotation.Nullable;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.apache.fluss.lake.writer.LakeTieringFactory.FLUSS_LAKE_TIERING_COMMIT_USER;

/**
 * Checks that an Iceberg table was not rolled back past a snapshot Fluss registered, and that no
 * other engine changed its rows since.
 */
public final class IcebergSnapshotLineage {

    /** Summary property of the committer of a snapshot Fluss commits. */
    public static final String COMMIT_USER_PROPERTY = "commit-user";

    // Spark and Flink record their engine name in the snapshot summary.
    private static final String ENGINE_NAME_PROPERTY = "engine-name";

    private static final String[] ROW_CHANGE_PROPERTIES = {
        SnapshotSummary.ADDED_FILES_PROP,
        SnapshotSummary.DELETED_FILES_PROP,
        SnapshotSummary.ADDED_DELETE_FILES_PROP,
        SnapshotSummary.REMOVED_DELETE_FILES_PROP,
        SnapshotSummary.ADDED_RECORDS_PROP,
        SnapshotSummary.DELETED_RECORDS_PROP
    };

    private IcebergSnapshotLineage() {}

    /**
     * Throws {@link LakeTableRolledBackException} unless the current snapshot is or descends from
     * {@code snapshotId}, and {@link LakeTableExternallyModifiedException} if another engine
     * changed rows since. Passes if the table no longer has {@code snapshotId}. If expired
     * snapshots cut the history short, it passes only if both snapshots hold as many live rows.
     */
    public static void checkDescendsFrom(Table table, long snapshotId) {
        checkDescendsFrom(table, table.currentSnapshot(), snapshotId);
    }

    /** Like {@link #checkDescendsFrom(Table, long)}, with the table read at {@code current}. */
    public static void checkDescendsFrom(Table table, @Nullable Snapshot current, long snapshotId) {
        if (current != null && current.snapshotId() == snapshotId) {
            return;
        }
        Snapshot registered = table.snapshot(snapshotId);
        if (registered == null) {
            return;
        }
        if (current == null) {
            throw LakeTableRolledBackException.of(databaseAndTable(table), null, snapshotId);
        }
        long sequenceNumber = registered.sequenceNumber();
        // the oldest snapshot after the registered one that another engine changed rows in
        Snapshot externalWrite = null;
        boolean reached = false;
        for (Snapshot s = current; s != null; ) {
            if (s.snapshotId() == snapshotId) {
                reached = true;
                break;
            }
            // v1 tables have no sequence numbers. A root starts another history, like after the
            // table was replaced.
            if ((sequenceNumber > 0 && s.sequenceNumber() <= sequenceNumber)
                    || s.parentId() == null) {
                throw LakeTableRolledBackException.of(
                        databaseAndTable(table), current.snapshotId(), snapshotId);
            }
            if (!isFlussCommit(s) && changesRows(s)) {
                externalWrite = s;
            }
            s = table.snapshot(s.parentId());
        }
        if (externalWrite != null) {
            throw ofExternalWrite(
                    databaseAndTable(table),
                    externalWrite.snapshotId(),
                    String.valueOf(externalWrite.operation()),
                    committerOf(externalWrite),
                    externalWrite.parentId(),
                    snapshotId,
                    current.snapshotId());
        }
        if (!reached) {
            // a snapshot in between expired, and with it what it changed
            checkSameLiveRows(
                    table,
                    snapshotId,
                    liveRows(table, registered),
                    current.snapshotId(),
                    liveRows(table, current));
        }
    }

    /**
     * Throws {@link LakeTableExternallyModifiedException} unless the two snapshots hold as many
     * live rows. Used when a snapshot between them expired: a rewrite keeps the row count, another
     * engine's write usually changes it. A write that keeps the count goes unnoticed.
     */
    public static void checkSameLiveRows(
            Table table,
            long baseSnapshotId,
            long baseLiveRows,
            long targetSnapshotId,
            long targetLiveRows) {
        if (baseLiveRows == targetLiveRows) {
            return;
        }
        String name = databaseAndTable(table);
        throw new LakeTableExternallyModifiedException(
                String.format(
                        "Tiering of %s stopped: the history of its lake table between snapshot %d,"
                                + " which Fluss registered, and snapshot %d expired, and the two"
                                + " hold %d and %d live rows, so rows were changed outside Fluss"
                                + " in between. %s To resume, make snapshot %d the lake table's"
                                + " current snapshot again, e.g. in Spark: CALL"
                                + " <catalog>.system.set_current_snapshot('%s', %d). Rewrites that"
                                + " keep the rows are allowed. To change rows, write them to the"
                                + " Fluss table instead.",
                        name,
                        baseSnapshotId,
                        targetSnapshotId,
                        baseLiveRows,
                        targetLiveRows,
                        cannotFollowWrites(),
                        baseSnapshotId,
                        name,
                        baseSnapshotId),
                targetSnapshotId);
    }

    /**
     * The error for {@code snapshotId}, the first snapshot after {@code registeredSnapshotId} that
     * changed rows outside Fluss.
     */
    private static LakeTableExternallyModifiedException ofExternalWrite(
            String table,
            long snapshotId,
            String operation,
            String committedBy,
            long parentSnapshotId,
            long registeredSnapshotId,
            long currentSnapshotId) {
        return new LakeTableExternallyModifiedException(
                String.format(
                        "Tiering of %s stopped: snapshot %d of its lake table changed rows outside"
                                + " Fluss (operation '%s', committed by '%s') after snapshot %d,"
                                + " the latest one Fluss registered. %s To resume, make snapshot"
                                + " %d, the one before it, the lake table's current snapshot"
                                + " again, e.g. in Spark: CALL"
                                + " <catalog>.system.set_current_snapshot('%s', %d). Rewrites that"
                                + " keep the rows, such as rewrite_data_files or"
                                + " rewrite_position_delete_files, are allowed. To change rows,"
                                + " write them to the Fluss table instead.",
                        table,
                        snapshotId,
                        operation,
                        committedBy,
                        registeredSnapshotId,
                        cannotFollowWrites(),
                        parentSnapshotId,
                        table,
                        parentSnapshotId),
                currentSnapshotId);
    }

    /** The error for {@code snapshotId}, changed outside Fluss before Fluss registered any. */
    private static LakeTableExternallyModifiedException ofExternalWriteBeforeTiering(
            String table,
            long snapshotId,
            String operation,
            String committedBy,
            @Nullable Long parentSnapshotId,
            long currentSnapshotId) {
        String resume =
                parentSnapshotId == null
                        ? "It is the lake table's first snapshot, so no earlier snapshot can be"
                                + " made current again. Keep the Fluss table: it holds every write"
                                + " not tiered yet, and dropping it deletes them. Replace the lake"
                                + " table with an empty one of the same schema and properties"
                                + " instead, e.g. drop and create it again in its catalog; tiering"
                                + " then resumes on it."
                        : String.format(
                                "To resume, make snapshot %d, the one before it, the lake table's"
                                        + " current snapshot again, e.g. in Spark: CALL"
                                        + " <catalog>.system.set_current_snapshot('%s', %d).",
                                parentSnapshotId, table, parentSnapshotId);
        return new LakeTableExternallyModifiedException(
                String.format(
                        "Tiering of %s stopped: snapshot %d of its lake table changed rows outside"
                                + " Fluss (operation '%s', committed by '%s') before Fluss tiered"
                                + " the table. %s %s Rewrites that keep the rows are allowed. To"
                                + " change rows, write them to the Fluss table instead.",
                        table, snapshotId, operation, committedBy, cannotFollowWrites(), resume),
                currentSnapshotId);
    }

    private static String cannotFollowWrites() {
        return "Fluss derives the table's deletion vectors from the rows it tiered and cannot"
                + " follow rows another engine writes, so the table is not tiered until the write"
                + " is undone; no data is lost in Fluss.";
    }

    /** The live rows of {@code snapshot}. */
    private static long liveRows(Table table, Snapshot snapshot) {
        LiveRows rows = new LiveRows();
        try (CloseableIterable<FileScanTask> tasks =
                table.newScan().useSnapshot(snapshot.snapshotId()).planFiles()) {
            tasks.forEach(rows::add);
        } catch (IOException e) {
            throw new UncheckedIOException(
                    "Failed to count the live rows of snapshot " + snapshot.snapshotId(), e);
        }
        return rows.count();
    }

    /** Counts the live rows of a snapshot: its data files' rows minus the rows deletes remove. */
    public static final class LiveRows {

        // delete files shared by several data files, counted once though every task carries them
        private final Set<String> sharedDeletes = new HashSet<>();
        private long count;

        public void add(FileScanTask task) {
            count += task.file().recordCount();
            for (DeleteFile delete : task.deletes()) {
                if (ContentFileUtil.isFileScoped(delete) || sharedDeletes.add(delete.location())) {
                    count -= delete.recordCount();
                }
            }
        }

        public long count() {
            return count;
        }
    }

    /** The committer a snapshot's summary names, or "another engine". */
    private static String committerOf(Snapshot snapshot) {
        Map<String, String> summary = snapshot.summary();
        String committer = summary == null ? null : summary.get(COMMIT_USER_PROPERTY);
        if (committer == null && summary != null) {
            committer = summary.get(ENGINE_NAME_PROPERTY);
        }
        return committer == null ? "another engine" : committer;
    }

    /**
     * Throws {@link LakeTableExternallyModifiedException} if another engine changed rows in the
     * history of {@code current}. Checked before Fluss registered any snapshot of a table with
     * deletion vectors: its index has only Fluss's rows, so others would stay live next to them.
     */
    public static void checkNoExternalWrites(Table table, @Nullable Snapshot current) {
        // the oldest snapshot that another engine changed rows in
        Snapshot externalWrite = null;
        for (Snapshot s = current; s != null; ) {
            if (!isFlussCommit(s) && changesRows(s)) {
                externalWrite = s;
            }
            s = s.parentId() == null ? null : table.snapshot(s.parentId());
        }
        if (externalWrite != null) {
            throw ofExternalWriteBeforeTiering(
                    databaseAndTable(table),
                    externalWrite.snapshotId(),
                    String.valueOf(externalWrite.operation()),
                    committerOf(externalWrite),
                    externalWrite.parentId(),
                    current.snapshotId());
        }
    }

    /**
     * Whether the history of {@code current} reaches {@code snapshotId} through snapshots the table
     * still has. If not, nothing tells what the missing snapshots changed.
     */
    public static boolean historyReaches(Table table, Snapshot current, long snapshotId) {
        for (Snapshot s = current; s != null; ) {
            if (s.snapshotId() == snapshotId) {
                return true;
            }
            s = s.parentId() == null ? null : table.snapshot(s.parentId());
        }
        return false;
    }

    /**
     * The snapshots after {@code fromSnapshotId} up to {@code to}, oldest first. Null if {@code to}
     * is null, its history does not reach {@code fromSnapshotId}, or more than {@code maxSnapshots}
     * are in between.
     */
    @Nullable
    public static List<Snapshot> snapshotsSince(
            Table table, long fromSnapshotId, @Nullable Snapshot to, int maxSnapshots) {
        List<Snapshot> since = new ArrayList<>();
        Snapshot s = to;
        while (s != null && s.snapshotId() != fromSnapshotId) {
            if (since.size() == maxSnapshots) {
                return null;
            }
            since.add(s);
            s = s.parentId() == null ? null : table.snapshot(s.parentId());
        }
        if (s == null) {
            return null;
        }
        Collections.reverse(since);
        return since;
    }

    /** Whether Fluss committed the snapshot: a tiering round, with its own compaction if any. */
    public static boolean isFlussCommit(Snapshot snapshot) {
        Map<String, String> summary = snapshot.summary();
        String user = summary == null ? null : summary.get(COMMIT_USER_PROPERTY);
        return FLUSS_LAKE_TIERING_COMMIT_USER.equals(user);
    }

    /**
     * Whether a snapshot changed rows: any operation but a rewrite ({@code replace}) that added or
     * removed data files, delete files or records.
     */
    static boolean changesRows(Snapshot snapshot) {
        if (DataOperations.REPLACE.equals(snapshot.operation())) {
            return false;
        }
        Map<String, String> summary = snapshot.summary();
        if (summary == null) {
            return true;
        }
        for (String property : ROW_CHANGE_PROPERTIES) {
            String value = summary.get(property);
            if (value != null && Long.parseLong(value) > 0) {
                return true;
            }
        }
        return false;
    }

    /** The table's name without the catalog's, like {@code db.t}, as Spark procedures take it. */
    private static String databaseAndTable(Table table) {
        String[] parts = table.name().split("\\.");
        return parts.length >= 3
                ? parts[parts.length - 2] + "." + parts[parts.length - 1]
                : table.name();
    }
}
