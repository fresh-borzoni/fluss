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

package org.apache.fluss.server.kv.snapshot;

import org.apache.fluss.metadata.KvSnapshotFileMetadata;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

import static org.apache.fluss.utils.Preconditions.checkArgument;
import static org.apache.fluss.utils.Preconditions.checkNotNull;

/**
 * The change list of a bucket with derived deletion vectors, saved with a KV snapshot: a native
 * checkpoint of the bucket's change-list RocksDB, taken once the leader applied every change below
 * the snapshot's log offset. List {@link #listId()} holds the bucket's updates and deletes in
 * [{@link #from()}, {@link #end()}), each with the version it superseded; other lists and later
 * changes in the checkpoint are not used. The SST files are shared files of the KV snapshot, like
 * the KV's, and are never downloaded with the KV data.
 *
 * <p>A superseded version is named exactly or as before {@link #validFrom()}, so a new leader whose
 * readable offset is at least {@link #validFrom()} classifies each change as a full replay would.
 */
public final class DvChangeListHandle {

    private final int version;
    private final long listId;
    private final long from;
    private final long end;
    private final long validFrom;
    private final long lakeSnapshotId;
    private final List<KvFileHandleAndLocalPath> sharedFiles;
    private final List<KvFileHandleAndLocalPath> privateFiles;

    /** Creates a change list of the current version. */
    public DvChangeListHandle(
            long listId,
            long from,
            long end,
            long validFrom,
            long lakeSnapshotId,
            List<KvFileHandleAndLocalPath> sharedFiles,
            List<KvFileHandleAndLocalPath> privateFiles) {
        checkArgument(0 <= from && from <= end, "A change list covers [from, end), from >= 0.");
        checkArgument(validFrom >= 0, "A change list's valid-from offset must not be negative.");
        this.version = KvSnapshotFileMetadata.DvChangeList.VERSION;
        this.listId = listId;
        this.from = from;
        this.end = end;
        this.validFrom = validFrom;
        this.lakeSnapshotId = lakeSnapshotId;
        this.sharedFiles =
                Collections.unmodifiableList(
                        new ArrayList<>(checkNotNull(sharedFiles, "sharedFiles")));
        this.privateFiles =
                Collections.unmodifiableList(
                        new ArrayList<>(checkNotNull(privateFiles, "privateFiles")));
    }

    private DvChangeListHandle(int version) {
        this.version = version;
        this.listId = -1;
        this.from = -1;
        this.end = -1;
        this.validFrom = -1;
        this.lakeSnapshotId = -1;
        this.sharedFiles = Collections.emptyList();
        this.privateFiles = Collections.emptyList();
    }

    /** A change list of a version this build does not read. */
    public static DvChangeListHandle unsupported(int version) {
        checkArgument(
                version != KvSnapshotFileMetadata.DvChangeList.VERSION,
                "Version %s is supported.",
                version);
        return new DvChangeListHandle(version);
    }

    public int version() {
        return version;
    }

    /** Whether this build reads the change list. */
    public boolean isSupported() {
        return version == KvSnapshotFileMetadata.DvChangeList.VERSION;
    }

    /** The id of the change list in the checkpoint. */
    public long listId() {
        return listId;
    }

    public long from() {
        return from;
    }

    /** The KV snapshot's log offset: the change list holds every update and delete below it. */
    public long end() {
        return end;
    }

    public long validFrom() {
        return validFrom;
    }

    /** The lake snapshot the leader covered when it took the checkpoint, for logs. */
    public long lakeSnapshotId() {
        return lakeSnapshotId;
    }

    /** The checkpoint's SST files, shared across the bucket's KV snapshots. */
    public List<KvFileHandleAndLocalPath> sharedFiles() {
        return sharedFiles;
    }

    /** The checkpoint's other files, of this KV snapshot only. */
    public List<KvFileHandleAndLocalPath> privateFiles() {
        return privateFiles;
    }

    /** The bytes of all files of the checkpoint. */
    public long bytes() {
        long bytes = 0;
        for (KvFileHandleAndLocalPath f : sharedFiles) {
            bytes += f.getKvFileHandle().getSize();
        }
        for (KvFileHandleAndLocalPath f : privateFiles) {
            bytes += f.getKvFileHandle().getSize();
        }
        return bytes;
    }

    /** What downloads every file of the checkpoint into {@code dir}, under its local name. */
    public KvSnapshotDownloadSpec downloadSpec(Path dir) {
        return new KvSnapshotDownloadSpec(
                KvSnapshotHandle.restore(sharedFiles, privateFiles, 0, null, null), dir);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        DvChangeListHandle that = (DvChangeListHandle) o;
        return version == that.version
                && listId == that.listId
                && from == that.from
                && end == that.end
                && validFrom == that.validFrom
                && lakeSnapshotId == that.lakeSnapshotId
                && sharedFiles.equals(that.sharedFiles)
                && privateFiles.equals(that.privateFiles);
    }

    @Override
    public int hashCode() {
        return Objects.hash(
                version, listId, from, end, validFrom, lakeSnapshotId, sharedFiles, privateFiles);
    }

    @Override
    public String toString() {
        return "DvChangeListHandle{version="
                + version
                + ", list="
                + listId
                + ", ["
                + from
                + ", "
                + end
                + "), validFrom="
                + validFrom
                + ", lakeSnapshot="
                + lakeSnapshotId
                + ", shared="
                + sharedFiles
                + ", private="
                + privateFiles
                + '}';
    }
}
