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

package org.apache.fluss.lake.committer;

import org.apache.fluss.annotation.PublicEvolving;

/**
 * A {@link LakeCommitter} that takes deletes by row position, which tables with deletion vectors
 * ({@code table.datalake.deletion-vectors.enabled}) need. Fluss fails a round of such a table
 * before it commits if the committer lacks this capability.
 *
 * <p>{@link #commit} commits the round's data files, the delete files its tiering writers prepared
 * ({@link org.apache.fluss.lake.writer.DeletionVectorPreparer}) and the rewrite of the round's own
 * compaction, if any, in one lake commit, so every lake snapshot is readable at its tiered offsets.
 * The deletes and the round's index change are relative to the round's base, which the snapshot
 * property {@link #FLUSS_LAKE_SNAP_BASE_PROPERTY} names. The commit lands only while the table
 * descends from the base, and only on the base or on a later snapshot whose commits since rewrote
 * no data file, like a manifest rewrite. A base of -1 means no snapshot is registered yet; the
 * commit then lands only on a table whose snapshots changed no data file.
 *
 * <p>The commit also removes the data files under the names of the partitions the round tiers first
 * ({@link CommitContext#firstTieredPartitions()}), with their position deletes. They are of a
 * dropped Fluss partition of the same name; no position index knows their rows, which would
 * otherwise stay live next to the new partition's.
 *
 * <p>Exceptions of {@link #commit} say whether the lake took the commit:
 *
 * <ul>
 *   <li>{@link LakeCommitRejectedException}: it surely did not, and Fluss aborts the committable
 *       ({@link #abort}). The cause tells why, like a {@link
 *       org.apache.fluss.exception.LakeTableExternallyModifiedException} after a rollback or
 *       another engine's row change.
 *   <li>{@link LakeBaseChangedException}: the table moved past the base and the commit was not
 *       taken; the round is tiered again on the new snapshot.
 *   <li>Any other exception: the outcome is unknown, since the commit may still land after the call
 *       failed. Fluss keeps every file of the committable and finds a landed commit with {@link
 *       #getMissingLakeSnapshot}, which returns a round's snapshot only while the table still
 *       descends from it and throws {@link org.apache.fluss.exception.LakeTableRolledBackException}
 *       otherwise.
 * </ul>
 *
 * <p>The committer keeps the snapshot Fluss registers from expiring, since the lineage checks need
 * it, and expires the table's old snapshots itself if the table expires them automatically.
 *
 * @param <WriteResult> the write result type of the lake committer
 * @param <CommittableT> the committable type of the lake committer
 * @since 1.1
 */
@PublicEvolving
public interface SupportsPositionDeleteCommit<WriteResult, CommittableT>
        extends LakeCommitter<WriteResult, CommittableT> {}
