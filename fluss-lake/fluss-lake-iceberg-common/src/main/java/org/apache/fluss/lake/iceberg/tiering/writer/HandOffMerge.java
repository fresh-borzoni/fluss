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

package org.apache.fluss.lake.iceberg.tiering.writer;

import org.apache.fluss.lake.dv.FilePos;
import org.apache.fluss.lake.dv.index.PositionIndexStore;
import org.apache.fluss.lake.iceberg.maintenance.CompactionHandOff;

import org.apache.iceberg.deletes.Deletes;
import org.apache.iceberg.deletes.PositionDeleteIndex;
import org.apache.iceberg.io.CloseableIterable;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

/**
 * Stages a round's index part merged with the hand-off of the bucket's compaction, so the part is
 * one change from the round's base: the round's keys at their new rows, every other kept key at its
 * new position. The compaction's files are numbered first, from 0, then the round's.
 *
 * <p>A key in both was changed by the round, so its row in the compaction's files is deleted by the
 * round's commit ({@link #deletesOnRewrite()}). Both inputs come in unsigned key order.
 */
final class HandOffMerge implements PositionIndexStore.StagedPartWriter {

    private final PositionIndexStore.StagedPartWriter target;
    private final CompactionHandOff handOff;
    private final Iterator<Map.Entry<byte[], FilePos>> kept;
    // the ids of the round's files start after the compaction's
    private final int roundFileShift;
    @Nullable private Map.Entry<byte[], FilePos> next;
    // by the compaction's file id, the positions of the rows the round changed
    private final Map<Integer, PositionDeleteIndex> deletes = new HashMap<>();

    HandOffMerge(PositionIndexStore.StagedPartWriter target, CompactionHandOff handOff) {
        this.target = target;
        this.handOff = handOff;
        this.kept = handOff.rows();
        this.roundFileShift = handOff.files().size();
        this.next = kept.hasNext() ? kept.next() : null;
    }

    @Override
    public void put(byte[] key, FilePos pos) throws IOException {
        mergeUpTo(key);
        target.put(key, new FilePos(pos.fileId() + roundFileShift, pos.rowPosition()));
    }

    @Override
    public void delete(byte[] key) throws IOException {
        mergeUpTo(key);
        target.delete(key);
    }

    /**
     * Stages the kept keys before {@code key}, and takes the row of {@code key} out of the kept
     * ones if it has one: the round changed it.
     */
    private void mergeUpTo(byte[] key) throws IOException {
        while (next != null) {
            int c = compareUnsigned(next.getKey(), key);
            if (c > 0) {
                return;
            }
            if (c == 0) {
                FilePos row = next.getValue();
                deletes.computeIfAbsent(row.fileId(), id -> emptyIndex()).delete(row.rowPosition());
            } else {
                target.put(next.getKey(), next.getValue());
            }
            next = kept.hasNext() ? kept.next() : null;
        }
    }

    @Override
    public PositionIndexStore.BucketPart finish() throws IOException {
        while (next != null) {
            target.put(next.getKey(), next.getValue());
            next = kept.hasNext() ? kept.next() : null;
        }
        PositionIndexStore.BucketPart part = target.finish();
        handOff.close();
        return part;
    }

    @Override
    public void close() {
        target.close();
        handOff.close();
    }

    /** The part's files: the compaction's, then the round's ({@code roundFiles}) after them. */
    Map<Integer, String> files(Map<Integer, String> roundFiles) {
        Map<Integer, String> files = new HashMap<>();
        List<String> compacted = handOff.files();
        for (int id = 0; id < compacted.size(); id++) {
            files.put(id, compacted.get(id));
        }
        for (Map.Entry<Integer, String> f : roundFiles.entrySet()) {
            files.put(f.getKey() + roundFileShift, f.getValue());
        }
        return files;
    }

    /** The data files the compaction replaced. */
    List<String> removedFiles() {
        return new ArrayList<>(handOff.removedFiles());
    }

    /**
     * By the name of a file the compaction wrote, the positions of the rows whose keys the round
     * changed; complete once the part is finished.
     */
    Map<String, PositionDeleteIndex> deletesOnRewrite() {
        Map<String, PositionDeleteIndex> byName = new HashMap<>();
        for (Map.Entry<Integer, PositionDeleteIndex> e : deletes.entrySet()) {
            byName.put(handOff.files().get(e.getKey()), e.getValue());
        }
        return byName;
    }

    private static PositionDeleteIndex emptyIndex() {
        return Deletes.toPositionIndex(CloseableIterable.withNoopClose(new ArrayList<>()));
    }

    /** Compares keys as unsigned bytes, the order of the index's SSTs. */
    private static int compareUnsigned(byte[] a, byte[] b) {
        int n = Math.min(a.length, b.length);
        for (int i = 0; i < n; i++) {
            int c = (a[i] & 0xff) - (b[i] & 0xff);
            if (c != 0) {
                return c;
            }
        }
        return a.length - b.length;
    }
}
