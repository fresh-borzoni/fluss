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

import io.github.fluss_contrib.rocksdb.Checkpoint;
import io.github.fluss_contrib.rocksdb.FlushOptions;
import io.github.fluss_contrib.rocksdb.LiveFileMetaData;
import io.github.fluss_contrib.rocksdb.Snapshot;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.roaringbitmap.longlong.Roaring64Bitmap;

import java.io.File;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests of the change lists' own RocksDB: what a switch's range delete leaves in its files, and the
 * checkpoint a new leader opens and trims.
 */
class DvChangeListStoreTest {

    private static final long LIST = 3;
    // a change list's changes are flushed every so many offsets, as KV snapshots do
    private static final int CHANGES_PER_FLUSH = 2_000;

    @TempDir Path dir;

    @Test
    void testSwitchDropsTheFilesOfCoveredChanges() throws Exception {
        // a tiering stall, then the switch that catches up: the change list keeps the last tenth
        try (DvChangeListStore store = DvChangeListStore.open(dir.toFile(), null, null)) {
            write(store, LIST, 0, 100_000);
            long before = store.liveSstBytes();
            Set<String> filesBefore = files(store);

            store.deletePendingBelow(LIST, 90_000);
            assertThat(store.dropDeletedFiles()).isFalse();

            // the files of covered changes are gone; one per level at the boundary stays
            long after = store.liveSstBytes();
            assertThat(after).isLessThan(before / 5);
            assertThat(files(store)).isSubsetOf(filesBefore);
            assertThat(count(store, LIST, 0, Long.MAX_VALUE)).isEqualTo(10_000);
        }
    }

    @Test
    void testOpenSnapshotHoldsTheDropBack() throws Exception {
        try (DvChangeListStore store = DvChangeListStore.open(dir.toFile(), null, null)) {
            write(store, LIST, 0, 40_000);
            long before = store.liveSstBytes();
            Snapshot view = store.snapshot();

            store.deletePendingBelow(LIST, 30_000);
            // the view still reads the removed changes: their files stay
            assertThat(store.dropDeletedFiles()).isTrue();
            assertThat(store.liveSstBytes()).isEqualTo(before);
            try (DvChangeListStore.PendingCursor cursor =
                    store.pendingCursor(LIST, view, 0, Long.MAX_VALUE)) {
                List<byte[]> keys = new ArrayList<>();
                while (cursor.nextLakeKeys(10_000, Long.MAX_VALUE, keys)) {
                    // reads them all
                }
                assertThat(keys).hasSize(40_000);
            }

            store.releaseSnapshot(view);
            assertThat(store.openSnapshots()).isZero();
            assertThat(store.dropDeletedFiles()).isFalse();
            assertThat(store.liveSstBytes()).isLessThan(before / 2);
        }
    }

    @Test
    void testRestoredCheckpointIsTrimmedToItsListFromXToItsEnd() throws Exception {
        File restored = dir.resolve("restored").toFile();
        try (DvChangeListStore live =
                DvChangeListStore.open(dir.resolve("live").toFile(), null, null)) {
            write(live, 1, 0, 3_000);
            write(live, LIST, 1_000, 9_000);
            try (Checkpoint checkpoint = Checkpoint.create(live.db())) {
                checkpoint.createCheckpoint(restored.getPath());
            }
        }
        DvChangeListStore.markRestored(restored, 17, LIST);

        try (DvChangeListStore store = DvChangeListStore.open(restored, null, null)) {
            assertThat(store.restoredFrom()).isEqualTo(17);
            assertThat(store.restoreFailure()).isNull();
            assertThat(store.maxListIdAtOpen()).isEqualTo(LIST);

            store.trimTo(LIST, 2_000, 7_000);

            assertThat(count(store, 1, 0, Long.MAX_VALUE)).isZero();
            assertThat(count(store, LIST, 0, Long.MAX_VALUE)).isEqualTo(5_000);
            assertThat(count(store, LIST, 2_000, 7_000)).isEqualTo(5_000);
        }
        // the mark is read once: the next open starts empty
        try (DvChangeListStore store = DvChangeListStore.open(restored, null, null)) {
            assertThat(store.restoredFrom()).isEqualTo(-1);
            assertThat(store.maxListIdAtOpen()).isZero();
        }
    }

    @Test
    void testReplayFromXKeepsItsFilesWhenTheTrimsFilesAreDroppedLate() throws Exception {
        // a new leader keeps [2_000, 7_000) of the restored list and replays the log from X = 7_000
        // into the same list; the drop of the trimmed changes' files runs only once the replay's
        // files left L0
        File restored = dir.resolve("restored").toFile();
        try (DvChangeListStore live =
                DvChangeListStore.open(dir.resolve("live").toFile(), null, null)) {
            write(live, LIST, 1_000, 7_000);
            try (Checkpoint checkpoint = Checkpoint.create(live.db())) {
                checkpoint.createCheckpoint(restored.getPath());
            }
        }
        DvChangeListStore.markRestored(restored, 17, LIST);

        try (DvChangeListStore store = DvChangeListStore.open(restored, null, null)) {
            store.trimTo(LIST, 2_000, 7_000);
            write(store, LIST, 7_000, 20_000);
            // what RocksDB's compactions do with the replay's flushes
            store.db().compactRange(pendingKey(LIST, 7_000), pendingKey(LIST + 1, 0));

            store.dropDeletedFiles();

            assertThat(count(store, LIST, 2_000, 7_000)).isEqualTo(5_000);
            assertThat(count(store, LIST, 7_000, Long.MAX_VALUE)).isEqualTo(13_000);
        }
    }

    @Test
    void testAdoptionEndsBetweenBatchesOnceItsLoadStops() throws Exception {
        File restored = dir.resolve("restored").toFile();
        int changes = 3 * DvChangeList.WRITE_BATCH;
        try (DvChangeListStore live =
                DvChangeListStore.open(dir.resolve("live").toFile(), null, null)) {
            write(live, LIST, 0, changes);
            try (Checkpoint checkpoint = Checkpoint.create(live.db())) {
                checkpoint.createCheckpoint(restored.getPath());
            }
        }
        DvChangeListStore.markRestored(restored, 17, LIST);

        try (DvChangeListStore store = DvChangeListStore.open(restored, null, null)) {
            AtomicInteger asked = new AtomicInteger();
            // the bucket closes while the first batch is read
            assertThat(
                            DvChangeList.adopt(
                                    store,
                                    LIST,
                                    0,
                                    changes,
                                    DvTestHooks.NONE,
                                    () -> asked.incrementAndGet() > 0))
                    .isNull();
            assertThat(asked).hasValue(1);
        }
    }

    @Test
    void testMarkedCheckpointWithoutItsRocksDbOpensEmpty() throws Exception {
        File restored = dir.resolve("restored").toFile();
        try (DvChangeListStore live =
                DvChangeListStore.open(dir.resolve("live").toFile(), null, null)) {
            write(live, LIST, 0, 5_000);
            try (Checkpoint checkpoint = Checkpoint.create(live.db())) {
                checkpoint.createCheckpoint(restored.getPath());
            }
        }
        // the checkpoint's SST files are there, but not the RocksDB's metadata
        for (File f : restored.listFiles((d, name) -> !name.endsWith(".sst"))) {
            Files.delete(f.toPath());
        }
        DvChangeListStore.markRestored(restored, 17, LIST);

        try (DvChangeListStore store = DvChangeListStore.open(restored, null, null)) {
            assertThat(store.restoredFrom()).isEqualTo(-1);
            assertThat(store.restoreFailure()).isNotNull();
            assertThat(count(store, LIST, 0, Long.MAX_VALUE)).isZero();
        }
    }

    @Test
    void testCorruptCheckpointOpensEmpty() throws Exception {
        File restored = dir.resolve("restored").toFile();
        try (DvChangeListStore live =
                DvChangeListStore.open(dir.resolve("live").toFile(), null, null)) {
            write(live, LIST, 0, 5_000);
            try (Checkpoint checkpoint = Checkpoint.create(live.db())) {
                checkpoint.createCheckpoint(restored.getPath());
            }
        }
        File[] ssts = restored.listFiles((d, name) -> name.endsWith(".sst"));
        assertThat(ssts).isNotEmpty();
        byte[] bytes = Files.readAllBytes(ssts[0].toPath());
        bytes[bytes.length / 3] ^= 0x10;
        Files.write(ssts[0].toPath(), bytes);
        DvChangeListStore.markRestored(restored, 17, LIST);

        try (DvChangeListStore store = DvChangeListStore.open(restored, null, null)) {
            assertThat(store.restoredFrom()).isEqualTo(-1);
            assertThat(store.restoreFailure()).isNotNull();
            assertThat(store.maxListIdAtOpen()).isZero();
            assertThat(count(store, LIST, 0, Long.MAX_VALUE)).isZero();
        }
    }

    @Test
    void testUnmarkedChangeListsAreNotKept() throws Exception {
        // what a leader left behind is rebuilt from the log, never read again
        try (DvChangeListStore store = DvChangeListStore.open(dir.toFile(), null, null)) {
            write(store, LIST, 0, 1_000);
        }
        try (DvChangeListStore store = DvChangeListStore.open(dir.toFile(), null, null)) {
            assertThat(store.maxListIdAtOpen()).isZero();
            assertThat(count(store, LIST, 0, Long.MAX_VALUE)).isZero();
        }
    }

    @Test
    void testDropOfRestoredListsKeepsTheInstalledOne() throws Exception {
        File restored = dir.resolve("restored").toFile();
        try (DvChangeListStore live =
                DvChangeListStore.open(dir.resolve("live").toFile(), null, null)) {
            write(live, 1, 0, 100);
            write(live, 2, 0, 100);
            write(live, 4, 0, 100);
            try (Checkpoint checkpoint = Checkpoint.create(live.db())) {
                checkpoint.createCheckpoint(restored.getPath());
            }
        }
        DvChangeListStore.markRestored(restored, 5, 2);

        try (DvChangeListStore store = DvChangeListStore.open(restored, null, null)) {
            write(store, 5, 0, 100);
            store.dropRestoredExcept(2);

            assertThat(count(store, 1, 0, Long.MAX_VALUE)).isZero();
            assertThat(count(store, 2, 0, Long.MAX_VALUE)).isEqualTo(100);
            assertThat(count(store, 4, 0, Long.MAX_VALUE)).isZero();
            // a change list the leader created after the open
            assertThat(count(store, 5, 0, Long.MAX_VALUE)).isEqualTo(100);
        }
    }

    /** Writes a change at each offset in [from, to), flushing every {@link #CHANGES_PER_FLUSH}. */
    private static void write(DvChangeListStore store, long listId, long from, long to)
            throws Exception {
        List<DvChangeList.Pending> batch = new ArrayList<>();
        for (long offset = from; offset < to; offset++) {
            byte[] key = ByteBuffer.allocate(Long.BYTES).putLong(offset * 7919).array();
            batch.add(new DvChangeList.Pending(offset, offset - 1, key));
            if (batch.size() == CHANGES_PER_FLUSH || offset == to - 1) {
                store.writePending(listId, batch);
                batch.clear();
                try (FlushOptions flush = new FlushOptions().setWaitForFlush(true)) {
                    store.db().flush(flush);
                }
            }
        }
    }

    private static byte[] pendingKey(long listId, long offset) {
        return ByteBuffer.allocate(2 * Long.BYTES).putLong(listId).putLong(offset).array();
    }

    private static long count(DvChangeListStore store, long listId, long from, long to)
            throws Exception {
        try (DvChangeListStore.PendingCursor cursor = store.pendingCursor(listId, null, from, to)) {
            long n = 0;
            int read;
            while ((read = cursor.nextLogVersions(10_000, Long.MAX_VALUE, new Roaring64Bitmap()))
                    > 0) {
                n += read;
            }
            return n;
        }
    }

    private static Set<String> files(DvChangeListStore store) {
        Set<String> names = new HashSet<>();
        for (LiveFileMetaData f : store.db().getLiveFilesMetaData()) {
            names.add(f.fileName());
        }
        return names;
    }
}
