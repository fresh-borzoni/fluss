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

package org.apache.fluss.lake.dv.index;

import org.apache.fluss.fs.FSDataInputStream;
import org.apache.fluss.fs.FSDataOutputStream;
import org.apache.fluss.fs.FileSystem;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.fs.TestFileSystem;
import org.apache.fluss.lake.dv.FilePos;
import org.apache.fluss.lake.dv.FormatVersions;
import org.apache.fluss.lake.dv.RowPosSstIndex;
import org.apache.fluss.metadata.TableBucket;

import io.github.fluss_contrib.rocksdb.EnvOptions;
import io.github.fluss_contrib.rocksdb.IngestExternalFileOptions;
import io.github.fluss_contrib.rocksdb.Options;
import io.github.fluss_contrib.rocksdb.ReadOptions;
import io.github.fluss_contrib.rocksdb.RocksDB;
import io.github.fluss_contrib.rocksdb.RocksIterator;
import io.github.fluss_contrib.rocksdb.SstFileReader;
import io.github.fluss_contrib.rocksdb.SstFileReaderIterator;
import io.github.fluss_contrib.rocksdb.SstFileWriter;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import javax.annotation.Nullable;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.attribute.FileTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.entry;

/** Tests for {@link FlussPositionIndexStore} and the {@link PositionIndexChangeBuilder} on it. */
class FlussPositionIndexStoreTest {

    private static final long TABLE_ID = 1L;
    private static final TableBucket B0 = new TableBucket(TABLE_ID, 0);

    @TempDir Path tempDir;

    private Path root;
    private FlussPositionIndexStore store;
    // the registrations of the test, as Fluss keeps them, oldest first
    private final List<PositionIndexStore.ChainEntry> chain = new ArrayList<>();
    // change id -> the registration its completion returned
    private final Map<Long, IndexRegistration> completed = new HashMap<>();

    @BeforeEach
    void setUp() throws IOException {
        root = Files.createDirectories(tempDir.resolve("lake"));
        store = new FlussPositionIndexStore(new FsPath(root.toUri()));
    }

    // ------------------------------------------------------------------------------------------
    // writing and reading a change
    // ------------------------------------------------------------------------------------------

    @Test
    void testBuilderChangeRoundTripsSortedWithTombstones() throws Exception {
        byte[] high = new byte[] {(byte) 0x80, 1}; // sorts after "k*" unsigned, before signed
        byte[] k1 = bytes("k1");
        byte[] k2 = bytes("k2");
        byte[] k3 = bytes("k3");
        Map<String, Integer> fileIds = new HashMap<>();
        fileIds.put("a.parquet", 1);
        fileIds.put("b.parquet", 2);
        TableBucket bucket = new TableBucket(TABLE_ID, 3L, 2);
        PositionIndexStore.ChainEntry registered =
                new PositionIndexChangeBuilder(store)
                        .add(bucket, fileIds)
                        .put(bucket, high, "b.parquet", 7)
                        .put(bucket, k2, "b.parquet", 5)
                        .put(bucket, k1, "a.parquet", 0)
                        .delete(bucket, k3)
                        .commit(9, -1, 100);
        chain.add(registered);

        assertThat(root.resolve("rowPos/9/3/rowpos.manifest")).exists();
        PositionIndexStore.BucketData data = store.readChange(chainEntry(100), bucket, dl());
        assertThat(data.fileId2Name).containsOnly(entry(1, "a.parquet"), entry(2, "b.parquet"));
        assertThat(data.removedFiles).isEmpty();
        assertThat(data.localSsts).hasSize(1);
        // unsigned key order; the k3 tombstone is not visible to reads
        assertThat(readSst(Paths.get(data.localSsts.get(0))))
                .containsExactly(
                        "k1=" + new FilePos(1, 0),
                        "k2=" + new FilePos(2, 5),
                        "80 01=" + new FilePos(2, 7));
    }

    @Test
    void testChangeWithRemovedFilesAndUntouchedBuckets() throws Exception {
        TableBucket b0 = new TableBucket(TABLE_ID, 5L, 0);
        TableBucket b1 = new TableBucket(TABLE_ID, 5L, 1);
        Map<TableBucket, PositionIndexStore.BucketChange> change = new HashMap<>();
        change.put(
                b0,
                new PositionIndexStore.BucketChange(
                        store.writeBucket(42, b0, entries("a", 4, 0)),
                        Collections.singletonMap(4, "n.parquet"),
                        Arrays.asList("old1.parquet", "old2.parquet")));
        commit(42, change);
        register(-1, 100, 42);

        PositionIndexStore.BucketData d0 = store.readChange(chainEntry(100), b0, dl());
        assertThat(d0.localSsts).hasSize(1);
        assertThat(d0.fileId2Name).containsOnly(entry(4, "n.parquet"));
        assertThat(d0.removedFiles).containsExactly("old1.parquet", "old2.parquet");
        // untouched: another bucket of the partition, another partition, no partition
        assertThat(store.readChange(chainEntry(100), b1, dl()).localSsts).isEmpty();
        assertThat(store.readChange(chainEntry(100), new TableBucket(TABLE_ID, 6L, 0), dl()))
                .isSameAs(PositionIndexStore.BucketData.EMPTY);
        assertThat(store.readChange(chainEntry(100), B0, dl()))
                .isSameAs(PositionIndexStore.BucketData.EMPTY);
    }

    @Test
    void testEmptyChangeIsCommittedAndReadsEmpty() throws Exception {
        commit(7, Collections.emptyMap());
        register(-1, 100, 7);
        assertThat(store.readChange(chainEntry(100), B0, dl()))
                .isSameAs(PositionIndexStore.BucketData.EMPTY);
    }

    @Test
    void testWriteBucketRejectsKeysOutOfOrder() {
        TreeMap<byte[], FilePos> wrong = new TreeMap<>((a, b) -> -compare(a, b)); // descending
        wrong.put(bytes("a"), new FilePos(1, 0));
        wrong.put(bytes("b"), new FilePos(1, 1));
        assertThatThrownBy(() -> store.writeBucket(1, B0, wrong.entrySet().iterator()))
                .isInstanceOf(IOException.class);
    }

    @Test
    void testCommitChangeChecksParts() throws Exception {
        PositionIndexStore.BucketPart part = store.writeBucket(5, B0, entries("a", 1, 0));
        Files.delete(root.resolve("rowPos/5/0/" + part.files.get(0).getFileName()));
        assertThatThrownBy(() -> commit(5, change(B0, part))).hasMessageContaining("is missing");
        assertThat(indexDir(5).resolve(RecoveryManifest.FILE_NAME)).doesNotExist();

        PositionIndexStore.BucketPart again = store.writeBucket(5, B0, entries("a", 1, 0));
        IndexRegistration registration = commit(5, change(B0, again));
        assertThat(registration.manifest())
                .isEqualTo(
                        new FsPath(
                                        new FsPath(root.toUri()),
                                        "rowPos/5/" + RecoveryManifest.FILE_NAME)
                                .toString());
    }

    @Test
    void testMissingDataOfARegisteredChangeFailsTheRead() throws Exception {
        PositionIndexStore.BucketPart part = store.writeBucket(5, B0, entries("a", 1, 0));
        commit(5, change(B0, part));
        register(-1, 100, 5);

        // an SST gone, like after a trim racing a reader
        Files.delete(root.resolve("rowPos/5/0/" + part.files.get(0).getFileName()));
        assertThatThrownBy(() -> store.readChange(chainEntry(100), B0, dl()))
                .isInstanceOf(IOException.class);
        Files.delete(root.resolve("rowPos/5/rowpos.manifest"));
        assertThatThrownBy(() -> store.readChange(chainEntry(100), B0, dl()))
                .isInstanceOf(IOException.class);
        // the whole change gone: never read as "no change"
        deleteRecursively(root.resolve("rowPos/5"));
        assertThatThrownBy(() -> store.readChange(chainEntry(100), B0, dl()))
                .hasMessageContaining("is gone");
    }

    /** A re-index split's lake splits are stored with the change until it commits. */
    @Test
    void testReindexPlanIsStoredWithTheChange() throws Exception {
        List<byte[]> lakeSplits =
                Arrays.asList(new byte[] {1, 2, 3}, new byte[0], new byte[70_000]);
        String reference = store.writeReindexPlan(7, 2, 5, lakeSplits);
        assertThat(reference).contains("rowPos/7/_plan/2");

        PositionIndexStore.ReindexPlan plan = PositionIndexStore.readReindexPlan(reference);
        assertThat(plan.splitSerializerVersion).isEqualTo(5);
        assertThat(plan.lakeSplits).hasSize(3);
        for (int i = 0; i < 3; i++) {
            assertThat(plan.lakeSplits.get(i)).isEqualTo(lakeSplits.get(i));
        }

        // an unregistered change's plan goes with it, a committed change drops its plans
        store.deleteChange(7);
        assertThat(indexDir(7)).doesNotExist();
        reference = store.writeReindexPlan(8, 0, 1, lakeSplits);
        commitEmpty(8);
        assertThat(indexDir(8).resolve("_plan")).doesNotExist();
        String gone = reference;
        assertThatThrownBy(() -> PositionIndexStore.readReindexPlan(gone))
                .isInstanceOf(IOException.class);
    }

    @Test
    void testDeleteOrphanChanges() throws Exception {
        store.writeBucket(10, B0, entries("a", 1, 0)); // a failed attempt: never committed
        commitEmpty(11); // committed, never registered: its lake commit failed
        commitEmpty(12);
        register(-1, 100, 12);

        // nothing is old enough yet
        assertThat(store.deleteOrphanChanges(chain, 3_600_000L, System.currentTimeMillis()))
                .isZero();
        assertThat(store.deleteOrphanChanges(chain, 0, System.currentTimeMillis())).isEqualTo(2);
        assertThat(indexDir(10)).doesNotExist();
        assertThat(indexDir(11)).doesNotExist();
        assertThat(indexDir(12)).exists();
        assertThat(store.readChange(chainEntry(100), B0, dl()))
                .isSameAs(PositionIndexStore.BucketData.EMPTY);
    }

    /**
     * A crash while the start marker is written leaves it empty on HDFS or a local file system. An
     * empty marker is also what a create in progress shows, so it ages from when it was written: a
     * young one is kept, an old one goes with its change.
     */
    @Test
    void testChangeWithAnEmptyStartMarkerAgesOut() throws Exception {
        store.writeBucket(10, B0, entries("k", 1, 0));
        store.writeBucket(11, B0, entries("k", 1, 0));
        for (long changeId : new long[] {10, 11}) {
            Files.write(
                    indexDir(changeId).resolve(FlussPositionIndexStore.CHANGE_STARTED),
                    new byte[0]);
        }
        age(indexDir(10), TimeUnit.HOURS.toMillis(2));

        assertThat(
                        store.deleteOrphanChanges(
                                chain, TimeUnit.HOURS.toMillis(1), System.currentTimeMillis()))
                .isEqualTo(1);
        assertThat(indexDir(10)).doesNotExist();
        assertThat(indexDir(11)).exists();
    }

    /**
     * On an object store, a writer whose create of a change's start marker races another writer's
     * waits for that marker instead of failing.
     */
    @Test
    void testWritersOfAChangeMarkItStartedConcurrently() throws Exception {
        FsPath lakeDir = new FsPath(TestFileSystem.SCHEME + "://" + root.toAbsolutePath());
        FlussPositionIndexStore objectStore = new FlussPositionIndexStore(lakeDir);
        ExecutorService pool = Executors.newFixedThreadPool(16);
        TestFileSystem.simulateObjectStoreWrites(true);
        try {
            // another writer of change 10 is uploading the marker
            FsPath started = startedMarker(lakeDir, 10);
            FSDataOutputStream other =
                    started.getFileSystem().create(started, FileSystem.WriteMode.NO_OVERWRITE);
            other.write(FormatVersions.withVersion(1, "1").getBytes(StandardCharsets.UTF_8));
            Future<PositionIndexStore.BucketPart> write =
                    pool.submit(() -> objectStore.writeBucket(10, B0, entries("a", 1, 0)));
            long deadline = System.currentTimeMillis() + 30_000;
            while (TestFileSystem.getRacingCreatesRefused() == 0 && !write.isDone()) {
                assertThat(System.currentTimeMillis()).isLessThan(deadline);
                Thread.sleep(1);
            }
            other.close();
            assertThat(write.get(30, TimeUnit.SECONDS).files).hasSize(1);
            assertThat(TestFileSystem.getRacingCreatesRefused()).isPositive();
            assertThat(readText(started)).isEqualTo("v1\n1");

            // many writers of one change at once
            int writers = 16;
            CyclicBarrier barrier = new CyclicBarrier(writers);
            List<Future<PositionIndexStore.BucketPart>> writes = new ArrayList<>();
            for (int b = 0; b < writers; b++) {
                TableBucket bucket = new TableBucket(TABLE_ID, b);
                writes.add(
                        pool.submit(
                                () -> {
                                    barrier.await();
                                    return objectStore.writeBucket(11, bucket, entries("k", 1, 0));
                                }));
            }
            for (Future<PositionIndexStore.BucketPart> w : writes) {
                assertThat(w.get(30, TimeUnit.SECONDS).files).hasSize(1);
            }
        } finally {
            TestFileSystem.simulateObjectStoreWrites(false);
            pool.shutdownNow();
        }
        assertThat(Long.parseLong(readText(startedMarker(lakeDir, 11)).substring(3)))
                .isLessThanOrEqualTo(System.currentTimeMillis());
        // both changes are failed attempts by now
        assertThat(objectStore.deleteOrphanChanges(chain, 0, System.currentTimeMillis()))
                .isEqualTo(2);
    }

    private static FsPath startedMarker(FsPath lakeDir, long changeId) {
        return new FsPath(
                new FsPath(new FsPath(lakeDir, "rowPos"), String.valueOf(changeId)),
                FlussPositionIndexStore.CHANGE_STARTED);
    }

    private static String readText(FsPath path) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (FSDataInputStream in = path.getFileSystem().open(path)) {
            byte[] buf = new byte[256];
            int n;
            while ((n = in.read(buf)) > 0) {
                bytes.write(buf, 0, n);
            }
        }
        return new String(bytes.toByteArray(), StandardCharsets.UTF_8);
    }

    /**
     * A change directory a delete left without its start marker is an orphan like any other: it
     * ages from when the orphan removal first sees it.
     */
    @Test
    void testPartlyDeletedChangeAgesOut() throws Exception {
        Path part = Files.createDirectories(indexDir(55).resolve("0"));
        Files.write(part.resolve("sst_0.sst"), new byte[] {1});

        assertThat(store.deleteOrphanChanges(chain, 3_600_000L, System.currentTimeMillis()))
                .isZero();
        assertThat(indexDir(55)).exists();
        assertThat(store.deleteOrphanChanges(chain, 0, System.currentTimeMillis())).isEqualTo(1);
        assertThat(indexDir(55)).doesNotExist();
    }

    // ------------------------------------------------------------------------------------------
    // checkpoints
    // ------------------------------------------------------------------------------------------

    @Test
    void testCheckpointRoundTripAndRetention() throws Exception {
        TableBucket bucket = new TableBucket(TABLE_ID, 9L, 1);
        for (int i = 0; i < 3; i++) {
            commitEmpty(i + 1);
            register(i == 0 ? -1 : 99 + i, 100 + i, i + 1);
        }
        File sst = Files.write(tempDir.resolve("full.sst"), new byte[] {1, 2, 3}).toFile();

        store.writeCheckpoint(chainEntry(100), bucket, sst, Collections.singletonMap(1, "a"));
        store.writeCheckpoint(chainEntry(101), bucket, null, Collections.emptyMap()); // empty
        store.writeCheckpoint(chainEntry(102), bucket, sst, Collections.singletonMap(2, "b"));

        // writers never delete: the trim drops what newer checkpoints make redundant
        assertThat(checkpointChanges(bucket)).containsExactly(1L, 2L, 3L);
        assertThat(store.latestCheckpoint(bucket, chain, 2).snapshotId).isEqualTo(102);
        assertThat(store.latestCheckpoint(bucket, chain, 1).chainIndex).isEqualTo(1);
        assertThat(store.latestCheckpoint(bucket, chain, 0).snapshotId).isEqualTo(100);
        assertThat(store.latestCheckpoint(new TableBucket(TABLE_ID, 9L, 0), chain, 2)).isNull();

        PositionIndexStore.BucketData full =
                store.readCheckpoint(store.latestCheckpoint(bucket, chain, 2), bucket, dl());
        assertThat(full.fileId2Name).containsOnly(entry(2, "b"));
        assertThat(Files.readAllBytes(Paths.get(full.localSsts.get(0)))).containsExactly(1, 2, 3);
        assertThat(
                        store.readCheckpoint(store.latestCheckpoint(bucket, chain, 1), bucket, dl())
                                .localSsts)
                .isEmpty();
    }

    @Test
    void testMissingCheckpointDataFailsTheRead() throws Exception {
        commitEmpty(1);
        register(-1, 100, 1);
        File sst = Files.write(tempDir.resolve("full.sst"), new byte[] {1}).toFile();
        store.writeCheckpoint(chainEntry(100), B0, sst, Collections.singletonMap(1, "a"));
        PositionIndexStore.Checkpoint cp = store.latestCheckpoint(B0, chain, 0);

        // an index with an SST is never read as an empty index
        Files.delete(checkpointFile(B0, 1, ".sst"));
        assertThatThrownBy(() -> store.readCheckpoint(cp, B0, dl()))
                .isInstanceOf(IOException.class);
        // deleted by retention while a rebuild picked it
        deleteRecursively(checkpointDir(null, 0).resolve("1"));
        assertThatThrownBy(() -> store.readCheckpoint(cp, B0, dl()))
                .hasMessageContaining("is gone");
    }

    /**
     * A leader finds its newest checkpoint at or before the target by reading the {@code _DONE} of
     * the registrations from the target back; it lists nothing.
     */
    @Test
    void testLatestCheckpointReadsTheRegistrationsBackWithoutListing() throws Exception {
        store = testFsStore();
        for (int i = 0; i < 5; i++) {
            commitEmpty(i + 1);
            register(i == 0 ? -1 : 99 + i, 100 + i, i + 1);
        }
        store.writeCheckpoint(chainEntry(101), B0, null, Collections.singletonMap(1, "a"));
        store.writeCheckpoint(chainEntry(103), B0, null, Collections.singletonMap(2, "b"));

        TestFileSystem.recordWrites(true);
        TestFileSystem.recordLists(true);
        try {
            assertThat(store.latestCheckpoint(B0, chain, 4).chainIndex).isEqualTo(3);
            assertThat(store.latestCheckpoint(B0, chain, 2).snapshotId).isEqualTo(101);
            assertThat(store.latestCheckpoint(B0, chain, 0)).isNull();
            assertThat(store.latestCheckpoint(new TableBucket(TABLE_ID, 1), chain, 4)).isNull();
            assertThat(
                            store.readCheckpoint(store.latestCheckpoint(B0, chain, 4), B0, dl())
                                    .fileId2Name)
                    .containsOnly(entry(2, "b"));
            assertThat(TestFileSystem.getRecordedWrites()).isEmpty();
        } finally {
            TestFileSystem.recordLists(false);
            TestFileSystem.recordWrites(false);
        }
    }

    /**
     * Two writers of one checkpoint, such as an old and a new leader of the bucket: the first
     * writer's whole checkpoint stays, and the second writes nothing.
     */
    @Test
    void testTwoWritersOfOneCheckpointLeaveAWholeOne() throws Exception {
        commitEmpty(1);
        register(-1, 100, 1);
        File first = Files.write(tempDir.resolve("first.sst"), new byte[] {1}).toFile();
        File second = Files.write(tempDir.resolve("second.sst"), new byte[] {2, 2}).toFile();
        store.writeCheckpoint(chainEntry(100), B0, first, Collections.singletonMap(1, "a"));
        store.writeCheckpoint(chainEntry(100), B0, second, Collections.singletonMap(2, "b"));

        PositionIndexStore.BucketData data =
                store.readCheckpoint(store.latestCheckpoint(B0, chain, 0), B0, dl());
        assertThat(data.fileId2Name).containsOnly(entry(1, "a"));
        assertThat(Files.readAllBytes(Paths.get(data.localSsts.get(0)))).containsExactly(1);
        try (Stream<Path> files = Files.list(checkpointDir(null, 0).resolve("1"))) {
            assertThat(files.filter(f -> f.toString().endsWith(".sst")).count()).isEqualTo(1);
        }
    }

    /**
     * A {@code _DONE} cut short by a crash, or of a newer version, does not count; the next older
     * checkpoint does.
     */
    @Test
    void testCheckpointCutShortOrOfANewerVersionIsSkipped() throws Exception {
        for (int i = 0; i < 3; i++) {
            commitEmpty(i + 1);
            register(i == 0 ? -1 : 99 + i, 100 + i, i + 1);
        }
        store.writeCheckpoint(chainEntry(100), B0, null, Collections.singletonMap(1, "a"));
        store.writeCheckpoint(chainEntry(101), B0, null, Collections.singletonMap(2, "b"));
        store.writeCheckpoint(chainEntry(102), B0, null, Collections.singletonMap(3, "c"));
        Path done101 =
                checkpointDir(null, 0).resolve("2").resolve(FlussPositionIndexStore.CKPT_DONE);
        String text = read(done101);
        Files.write(done101, bytes(text.substring(0, text.indexOf("end"))));
        Path done102 =
                checkpointDir(null, 0).resolve("3").resolve(FlussPositionIndexStore.CKPT_DONE);
        Files.write(done102, bytes("v" + (IndexLayout.CHECKPOINT_VERSION + 1) + "\nfuture\n"));

        PositionIndexStore.Checkpoint cp = store.latestCheckpoint(B0, chain, 2);
        assertThat(cp.snapshotId).isEqualTo(100);
        assertThat(store.readCheckpoint(cp, B0, dl()).fileId2Name).containsOnly(entry(1, "a"));
    }

    /**
     * A {@code _DONE} cut short inside a file record reads as cut short too: a leader takes the
     * older checkpoint, and the trim's listing does not fail on it.
     */
    @Test
    void testCheckpointCutShortInsideAFileRecordIsSkipped() throws Exception {
        for (int i = 0; i < 2; i++) {
            commitEmpty(i + 1);
            register(i == 0 ? -1 : 99 + i, 100 + i, i + 1);
        }
        store.writeCheckpoint(chainEntry(100), B0, null, Collections.singletonMap(1, "a"));
        store.writeCheckpoint(chainEntry(101), B0, null, Collections.singletonMap(2, "b"));
        Path done101 =
                checkpointDir(null, 0).resolve("2").resolve(FlussPositionIndexStore.CKPT_DONE);
        String text = read(done101);
        // the dictionary's record ends after its name, before its size
        int cut =
                text.indexOf(IndexLayout.CKPT_DICT_SUFFIX) + IndexLayout.CKPT_DICT_SUFFIX.length();
        Files.write(done101, bytes(text.substring(0, cut)));

        PositionIndexStore.Checkpoint cp = store.latestCheckpoint(B0, chain, 1);
        assertThat(cp.snapshotId).isEqualTo(100);
        assertThat(store.readCheckpoint(cp, B0, dl()).fileId2Name).containsOnly(entry(1, "a"));
        store.trim(
                chain,
                Collections.singletonList(B0),
                Collections::emptyList,
                0,
                PositionIndexStore.DroppedPartitions.NONE,
                System.currentTimeMillis());
    }

    /**
     * A second writer of a checkpoint that crashes while it publishes, on a file system without
     * atomic writes, leaves the first writer's whole checkpoint readable: it never rewrites a
     * complete {@code _DONE}.
     */
    @Test
    void testSecondWriterOfACheckpointCrashingLeavesTheFirstOne() throws Exception {
        store = testFsStore();
        commitEmpty(1);
        register(-1, 100, 1);
        store.writeCheckpoint(chainEntry(100), B0, null, Collections.singletonMap(1, "a"));

        TestFileSystem.crashWrites(FlussPositionIndexStore.CKPT_DONE, 4);
        try {
            store.writeCheckpoint(chainEntry(100), B0, null, Collections.singletonMap(2, "b"));
        } catch (IOException e) {
            assertThat(e).hasMessageContaining("Injected crash");
        } finally {
            TestFileSystem.crashWrites(null, 0);
        }

        PositionIndexStore.Checkpoint cp = store.latestCheckpoint(B0, chain, 0);
        assertThat(cp).isNotNull();
        assertThat(store.readCheckpoint(cp, B0, dl()).fileId2Name).containsOnly(entry(1, "a"));
    }

    /**
     * Two writers of a checkpoint that both found no {@code _DONE}: the one that publishes second
     * never tears the first one's whole {@code _DONE}, also when it crashes while writing on a file
     * system without atomic writes.
     */
    @Test
    void testConcurrentWritersOfACheckpointLeaveTheFirstWholeOne() throws Exception {
        store = testFsStore();
        commitEmpty(1);
        register(-1, 100, 1);
        CyclicBarrier bothFoundNone = new CyclicBarrier(2);
        CountDownLatch firstPublished = new CountDownLatch(1);
        AtomicReference<Thread> second = new AtomicReference<>();
        // a writer's first file comes after its look for a _DONE
        TestFileSystem.beforeCreate(
                path -> {
                    if (path.getName().endsWith(IndexLayout.CKPT_DICT_SUFFIX)) {
                        try {
                            bothFoundNone.await(1, TimeUnit.MINUTES);
                            if (Thread.currentThread() == second.get()) {
                                assertThat(firstPublished.await(1, TimeUnit.MINUTES)).isTrue();
                            }
                        } catch (Exception e) {
                            throw new IOException(e);
                        }
                    }
                });
        ExecutorService writers = Executors.newFixedThreadPool(2);
        try {
            Future<?> first =
                    writers.submit(
                            () -> {
                                store.writeCheckpoint(
                                        chainEntry(100),
                                        B0,
                                        null,
                                        Collections.singletonMap(1, "a"));
                                return null;
                            });
            Future<?> late =
                    writers.submit(
                            () -> {
                                second.set(Thread.currentThread());
                                store.writeCheckpoint(
                                        chainEntry(100),
                                        B0,
                                        null,
                                        Collections.singletonMap(2, "b"));
                                return null;
                            });
            first.get(1, TimeUnit.MINUTES);
            TestFileSystem.crashWrites(FlussPositionIndexStore.CKPT_DONE, 4);
            firstPublished.countDown();
            try {
                late.get(1, TimeUnit.MINUTES);
            } catch (ExecutionException e) {
                assertThat(e.getCause()).hasMessageContaining("Injected crash");
            }
        } finally {
            TestFileSystem.crashWrites(null, 0);
            TestFileSystem.beforeCreate(null);
            writers.shutdownNow();
        }

        PositionIndexStore.Checkpoint cp = store.latestCheckpoint(B0, chain, 0);
        assertThat(cp).isNotNull();
        assertThat(store.readCheckpoint(cp, B0, dl()).fileId2Name).containsOnly(entry(1, "a"));
    }

    /**
     * A checkpoint whose {@code _DONE} is whole but whose files are not does not count: the trim
     * builds it again before it moves its cut there, so the bucket stays readable.
     */
    @Test
    void testTrimBuildsACheckpointWithDamagedFilesAgain() throws Exception {
        Model model = new Model();
        for (int r = 0; r < 3; r++) {
            model.round(r, singletonPuts(B0, "k" + r), Collections.emptyMap());
        }
        // a whole _DONE at the history's end whose dictionary is gone
        serverCheckpoint(B0, 2);
        Files.delete(checkpointFile(B0, 1002, IndexLayout.CKPT_DICT_SUFFIX));

        PositionIndexStore.TrimResult result =
                store.trim(
                        chain,
                        Collections.singletonList(B0),
                        Collections::emptyList,
                        0,
                        PositionIndexStore.DroppedPartitions.NONE,
                        System.currentTimeMillis());

        assertThat(result.keepFrom).isEqualTo(102L);
        assertThat(rebuild(B0)).isEqualTo(model.of(B0));
    }

    /** A manifest of another table's index is refused, never read as this table's. */
    @Test
    void testRecoveryManifestOfAnotherTableIsRefused() throws Exception {
        commitEmpty(1);
        FlussPositionIndexStore other =
                new FlussPositionIndexStore(
                        new FsPath(Files.createDirectories(tempDir.resolve("other")).toUri()));
        String manifest = completed.get(1L).manifest();
        assertThat(store.readRecoveryManifest(manifest).baseSnapshotId()).isEqualTo(-1);
        assertThatThrownBy(() -> other.readRecoveryManifest(manifest))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("is not a recovery manifest of the position index");
        assertThatThrownBy(
                        () ->
                                other.readChange(
                                        new PositionIndexStore.ChainEntry(-1, 100, manifest),
                                        B0,
                                        dl()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    /**
     * A round publishes its change and completes it, and a leader catches up, rebuilds and
     * checkpoints: none of it lists the store.
     */
    @Test
    void testRoundsAndRebuildsListNothing() throws Exception {
        store = testFsStore();
        TestFileSystem.recordWrites(true);
        TestFileSystem.recordLists(true);
        try {
            long stagingId = StagedIndexPart.stagingIdOf(TABLE_ID, 7L);
            PositionIndexStore.BucketPart staged;
            try (PositionIndexStore.StagedPartWriter writer =
                    store.stageBucket(stagingId, B0, "w_", null)) {
                writer.put(bytes("k1"), new FilePos(0, 0));
                staged = writer.finish();
            }
            IndexFileIds ids = new IndexFileIds(IndexRegistration.NO_FILE_ID);
            int first = ids.allocate(1);
            PositionIndexStore.BucketPart part =
                    store.publishStaged(
                            stagingId, 10, B0, staged, Collections.singletonMap(0, first));
            IndexRegistration registration =
                    store.commitChange(
                            10,
                            IndexRegistration.EMPTY_LAKE,
                            ids.max(),
                            Collections.singletonMap(
                                    B0,
                                    new PositionIndexStore.BucketChange(
                                            part,
                                            Collections.singletonMap(first, "a.parquet"),
                                            Collections.emptyList())));
            assertThat(store.readRecoveryManifest(registration.manifest()).maxFileId()).isZero();
            chain.add(new PositionIndexStore.ChainEntry(-1, 100, registration.manifest()));
            store.deleteChange(stagingId);

            // a leader catches up, checkpoints, and a new leader rebuilds from the checkpoint
            assertThat(store.readChange(chain.get(0), B0, dl()).localSsts).hasSize(1);
            store.writeCheckpoint(chain.get(0), B0, null, Collections.singletonMap(0, "a.parquet"));
            PositionIndexStore.Checkpoint cp = store.latestCheckpoint(B0, chain, 0);
            assertThat(store.readCheckpoint(cp, B0, dl()).fileId2Name)
                    .containsOnly(entry(0, "a.parquet"));
            assertThat(TestFileSystem.getRecordedWrites()).noneMatch(op -> op.startsWith("list "));
        } finally {
            TestFileSystem.recordLists(false);
            TestFileSystem.recordWrites(false);
        }
    }

    // ------------------------------------------------------------------------------------------
    // trim
    // ------------------------------------------------------------------------------------------

    /**
     * Each bucket holds the chain at its newest checkpoint, keeping {@code keepExtra} more
     * registrations; the trim deletes the checkpoints below the cut but no change, which goes only
     * once Fluss dropped its registration.
     */
    @Test
    void testTrimCutsBelowEveryBucketsNewestCheckpoint() throws Exception {
        TableBucket a = new TableBucket(TABLE_ID, 0);
        TableBucket b = new TableBucket(TABLE_ID, 1);
        Model model = new Model();
        for (int r = 0; r < 10; r++) {
            Map<TableBucket, List<String>> puts = new HashMap<>();
            puts.put(a, Collections.singletonList("a" + r));
            puts.put(b, Arrays.asList("b" + r, "b0"));
            model.round(r, puts, Collections.emptyMap());
        }
        serverCheckpoint(a, 2);
        serverCheckpoint(a, 6);
        serverCheckpoint(b, 4);
        serverCheckpoint(b, 8);
        Set<Long> changesBefore = changeDirs();

        PositionIndexStore.TrimResult result =
                store.trim(
                        chain,
                        Arrays.asList(a, b),
                        Collections::emptyList,
                        1,
                        PositionIndexStore.DroppedPartitions.NONE,
                        System.currentTimeMillis());

        assertThat(result.keepFrom).isEqualTo(model.snapshots.get(5));
        assertThat(result.trimmed).isEqualTo(chain.subList(0, 5));
        assertThat(result.chainLength).isEqualTo(5);
        assertThat(result.holdingBuckets).isZero();
        assertThat(checkpointChanges(a)).containsExactly(1006L);
        assertThat(checkpointChanges(b)).containsExactly(1008L);
        // the registrations stay until Fluss drops them, so their changes do too
        assertThat(changeDirs()).isEqualTo(changesBefore);

        store.deleteChanges(dropRegistrations(5));
        assertThat(changeDirs()).hasSize(changesBefore.size() - 5);
        assertThat(rebuild(a)).isEqualTo(model.of(a));
        assertThat(rebuild(b)).isEqualTo(model.of(b));
    }

    @Test
    void testNothingToTrim() throws Exception {
        PositionIndexStore.TrimResult empty =
                store.trim(
                        chain,
                        Collections.singletonList(B0),
                        Collections::emptyList,
                        0,
                        PositionIndexStore.DroppedPartitions.NONE,
                        System.currentTimeMillis());
        assertThat(empty.keepFrom).isNull();

        Model model = new Model();
        for (int r = 0; r < 3; r++) {
            model.round(r, singletonPuts(B0, "k" + r), Collections.emptyMap());
        }
        // no bucket with data
        assertThat(
                        store.trim(
                                        chain,
                                        Collections.emptyList(),
                                        Collections::emptyList,
                                        0,
                                        PositionIndexStore.DroppedPartitions.NONE,
                                        System.currentTimeMillis())
                                .keepFrom)
                .isNull();
        // the newest checkpoint is at the chain's start
        serverCheckpoint(B0, 0);
        PositionIndexStore.TrimResult result =
                store.trim(
                        chain,
                        Collections.singletonList(B0),
                        Collections::emptyList,
                        0,
                        PositionIndexStore.DroppedPartitions.NONE,
                        System.currentTimeMillis());
        assertThat(result.keepFrom).isNull();
        assertThat(result.trimmed).isEmpty();
        assertThat(result.chainLength).isEqualTo(3);
    }

    /**
     * A bucket without a checkpoint gets one built at the chain's end, from the changes that touch
     * it; one that cannot be built holds the chain at its start.
     */
    @Test
    void testBucketWithoutCheckpointHoldsTheChainUntilItIsBuilt() throws Exception {
        TableBucket a = new TableBucket(TABLE_ID, 0);
        TableBucket b = new TableBucket(TABLE_ID, 1);
        Model model = new Model();
        for (int r = 0; r < 6; r++) {
            Map<TableBucket, List<String>> puts = new HashMap<>();
            puts.put(a, Collections.singletonList("a" + r));
            if (r % 2 == 0) {
                puts.put(b, Collections.singletonList("b" + r));
            }
            model.round(r, puts, Collections.emptyMap());
        }
        serverCheckpoint(a, 4);
        // b's first change is gone: its checkpoint cannot be built
        Path lost = indexDir(1000).resolve("1");
        Path aside = Files.move(lost, tempDir.resolve("aside"));
        PositionIndexStore.TrimResult held =
                store.trim(
                        chain,
                        Arrays.asList(a, b),
                        Collections::emptyList,
                        0,
                        PositionIndexStore.DroppedPartitions.NONE,
                        System.currentTimeMillis());
        assertThat(held.keepFrom).isNull();
        assertThat(held.holdingBuckets).isEqualTo(1);
        assertThat(held.failedBuilds).isEqualTo(1);
        assertThat(checkpointChanges(b)).isEmpty();

        Files.move(aside, lost);
        PositionIndexStore.TrimResult built =
                store.trim(
                        chain,
                        Arrays.asList(a, b),
                        Collections::emptyList,
                        0,
                        PositionIndexStore.DroppedPartitions.NONE,
                        System.currentTimeMillis());
        assertThat(checkpointChanges(b)).containsExactly(1005L);
        assertThat(built.keepFrom).isEqualTo(model.snapshots.get(4));
        store.deleteChanges(dropRegistrations(4));
        assertThat(rebuild(a)).isEqualTo(model.of(a));
        assertThat(rebuild(b)).isEqualTo(model.of(b));
    }

    /**
     * On a chain that does not start at the empty lake, a bucket without a checkpoint is built only
     * if it had no rows at the chain's first snapshot: dropped registrations may hold them.
     */
    @Test
    void testBucketWithoutCheckpointOnATrimmedChain() throws Exception {
        TableBucket a = new TableBucket(TABLE_ID, 0);
        TableBucket fresh = new TableBucket(TABLE_ID, 1);
        Model model = new Model();
        for (int r = 0; r < 6; r++) {
            Map<TableBucket, List<String>> puts = new HashMap<>();
            puts.put(a, Collections.singletonList("a" + r));
            if (r >= 4) {
                puts.put(fresh, Collections.singletonList("f" + r));
            }
            model.round(r, puts, Collections.emptyMap());
        }
        serverCheckpoint(a, 3);
        store.deleteChanges(dropRegistrations(3));
        // a lost its checkpoint: the chain's changes do not hold all its rows
        Path aside = Files.move(checkpointDir(null, 0), tempDir.resolve("aside"));
        assertThatThrownBy(
                        () ->
                                store.trim(
                                        chain,
                                        Arrays.asList(a, fresh),
                                        () -> Collections.singletonList(a),
                                        0,
                                        PositionIndexStore.DroppedPartitions.NONE,
                                        System.currentTimeMillis()))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("have no checkpoint");
        assertThat(checkpointChanges(fresh)).isEmpty();

        // a fresh bucket whose rows all came after the chain's start is built from it
        Files.move(aside, checkpointDir(null, 0));
        serverCheckpoint(a, 2);
        PositionIndexStore.TrimResult result =
                store.trim(
                        chain,
                        Arrays.asList(a, fresh),
                        () -> Collections.singletonList(a),
                        0,
                        PositionIndexStore.DroppedPartitions.NONE,
                        System.currentTimeMillis());
        assertThat(checkpointChanges(fresh)).containsExactly(1005L);
        assertThat(result.keepFrom).isEqualTo(model.snapshots.get(5));
        assertThat(rebuild(fresh)).isEqualTo(model.of(fresh));
    }

    /**
     * The buckets of an old partition that only the first rounds write do not hold the chain. The
     * trim builds their checkpoints, and every bucket still rebuilds to the model's index.
     */
    @Test
    void testIdleBucketsOfOldPartitionsDoNotHoldTheChain() throws Exception {
        TableBucket old0 = new TableBucket(TABLE_ID, 1L, 0);
        TableBucket old1 = new TableBucket(TABLE_ID, 1L, 1);
        TableBucket active = new TableBucket(TABLE_ID, 2L, 0);
        List<TableBucket> buckets = Arrays.asList(old0, old1, active);
        Model model = new Model();
        int rounds = 60;
        for (int r = 0; r < rounds; r++) {
            Map<TableBucket, List<String>> puts = new HashMap<>();
            Map<TableBucket, List<String>> deletes = new HashMap<>();
            puts.put(active, Arrays.asList("a" + r, "a0"));
            if (r < 3) {
                // the old partition: inserts, an update and a delete, then nothing
                puts.put(old0, Arrays.asList("o" + r, "o0"));
                puts.put(old1, Collections.singletonList("p" + r));
                if (r == 2) {
                    deletes.put(old1, Collections.singletonList("p0"));
                }
            }
            model.round(r, puts, deletes);
        }
        // old0 is checkpointed once, before its last change, and old1 never; the active bucket's
        // checkpoint lags the chain's end
        serverCheckpoint(old0, 1);
        serverCheckpoint(active, 50);

        PositionIndexStore.TrimResult result =
                store.trim(
                        chain,
                        buckets,
                        Collections::emptyList,
                        1,
                        PositionIndexStore.DroppedPartitions.NONE,
                        System.currentTimeMillis());

        // held only by the active bucket's checkpoint at chain index 50
        assertThat(result.trimmed).hasSize(49);
        store.deleteChanges(dropRegistrations(49));
        for (TableBucket bucket : buckets) {
            assertThat(store.latestCheckpoint(bucket, chain, chain.size() - 1))
                    .as("checkpoint of %s", bucket)
                    .isNotNull();
            assertThat(rebuild(bucket)).as("index of %s", bucket).isEqualTo(model.of(bucket));
        }
        // the active bucket's server checkpoints again; the next trim follows it and the idle
        // buckets' checkpoints stay their newest ones
        serverCheckpoint(active, chain.size() - 1);
        model.round(rounds, singletonPuts(active, "late"), Collections.emptyMap());
        PositionIndexStore.TrimResult more =
                store.trim(
                        chain,
                        buckets,
                        Collections::emptyList,
                        1,
                        PositionIndexStore.DroppedPartitions.NONE,
                        System.currentTimeMillis());
        assertThat(more.trimmed).isNotEmpty();
        store.deleteChanges(dropRegistrations(more.trimmed.size()));
        assertThat(chain.size()).isLessThanOrEqualTo(3);
        for (TableBucket bucket : buckets) {
            assertThat(rebuild(bucket)).as("index of %s", bucket).isEqualTo(model.of(bucket));
            assertThat(checkpointDirs(bucket)).hasSizeLessThanOrEqualTo(2);
        }
        // the old partition is written again: it rebuilds from the kept checkpoint and the change
        model.round(rounds + 1, singletonPuts(old0, "o1"), Collections.emptyMap());
        assertThat(rebuild(old0)).isEqualTo(model.of(old0));
    }

    /** A trim reads each registration's recovery manifest once, not once per bucket. */
    @Test
    void testTrimReadsEachRecoveryManifestOnce() throws Exception {
        AtomicInteger reads = new AtomicInteger();
        store =
                new FlussPositionIndexStore(new FsPath(root.toUri())) {
                    @Override
                    protected RecoveryManifest recoveryManifest(String manifest)
                            throws IOException {
                        reads.incrementAndGet();
                        return super.recoveryManifest(manifest);
                    }
                };
        for (int i = 0; i < 5; i++) {
            commitEmpty(i + 1);
            register(i == 0 ? -1 : 99 + i, 100 + i, i + 1);
        }
        List<TableBucket> buckets = new ArrayList<>();
        for (int b = 0; b < 4; b++) {
            TableBucket bucket = new TableBucket(TABLE_ID, b);
            buckets.add(bucket);
            store.writeCheckpoint(chainEntry(104), bucket, null, Collections.emptyMap());
        }

        store.trim(
                chain,
                buckets,
                Collections::emptyList,
                0,
                PositionIndexStore.DroppedPartitions.NONE,
                System.currentTimeMillis());

        assertThat(reads).hasValue(chain.size());
    }

    /**
     * Incomplete checkpoints and complete ones of registrations not on the chain may still be in
     * flight: they go only once old.
     */
    @Test
    void testIncompleteAndOffChainCheckpointsGoOnceOld() throws Exception {
        Model model = new Model();
        for (int r = 0; r < 3; r++) {
            model.round(r, singletonPuts(B0, "k" + r), Collections.emptyMap());
        }
        serverCheckpoint(B0, 2);
        // a checkpoint without _DONE, and one of a change no registration names
        Path incomplete = Files.createDirectories(checkpointDir(null, 0).resolve("77"));
        Files.write(incomplete.resolve("x.sst"), new byte[] {1});
        commitEmpty(88);
        store.writeCheckpoint(
                new PositionIndexStore.ChainEntry(102, 103, completed.get(88L).manifest()),
                B0,
                null,
                Collections.emptyMap());

        store.trim(
                chain,
                Collections.singletonList(B0),
                Collections::emptyList,
                0,
                PositionIndexStore.DroppedPartitions.NONE,
                System.currentTimeMillis());
        assertThat(checkpointChanges(B0)).containsExactly(77L, 88L, 1002L);

        age(checkpointDir(null, 0).resolve("77"), IndexCheckpoints.STALE_MILLIS);
        age(checkpointDir(null, 0).resolve("88"), IndexCheckpoints.STALE_MILLIS);
        store.trim(
                chain,
                Collections.singletonList(B0),
                Collections::emptyList,
                0,
                PositionIndexStore.DroppedPartitions.NONE,
                System.currentTimeMillis());
        assertThat(checkpointChanges(B0)).containsExactly(1002L);
    }

    /**
     * The trim deletes the checkpoints of dropped partitions it is not given, all told before it
     * deletes any; a failed lookup deletes nothing.
     */
    @Test
    void testTrimDeletesTheCheckpointsOfDroppedPartitions() throws Exception {
        TableBucket live = new TableBucket(TABLE_ID, 1L, 0);
        TableBucket gone = new TableBucket(TABLE_ID, 7L, 0);
        TableBucket recreated = new TableBucket(TABLE_ID, 9L, 0);
        Model model = new Model();
        for (int r = 0; r < 3; r++) {
            Map<TableBucket, List<String>> puts = new HashMap<>();
            puts.put(live, Collections.singletonList("l" + r));
            puts.put(gone, Collections.singletonList("g" + r));
            model.round(r, puts, Collections.emptyMap());
        }
        serverCheckpoint(live, 2);
        serverCheckpoint(gone, 1);
        store.writeCheckpoint(chain.get(2), recreated, null, Collections.emptyMap());

        assertThatThrownBy(
                        () ->
                                store.trim(
                                        chain,
                                        Collections.singletonList(live),
                                        Collections::emptyList,
                                        0,
                                        partitionId -> {
                                            throw new IOException("lookup failed");
                                        },
                                        System.currentTimeMillis()))
                .hasMessageContaining("lookup failed");
        assertThat(checkpointChanges(gone)).containsExactly(1001L);

        PositionIndexStore.TrimResult result =
                store.trim(
                        chain,
                        Collections.singletonList(live),
                        Collections::emptyList,
                        0,
                        partitionId -> partitionId == 7L,
                        System.currentTimeMillis());
        assertThat(result.keepFrom).isEqualTo(model.snapshots.get(2));
        assertThat(root.resolve(FlussPositionIndexStore.CKPT_DIR).resolve("7")).doesNotExist();
        assertThat(checkpointChanges(recreated)).containsExactly(1002L);
    }

    /**
     * The changes of registrations Fluss dropped are orphans; {@link
     * PositionIndexStore#deleteChanges} deletes them at once.
     */
    @Test
    void testChangesOfDroppedRegistrationsAreOrphans() throws Exception {
        Model model = new Model();
        for (int r = 0; r < 4; r++) {
            model.round(r, singletonPuts(B0, "k" + r), Collections.emptyMap());
        }
        List<PositionIndexStore.ChainEntry> dropped = dropRegistrations(2);
        assertThat(store.deleteOrphanChanges(chain, 3_600_000L, System.currentTimeMillis()))
                .isZero();
        assertThat(store.deleteOrphanChanges(chain, 0, System.currentTimeMillis())).isEqualTo(2);
        assertThat(changeDirs()).containsExactlyInAnyOrder(1002L, 1003L);
        // deleting them again is a no-op
        store.deleteChanges(dropped);
        store.deleteChanges(dropRegistrations(1));
        assertThat(changeDirs()).containsExactly(1003L);
    }

    /** A change leaves out the buckets it does not touch, and partitions without any of them. */
    @Test
    void testChangeLeavesOutUntouchedBuckets() throws Exception {
        TableBucket touched = new TableBucket(TABLE_ID, 5L, 0);
        TableBucket untouchedOfPartition = new TableBucket(TABLE_ID, 5L, 1);
        TableBucket untouchedPartition = new TableBucket(TABLE_ID, 9L, 0);
        IndexRegistration registration =
                new PositionIndexChangeBuilder(store)
                        .add(touched, Collections.singletonMap("a.parquet", 1))
                        .put(touched, bytes("k"), "a.parquet", 0)
                        .add(untouchedOfPartition, Collections.emptyMap())
                        .add(untouchedPartition, Collections.emptyMap())
                        .commit(11, 100);

        RecoveryManifest recovery = store.readRecoveryManifest(registration.manifest());
        assertThat(recovery.buckets()).containsOnly(entry(5L, Collections.singleton(0)));
        assertThat(recovery.baseSnapshotId()).isEqualTo(100);
        assertThat(recovery.maxFileId()).isEqualTo(1);
        assertThat(indexDir(11).resolve("9")).doesNotExist();
        RowPosSstIndex manifest =
                RowPosSstIndex.fromJsonBytes(
                        Files.readAllBytes(indexDir(11).resolve("5").resolve("rowpos.manifest")),
                        "rowpos.manifest");
        assertThat(manifest.getBucketIds()).containsExactly(0);
    }

    /** The logical index of every bucket as rounds change it, and the rounds as changes. */
    private final class Model {
        final Map<TableBucket, TreeMap<String, FilePos>> index = new HashMap<>();
        final Map<Integer, Long> snapshots = new HashMap<>();
        final IndexFileIds fileIds = new IndexFileIds(IndexRegistration.NO_FILE_ID);

        /** Commits and registers round r: its puts in a new data file per bucket, its deletes. */
        void round(
                int r, Map<TableBucket, List<String>> puts, Map<TableBucket, List<String>> deletes)
                throws IOException {
            PositionIndexChangeBuilder builder = new PositionIndexChangeBuilder(store);
            Set<TableBucket> buckets = new HashSet<>(puts.keySet());
            buckets.addAll(deletes.keySet());
            int fileId = buckets.isEmpty() ? 0 : fileIds.allocate(buckets.size());
            for (TableBucket bucket : buckets) {
                String file = "r" + r + "-" + bucket.getPartitionId() + "-" + bucket.getBucket();
                TreeMap<String, FilePos> idx = index.computeIfAbsent(bucket, k -> new TreeMap<>());
                List<String> keys = puts.getOrDefault(bucket, Collections.emptyList());
                builder.add(
                        bucket,
                        keys.isEmpty()
                                ? Collections.emptyMap()
                                : Collections.singletonMap(file, fileId));
                for (int pos = 0; pos < keys.size(); pos++) {
                    builder.put(bucket, bytes(keys.get(pos)), file, pos);
                    idx.put(keys.get(pos), new FilePos(fileId, pos));
                }
                for (String key : deletes.getOrDefault(bucket, Collections.emptyList())) {
                    builder.delete(bucket, bytes(key));
                    idx.remove(key);
                }
                fileId++;
            }
            long changeId = 1000 + r;
            long snapshotId = 100 + r;
            long base = snapshots.getOrDefault(r - 1, -1L);
            completed.put(changeId, builder.commit(changeId, base));
            register(base, snapshotId, changeId);
            snapshots.put(r, snapshotId);
        }

        Map<String, FilePos> of(TableBucket bucket) {
            return index.getOrDefault(bucket, new TreeMap<>());
        }
    }

    private static Map<TableBucket, List<String>> singletonPuts(TableBucket bucket, String key) {
        return Collections.singletonMap(bucket, Collections.singletonList(key));
    }

    /** Checkpoints a bucket at chain index {@code upTo} as its tablet server would. */
    private void serverCheckpoint(TableBucket bucket, int upTo) throws Exception {
        File dir = dl();
        File sst = new File(dir, "export.sst");
        Map<Integer, String> dict = new HashMap<>();
        long n = merge(indexParts(bucket, chain, upTo), new File(dir, "db"), sst, dict);
        store.writeCheckpoint(chain.get(upTo), bucket, n > 0 ? sst : null, dict);
    }

    /**
     * Rebuilds a bucket's index at the chain's end as a tablet server does: from its latest
     * checkpoint and the changes after it, or from the whole chain if it has none. Fails for a
     * bucket without a checkpoint once the chain is trimmed.
     */
    private Map<String, FilePos> rebuild(TableBucket bucket) throws Exception {
        File dir = dl();
        File sst = new File(dir, "export.sst");
        Map<Integer, String> dict = new HashMap<>();
        long n = merge(indexParts(bucket, chain, chain.size() - 1), new File(dir, "db"), sst, dict);
        Map<String, FilePos> out = new TreeMap<>();
        if (n > 0) {
            try (Options options = new Options();
                    SstFileReader reader = new SstFileReader(options);
                    ReadOptions readOptions = new ReadOptions()) {
                reader.open(sst.getPath());
                try (SstFileReaderIterator it = reader.newIterator(readOptions)) {
                    for (it.seekToFirst(); it.isValid(); it.next()) {
                        out.put(
                                new String(it.key(), StandardCharsets.UTF_8),
                                FilePos.decode(it.value()));
                    }
                }
            }
        }
        return out;
    }

    private List<PositionIndexStore.BucketData> indexParts(
            TableBucket bucket, List<PositionIndexStore.ChainEntry> chain, int upTo)
            throws IOException {
        List<PositionIndexStore.BucketData> parts = new ArrayList<>();
        PositionIndexStore.Checkpoint cp = store.latestCheckpoint(bucket, chain, upTo);
        if (cp == null && chain.get(0).parentSnapshotId != IndexRegistration.EMPTY_LAKE) {
            throw new AssertionError("no checkpoint of " + bucket + " covers the trimmed chain");
        }
        int from = 0;
        if (cp != null) {
            parts.add(store.readCheckpoint(cp, bucket, dl()));
            from = cp.chainIndex + 1;
        }
        for (int i = from; i <= upTo; i++) {
            parts.add(store.readChange(chain.get(i), bucket, dl()));
        }
        return parts;
    }

    /**
     * Applies checkpoints and changes in order to an empty index as a tablet server does, and
     * exports it without the entries of removed files.
     */
    private static long merge(
            List<PositionIndexStore.BucketData> parts,
            File dbDir,
            File sst,
            Map<Integer, String> dict)
            throws Exception {
        RocksDB.loadLibrary();
        Map<String, Integer> idOfPath = new HashMap<>();
        try (Options options = new Options().setCreateIfMissing(true);
                RocksDB db = RocksDB.open(options, dbDir.getPath());
                IngestExternalFileOptions ingest = new IngestExternalFileOptions()) {
            for (PositionIndexStore.BucketData part : parts) {
                part.fileId2Name.forEach(
                        (id, path) -> {
                            dict.put(id, path);
                            idOfPath.put(path, id);
                        });
                if (!part.localSsts.isEmpty()) {
                    db.ingestExternalFile(part.localSsts, ingest);
                }
                for (String removed : part.removedFiles) {
                    Integer id = idOfPath.remove(removed);
                    if (id != null) {
                        dict.remove(id);
                    }
                }
            }
            long n = 0;
            try (EnvOptions envOptions = new EnvOptions();
                    SstFileWriter writer = new SstFileWriter(envOptions, options);
                    ReadOptions readOptions = new ReadOptions();
                    RocksIterator it = db.newIterator(readOptions)) {
                for (it.seekToFirst(); it.isValid(); it.next()) {
                    if (dict.containsKey(FilePos.decode(it.value()).fileId())) {
                        if (n++ == 0) {
                            writer.open(sst.getPath());
                        }
                        writer.put(it.key(), it.value());
                    }
                }
                if (n > 0) {
                    writer.finish();
                }
            }
            return n;
        }
    }

    private Set<Long> changeDirs() throws IOException {
        Set<Long> out = new HashSet<>();
        try (Stream<Path> files = Files.list(root.resolve("rowPos"))) {
            files.map(p -> p.getFileName().toString())
                    .filter(name -> name.matches("\\d+"))
                    .forEach(name -> out.add(Long.parseLong(name)));
        }
        return out;
    }

    /** The changes of the bucket's checkpoint directories, sorted. */
    private List<Long> checkpointChanges(TableBucket bucket) throws IOException {
        List<Long> out = new ArrayList<>();
        for (String name : checkpointDirs(bucket)) {
            out.add(Long.parseLong(name));
        }
        Collections.sort(out);
        return out;
    }

    /** The file of the bucket's checkpoint at change {@code changeId} with the suffix. */
    private Path checkpointFile(TableBucket bucket, long changeId, String suffix)
            throws IOException {
        Path dir =
                checkpointDir(bucket.getPartitionId(), bucket.getBucket())
                        .resolve(String.valueOf(changeId));
        try (Stream<Path> files = Files.list(dir)) {
            return files.filter(f -> f.getFileName().toString().endsWith(suffix))
                    .findFirst()
                    .orElseThrow(() -> new AssertionError("no " + suffix + " in " + dir));
        }
    }

    private List<String> checkpointDirs(TableBucket bucket) throws IOException {
        Path dir = checkpointDir(bucket.getPartitionId(), bucket.getBucket());
        if (!Files.isDirectory(dir)) {
            return Collections.emptyList();
        }
        try (Stream<Path> files = Files.list(dir)) {
            return files.map(p -> p.getFileName().toString()).sorted().collect(Collectors.toList());
        }
    }

    // ------------------------------------------------------------------------------------------
    // staged parts of tiering writers
    // ------------------------------------------------------------------------------------------

    @Test
    void testStagedPartIsPublishedWithItsDeletesAndKeys() throws Exception {
        TableBucket bucket = new TableBucket(TABLE_ID, 3L, 2);
        long stagingId = StagedIndexPart.stagingIdOf(TABLE_ID, 1234L);
        byte[] high = new byte[] {(byte) 0x80, 1};
        PositionIndexStore.BucketPart staged;
        try (PositionIndexStore.StagedPartWriter writer =
                store.stageBucket(stagingId, bucket, "w1_", tempDir.toFile())) {
            writer.put(bytes("k1"), new FilePos(0, 0));
            writer.delete(bytes("k2"));
            writer.put(bytes("k3"), new FilePos(1, 4));
            writer.put(high, new FilePos(0, 1));
            // keys must ascend
            assertThatThrownBy(() -> writer.put(bytes("k0"), new FilePos(0, 2)))
                    .isInstanceOf(IOException.class);
            staged = writer.finish();
        }
        assertThat(staged.files).hasSize(1);
        assertThat(staged.files.get(0).getFileName()).isEqualTo("w1_sst_0.sst");
        assertThat(root.resolve("rowPos/" + stagingId + "/3/2/w1_sst_0.sst")).exists();
        // nothing local is left behind
        try (Stream<Path> local = Files.list(tempDir)) {
            assertThat(local.map(p -> p.getFileName().toString()))
                    .noneMatch(n -> n.startsWith("fluss-pkidx-stage-"));
        }

        Map<Integer, Integer> newIds = new HashMap<>();
        newIds.put(0, 7);
        newIds.put(1, 8);
        PositionIndexStore.BucketPart part =
                store.publishStaged(stagingId, 42, bucket, staged, newIds);
        Map<Integer, String> added = new HashMap<>();
        added.put(7, "a.parquet");
        added.put(8, "b.parquet");
        commit(
                42,
                Collections.singletonMap(
                        bucket,
                        new PositionIndexStore.BucketChange(part, added, Collections.emptyList())));
        register(-1, 100, 42);
        PositionIndexStore.BucketData data = store.readChange(chainEntry(100), bucket, dl());
        assertThat(data.fileId2Name).containsOnly(entry(7, "a.parquet"), entry(8, "b.parquet"));
        assertThat(data.localSsts).hasSize(1);
        Path sst = Paths.get(data.localSsts.get(0));
        assertThat(readSst(sst))
                .containsExactly(
                        "k1=" + new FilePos(7, 0),
                        "k3=" + new FilePos(8, 4),
                        "80 01=" + new FilePos(7, 1));
        // the delete reaches the tablet servers as a tombstone
        assertThat(deletions(sst)).isEqualTo(1);

        // the staged part stays for another attempt of the round, until its staging change goes
        assertThat(store.publishStaged(stagingId, 43, bucket, staged, newIds).files)
                .isEqualTo(part.files);
        store.deleteChange(stagingId);
        assertThat(root.resolve("rowPos/" + stagingId)).doesNotExist();
        assertThatThrownBy(() -> store.publishStaged(stagingId, 44, bucket, staged, newIds))
                .isInstanceOf(IOException.class);
    }

    @Test
    void testPublishingAStagedPartNeedsAnIdForEveryFile() throws Exception {
        long stagingId = StagedIndexPart.stagingIdOf(TABLE_ID, 1L);
        PositionIndexStore.BucketPart staged;
        try (PositionIndexStore.StagedPartWriter writer =
                store.stageBucket(stagingId, B0, "", null)) {
            writer.put(bytes("k1"), new FilePos(3, 0));
            staged = writer.finish();
        }
        assertThatThrownBy(
                        () ->
                                store.publishStaged(
                                        stagingId, 9, B0, staged, Collections.singletonMap(0, 5)))
                .hasMessageContaining("no new id for file id 3");
    }

    @Test
    void testStagedPartsOfAnAbandonedRoundAreOrphans() throws Exception {
        long stagingId = StagedIndexPart.stagingIdOf(TABLE_ID, 5L);
        try (PositionIndexStore.StagedPartWriter writer =
                store.stageBucket(stagingId, B0, "", null)) {
            writer.delete(bytes("k1"));
            assertThat(writer.finish().files).hasSize(1);
        }
        // an unfinished writer stores nothing more
        PositionIndexStore.StagedPartWriter unfinished =
                store.stageBucket(stagingId, B0, "x_", null);
        unfinished.put(bytes("k1"), new FilePos(0, 0));
        unfinished.close();
        assertThat(root.resolve("rowPos/" + stagingId + "/0/x_sst_0.sst")).doesNotExist();
        assertThat(store.deleteOrphanChanges(chain, 0, System.currentTimeMillis())).isEqualTo(1);
        assertThat(root.resolve("rowPos/" + stagingId)).doesNotExist();
    }

    // ------------------------------------------------------------------------------------------
    // helpers
    // ------------------------------------------------------------------------------------------

    /**
     * Completes a change on top of the last registered snapshot, with the largest file id it adds
     * or the registered one.
     */
    private IndexRegistration commit(
            long changeId, Map<TableBucket, PositionIndexStore.BucketChange> change)
            throws IOException {
        long base = chain.isEmpty() ? -1 : chain.get(chain.size() - 1).snapshotId;
        long maxFileId = registeredMaxFileId();
        for (PositionIndexStore.BucketChange c : change.values()) {
            for (int id : c.addedFiles.keySet()) {
                maxFileId = Math.max(maxFileId, id);
            }
        }
        IndexRegistration registration = store.commitChange(changeId, base, maxFileId, change);
        completed.put(changeId, registration);
        return registration;
    }

    private void commitEmpty(long changeId) throws IOException {
        commit(changeId, Collections.emptyMap());
    }

    /** Registers snapshot {@code snapshotId} with change {@code changeId}, as Fluss would. */
    private PositionIndexStore.ChainEntry register(long parent, long snapshotId, long changeId) {
        PositionIndexStore.ChainEntry e =
                new PositionIndexStore.ChainEntry(
                        parent, snapshotId, completed.get(changeId).manifest());
        chain.add(e);
        return e;
    }

    private long registeredMaxFileId() {
        long max = IndexRegistration.NO_FILE_ID;
        for (IndexRegistration r : completed.values()) {
            max = Math.max(max, r.maxFileId());
        }
        return max;
    }

    private PositionIndexStore.ChainEntry chainEntry(long snapshotId) {
        for (PositionIndexStore.ChainEntry e : chain) {
            if (e.snapshotId == snapshotId) {
                return e;
            }
        }
        throw new AssertionError("snapshot " + snapshotId + " not in the chain");
    }

    /** Drops the first {@code count} registrations, as Fluss does once a trim's cut applies. */
    private List<PositionIndexStore.ChainEntry> dropRegistrations(int count) {
        List<PositionIndexStore.ChainEntry> dropped = new ArrayList<>(chain.subList(0, count));
        chain.subList(0, count).clear();
        return dropped;
    }

    private static long deletions(Path sst) throws Exception {
        try (Options options = new Options();
                SstFileReader reader = new SstFileReader(options)) {
            reader.open(sst.toString());
            return reader.getTableProperties().getNumDeletions();
        }
    }

    private static Map<TableBucket, PositionIndexStore.BucketChange> change(
            TableBucket bucket, PositionIndexStore.BucketPart part) {
        return Collections.singletonMap(
                bucket,
                new PositionIndexStore.BucketChange(
                        part, Collections.emptyMap(), Collections.emptyList()));
    }

    private static Iterator<Map.Entry<byte[], FilePos>> entries(String key, int fileId, long pos) {
        TreeMap<byte[], FilePos> m = new TreeMap<>(FlussPositionIndexStoreTest::compare);
        m.put(bytes(key), new FilePos(fileId, pos));
        return m.entrySet().iterator();
    }

    private static int compare(byte[] a, byte[] b) {
        return PositionIndexChangeBuilder.compareUnsigned(a, b);
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private File dl() throws IOException {
        return Files.createTempDirectory(tempDir, "dl").toFile();
    }

    private static void deleteRecursively(Path p) throws IOException {
        try (Stream<Path> files = Files.walk(p)) {
            files.sorted(java.util.Comparator.reverseOrder()).forEach(f -> f.toFile().delete());
        }
    }

    /** A store of the same table on the test file system, whose creates a test can interpose on. */
    private FlussPositionIndexStore testFsStore() {
        return new FlussPositionIndexStore(
                new FsPath(TestFileSystem.SCHEME + "://" + root.toAbsolutePath()));
    }

    /** Makes a directory and its files look {@code millis} old. */
    private static void age(Path dir, long millis) throws IOException {
        FileTime then = FileTime.fromMillis(System.currentTimeMillis() - millis);
        try (Stream<Path> files = Files.walk(dir)) {
            for (Path p : files.collect(Collectors.toList())) {
                Files.setLastModifiedTime(p, then);
            }
        }
    }

    private Path checkpointDir(@Nullable Long partitionId, int bucket) {
        return root.resolve(FlussPositionIndexStore.CKPT_DIR)
                .resolve(partitionId == null ? "" : String.valueOf(partitionId))
                .resolve(String.valueOf(bucket));
    }

    private Path indexDir(long indexId) {
        return root.resolve("rowPos").resolve(String.valueOf(indexId));
    }

    private static String read(Path path) throws IOException {
        return new String(Files.readAllBytes(path), StandardCharsets.UTF_8);
    }

    private static List<String> readSst(Path sst) throws Exception {
        RocksDB.loadLibrary();
        List<String> out = new ArrayList<>();
        try (Options options = new Options();
                SstFileReader reader = new SstFileReader(options);
                ReadOptions readOptions = new ReadOptions()) {
            reader.open(sst.toString());
            try (SstFileReaderIterator it = reader.newIterator(readOptions)) {
                for (it.seekToFirst(); it.isValid(); it.next()) {
                    out.add(keyString(it.key()) + "=" + FilePos.decode(it.value()));
                }
            }
        }
        return out;
    }

    private static String keyString(byte[] key) {
        if (key.length > 0 && (key[0] & 0x80) != 0) {
            StringBuilder sb = new StringBuilder();
            for (byte b : key) {
                if (sb.length() > 0) {
                    sb.append(' ');
                }
                sb.append(String.format("%02x", b & 0xff));
            }
            return sb.toString();
        }
        return new String(key, StandardCharsets.UTF_8);
    }
}
