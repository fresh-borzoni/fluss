/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.fluss.lake.dv.index;

import org.apache.fluss.fs.FsPath;
import org.apache.fluss.fs.TestFileSystem;
import org.apache.fluss.lake.dv.FilePos;
import org.apache.fluss.metadata.TableBucket;

import io.github.fluss_contrib.rocksdb.Options;
import io.github.fluss_contrib.rocksdb.ReadOptions;
import io.github.fluss_contrib.rocksdb.RocksDB;
import io.github.fluss_contrib.rocksdb.SstFileReader;
import io.github.fluss_contrib.rocksdb.SstFileReaderIterator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Pins the files of {@link FlussPositionIndexStore}: their paths, their bytes and the order in
 * which each operation creates and deletes them. The files outlive software versions and the order
 * makes a crash at any point safe, so any change here changes the on-storage protocol.
 */
class FlussPositionIndexStoreGoldenTest {

    private static final long TABLE_ID = 1L;
    private static final TableBucket P7B1 = new TableBucket(TABLE_ID, 7L, 1);
    private static final TableBucket P8B0 = new TableBucket(TABLE_ID, 8L, 0);
    private static final Comparator<TableBucket> BUCKETS =
            Comparator.comparing(
                            (TableBucket b) -> b.getPartitionId() == null ? -1 : b.getPartitionId())
                    .thenComparingInt(TableBucket::getBucket);

    @TempDir Path tempDir;

    private Path root;
    private String prefix;
    private FlussPositionIndexStore store;
    private final List<String> trace = new ArrayList<>();

    @BeforeEach
    void setUp() throws IOException {
        root = Files.createDirectories(tempDir.resolve("lake"));
        prefix = root.toAbsolutePath() + "/";
        store =
                new FlussPositionIndexStore(
                        new FsPath(TestFileSystem.SCHEME + "://" + root.toAbsolutePath()),
                        tempDir.resolve("tmp").toFile());
    }

    @AfterEach
    void tearDown() {
        TestFileSystem.recordWrites(false);
    }

    @Test
    void testWritesOfAChange() throws Exception {
        long stagingId = 500;
        PositionIndexStore.BucketPart[] staged = new PositionIndexStore.BucketPart[1];
        step(
                "stageBucket",
                () -> {
                    try (PositionIndexStore.StagedPartWriter w =
                            store.stageBucket(stagingId, P7B1, "w0-", null)) {
                        w.put(bytes("k1"), new FilePos(0, 5));
                        w.delete(bytes("k2"));
                        w.put(bytes("k3"), new FilePos(1, 300));
                        staged[0] = w.finish();
                    }
                });
        String stagedTree = tree();

        PositionIndexStore.BucketPart[] published = new PositionIndexStore.BucketPart[1];
        Map<Integer, Integer> newIds = new HashMap<>();
        newIds.put(0, 0);
        newIds.put(1, 1);
        step(
                "publishStaged",
                () -> published[0] = store.publishStaged(stagingId, 10, P7B1, staged[0], newIds));

        PositionIndexStore.BucketPart[] handedOff = new PositionIndexStore.BucketPart[1];
        step("writeBucket", () -> handedOff[0] = store.writeBucket(10, P8B0, entries("k4", 2, 2)));
        step(
                "writeReindexPlan",
                () ->
                        store.writeReindexPlan(
                                10, 0, 3, Arrays.asList(new byte[] {1, 2}, new byte[0])));
        String planHex = hex(Files.readAllBytes(changeDir(10).resolve("_plan").resolve("0")));

        Map<TableBucket, PositionIndexStore.BucketChange> change = new TreeMap<>(BUCKETS);
        Map<Integer, String> added = new TreeMap<>();
        added.put(0, "a.parquet");
        added.put(1, "b.parquet");
        change.put(
                P7B1,
                new PositionIndexStore.BucketChange(
                        published[0], added, Collections.singletonList("old.parquet")));
        change.put(
                P8B0,
                new PositionIndexStore.BucketChange(
                        handedOff[0],
                        Collections.singletonMap(2, "c.parquet"),
                        Collections.emptyList()));
        IndexRegistration[] registration = new IndexRegistration[1];
        step("commitChange", () -> registration[0] = store.commitChange(10, -1, 2, change));
        assertThat(registration[0])
                .isEqualTo(
                        new IndexRegistration(
                                TestFileSystem.SCHEME
                                        + ":"
                                        + prefix
                                        + "rowPos/10/recovery.manifest",
                                -1,
                                2));
        // a manifest records each SST's length, which depends on the host that wrote it
        assertThat(published[0].files.get(0).getFileSize())
                .isEqualTo(Files.size(changeDir(10).resolve("7/1/w0-sst_0.sst")));
        assertThat(handedOff[0].files.get(0).getFileSize())
                .isEqualTo(Files.size(changeDir(10).resolve("8/0/sst_0.sst")));

        assertThat(trace)
                .containsExactly(
                        "# stageBucket",
                        "create NO_OVERWRITE rowPos/500/_STARTED",
                        "create OVERWRITE rowPos/500/7/1/w0-sst_0.sst",
                        "# publishStaged",
                        "create NO_OVERWRITE rowPos/10/_STARTED",
                        "create OVERWRITE rowPos/10/7/1/w0-sst_0.sst",
                        "# writeBucket",
                        "create OVERWRITE rowPos/10/8/0/sst_0.sst",
                        "# writeReindexPlan",
                        "create OVERWRITE rowPos/10/_plan/0",
                        "# commitChange",
                        "create OVERWRITE rowPos/10/7/rowpos.manifest",
                        "create OVERWRITE rowPos/10/8/rowpos.manifest",
                        "create OVERWRITE rowPos/10/recovery.manifest",
                        "delete -r rowPos/10/_plan true");
        assertThat(stagedTree)
                .isEqualTo(
                        lines(
                                "rowPos/500/7/1/w0-sst_0.sst = sst 6b31=0005 6b32= 6b33=01ac02"
                                        + " deletions=0",
                                "rowPos/500/_STARTED = v1\\n<millis>"));
        assertThat(planHex).isEqualTo("00000001000000030000000200000002010200000000");
        assertThat(tree())
                .isEqualTo(
                        lines(
                                "rowPos/10/7/1/w0-sst_0.sst = sst 6b31=0005 6b33=01ac02"
                                        + " deletions=1",
                                "rowPos/10/7/rowpos.manifest = {\"version\":1,\"sstValueVersion\":1,"
                                        + "\"buckets\":{\"1\":{\"rowPosSstFiles\":[{\"name\":"
                                        + "\"w0-sst_0.sst\",\"size\":<bytes>}],\"fileId2Name\":"
                                        + "[{\"fileId\":0,\"name\":\"a.parquet\"},{\"fileId\":1,"
                                        + "\"name\":\"b.parquet\"}],\"replacedFiles\":"
                                        + "[\"old.parquet\"]}}}",
                                "rowPos/10/8/0/sst_0.sst = sst 6b34=0202 deletions=0",
                                "rowPos/10/8/rowpos.manifest = {\"version\":1,\"sstValueVersion\":1,"
                                        + "\"buckets\":{\"0\":{\"rowPosSstFiles\":[{\"name\":"
                                        + "\"sst_0.sst\",\"size\":<bytes>}],"
                                        + "\"fileId2Name\":[{\"fileId\":2,\"name\":"
                                        + "\"c.parquet\"}],\"replacedFiles\":[]}}}",
                                "rowPos/10/_STARTED = v1\\n<millis>",
                                "rowPos/10/recovery.manifest = {\"version\":1,\"base_snapshot_id\":-1,"
                                        + "\"max_file_id\":2,\"partitions\":[{\"partition_id\":7,"
                                        + "\"buckets\":[1]},{\"partition_id\":8,\"buckets\":[0]}]}",
                                "rowPos/500/7/1/w0-sst_0.sst = sst 6b31=0005 6b32= 6b33=01ac02"
                                        + " deletions=0",
                                "rowPos/500/_STARTED = v1\\n<millis>"));
    }

    @Test
    void testCheckpointsTrimAndOrphans() throws Exception {
        List<PositionIndexStore.ChainEntry> chain = new ArrayList<>();
        chain.add(commit(10, -1, 100, P7B1, "k1", 0, 5, "a.parquet"));
        chain.add(commit(11, 100, 101, P8B0, "k2", 1, 6, "b.parquet"));
        chain.add(entry(12, 101, 102, store.commitChange(12, 101, 1, Collections.emptyMap())));
        chain.add(entry(13, 102, 103, store.commitChange(13, 102, 1, Collections.emptyMap())));
        PositionIndexStore.BucketData change10 =
                store.readChange(chain.get(0), P7B1, tempDir.resolve("dl").toFile());

        step(
                "writeCheckpoint",
                () -> {
                    store.writeCheckpoint(
                            chain.get(1),
                            P7B1,
                            new File(change10.localSsts.get(0)),
                            Collections.singletonMap(0, "a.parquet"));
                    store.writeCheckpoint(
                            chain.get(3),
                            P7B1,
                            new File(change10.localSsts.get(0)),
                            Collections.singletonMap(0, "a.parquet"));
                });
        PositionIndexStore.TrimResult[] trimmed = new PositionIndexStore.TrimResult[1];
        step(
                "trim",
                () ->
                        trimmed[0] =
                                store.trim(
                                        chain,
                                        Arrays.asList(P7B1, P8B0),
                                        Collections::emptyList,
                                        0,
                                        PositionIndexStore.DroppedPartitions.NONE,
                                        System.currentTimeMillis()));
        assertThat(trimmed[0].keepFrom).isEqualTo(103);
        step("deleteChanges", () -> store.deleteChanges(trimmed[0].trimmed));

        // a failed attempt's change and an abandoned staging part
        store.writeBucket(20, P7B1, entries("k9", 9, 9));
        store.stageBucket(501, P8B0, "", null).close();
        store.writeBucket(21, P7B1, entries("k8", 8, 8));
        Files.delete(changeDir(21).resolve("_STARTED"));
        step("deleteChange", () -> store.deleteChange(20));
        step(
                "deleteOrphanChanges",
                () ->
                        store.deleteOrphanChanges(
                                chain.subList(3, 4), 0, System.currentTimeMillis()));

        assertThat(trace)
                .containsExactly(
                        "# writeCheckpoint",
                        "create OVERWRITE rowPos/_ckpt/7/1/11/<attempt>.sst",
                        "create OVERWRITE rowPos/_ckpt/7/1/11/<attempt>.dict",
                        "create NO_OVERWRITE rowPos/_ckpt/7/1/11/_DONE",
                        "create OVERWRITE rowPos/_ckpt/7/1/13/<attempt>.sst",
                        "create OVERWRITE rowPos/_ckpt/7/1/13/<attempt>.dict",
                        "create NO_OVERWRITE rowPos/_ckpt/7/1/13/_DONE",
                        "# trim",
                        "create OVERWRITE rowPos/_ckpt/8/0/13/<attempt>.sst",
                        "create OVERWRITE rowPos/_ckpt/8/0/13/<attempt>.dict",
                        "create NO_OVERWRITE rowPos/_ckpt/8/0/13/_DONE",
                        "delete rowPos/_ckpt/7/1/11/_DONE true",
                        "delete -r rowPos/_ckpt/7/1/11 true",
                        "# deleteChanges",
                        "delete rowPos/10/recovery.manifest true",
                        "delete -r rowPos/10 true",
                        "delete rowPos/11/recovery.manifest true",
                        "delete -r rowPos/11 true",
                        "delete rowPos/12/recovery.manifest true",
                        "delete -r rowPos/12 true",
                        "# deleteChange",
                        "delete rowPos/20/recovery.manifest false",
                        "delete -r rowPos/20 true",
                        "# deleteOrphanChanges",
                        "create NO_OVERWRITE rowPos/21/_STARTED",
                        "delete rowPos/21/recovery.manifest false",
                        "delete -r rowPos/21 true",
                        "delete rowPos/501/recovery.manifest false",
                        "delete -r rowPos/501 true");
        assertThat(tree())
                .isEqualTo(
                        lines(
                                "rowPos/13/_STARTED = v1\\n<millis>",
                                "rowPos/13/recovery.manifest = {\"version\":1,\"base_snapshot_id\":102,"
                                        + "\"max_file_id\":1,\"partitions\":[]}",
                                "rowPos/_ckpt/7/1/13/<attempt>.dict = 0\\ta.parquet\\n",
                                "rowPos/_ckpt/7/1/13/<attempt>.sst = sst 6b31=0005 deletions=0",
                                "rowPos/_ckpt/7/1/13/_DONE = v3\\nfile <attempt>.sst <bytes>\\nfile"
                                        + " <attempt>.dict 12\\nend\\n",
                                "rowPos/_ckpt/8/0/13/<attempt>.dict = 1\\tb.parquet\\n",
                                "rowPos/_ckpt/8/0/13/<attempt>.sst = sst 6b32=0106 deletions=0",
                                "rowPos/_ckpt/8/0/13/_DONE = v3\\nfile <attempt>.sst <bytes>\\nfile"
                                        + " <attempt>.dict 12\\nend\\n"));
    }

    @Test
    void testEmptyCheckpointsAreWrittenAndNeverDeletedByTheirWriters() throws Exception {
        List<PositionIndexStore.ChainEntry> chain = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            long base = i == 0 ? -1 : 99 + i;
            chain.add(
                    entry(
                            10 + i,
                            base,
                            100 + i,
                            store.commitChange(10 + i, base, -1, Collections.emptyMap())));
        }
        for (int i = 0; i < 3; i++) {
            PositionIndexStore.ChainEntry e = chain.get(i);
            step(
                    "writeCheckpoint " + e.snapshotId,
                    () -> store.writeCheckpoint(e, P7B1, null, Collections.emptyMap()));
        }

        assertThat(trace)
                .containsExactly(
                        "# writeCheckpoint 100",
                        "create OVERWRITE rowPos/_ckpt/7/1/10/<attempt>.dict",
                        "create NO_OVERWRITE rowPos/_ckpt/7/1/10/_DONE",
                        "# writeCheckpoint 101",
                        "create OVERWRITE rowPos/_ckpt/7/1/11/<attempt>.dict",
                        "create NO_OVERWRITE rowPos/_ckpt/7/1/11/_DONE",
                        "# writeCheckpoint 102",
                        "create OVERWRITE rowPos/_ckpt/7/1/12/<attempt>.dict",
                        "create NO_OVERWRITE rowPos/_ckpt/7/1/12/_DONE");
        assertThat(tree())
                .contains(
                        lines(
                                "rowPos/_ckpt/7/1/10/<attempt>.dict = ",
                                "rowPos/_ckpt/7/1/10/_DONE = v3\\nfile <attempt>.dict 0\\nend\\n"));
    }

    /**
     * The trim is the only operation that lists: the buckets' checkpoints and the partitions with
     * checkpoints. Orphan removal lists the changes.
     */
    @Test
    void testOnlyMaintenanceLists() throws Exception {
        List<PositionIndexStore.ChainEntry> chain = new ArrayList<>();
        chain.add(entry(10, -1, 100, store.commitChange(10, -1, -1, Collections.emptyMap())));
        chain.add(entry(11, 100, 101, store.commitChange(11, 100, -1, Collections.emptyMap())));
        store.writeCheckpoint(chain.get(1), P7B1, null, Collections.emptyMap());
        store.writeCheckpoint(chain.get(1), P8B0, null, Collections.emptyMap());
        TestFileSystem.recordLists(true);
        try {
            step(
                    "trim",
                    () ->
                            store.trim(
                                    chain,
                                    Arrays.asList(P7B1, P8B0),
                                    Collections::emptyList,
                                    0,
                                    PositionIndexStore.DroppedPartitions.NONE,
                                    System.currentTimeMillis()));
            step(
                    "deleteOrphanChanges",
                    () -> store.deleteOrphanChanges(chain, 0, System.currentTimeMillis()));
        } finally {
            TestFileSystem.recordLists(false);
        }

        assertThat(trace)
                .containsExactly(
                        "# trim",
                        "list rowPos/_ckpt",
                        "list rowPos/_ckpt/7/1",
                        "list rowPos/_ckpt/7/1/11",
                        "list rowPos/_ckpt/8/0",
                        "list rowPos/_ckpt/8/0/11",
                        "# deleteOrphanChanges",
                        "list rowPos");
    }

    // ------------------------------------------------------------------------------------------

    /** Runs {@code action} and appends the creates and deletes it made to the trace. */
    private void step(String name, IoAction action) throws Exception {
        TestFileSystem.recordWrites(true);
        action.run();
        trace.add("# " + name);
        for (String op : TestFileSystem.getRecordedWrites()) {
            if (op.contains(prefix)) {
                trace.add(masked(op.replace(prefix, "")));
            }
        }
        TestFileSystem.recordWrites(false);
    }

    /**
     * Completes change {@code changeId} with one entry of {@code bucket} in file {@code fileId},
     * and returns its registration as {@code snapshotId} on {@code base}.
     */
    private PositionIndexStore.ChainEntry commit(
            long changeId,
            long base,
            long snapshotId,
            TableBucket bucket,
            String key,
            int fileId,
            long pos,
            String fileName)
            throws IOException {
        PositionIndexStore.BucketPart part =
                store.writeBucket(changeId, bucket, entries(key, fileId, pos));
        IndexRegistration registration =
                store.commitChange(
                        changeId,
                        base,
                        fileId,
                        Collections.singletonMap(
                                bucket,
                                new PositionIndexStore.BucketChange(
                                        part,
                                        Collections.singletonMap(fileId, fileName),
                                        Collections.emptyList())));
        return entry(changeId, base, snapshotId, registration);
    }

    private static PositionIndexStore.ChainEntry entry(
            long changeId, long base, long snapshotId, IndexRegistration registration) {
        assertThat(registration.manifest()).endsWith("rowPos/" + changeId + "/recovery.manifest");
        return new PositionIndexStore.ChainEntry(base, snapshotId, registration.manifest());
    }

    /** Every file under the store, one per line: its path, then its content rendered as text. */
    private String tree() throws Exception {
        List<Path> files;
        try (Stream<Path> walk = Files.walk(root)) {
            files = walk.filter(Files::isRegularFile).sorted().collect(Collectors.toList());
        }
        List<String> out = new ArrayList<>();
        for (Path f : files) {
            String name = root.relativize(f).toString();
            String content;
            if (name.endsWith(".sst")) {
                content = sst(f);
            } else {
                content =
                        read(f).replace("\n", "\\n")
                                .replace("\t", "\\t")
                                .replaceAll("^v1\\\\n[0-9]{13}$", "v1\\\\n<millis>")
                                .replaceAll("\"size\":[0-9]+", "\"size\":<bytes>");
            }
            out.add(
                    masked(name)
                            + " = "
                            + masked(content)
                                    .replaceAll(
                                            "file <attempt>.sst [0-9]+",
                                            "file <attempt>.sst <bytes>"));
        }
        // sorted once the random attempts are masked
        Collections.sort(out);
        return String.join("\n", out);
    }

    private static String sst(Path file) throws Exception {
        RocksDB.loadLibrary();
        StringBuilder sb = new StringBuilder("sst");
        try (Options options = new Options();
                SstFileReader reader = new SstFileReader(options);
                ReadOptions readOptions = new ReadOptions()) {
            reader.open(file.toString());
            long deletions = reader.getTableProperties().getNumDeletions();
            try (SstFileReaderIterator it = reader.newIterator(readOptions)) {
                for (it.seekToFirst(); it.isValid(); it.next()) {
                    sb.append(' ').append(hex(it.key())).append('=').append(hex(it.value()));
                }
                it.status();
            }
            sb.append(" deletions=").append(deletions);
        }
        return sb.toString();
    }

    /** Masks the random attempt of a checkpoint's file names. */
    private static String masked(String text) {
        return text.replaceAll("[0-9a-f]{16}\\.(sst|dict)", "<attempt>.$1");
    }

    private Path changeDir(long changeId) {
        return root.resolve("rowPos").resolve(String.valueOf(changeId));
    }

    private static Iterator<Map.Entry<byte[], FilePos>> entries(String key, int fileId, long pos) {
        TreeMap<byte[], FilePos> m = new TreeMap<>(PositionIndexChangeBuilder::compareUnsigned);
        m.put(bytes(key), new FilePos(fileId, pos));
        return m.entrySet().iterator();
    }

    private static String lines(String... lines) {
        return String.join("\n", lines);
    }

    private static String hex(byte[] bytes) {
        StringBuilder sb = new StringBuilder();
        for (byte b : bytes) {
            sb.append(String.format("%02x", b & 0xff));
        }
        return sb.toString();
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static String read(Path path) throws IOException {
        return new String(Files.readAllBytes(path), StandardCharsets.UTF_8);
    }

    /** An action that may throw. */
    @FunctionalInterface
    private interface IoAction {
        void run() throws Exception;
    }
}
