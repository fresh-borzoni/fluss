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

import org.apache.fluss.fs.FsPath;
import org.apache.fluss.lake.dv.FilePos;
import org.apache.fluss.metadata.TableBucket;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.entry;

/** Tests of the format versions of the files of {@link FlussPositionIndexStore}. */
class FlussPositionIndexStoreFormatTest {

    private static final long TABLE_ID = 1L;
    private static final TableBucket B0 = new TableBucket(TABLE_ID, 0);
    private static final String NEWER = "its format version 2 is unknown";

    @TempDir Path tempDir;

    private Path root;
    private FlussPositionIndexStore store;

    @BeforeEach
    void setUp() throws IOException {
        root = Files.createDirectories(tempDir.resolve("lake"));
        store = new FlussPositionIndexStore(new FsPath(root.toUri()));
    }

    @Test
    void testChangeRoundTrip() throws Exception {
        PositionIndexStore.BucketPart part = store.writeBucket(1, B0, entries("k", 7, 3));
        assertThat(read(changeDir(1).resolve(FlussPositionIndexStore.CHANGE_STARTED)))
                .startsWith("v1\n");
        IndexRegistration registration =
                store.commitChange(
                        1,
                        -1,
                        7,
                        Collections.singletonMap(
                                B0,
                                new PositionIndexStore.BucketChange(
                                        part,
                                        Collections.singletonMap(7, "f7.parquet"),
                                        Collections.emptyList())));

        assertThat(read(changeDir(1).resolve(RecoveryManifest.FILE_NAME)))
                .isEqualTo(
                        "{\"version\":1,\"base_snapshot_id\":-1,\"max_file_id\":7,"
                                + "\"partitions\":[{\"partition_id\":-1,\"buckets\":[0]}]}");
        assertThat(registration)
                .isEqualTo(
                        new IndexRegistration(
                                new FsPath(changeDir(1).resolve(RecoveryManifest.FILE_NAME).toUri())
                                        .toString(),
                                -1,
                                7));
        PositionIndexStore.BucketData data =
                store.readChange(
                        new PositionIndexStore.ChainEntry(-1, 100, registration.manifest()),
                        B0,
                        dl());
        assertThat(data.fileId2Name).containsOnly(entry(7, "f7.parquet"));
        assertThat(data.localSsts).hasSize(1);
    }

    @Test
    void testNewerRecoveryManifestIsRejected() throws Exception {
        PositionIndexStore.ChainEntry entry = commitWithFile(1, 7);
        write(
                changeDir(1).resolve(RecoveryManifest.FILE_NAME),
                "{\"version\":2,\"base_snapshot_id\":-1,\"max_file_id\":7,\"partitions\":[]}");

        assertThatThrownBy(() -> store.readChange(entry, B0, dl()))
                .hasMessageContaining("rowPos/1/recovery.manifest")
                .hasMessageContaining(NEWER);
        assertThatThrownBy(() -> store.readRecoveryManifest(entry.manifest))
                .hasMessageContaining(NEWER);
    }

    @Test
    void testCheckpointRoundTrip() throws Exception {
        PositionIndexStore.ChainEntry entry = commitWithFile(1, 1);
        File sst = Files.write(tempDir.resolve("full.sst"), new byte[] {1, 2, 3}).toFile();
        store.writeCheckpoint(entry, B0, sst, Collections.singletonMap(1, "a"));

        List<String> files = list(checkpointDir().resolve("1"));
        String sstName =
                files.stream().filter(f -> f.endsWith(".sst")).findFirst().orElse("none.sst");
        String attempt = sstName.substring(0, sstName.length() - ".sst".length());
        assertThat(attempt).matches("[0-9a-f]{16}");
        assertThat(files)
                .containsExactlyInAnyOrder(
                        attempt + ".dict", attempt + ".sst", FlussPositionIndexStore.CKPT_DONE);
        assertThat(read(checkpointDir().resolve("1").resolve(FlussPositionIndexStore.CKPT_DONE)))
                .isEqualTo("v3\nfile " + attempt + ".sst 3\nfile " + attempt + ".dict 4\nend\n");
        PositionIndexStore.Checkpoint checkpoint =
                store.latestCheckpoint(B0, Collections.singletonList(entry), 0);
        PositionIndexStore.BucketData data = store.readCheckpoint(checkpoint, B0, dl());
        assertThat(data.fileId2Name).containsOnly(entry(1, "a"));
        assertThat(data.localSsts).hasSize(1);
    }

    /** A newer checkpoint is skipped for an older one, and fails a read that names it. */
    @Test
    void testNewerCheckpointIsRejected() throws Exception {
        PositionIndexStore.ChainEntry first = commitWithFile(1, 1);
        PositionIndexStore.ChainEntry second = commitWithFile(2, 2);
        List<PositionIndexStore.ChainEntry> chain = Arrays.asList(first, second);
        store.writeCheckpoint(first, B0, null, Collections.emptyMap());
        store.writeCheckpoint(second, B0, null, Collections.emptyMap());
        write(checkpointDir().resolve("2").resolve(FlussPositionIndexStore.CKPT_DONE), "v4\n");

        assertThat(store.latestCheckpoint(B0, chain, 1).chainIndex).isEqualTo(0);
        assertThatThrownBy(
                        () ->
                                store.readCheckpoint(
                                        new PositionIndexStore.Checkpoint(1, 101, 2, null),
                                        B0,
                                        dl()))
                .hasMessageContaining("rowPos/_ckpt/0/2/_DONE")
                .hasMessageContaining("its format version 4 is unknown");
    }

    @Test
    void testNewerManifestIsRejected() throws Exception {
        PositionIndexStore.ChainEntry entry = commitWithFile(1, 7);
        write(
                changeDir(1).resolve("rowpos.manifest"),
                "{\"version\":2,\"sstValueVersion\":1,\"buckets\":{}}");

        assertThatThrownBy(() -> store.readChange(entry, B0, dl()))
                .hasMessageContaining("rowPos/1/rowpos.manifest")
                .hasMessageContaining(NEWER);
    }

    @Test
    void testNewerSstValuesOfAManifestAreRejected() throws Exception {
        PositionIndexStore.ChainEntry entry = commitWithFile(1, 7);
        write(
                changeDir(1).resolve("rowpos.manifest"),
                "{\"version\":1,\"sstValueVersion\":2,\"buckets\":{}}");

        assertThatThrownBy(() -> store.readChange(entry, B0, dl()))
                .hasMessageContaining("the SST values of")
                .hasMessageContaining("rowPos/1/rowpos.manifest")
                .hasMessageContaining(NEWER);
    }

    @Test
    void testNewerStartedChangeIsNotDeletedAsAnOrphan() throws Exception {
        store.writeBucket(1, B0, entries("k", 0, 0));
        write(changeDir(1).resolve(FlussPositionIndexStore.CHANGE_STARTED), "v2\n0");

        assertThatThrownBy(
                        () ->
                                store.deleteOrphanChanges(
                                        Collections.emptyList(), 0, System.currentTimeMillis()))
                .hasMessageContaining("rowPos/1/_STARTED")
                .hasMessageContaining(NEWER);
        assertThat(changeDir(1)).exists();
    }

    @Test
    void testStagedPartOfANewerChangeIsRejected() throws Exception {
        long stagingId = StagedIndexPart.stagingIdOf(TABLE_ID, 1L);
        PositionIndexStore.BucketPart staged;
        try (PositionIndexStore.StagedPartWriter writer =
                store.stageBucket(stagingId, B0, "", null)) {
            writer.put(bytes("k1"), new FilePos(0, 0));
            staged = writer.finish();
        }
        Path started = changeDir(stagingId).resolve(FlussPositionIndexStore.CHANGE_STARTED);
        assertThat(read(started)).startsWith("v1\n");
        write(started, "v2\n0");

        assertThatThrownBy(
                        () ->
                                store.publishStaged(
                                        stagingId, 9, B0, staged, Collections.singletonMap(0, 5)))
                .hasMessageContaining("rowPos/" + stagingId + "/_STARTED")
                .hasMessageContaining(NEWER);
    }

    @Test
    void testPlanRoundTrip() throws Exception {
        List<byte[]> lakeSplits = Arrays.asList(new byte[] {1, 2}, new byte[0]);
        String reference = store.writeReindexPlan(7, 0, 3, lakeSplits);

        PositionIndexStore.ReindexPlan plan = PositionIndexStore.readReindexPlan(reference);
        assertThat(plan.splitSerializerVersion).isEqualTo(3);
        assertThat(plan.lakeSplits).containsExactlyElementsOf(lakeSplits);
    }

    @Test
    void testPlanWrittenTheOldWayReads() throws Exception {
        // format 1 as the first writer of plans laid it out
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            out.writeInt(1);
            out.writeInt(4);
            out.writeInt(1);
            out.writeInt(2);
            out.write(new byte[] {5, 6});
        }
        Path file = Files.createDirectories(changeDir(7).resolve("_plan")).resolve("0");
        Files.write(file, bytes.toByteArray());

        PositionIndexStore.ReindexPlan plan =
                PositionIndexStore.readReindexPlan(new FsPath(file.toUri()).toString());
        assertThat(plan.splitSerializerVersion).isEqualTo(4);
        assertThat(plan.lakeSplits).containsExactly(new byte[] {5, 6});
    }

    @Test
    void testNewerPlanIsRejected() throws Exception {
        String reference =
                store.writeReindexPlan(7, 0, 3, Collections.singletonList(new byte[] {1}));
        Path file = changeDir(7).resolve("_plan").resolve("0");
        byte[] content = Files.readAllBytes(file);
        content[3] = 2; // the format, the first int
        Files.write(file, content);

        assertThatThrownBy(() -> PositionIndexStore.readReindexPlan(reference))
                .hasMessageContaining("the re-index plan " + reference)
                .hasMessageContaining(NEWER);
    }

    // ------------------------------------------------------------------------------------------

    /** Completes a change of B0 that adds file id {@code fileId}, registered as snapshot 100+. */
    private PositionIndexStore.ChainEntry commitWithFile(long changeId, int fileId)
            throws IOException {
        IndexRegistration registration =
                store.commitChange(
                        changeId,
                        changeId == 1 ? -1 : 98 + changeId,
                        fileId,
                        Collections.singletonMap(
                                B0,
                                new PositionIndexStore.BucketChange(
                                        PositionIndexStore.BucketPart.NONE,
                                        Collections.singletonMap(fileId, "f" + fileId + ".parquet"),
                                        Collections.emptyList())));
        return new PositionIndexStore.ChainEntry(
                registration.baseSnapshotId(), 99 + changeId, registration.manifest());
    }

    private static java.util.Iterator<Map.Entry<byte[], FilePos>> entries(
            String key, int fileId, long pos) {
        TreeMap<byte[], FilePos> m = new TreeMap<>(PositionIndexChangeBuilder::compareUnsigned);
        m.put(bytes(key), new FilePos(fileId, pos));
        return m.entrySet().iterator();
    }

    private static List<String> list(Path dir) throws IOException {
        try (Stream<Path> files = Files.list(dir)) {
            return files.map(p -> p.getFileName().toString()).sorted().collect(Collectors.toList());
        }
    }

    private Path changeDir(long changeId) {
        return root.resolve("rowPos").resolve(String.valueOf(changeId));
    }

    private Path checkpointDir() {
        return root.resolve(FlussPositionIndexStore.CKPT_DIR).resolve("0");
    }

    private File dl() throws IOException {
        return Files.createTempDirectory(tempDir, "dl").toFile();
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static String read(Path path) throws IOException {
        return new String(Files.readAllBytes(path), StandardCharsets.UTF_8);
    }

    private static void write(Path path, String content) throws IOException {
        Files.write(path, bytes(content));
    }
}
