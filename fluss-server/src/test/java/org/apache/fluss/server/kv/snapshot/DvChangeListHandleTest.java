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

import org.apache.fluss.fs.FsPath;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.utils.CloseableRegistry;
import org.apache.fluss.utils.concurrent.Executors;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import javax.annotation.Nullable;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.concurrent.ExecutorService;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests of the change list of derived deletion vectors saved with a KV snapshot: its handle, its
 * metadata round trip, and the life of its files as shared and private files of the snapshot.
 */
class DvChangeListHandleTest {

    private static final TableBucket BUCKET = new TableBucket(1, 1);

    @Test
    void testHandle(@TempDir Path dir) throws Exception {
        KvFileHandleAndLocalPath sst = file(dir, "shared", "a", "000012.sst");
        KvFileHandleAndLocalPath manifest = file(dir, "snap-1", "b", "MANIFEST-000013");

        DvChangeListHandle handle =
                new DvChangeListHandle(
                        3,
                        4,
                        10,
                        2,
                        42,
                        Collections.singletonList(sst),
                        Collections.singletonList(manifest));

        assertThat(handle.isSupported()).isTrue();
        assertThat(handle.listId()).isEqualTo(3);
        assertThat(handle.sharedFiles()).containsExactly(sst);
        assertThat(handle.privateFiles()).containsExactly(manifest);
        assertThat(handle.bytes()).isEqualTo(16);
        assertThatThrownBy(
                        () ->
                                new DvChangeListHandle(
                                        3,
                                        11,
                                        10,
                                        2,
                                        42,
                                        Collections.emptyList(),
                                        Collections.emptyList()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void testMetadataRoundTripWithRowTtl(@TempDir Path dir) throws Exception {
        CompletedSnapshot snapshot =
                snapshot(
                        dir,
                        1,
                        changeList(dir, 0, 10, "a", "b"),
                        new RowTtlFilterState(
                                4, 4, Arrays.asList(new long[] {6, 100}, new long[] {10, 200})));

        CompletedSnapshot restored = viaJson(snapshot);

        assertThat(restored).isEqualTo(snapshot);
        assertThat(restored.getKvSnapshotHandle().getDvChangeList())
                .isEqualTo(snapshot.getKvSnapshotHandle().getDvChangeList());
        assertThat(restored.getKvSnapshotHandle().getRowTtl())
                .isEqualTo(snapshot.getKvSnapshotHandle().getRowTtl());
    }

    @Test
    void testUnsupportedChangeListIsNotWrittenAgain(@TempDir Path dir) throws Exception {
        String json =
                new String(
                        CompletedSnapshotJsonSerde.toJson(snapshot(dir, 1, null, null)),
                        StandardCharsets.UTF_8);
        // version 1 saved the change list in segments of a format of its own
        for (String unknown :
                Arrays.asList(
                        "{\"version\":1,\"from\":0,\"end\":4,\"segments\":[]}",
                        "{\"version\":7,\"new_field\":true}")) {
            String withUnknown =
                    json.substring(0, json.length() - 1) + ",\"dv_change_list\":" + unknown + "}";

            CompletedSnapshot restored =
                    CompletedSnapshotJsonSerde.fromJson(
                            withUnknown.getBytes(StandardCharsets.UTF_8));

            DvChangeListHandle changeList = restored.getKvSnapshotHandle().getDvChangeList();
            assertThat(changeList).isNotNull();
            assertThat(changeList.isSupported()).isFalse();
            assertThat(changeList.sharedFiles()).isEmpty();
            assertThat(
                            new String(
                                    CompletedSnapshotJsonSerde.toJson(restored),
                                    StandardCharsets.UTF_8))
                    .isEqualTo(json);
        }
    }

    @Test
    void testFailedSnapshotDiscardsOnlyItsNewFiles(@TempDir Path dir) throws Exception {
        KvFileHandleAndLocalPath reused = file(dir, "shared", "old", "000007.sst");
        KvFileHandleAndLocalPath uploaded = file(dir, "shared", "new", "000012.sst");
        KvFileHandleAndLocalPath manifest = file(dir, "snap-2", "m", "MANIFEST-000013");
        DvChangeListHandle changeList =
                new DvChangeListHandle(
                        1,
                        4,
                        10,
                        4,
                        1,
                        Arrays.asList(placeholder(reused), uploaded),
                        Collections.singletonList(manifest));
        CompletedSnapshot snapshot = snapshot(dir, 2, changeList, null);

        // the snapshot was never committed: a new handle owns its new files only
        snapshot.discardAsync(Executors.directExecutor()).get();

        assertThat(local(reused)).exists();
        assertThat(local(uploaded)).doesNotExist();
        assertThat(local(manifest)).doesNotExist();
    }

    @Test
    void testRestoredSnapshotKeepsItsSharedFiles(@TempDir Path dir) throws Exception {
        DvChangeListHandle changeList = changeList(dir, 0, 10, "a", "b");
        CompletedSnapshot restored = viaJson(snapshot(dir, 1, changeList, null));

        restored.discardAsync(Executors.directExecutor()).get();

        for (KvFileHandleAndLocalPath f : changeList.sharedFiles()) {
            assertThat(local(f)).exists();
        }
    }

    @Test
    void testFilesLiveAsLongAsARetainedSnapshotReferencesThem(@TempDir Path dir) throws Exception {
        ExecutorService io = java.util.concurrent.Executors.newSingleThreadExecutor();
        try {
            CompletedSnapshotStore store =
                    new CompletedSnapshotStore(
                            1,
                            new SharedKvFileRegistry(Executors.directExecutor()),
                            Collections.emptyList(),
                            TestCompletedSnapshotHandleStore.newBuilder().build(),
                            io,
                            snapshot -> false);
            KvFileHandleAndLocalPath a = file(dir, "shared", "a", "000010.sst");
            KvFileHandleAndLocalPath b = file(dir, "shared", "b", "000011.sst");
            KvFileHandleAndLocalPath c = file(dir, "shared", "c", "000012.sst");

            // as the coordinator gets them: through the snapshot's json
            store.add(viaJson(snapshot(dir, 1, changeList(0, 10, a), null)), null, 0);
            store.add(
                    viaJson(snapshot(dir, 2, changeList(0, 20, placeholder(a), b), null)), null, 0);
            // only snapshot 2 is retained, and it still references a
            assertThat(local(a)).exists();
            assertThat(local(b)).exists();

            // a switch dropped a's changes: snapshot 3 no longer references it
            store.add(
                    viaJson(snapshot(dir, 3, changeList(10, 30, placeholder(b), c), null)),
                    null,
                    0);
            assertThat(local(a)).doesNotExist();
            assertThat(local(b)).exists();
            assertThat(local(c)).exists();

            // a snapshot without a change list, like one taken while the change list was missing
            store.add(viaJson(snapshot(dir, 4, null, null)), null, 0);
            assertThat(local(b)).doesNotExist();
            assertThat(local(c)).doesNotExist();
        } finally {
            io.shutdownNow();
        }
    }

    @Test
    void testFilesAreDownloadedApartFromTheKvData(@TempDir Path dir) throws Exception {
        Path sst = Files.write(dir.resolve("1.sst"), new byte[] {1, 2, 3});
        DvChangeListHandle changeList = changeList(dir, 0, 10, "a", "b");
        KvSnapshotHandle handle =
                KvSnapshotHandle.create(
                                Collections.singletonList(
                                        KvFileHandleAndLocalPath.of(
                                                new KvFileHandle(sst.toString(), 3), "1.sst")),
                                Collections.emptyList(),
                                3)
                        .withDvChangeList(changeList);
        Path kv = dir.resolve("db");
        Path changes = dir.resolve("dv-changes");
        ExecutorService io = java.util.concurrent.Executors.newSingleThreadExecutor();
        try {
            KvSnapshotDataDownloader downloader = new KvSnapshotDataDownloader(io);
            downloader.transferAllDataToDirectory(
                    new KvSnapshotDownloadSpec(handle, kv), new CloseableRegistry());
            downloader.transferAllDataToDirectory(
                    changeList.downloadSpec(changes), new CloseableRegistry());
        } finally {
            io.shutdownNow();
        }

        assertThat(kv.toFile().list()).containsExactly("1.sst");
        assertThat(changes.toFile().list())
                .containsExactlyInAnyOrder("000012.sst", "MANIFEST-000013");
    }

    // ---------------------------------------------------------------------------------------------

    private static CompletedSnapshot viaJson(CompletedSnapshot snapshot) {
        return CompletedSnapshotJsonSerde.fromJson(CompletedSnapshotJsonSerde.toJson(snapshot));
    }

    private static CompletedSnapshot snapshot(
            Path dir,
            long id,
            @Nullable DvChangeListHandle changeList,
            @Nullable RowTtlFilterState rowTtl)
            throws Exception {
        Path location = Files.createDirectories(dir.resolve("snap-" + id));
        KvSnapshotHandle handle =
                KvSnapshotHandle.create(Collections.emptyList(), Collections.emptyList(), 0)
                        .withDvChangeList(changeList)
                        .withRowTtl(rowTtl);
        return new CompletedSnapshot(
                BUCKET,
                id,
                new FsPath(location.toUri().toString().replaceAll("/$", "")),
                handle,
                changeList == null ? 0 : changeList.end(),
                null,
                null);
    }

    private static DvChangeListHandle changeList(
            Path dir, long from, long end, String sharedName, String privateName) throws Exception {
        return new DvChangeListHandle(
                1,
                from,
                end,
                from,
                7,
                Collections.singletonList(file(dir, "shared", sharedName, "000012.sst")),
                Collections.singletonList(file(dir, "snap", privateName, "MANIFEST-000013")));
    }

    private static DvChangeListHandle changeList(
            long from, long end, KvFileHandleAndLocalPath... shared) {
        return new DvChangeListHandle(
                1, from, end, from, 7, Arrays.asList(shared), Collections.emptyList());
    }

    private static KvFileHandleAndLocalPath file(
            Path dir, String subDir, String name, String localName) throws Exception {
        Path parent = Files.createDirectories(dir.resolve(subDir));
        Path file = parent.resolve(name);
        if (!Files.exists(file)) {
            Files.write(file, new byte[] {1, 2, 3, 4, 5, 6, 7, 8});
        }
        return KvFileHandleAndLocalPath.of(new KvFileHandle(file.toString(), 8), localName);
    }

    /** {@code file} as a later snapshot references it: its discard does nothing. */
    private static KvFileHandleAndLocalPath placeholder(KvFileHandleAndLocalPath file) {
        return KvFileHandleAndLocalPath.of(
                new PlaceholderKvFileHandler(file.getKvFileHandle()), file.getLocalPath());
    }

    private static File local(KvFileHandleAndLocalPath f) {
        return new File(f.getKvFileHandle().getFilePath());
    }
}
