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

package org.apache.fluss.server.kv.dv;

import org.apache.fluss.fs.FsPath;
import org.apache.fluss.fs.TestFileSystem;
import org.apache.fluss.lake.committer.LakeCommitResult;
import org.apache.fluss.lake.dv.FilePos;
import org.apache.fluss.lake.dv.index.IndexRegistration;
import org.apache.fluss.lake.dv.index.PositionIndexStore;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.server.zk.NOPErrorHandler;
import org.apache.fluss.server.zk.ZooKeeperClient;
import org.apache.fluss.server.zk.ZooKeeperExtension;
import org.apache.fluss.server.zk.data.lake.LakeTable;
import org.apache.fluss.server.zk.data.lake.LakeTableHelper;
import org.apache.fluss.testutils.common.AllCallbackWrapper;
import org.apache.fluss.utils.json.TableBucketOffsets;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import static org.apache.fluss.record.TestData.DATA1_TABLE_INFO_PK;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests {@link DerivedDvRecoverySource}. */
class DerivedDvRecoverySourceTest {

    @RegisterExtension
    static final AllCallbackWrapper<ZooKeeperExtension> ZOO_KEEPER_EXTENSION_WRAPPER =
            new AllCallbackWrapper<>(new ZooKeeperExtension());

    private static ZooKeeperClient zookeeperClient;

    @TempDir Path tempDir;

    @BeforeAll
    static void beforeAll() {
        zookeeperClient =
                ZOO_KEEPER_EXTENSION_WRAPPER
                        .getCustomExtension()
                        .getZooKeeperClient(NOPErrorHandler.INSTANCE);
    }

    @AfterEach
    void afterEach() {
        ZOO_KEEPER_EXTENSION_WRAPPER.getCustomExtension().cleanupRoot();
    }

    @AfterAll
    static void afterAll() {
        zookeeperClient.close();
    }

    /** Downloads a previous leadership of the bucket left behind on a crash are removed. */
    @Test
    void testRemovesTheDownloadsOfAPreviousLeadership() throws Exception {
        File localTmp = tempDir.resolve("log").resolve("derived-dv-recovery").toFile();
        Path leftover = localTmp.toPath().resolve("5-12345").resolve("sst_0.sst");
        Files.createDirectories(leftover.getParent());
        Files.write(leftover, new byte[] {1, 2, 3});

        new DerivedDvRecoverySource(
                tempDir.resolve("remote").toUri().toString(),
                DATA1_TABLE_INFO_PK,
                new TableBucket(DATA1_TABLE_INFO_PK.getTableId(), 0),
                null,
                null,
                null,
                null,
                localTmp,
                1,
                1,
                new DerivedDvMetadataCache());

        assertThat(leftover).doesNotExist();
        assertThat(localTmp).doesNotExist();
    }

    /** The directory a change was downloaded into is removed once its files are ingested. */
    @Test
    void testRemovesTheDownloadDirectoriesOfIngestedChanges() throws Exception {
        String remoteDataDir = tempDir.resolve("remote").toUri().toString();
        TableBucket bucket = new TableBucket(DATA1_TABLE_INFO_PK.getTableId(), 0);
        PositionIndexStore writer =
                PositionIndexStore.forTable(
                        remoteDataDir,
                        DATA1_TABLE_INFO_PK.getTablePath(),
                        DATA1_TABLE_INFO_PK.getTableId(),
                        null);
        List<PositionIndexStore.ChainEntry> chain = commitChanges(writer, bucket, 3);
        File localTmp = tempDir.resolve("log").resolve("derived-dv-recovery").toFile();
        DerivedDvRecoverySource source =
                new DerivedDvRecoverySource(
                        remoteDataDir,
                        DATA1_TABLE_INFO_PK,
                        bucket,
                        null,
                        null,
                        null,
                        null,
                        localTmp,
                        1,
                        1,
                        new DerivedDvMetadataCache());

        PositionIndexStore.BucketData first = source.readChange(chain.get(0));
        File firstDir = new File(first.localSsts.get(0)).getParentFile();
        PositionIndexStore.BucketData second = source.readChange(chain.get(1));
        File secondDir = new File(second.localSsts.get(0)).getParentFile();
        // the first change is ingested (its files moved), the second one is not yet
        Files.delete(Paths.get(first.localSsts.get(0)));

        PositionIndexStore.BucketData third = source.readChange(chain.get(2));
        assertThat(firstDir).doesNotExist();
        assertThat(secondDir).isDirectory();
        assertThat(new File(third.localSsts.get(0))).isFile();
    }

    /**
     * The chain comes from the same ZooKeeper read that found the covered snapshot; nothing in the
     * index store is listed to catch up, rebuild or checkpoint.
     */
    @Test
    void testTheChainComesFromTheRegistrationsWithoutListing() throws Exception {
        String remoteDataDir = TestFileSystem.SCHEME + "://" + tempDir.resolve("remote");
        long tableId = DATA1_TABLE_INFO_PK.getTableId();
        TableBucket bucket = new TableBucket(tableId, 0);
        PositionIndexStore writer =
                PositionIndexStore.forTable(
                        remoteDataDir, DATA1_TABLE_INFO_PK.getTablePath(), tableId, null);
        List<PositionIndexStore.ChainEntry> chain = commitChanges(writer, bucket, 3);
        LakeTableHelper helper = new LakeTableHelper(zookeeperClient);
        for (PositionIndexStore.ChainEntry e : chain) {
            register(helper, remoteDataDir, e, e.snapshotId / 100);
        }
        DerivedDvRecoverySource source =
                new DerivedDvRecoverySource(
                        remoteDataDir,
                        DATA1_TABLE_INFO_PK,
                        bucket,
                        null,
                        null,
                        zookeeperClient,
                        null,
                        tempDir.resolve("log").resolve("derived-dv-recovery").toFile(),
                        1,
                        1,
                        new DerivedDvMetadataCache());

        TestFileSystem.recordWrites(true);
        TestFileSystem.recordLists(true);
        try {
            assertThat(source.readableSnapshot()).containsExactly(300, 3);
            assertThat(source.chain()).isEqualTo(chain);
            for (PositionIndexStore.ChainEntry e : chain) {
                assertThat(source.readChange(e).localSsts).hasSize(1);
            }
            assertThat(source.latestCheckpoint(chain, 2)).isNull();
            // a checkpoint goes under the registration of its snapshot
            source.uploadCheckpoint(200, null, Collections.singletonMap(2, "f2"));
            PositionIndexStore.Checkpoint checkpoint = source.latestCheckpoint(chain, 2);
            assertThat(checkpoint.snapshotId).isEqualTo(200);
            assertThat(source.readCheckpoint(checkpoint).fileId2Name).containsOnlyKeys(2);
            assertThat(TestFileSystem.getRecordedWrites()).noneMatch(op -> op.startsWith("list "));
        } finally {
            TestFileSystem.recordLists(false);
            TestFileSystem.recordWrites(false);
        }

        // a snapshot the registrations dropped needs no checkpoint
        PositionIndexStore.ChainEntry fourth =
                new PositionIndexStore.ChainEntry(
                        300,
                        400,
                        writer.commitChange(4, 300, 4, Collections.emptyMap()).manifest());
        helper.registerLakeTableSnapshotV2(
                tableId, metadata(helper, remoteDataDir, fourth, 4), 300L);
        assertThat(source.snapshotOffset(400)).isEqualTo(4L);
        assertThat(source.chain()).hasSize(2).endsWith(fourth);
        assertThatThrownBy(() -> source.uploadCheckpoint(100, null, Collections.emptyMap()))
                .hasMessageContaining("no longer registered");
    }

    @Test
    void testABrokenChainIsRefused() {
        FsPath offsets = new FsPath(tempDir.resolve("x.offsets").toUri());
        LakeTable table =
                new LakeTable(
                        Arrays.asList(
                                new LakeTable.LakeSnapshotMetadata(
                                        100, offsets, offsets, new IndexRegistration("m1", -1, 0)),
                                // registered before the table had deletion vectors: not indexed
                                new LakeTable.LakeSnapshotMetadata(150, offsets, offsets),
                                new LakeTable.LakeSnapshotMetadata(
                                        200, offsets, offsets, new IndexRegistration("m2", 100, 0)),
                                new LakeTable.LakeSnapshotMetadata(
                                        300,
                                        offsets,
                                        offsets,
                                        new IndexRegistration("m3", 250, 0))));
        assertThatThrownBy(() -> DerivedDvRecoverySource.chainOf(table))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("The position index registrations are broken");
        assertThat(DerivedDvRecoverySource.chainOf(null)).isEmpty();
    }

    // ------------------------------------------------------------------------------------------

    /**
     * Completes {@code count} changes of the bucket, as snapshots 100, 200, ... registered them.
     */
    private static List<PositionIndexStore.ChainEntry> commitChanges(
            PositionIndexStore writer, TableBucket bucket, int count) throws IOException {
        List<PositionIndexStore.ChainEntry> chain = new ArrayList<>();
        for (int change = 1; change <= count; change++) {
            byte[] key = ("k" + change).getBytes(StandardCharsets.UTF_8);
            long base = change == 1 ? -1 : 100 * (change - 1);
            IndexRegistration registration =
                    writer.commitChange(
                            change,
                            base,
                            change,
                            Collections.singletonMap(
                                    bucket,
                                    new PositionIndexStore.BucketChange(
                                            writer.writeBucket(
                                                    change,
                                                    bucket,
                                                    Collections
                                                            .<Map.Entry<byte[], FilePos>>
                                                                    singletonList(
                                                                            new AbstractMap
                                                                                    .SimpleEntry<>(
                                                                                    key,
                                                                                    new FilePos(
                                                                                            change,
                                                                                            0)))
                                                            .iterator()),
                                            Collections.singletonMap(change, "f" + change),
                                            Collections.emptyList())));
            chain.add(
                    new PositionIndexStore.ChainEntry(
                            base, 100L * change, registration.manifest()));
        }
        return chain;
    }

    /** Registers a chain entry in ZooKeeper, readable with the bucket at {@code offset}. */
    private static void register(
            LakeTableHelper helper,
            String remoteDataDir,
            PositionIndexStore.ChainEntry entry,
            long offset)
            throws Exception {
        helper.registerLakeTableSnapshotV2(
                DATA1_TABLE_INFO_PK.getTableId(),
                metadata(helper, remoteDataDir, entry, offset),
                LakeCommitResult.KEEP_ALL_PREVIOUS);
    }

    private static LakeTable.LakeSnapshotMetadata metadata(
            LakeTableHelper helper,
            String remoteDataDir,
            PositionIndexStore.ChainEntry entry,
            long offset)
            throws Exception {
        long tableId = DATA1_TABLE_INFO_PK.getTableId();
        FsPath offsets =
                helper.storeLakeTableOffsetsFile(
                        remoteDataDir,
                        DATA1_TABLE_INFO_PK.getTablePath(),
                        new TableBucketOffsets(
                                tableId,
                                Collections.singletonMap(new TableBucket(tableId, 0), offset)));
        return new LakeTable.LakeSnapshotMetadata(
                entry.snapshotId,
                offsets,
                offsets,
                new IndexRegistration(entry.manifest, entry.parentSnapshotId, offset));
    }
}
