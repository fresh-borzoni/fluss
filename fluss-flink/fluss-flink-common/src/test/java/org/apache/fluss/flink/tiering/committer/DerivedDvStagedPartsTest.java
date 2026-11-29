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

package org.apache.fluss.flink.tiering.committer;

import org.apache.fluss.fs.FsPath;
import org.apache.fluss.lake.dv.FilePos;
import org.apache.fluss.lake.dv.index.FlussPositionIndexStore;
import org.apache.fluss.lake.dv.index.IndexFileIds;
import org.apache.fluss.lake.dv.index.IndexRegistration;
import org.apache.fluss.lake.dv.index.PositionIndexStore;
import org.apache.fluss.lake.dv.index.StagedIndexPart;
import org.apache.fluss.metadata.TableBucket;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests the publication of the writers' staged parts as a round's index change. */
class DerivedDvStagedPartsTest {

    @TempDir Path tempDir;

    /**
     * Files are numbered from the table's counter in bucket order; a bucket compacted in the round
     * removes the files its compaction replaced.
     */
    @Test
    void testPartsArePublishedWithTheFilesTheyAddAndRemove() throws Exception {
        PositionIndexStore store =
                new FlussPositionIndexStore(new FsPath(tempDir.resolve("index").toUri()));
        long stagingId = StagedIndexPart.stagingIdOf(1L, 42L);
        TableBucket plain = new TableBucket(1L, 0);
        TableBucket compacted = new TableBucket(1L, 1);
        Map<TableBucket, StagedIndexPart> parts = new HashMap<>();
        parts.put(
                plain,
                stagePart(
                        store,
                        stagingId,
                        plain,
                        Arrays.asList(1, 2, 5),
                        Collections.singletonList("round-0.parquet"),
                        Collections.emptyList()));
        parts.put(
                compacted,
                stagePart(
                        store,
                        stagingId,
                        compacted,
                        Arrays.asList(3, 4, 6, 10),
                        Arrays.asList("compacted-1.parquet", "round-1.parquet"),
                        Arrays.asList("old-1-a.parquet", "old-1-b.parquet")));

        PublishedParts published =
                PublishedParts.publish(
                        store,
                        77L,
                        new IndexFileIds(IndexRegistration.NO_FILE_ID),
                        parts,
                        PublishedParts.PUBLISH_THREADS);

        assertThat(published.keys).isEqualTo(7);
        assertThat(published.deletes).isEqualTo(2);
        assertThat(published.compactedBuckets).isEqualTo(1);
        assertThat(published.changes).containsOnlyKeys(plain, compacted);
        assertThat(published.changes.get(plain).removedFiles).isEmpty();
        assertThat(published.changes.get(compacted).removedFiles)
                .containsExactly("old-1-a.parquet", "old-1-b.parquet");
        // the buckets' files get distinct ids, in bucket order
        assertThat(published.changes.get(plain).addedFiles.values())
                .containsExactly("round-0.parquet");
        Set<Integer> ids = new TreeSet<>(published.changes.get(plain).addedFiles.keySet());
        ids.addAll(published.changes.get(compacted).addedFiles.keySet());
        assertThat(ids).hasSize(3);
        assertThat(published.changes.get(compacted).addedFiles.values())
                .containsExactlyInAnyOrder("compacted-1.parquet", "round-1.parquet");
        for (PositionIndexStore.BucketChange change : published.changes.values()) {
            assertThat(change.part.files).isNotEmpty();
        }
    }

    /** A round whose buckets staged no part publishes an empty change. */
    @Test
    void testNoPartsPublishNothing() throws Exception {
        PositionIndexStore store =
                new FlussPositionIndexStore(new FsPath(tempDir.resolve("index").toUri()));
        PublishedParts published =
                PublishedParts.publish(
                        store,
                        78L,
                        new IndexFileIds(IndexRegistration.NO_FILE_ID),
                        Collections.emptyMap(),
                        PublishedParts.PUBLISH_THREADS);
        assertThat(published.changes).isEmpty();
        assertThat(published.keys).isZero();
        assertThat(published.compactedBuckets).isZero();
    }

    /** Stages a bucket's part: every fifth key deleted, the others at rows of its first file. */
    private static StagedIndexPart stagePart(
            PositionIndexStore store,
            long stagingId,
            TableBucket bucket,
            List<Integer> changedKeys,
            List<String> files,
            List<String> removedFiles)
            throws IOException {
        int deletes = 0;
        try (PositionIndexStore.StagedPartWriter writer =
                store.stageBucket(stagingId, bucket, "w_", null)) {
            int position = 0;
            for (int k : new TreeSet<>(changedKeys)) {
                if (k % 5 == 0) {
                    writer.delete(key(k));
                    deletes++;
                } else {
                    writer.put(key(k), new FilePos(0, position++));
                }
            }
            Map<Integer, String> fileIds = new HashMap<>();
            for (int i = 0; i < files.size(); i++) {
                fileIds.put(i, files.get(i));
            }
            return StagedIndexPart.of(
                    stagingId, writer.finish(), fileIds, removedFiles, changedKeys.size(), deletes);
        }
    }

    private static byte[] key(int k) {
        return new byte[] {(byte) (k >>> 24), (byte) (k >>> 16), (byte) (k >>> 8), (byte) k};
    }
}
