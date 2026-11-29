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

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.lake.dv.FormatVersions;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.shaded.jackson2.com.fasterxml.jackson.core.JsonGenerator;
import org.apache.fluss.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.fluss.utils.json.JsonDeserializer;
import org.apache.fluss.utils.json.JsonSerdeUtils;
import org.apache.fluss.utils.json.JsonSerializer;

import java.io.IOException;
import java.util.Collections;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * The file a position index change writes last, before the lake commit that references it: the
 * change is complete once it exists. It names the snapshot the change applies to, the largest file
 * id the index uses with it, and the buckets the change touches, by partition ({@code -1} without
 * one). The registration of the change's snapshot repeats the first two, so a lake snapshot whose
 * registration was lost is registered from it.
 */
@Internal
public final class RecoveryManifest {

    /** File name of a change's recovery manifest. */
    public static final String FILE_NAME = "recovery.manifest";

    static final int VERSION = 1;

    private static final String VERSION_KEY = "version";
    private static final String BASE_KEY = "base_snapshot_id";
    private static final String MAX_FILE_ID_KEY = "max_file_id";
    private static final String PARTITIONS_KEY = "partitions";
    private static final String PARTITION_KEY = "partition_id";
    private static final String BUCKETS_KEY = "buckets";

    private final long baseSnapshotId;
    private final long maxFileId;
    // partition id, -1 without one -> the buckets the change touches
    private final Map<Long, Set<Integer>> buckets;

    public RecoveryManifest(long baseSnapshotId, long maxFileId, Map<Long, Set<Integer>> buckets) {
        this.baseSnapshotId = baseSnapshotId;
        this.maxFileId = maxFileId;
        Map<Long, Set<Integer>> sorted = new TreeMap<>();
        for (Map.Entry<Long, Set<Integer>> e : buckets.entrySet()) {
            sorted.put(e.getKey(), Collections.unmodifiableSet(new TreeSet<>(e.getValue())));
        }
        this.buckets = Collections.unmodifiableMap(sorted);
    }

    /** The snapshot the change applies to, {@link IndexRegistration#EMPTY_LAKE} for the first. */
    public long baseSnapshotId() {
        return baseSnapshotId;
    }

    /**
     * The largest file id the index uses with this change, {@link IndexRegistration#NO_FILE_ID} for
     * none.
     */
    public long maxFileId() {
        return maxFileId;
    }

    /** The buckets the change touches, by partition id ({@code -1} without one). */
    public Map<Long, Set<Integer>> buckets() {
        return buckets;
    }

    /** Whether the change touches the bucket: has SSTs, added or removed files of it. */
    public boolean touches(TableBucket bucket) {
        Set<Integer> touched = buckets.get(partitionKey(bucket));
        return touched != null && touched.contains(bucket.getBucket());
    }

    /** The registration of the snapshot this change leads to, as the manifest at {@code path}. */
    public IndexRegistration registration(String path) {
        return new IndexRegistration(path, baseSnapshotId, maxFileId);
    }

    static long partitionKey(TableBucket bucket) {
        return bucket.getPartitionId() == null ? -1L : bucket.getPartitionId();
    }

    byte[] toJsonBytes() {
        return JsonSerdeUtils.writeValueAsBytes(this, new Serde(FILE_NAME));
    }

    /**
     * Reads a manifest; throws if it is of a format version this release does not read.
     *
     * @param source where it was read from, for the error message
     */
    static RecoveryManifest fromJsonBytes(byte[] bytes, Object source) {
        return JsonSerdeUtils.readValue(bytes, new Serde(source));
    }

    @Override
    public boolean equals(Object o) {
        if (!(o instanceof RecoveryManifest)) {
            return false;
        }
        RecoveryManifest that = (RecoveryManifest) o;
        return baseSnapshotId == that.baseSnapshotId
                && maxFileId == that.maxFileId
                && buckets.equals(that.buckets);
    }

    @Override
    public int hashCode() {
        return Objects.hash(baseSnapshotId, maxFileId, buckets);
    }

    @Override
    public String toString() {
        return "RecoveryManifest{base="
                + baseSnapshotId
                + ", maxFileId="
                + maxFileId
                + ", buckets="
                + buckets
                + '}';
    }

    private static final class Serde
            implements JsonSerializer<RecoveryManifest>, JsonDeserializer<RecoveryManifest> {

        private final Object source;

        Serde(Object source) {
            this.source = source;
        }

        @Override
        public void serialize(RecoveryManifest m, JsonGenerator generator) throws IOException {
            generator.writeStartObject();
            generator.writeNumberField(VERSION_KEY, VERSION);
            generator.writeNumberField(BASE_KEY, m.baseSnapshotId);
            generator.writeNumberField(MAX_FILE_ID_KEY, m.maxFileId);
            generator.writeArrayFieldStart(PARTITIONS_KEY);
            for (Map.Entry<Long, Set<Integer>> e : m.buckets.entrySet()) {
                generator.writeStartObject();
                generator.writeNumberField(PARTITION_KEY, e.getKey());
                generator.writeArrayFieldStart(BUCKETS_KEY);
                for (int b : e.getValue()) {
                    generator.writeNumber(b);
                }
                generator.writeEndArray();
                generator.writeEndObject();
            }
            generator.writeEndArray();
            generator.writeEndObject();
        }

        @Override
        public RecoveryManifest deserialize(JsonNode node) {
            int version = node.has(VERSION_KEY) ? node.get(VERSION_KEY).asInt() : -1;
            FormatVersions.check(source, version, VERSION);
            Map<Long, Set<Integer>> buckets = new TreeMap<>();
            for (JsonNode p : node.get(PARTITIONS_KEY)) {
                Set<Integer> ids = new TreeSet<>();
                for (JsonNode b : p.get(BUCKETS_KEY)) {
                    ids.add(b.asInt());
                }
                buckets.put(p.get(PARTITION_KEY).asLong(), ids);
            }
            return new RecoveryManifest(
                    node.get(BASE_KEY).asLong(), node.get(MAX_FILE_ID_KEY).asLong(), buckets);
        }
    }
}
