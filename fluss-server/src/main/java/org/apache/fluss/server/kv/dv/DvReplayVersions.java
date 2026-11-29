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

import io.github.fluss_contrib.rocksdb.ColumnFamilyHandle;
import io.github.fluss_contrib.rocksdb.RocksDB;
import io.github.fluss_contrib.rocksdb.RocksDBException;
import io.github.fluss_contrib.rocksdb.WriteBatch;
import io.github.fluss_contrib.rocksdb.WriteOptions;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;

/**
 * The maps of each key's last version that replays spill to disk when they outgrow the heap, in a
 * column family of the bucket's DV RocksDB. Each map has its own 8-byte id prefix. Written without
 * WAL and cleared when the RocksDB opens: a map lives as long as its replay.
 */
final class DvReplayVersions {

    private static final int PREFIX_BYTES = Long.BYTES;

    /** A key a replay's map of last versions does not hold. */
    static final long MISSING = Long.MIN_VALUE;

    private final RocksDB db;
    private final ColumnFamilyHandle cfHandle;
    private final WriteOptions writeOptions;

    DvReplayVersions(RocksDB db, ColumnFamilyHandle cfHandle, WriteOptions writeOptions) {
        this.db = db;
        this.cfHandle = cfHandle;
        this.writeOptions = writeOptions;
    }

    /** Removes every map. */
    void clear() throws IOException {
        try {
            byte[] end = new byte[PREFIX_BYTES + 1];
            Arrays.fill(end, (byte) 0xFF);
            db.deleteRange(cfHandle, writeOptions, new byte[0], end);
        } catch (RocksDBException e) {
            throw new IOException("Failed to clear the spilled maps of last versions", e);
        }
    }

    /** Removes map {@code mapId}. */
    void drop(long mapId) throws IOException {
        try {
            db.deleteRange(cfHandle, writeOptions, prefix(mapId), prefix(mapId + 1));
        } catch (RocksDBException e) {
            throw new IOException("Failed to drop a spilled map of last versions", e);
        }
    }

    /**
     * The last versions of {@code keys} in map {@code mapId}: -1 for a key whose last change
     * deleted it, {@link #MISSING} for keys the map does not hold.
     */
    long[] getVersions(long mapId, List<byte[]> keys) throws IOException {
        long[] out = new long[keys.size()];
        if (keys.isEmpty()) {
            return out;
        }
        List<byte[]> storeKeys = new ArrayList<>(keys.size());
        for (byte[] key : keys) {
            storeKeys.add(versionKey(mapId, key));
        }
        try {
            List<byte[]> values =
                    db.multiGetAsList(Collections.nCopies(keys.size(), cfHandle), storeKeys);
            for (int i = 0; i < out.length; i++) {
                byte[] value = values.get(i);
                out[i] = value == null ? MISSING : ByteBuffer.wrap(value).getLong();
            }
            return out;
        } catch (RocksDBException e) {
            throw new IOException("Failed to read a spilled map of last versions", e);
        }
    }

    /** Writes the last versions of keys in map {@code mapId}. */
    void putVersions(long mapId, Map<ByteBuffer, Long> versions) throws IOException {
        if (versions.isEmpty()) {
            return;
        }
        try (WriteBatch batch = new WriteBatch()) {
            for (Map.Entry<ByteBuffer, Long> e : versions.entrySet()) {
                batch.put(
                        cfHandle,
                        versionKey(mapId, e.getKey().array()),
                        ByteBuffer.allocate(Long.BYTES).putLong(e.getValue()).array());
            }
            db.write(writeOptions, batch);
        } catch (RocksDBException e) {
            throw new IOException("Failed to write a spilled map of last versions", e);
        }
    }

    private static byte[] prefix(long mapId) {
        return ByteBuffer.allocate(PREFIX_BYTES).putLong(mapId).array();
    }

    private static byte[] versionKey(long mapId, byte[] key) {
        return ByteBuffer.allocate(PREFIX_BYTES + key.length).putLong(mapId).put(key).array();
    }
}
