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

import org.apache.fluss.exception.StaleSnapshotException;
import org.apache.fluss.lake.dv.FilePos;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;

/** Reads all masks of a union read at once, and the index of a bucket, as tests compare them. */
public final class DvTestReads {

    private DvTestReads() {}

    /** All masks a union read of {@code snapshotId} reads, waiting for the bucket's leader. */
    public static DvSnapshot unionRead(DerivedDvManager manager, long snapshotId) throws Exception {
        return unionRead(manager, snapshotId, true);
    }

    /**
     * All masks a union read of {@code snapshotId} reads, leaving no pin behind. A read that waits
     * and gets another snapshot's view covers {@code snapshotId} and pins again; else it is stale.
     */
    public static DvSnapshot unionRead(
            DerivedDvManager manager, long snapshotId, boolean waitForLatest) throws Exception {
        DvPinnedCut view = pin(manager, waitForLatest);
        if (view.snapshotId() != snapshotId && waitForLatest && manager.ensureCovered(snapshotId)) {
            view = pin(manager, true);
        }
        if (view.snapshotId() != snapshotId) {
            throw new StaleSnapshotException(view.snapshotId(), snapshotId);
        }
        return view.toDvSnapshot();
    }

    /** Pins a view under a new pin id and releases it, so the read leaves no pin behind. */
    public static DvPinnedCut pin(DerivedDvManager manager, boolean waitForLatest)
            throws Exception {
        long pinId = ThreadLocalRandom.current().nextLong();
        DvPinnedCut view = manager.pin(pinId, waitForLatest, null);
        manager.release(pinId);
        return view;
    }

    /**
     * {key, file path, row position} of each of {@code keys} in the index of {@code snapshotId},
     * read from the version the bucket publishes once it does, without a step of its owner.
     */
    public static List<Object[]> indexed(
            DerivedDvManager manager, long snapshotId, List<byte[]> keys) throws Exception {
        long deadline = System.currentTimeMillis() + 30_000;
        while (true) {
            DvVersion v = manager.state().version;
            if (v != null && v.snapshotId == snapshotId && v.tryRetain()) {
                try {
                    List<FilePos> found = v.positions(keys);
                    List<Object[]> out = new ArrayList<>();
                    for (int i = 0; i < keys.size(); i++) {
                        FilePos fp = found.get(i);
                        String path = fp == null ? null : v.filePath(fp.fileId());
                        if (path != null) {
                            out.add(new Object[] {keys.get(i), path, fp.rowPosition()});
                        }
                    }
                    return out;
                } finally {
                    v.release();
                }
            }
            if (System.currentTimeMillis() > deadline) {
                throw new AssertionError(
                        "The bucket publishes " + manager.state() + ", not snapshot " + snapshotId);
            }
            Thread.sleep(10);
        }
    }
}
