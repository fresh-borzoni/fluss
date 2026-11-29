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

package org.apache.fluss.client.metadata;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.lake.dv.index.IndexRegistration;
import org.apache.fluss.lake.dv.index.PositionIndexStore;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * The latest registered lake snapshot of a table with deletion vectors, and the registrations of
 * its position index, oldest first, as one read of Fluss's registrations has them.
 */
@Internal
public final class LakeIndexHistory {

    private final LakeSnapshot latest;
    // snapshot id -> its registration, oldest first
    private final Map<Long, IndexRegistration> registrations;

    public LakeIndexHistory(LakeSnapshot latest, Map<Long, IndexRegistration> registrations) {
        this.latest = latest;
        this.registrations = Collections.unmodifiableMap(new LinkedHashMap<>(registrations));
    }

    /** The latest registered snapshot, with the offsets of its buckets. */
    public LakeSnapshot latest() {
        return latest;
    }

    /** The registration of the latest snapshot, or null if it has none. */
    @Nullable
    public IndexRegistration latestRegistration() {
        return registrations.get(latest.getSnapshotId());
    }

    /** The registrations by snapshot id, oldest first. */
    public Map<Long, IndexRegistration> registrations() {
        return registrations;
    }

    /** The registrations as the chain of the position index, oldest first. */
    public List<PositionIndexStore.ChainEntry> chain() {
        List<PositionIndexStore.ChainEntry> chain = new ArrayList<>(registrations.size());
        for (Map.Entry<Long, IndexRegistration> e : registrations.entrySet()) {
            chain.add(
                    new PositionIndexStore.ChainEntry(
                            e.getValue().baseSnapshotId(), e.getKey(), e.getValue().manifest()));
        }
        return chain;
    }

    @Override
    public String toString() {
        return "LakeIndexHistory{latest=" + latest + ", registrations=" + registrations + '}';
    }
}
