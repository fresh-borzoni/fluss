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

package org.apache.fluss.lake.writer;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.config.TableConfig;

import java.util.Collections;
import java.util.Set;

/**
 * A capability a lake tiering service declares in its heartbeats. The coordinator hands a table
 * only to a tiering service that declares every capability the table requires: a service without
 * one, like one of an older version or of another engine, would tier the table wrongly or fail
 * every round. Capabilities cross the RPC by {@link #id()}, so a coordinator ignores the ones it
 * does not know.
 */
@Internal
public enum TieringCapability {

    /** Tiers tables with {@code table.datalake.deletion-vectors.enabled}. */
    DELETION_VECTORS("deletion-vectors");

    private final String id;

    TieringCapability(String id) {
        this.id = id;
    }

    /** The name of the capability in the tiering heartbeat. */
    public String id() {
        return id;
    }

    /** Returns the ids of the capabilities a tiering service needs to tier a table. */
    public static Set<String> requiredBy(TableConfig tableConfig) {
        return tableConfig.isDeletionVectorsEnabled()
                ? Collections.singleton(DELETION_VECTORS.id)
                : Collections.emptySet();
    }
}
