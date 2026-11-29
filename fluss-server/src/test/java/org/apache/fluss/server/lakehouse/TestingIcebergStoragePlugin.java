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

package org.apache.fluss.server.lakehouse;

import org.apache.fluss.config.Configuration;
import org.apache.fluss.lake.lakestorage.LakeStorage;
import org.apache.fluss.lake.lakestorage.LakeStoragePlugin;
import org.apache.fluss.metadata.DataLakeFormat;

/**
 * An Iceberg plugin for tests, since tables with deletion vectors need the Iceberg lake format. Its
 * lake storage is that of {@link TestingPaimonStoragePlugin}.
 */
public class TestingIcebergStoragePlugin implements LakeStoragePlugin {

    public static final String IDENTIFIER = DataLakeFormat.ICEBERG.toString();

    // Modules that test against the real Iceberg plugin also put the server test jar on their
    // classpath. Both under IDENTIFIER would be rejected as a duplicate.
    private static final String REAL_PLUGIN_CLASS =
            "org.apache.fluss.lake.iceberg.IcebergLakeStoragePlugin";

    private static final String SHADOWED_IDENTIFIER = "testing-iceberg-shadowed";

    private static final boolean REAL_PLUGIN_PRESENT = isRealPluginPresent();

    @Override
    public String identifier() {
        return REAL_PLUGIN_PRESENT ? SHADOWED_IDENTIFIER : IDENTIFIER;
    }

    private static boolean isRealPluginPresent() {
        try {
            Class.forName(
                    REAL_PLUGIN_CLASS, false, TestingIcebergStoragePlugin.class.getClassLoader());
            return true;
        } catch (ClassNotFoundException e) {
            return false;
        }
    }

    @Override
    public LakeStorage createLakeStorage(Configuration configuration) {
        return new TestingPaimonStoragePlugin.TestingPaimonLakeStorage();
    }
}
