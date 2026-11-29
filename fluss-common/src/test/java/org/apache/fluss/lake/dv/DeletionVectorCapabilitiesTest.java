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

package org.apache.fluss.lake.dv;

import org.apache.fluss.lake.source.LakeSource;
import org.apache.fluss.lake.source.LakeSplit;
import org.apache.fluss.lake.source.SupportsFileChangePlanning;
import org.apache.fluss.lake.source.TestingLakeSource;
import org.apache.fluss.lake.source.TestingLakeSplit;
import org.apache.fluss.lake.source.TestingPlainLakeSource;
import org.apache.fluss.metadata.TablePath;

import org.junit.jupiter.api.Test;

import java.util.Collections;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link DeletionVectorCapabilities}. */
class DeletionVectorCapabilitiesTest {

    private static final TablePath TABLE_PATH = TablePath.of("db", "dv_table");

    @Test
    void testAnObjectWithTheCapabilityIsReturnedAsIt() {
        TestingLakeSource source = new TestingLakeSource();
        SupportsFileChangePlanning<LakeSplit> planning =
                DeletionVectorCapabilities.fileChangePlanning(source, TABLE_PATH);
        assertThat(planning).isSameAs(source);
    }

    @Test
    void testASplitThatNamesNoFilesHasNoOnlyFileName() {
        TestingLakeSplit split = new TestingLakeSplit(0, Collections.emptyList());
        assertThat(split.fileNames()).isNull();
        assertThatThrownBy(() -> DeletionVectorCapabilities.onlyFileName(split))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("covers unknown data files");
    }

    @Test
    void testAnObjectWithoutTheCapabilityIsRefusedWithTheTableAndTheOption() {
        LakeSource<LakeSplit> plain = new TestingPlainLakeSource();
        assertThatThrownBy(() -> DeletionVectorCapabilities.fileChangePlanning(plain, TABLE_PATH))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("lake source " + plain.getClass().getName())
                .hasMessageContaining(SupportsFileChangePlanning.class.getName())
                .hasMessageContaining("'table.datalake.deletion-vectors.enabled'")
                .hasMessageContaining(TABLE_PATH.toString());
    }

    @Test
    void testAMissingObjectIsRefusedWithTheTable() {
        assertThatThrownBy(() -> DeletionVectorCapabilities.fileChangePlanning(null, TABLE_PATH))
                .isInstanceOf(NullPointerException.class)
                .hasMessage("No lake source for table " + TABLE_PATH + ".");
    }
}
