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

/** Test hooks of the tiering committer of tables with deletion vectors, for tests of any module. */
public final class DerivedDvTestHooks {

    private DerivedDvTestHooks() {}

    /**
     * Makes the tiering committers created from now on trim the position index chain every {@code
     * trimInterval} registered changes, keeping {@code trimRetain} changes before the oldest needed
     * checkpoint.
     */
    public static void trimEvery(int trimInterval, int trimRetain) {
        DerivedDvRegistrations.trimEvery(trimInterval, trimRetain);
    }

    /** Makes the tiering committers created from now on trim as in production. */
    public static void trimAsInProduction() {
        DerivedDvRegistrations.trimEvery(
                DerivedDvRegistrations.TRIM_INTERVAL, DerivedDvRegistrations.TRIM_RETAIN);
    }
}
