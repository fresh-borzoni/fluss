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

import org.apache.fluss.annotation.PublicEvolving;

import java.io.IOException;

/**
 * Thrown by {@link DeletionVectorPreparer.Preparation#finish} when the rows a round deletes in the
 * data files its bucket's compaction replaced, as the leader derives them, are not the rows the
 * round's changed keys find among the rows the compaction kept. The round's delete files would then
 * miss or repeat deletes, so the round fails and is tiered again.
 *
 * @since 1.1
 */
@PublicEvolving
public class CompactionJoinMismatchException extends IOException {

    private static final long serialVersionUID = 1L;

    public CompactionJoinMismatchException(String message) {
        super(message);
    }
}
