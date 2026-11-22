/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to you under the Apache License, Version 2.0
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

package org.apache.fluss.server.utils;

import org.apache.fluss.exception.InvalidRequestException;
import org.apache.fluss.rpc.messages.GetDvSnapshotRequest;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link DvRpcMessageUtils}. */
class DvRpcMessageUtilsTest {

    /**
     * A request for a part of a round's deletes sets no field of a union read, and a part's start
     * comes with the round's end.
     */
    @Test
    void testDvSnapshotRequestIsOfOneKind() {
        List<GetDvSnapshotRequest> invalid =
                Arrays.asList(
                        dvRequest().setRoundEndOffset(10).setLogEndOffset(10),
                        dvRequest()
                                .setRoundEndOffset(10)
                                .addAllLakeDvFileNames(Collections.singletonList("f1.parquet")),
                        dvRequest().setRoundEndOffset(10).setLogDvFromOffset(0),
                        dvRequest().setRoundEndOffset(10).setMaxLogDvBytes(1024),
                        dvRequest().setRoundEndOffset(10).setWaitForCatchUp(true),
                        dvRequest().setRoundEndOffset(10).setPinRequestId(1),
                        dvRequest().setRoundEndOffset(-1),
                        dvRequest().setRoundEndOffset(10).setRoundFromOffset(11),
                        dvRequest().setRoundFromOffset(0),
                        dvRequest().setLogEndOffset(10).setRoundFromOffset(0));
        for (int i = 0; i < invalid.size(); i++) {
            GetDvSnapshotRequest request = invalid.get(i);
            assertThatThrownBy(() -> DvRpcMessageUtils.checkDvSnapshotRequest(request))
                    .as("request %d", i)
                    .isInstanceOf(InvalidRequestException.class);
        }
        DvRpcMessageUtils.checkDvSnapshotRequest(dvRequest());
        DvRpcMessageUtils.checkDvSnapshotRequest(
                dvRequest()
                        .setLogEndOffset(10)
                        .addAllLakeDvFileNames(Collections.singletonList("f1.parquet")));
        DvRpcMessageUtils.checkDvSnapshotRequest(dvRequest().setRoundEndOffset(10));
        DvRpcMessageUtils.checkDvSnapshotRequest(
                dvRequest().setRoundEndOffset(10).setRoundFromOffset(10));
    }

    private static GetDvSnapshotRequest dvRequest() {
        return new GetDvSnapshotRequest().setTableId(1).setBucketId(0).setReadableSnapshotId(5);
    }
}
