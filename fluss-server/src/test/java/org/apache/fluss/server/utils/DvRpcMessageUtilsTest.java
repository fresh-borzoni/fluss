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
import org.apache.fluss.server.kv.dv.DvMaskRequest;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link DvRpcMessageUtils}. */
class DvRpcMessageUtilsTest {

    /**
     * A round's request names its base snapshot and sets no union-read field; a part's start comes
     * with the round's end. A union read's request names a view and no snapshot, pins or releases
     * it, asks no masks on release, and sets the wait only on a pin.
     */
    @Test
    void testDvSnapshotRequestIsOfOneKind() {
        List<GetDvSnapshotRequest> invalid =
                Arrays.asList(
                        new GetDvSnapshotRequest().setBucketId(0).setPinId(1),
                        new GetDvSnapshotRequest().setTableId(1).setPinId(1),
                        round().addAllLakeDvFileNames(Collections.singletonList("f1.parquet")),
                        round().setLogDvFromOffset(0),
                        round().setMaxLogDvBytes(1024),
                        round().setWaitForLatest(true),
                        round().setPinId(1),
                        round().setPin(true),
                        round().setRelease(true),
                        round().setRoundEndOffset(-1),
                        round().setRoundFromOffset(11),
                        new GetDvSnapshotRequest()
                                .setTableId(1)
                                .setBucketId(0)
                                .setRoundEndOffset(10),
                        view().setRoundFromOffset(0),
                        new GetDvSnapshotRequest().setTableId(1).setBucketId(0),
                        view().setReadableSnapshotId(5),
                        view().setPin(true).setRelease(true),
                        view().setWaitForLatest(false),
                        view().setRelease(true).setLogDvFromOffset(0),
                        view().setRelease(true)
                                .addAllLakeDvFileNames(Collections.singletonList("f1.parquet")),
                        view().setMaxLogDvBytes(0));
        for (int i = 0; i < invalid.size(); i++) {
            GetDvSnapshotRequest request = invalid.get(i);
            assertThatThrownBy(() -> DvRpcMessageUtils.checkDvSnapshotRequest(request))
                    .as("request %d", i)
                    .isInstanceOf(InvalidRequestException.class);
        }
        DvRpcMessageUtils.checkDvSnapshotRequest(round());
        DvRpcMessageUtils.checkDvSnapshotRequest(round().setRoundFromOffset(10));
        DvRpcMessageUtils.checkDvSnapshotRequest(view());
        DvRpcMessageUtils.checkDvSnapshotRequest(view().setPin(true).setWaitForLatest(false));
        DvRpcMessageUtils.checkDvSnapshotRequest(
                view().addAllLakeDvFileNames(Collections.singletonList("f1.parquet")));
        DvRpcMessageUtils.checkDvSnapshotRequest(view().setRelease(true));
    }

    /** A request is read as the pin, fetch or release of the view it names. */
    @Test
    void testUnionReadRequestIsReadAsItsKind() {
        DvMaskRequest pin = DvRpcMessageUtils.toDvMaskRequest(view().setPin(true));
        assertThat(pin.kind()).isEqualTo(DvMaskRequest.Kind.PIN);
        assertThat(pin.pinId()).isEqualTo(7L);
        assertThat(pin.waitForLatest()).isTrue();
        assertThat(
                        DvRpcMessageUtils.toDvMaskRequest(
                                        view().setPin(true).setWaitForLatest(false))
                                .waitForLatest())
                .isFalse();

        DvMaskRequest fetch =
                DvRpcMessageUtils.toDvMaskRequest(
                        view().addAllLakeDvFileNames(Collections.singletonList("f1.parquet"))
                                .setLogDvFromOffset(3)
                                .setMaxLogDvBytes(64));
        assertThat(fetch.kind()).isEqualTo(DvMaskRequest.Kind.FETCH);
        assertThat(fetch.lakeFileNames()).containsExactly("f1.parquet");
        assertThat(fetch.logFromOffset()).isEqualTo(3L);
        assertThat(fetch.maxLogBytes()).isEqualTo(64);

        DvMaskRequest release = DvRpcMessageUtils.toDvMaskRequest(view().setRelease(true));
        assertThat(release.kind()).isEqualTo(DvMaskRequest.Kind.RELEASE);
        assertThat(release.pinId()).isEqualTo(7L);
    }

    private static GetDvSnapshotRequest round() {
        return new GetDvSnapshotRequest()
                .setTableId(1)
                .setBucketId(0)
                .setReadableSnapshotId(5)
                .setRoundEndOffset(10);
    }

    private static GetDvSnapshotRequest view() {
        return new GetDvSnapshotRequest().setTableId(1).setBucketId(0).setPinId(7);
    }
}
