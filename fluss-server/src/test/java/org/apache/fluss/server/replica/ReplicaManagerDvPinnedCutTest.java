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

package org.apache.fluss.server.replica;

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.InvalidRequestException;
import org.apache.fluss.exception.RetriableException;
import org.apache.fluss.exception.StaleSnapshotException;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.rpc.entity.PutKvResultForBucket;
import org.apache.fluss.rpc.messages.GetDvSnapshotResponse;
import org.apache.fluss.rpc.protocol.MergeMode;
import org.apache.fluss.server.kv.dv.DerivedDvManager;
import org.apache.fluss.server.kv.dv.DvMaskRequest;
import org.apache.fluss.server.utils.RoaringBitmapUtils;

import org.junit.jupiter.api.Test;
import org.roaringbitmap.longlong.LongIterator;
import org.roaringbitmap.longlong.Roaring64Bitmap;

import javax.annotation.Nullable;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.apache.fluss.record.TestData.DATA1_SCHEMA_PK;
import static org.apache.fluss.server.kv.dv.DvPinnedCut.DEFAULT_LOG_PAGE_BYTES;
import static org.apache.fluss.server.zk.data.LeaderAndIsr.INITIAL_LEADER_EPOCH;
import static org.apache.fluss.testutils.DataTestUtils.genKvRecordBatch;
import static org.apache.fluss.testutils.common.CommonTestUtils.waitUntil;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Union reads of a bucket with deletion vectors that pin a view, fetch its parts, release it. */
class ReplicaManagerDvPinnedCutTest extends ReplicaTestBase {

    private static final TablePath DV_TABLE_PATH = TablePath.of("test_db_1", "dv_pinned_cut");
    private static final long DV_TABLE_ID = 150099L;
    private static final short PUT_KV_VERSION = 1;
    // short, so the tests see idle views expire, yet far longer than the requests of one read
    private static final Duration IDLE = Duration.ofSeconds(3);
    // the timeout and the sweep after it, with room for a slow machine
    private static final Duration EXPIRY_WAIT = IDLE.multipliedBy(5);

    @Override
    protected Configuration getServerConf() {
        Configuration conf = super.getServerConf();
        conf.set(ConfigOptions.KV_DELETION_VECTORS_PINNED_CUT_IDLE_TIMEOUT, IDLE);
        return conf;
    }

    /**
     * Every answer to a pin or a fetch names the view; the view's parts are its masks as pinned,
     * while the bucket's own masks move on.
     */
    @Test
    void testPagedRequestsReadThePinnedView() throws Exception {
        TableBucket tb = makeDvLeader(INITIAL_LEADER_EPOCH);
        // keys 0..19, each written three times: the first two versions of each are superseded
        for (int round = 0; round < 3; round++) {
            put(tb, 0, 20, "v" + round);
        }
        long hw = replicaManager.getReplicaOrException(tb).getLogHighWatermark();

        // a pin with the whole log mask in one page
        GetDvSnapshotResponse pin = getDvWhenReady(tb, pin(1, 0L));
        assertThat(pin.getReadableSnapshotId()).isEqualTo(-1L);
        assertThat(pin.getSnapshotStartOffset()).isEqualTo(0L);
        assertThat(pin.getLogEndOffset()).isEqualTo(hw);
        assertThat(pin.getViewIdleTimeoutMs()).isEqualTo(IDLE.toMillis());
        assertThat(pin.getLogDvToOffset()).isEqualTo(hw);
        Roaring64Bitmap masked = bitmap(pin.getLogDvBitmap());
        assertThat(masked.getLongCardinality()).isEqualTo(40L);
        long cut = pin.getLogEndOffset();

        // an empty fetch renews the view and names it
        GetDvSnapshotResponse renewal = getDvWhenReady(tb, fetch(1, null, DEFAULT_LOG_PAGE_BYTES));
        assertThat(renewal.getReadableSnapshotId()).isEqualTo(-1L);
        assertThat(renewal.getSnapshotStartOffset()).isEqualTo(0L);
        assertThat(renewal.getLogEndOffset()).isEqualTo(cut);
        assertThat(renewal.hasLogDvBitmap()).isFalse();
        assertThat(renewal.hasLogDvToOffset()).isFalse();
        assertThat(renewal.hasViewIdleTimeoutMs()).isFalse();
        assertThat(renewal.getLakeDvEntriesCount()).isZero();

        // writes go on; the bucket's own masks move on
        put(tb, 0, 20, "v3");
        long later = replicaManager.getReplicaOrException(tb).getLogHighWatermark();
        assertThat(later).isGreaterThan(cut);
        GetDvSnapshotResponse now = masksAt(tb, later);
        assertThat(bitmap(now.getLogDvBitmap()).getLongCardinality()).isEqualTo(60L);

        // the parts of the view: the log mask page by page, of the masks as pinned
        Roaring64Bitmap pages = new Roaring64Bitmap();
        long from = 0;
        int pageCount = 0;
        while (from < cut) {
            GetDvSnapshotResponse page = getDvWhenReady(tb, fetch(1, from, 1));
            assertThat(page.getLogEndOffset()).isEqualTo(cut);
            assertThat(page.getLogDvToOffset()).isGreaterThan(from).isLessThanOrEqualTo(cut);
            pages.or(bitmap(page.hasLogDvBitmap() ? page.getLogDvBitmap() : null));
            from = page.getLogDvToOffset();
            pageCount++;
        }
        assertThat(pageCount).isGreaterThanOrEqualTo(1);
        assertThat(offsets(pages)).isEqualTo(offsets(masked));
        // from the log end on, nothing
        GetDvSnapshotResponse end = getDvWhenReady(tb, fetch(1, cut, 1));
        assertThat(end.getLogDvToOffset()).isEqualTo(cut);
        assertThat(end.hasLogDvBitmap()).isFalse();

        // a pin now is another view, at the new high watermark
        GetDvSnapshotResponse second = getDvWhenReady(tb, pin(2, 0L));
        assertThat(second.getLogEndOffset()).isEqualTo(later);
        assertThat(second.getLogDvToOffset()).isEqualTo(later);
        assertThat(bitmap(second.getLogDvBitmap()).getLongCardinality()).isEqualTo(60L);
    }

    /**
     * A fetch of the old leader's view fails as stale on the new one and pins nothing there, so a
     * pin id never gets the masks of another view.
     */
    @Test
    void testLeaderChangeDropsTheViews() throws Exception {
        TableBucket tb = makeDvLeader(INITIAL_LEADER_EPOCH);
        put(tb, 0, 10, "a");
        put(tb, 0, 10, "b");
        long cut = getDvWhenReady(tb, pin(1, null)).getLogEndOffset();
        put(tb, 0, 10, "c");
        assertThat(getDvWhenReady(tb, fetch(1, 0L, DEFAULT_LOG_PAGE_BYTES)).getLogEndOffset())
                .isEqualTo(cut);

        // a new leader epoch opens the bucket's state anew, without the view
        makeKvTableAsLeader(tb, DV_TABLE_PATH, INITIAL_LEADER_EPOCH + 1, false);
        for (int i = 0; i < 2; i++) {
            assertThatThrownBy(() -> getDvWhenReady(tb, fetch(1, 0L, DEFAULT_LOG_PAGE_BYTES)))
                    .isInstanceOf(StaleSnapshotException.class)
                    .hasMessageContaining("The view 1 of a union read is not kept");
        }
        assertThat(dvManager(tb).pinnedCutCount()).isZero();
        // a pin on the new leader works
        GetDvSnapshotResponse pin = getDvWhenReady(tb, pin(2, 0L));
        assertThat(pin.getLogEndOffset())
                .isEqualTo(replicaManager.getReplicaOrException(tb).getLogHighWatermark());
    }

    /** A view its planner never released, as of a planner that crashed, expires once unrenewed. */
    @Test
    void testUnreleasedViewExpires() throws Exception {
        TableBucket tb = makeDvLeader(INITIAL_LEADER_EPOCH);
        put(tb, 0, 10, "a");
        getDvWhenReady(tb, pin(1, null));
        DerivedDvManager dv = dvManager(tb);
        assertThat(dv.pinnedCutCount()).isEqualTo(1);

        waitUntil(() -> dv.pinnedCutCount() == 0, EXPIRY_WAIT, "the idle view was not dropped");
        assertThatThrownBy(() -> getDvWhenReady(tb, fetch(1, 0L, DEFAULT_LOG_PAGE_BYTES)))
                .isInstanceOf(StaleSnapshotException.class);
    }

    /** A retried pin gets the view it pinned before, also once the high watermark moved. */
    @Test
    void testRetriedPinPinsOnce() throws Exception {
        TableBucket tb = makeDvLeader(INITIAL_LEADER_EPOCH);
        put(tb, 0, 10, "a");
        long cut = getDvWhenReady(tb, pin(42, null)).getLogEndOffset();
        // the retry reaches the server after more writes
        put(tb, 10, 20, "b");
        assertThat(getDvWhenReady(tb, pin(42, null)).getLogEndOffset()).isEqualTo(cut);
        assertThat(dvManager(tb).pinnedCutCount()).isEqualTo(1);
    }

    /** A release frees the view at once; a retried release, or one of an unknown view, succeeds. */
    @Test
    void testReleaseIsIdempotent() throws Exception {
        TableBucket tb = makeDvLeader(INITIAL_LEADER_EPOCH);
        put(tb, 0, 10, "a");
        getDvWhenReady(tb, pin(5, null));
        assertThat(dvManager(tb).pinnedCutCount()).isEqualTo(1);
        for (int i = 0; i < 2; i++) {
            GetDvSnapshotResponse released = getDvWhenReady(tb, DvMaskRequest.release(5));
            assertThat(released.hasReadableSnapshotId()).isFalse();
            assertThat(released.hasLogEndOffset()).isFalse();
        }
        getDvWhenReady(tb, DvMaskRequest.release(6));
        assertThat(dvManager(tb).pinnedCutCount()).isZero();
        assertThatThrownBy(() -> getDvWhenReady(tb, fetch(5, null, DEFAULT_LOG_PAGE_BYTES)))
                .isInstanceOf(StaleSnapshotException.class);
    }

    @Test
    void testInvalidPageRequestsAreRefused() throws Exception {
        TableBucket tb = makeDvLeader(INITIAL_LEADER_EPOCH);
        put(tb, 0, 5, "a");
        long cut = getDvWhenReady(tb, pin(1, null)).getLogEndOffset();
        assertThatThrownBy(() -> getDvWhenReady(tb, fetch(1, cut + 1, DEFAULT_LOG_PAGE_BYTES)))
                .isInstanceOf(InvalidRequestException.class);
        assertThatThrownBy(() -> fetch(1, 0L, 0)).isInstanceOf(IllegalArgumentException.class);
    }

    /** A pin that asks for a log mask page outside its view fails and keeps no view. */
    @Test
    void testPinOfAPageOutsideItsViewKeepsNoView() throws Exception {
        TableBucket tb = makeDvLeader(INITIAL_LEADER_EPOCH);
        put(tb, 0, 5, "a");
        long hw = replicaManager.getReplicaOrException(tb).getLogHighWatermark();
        assertThatThrownBy(() -> getDvWhenReady(tb, pin(1, hw + 1)))
                .isInstanceOf(InvalidRequestException.class);
        assertThat(dvManager(tb).pinnedCutCount()).isZero();
        assertThatThrownBy(() -> getDvWhenReady(tb, fetch(1, null, DEFAULT_LOG_PAGE_BYTES)))
                .isInstanceOf(StaleSnapshotException.class);
    }

    /**
     * A retried pin that asks for a log mask page outside the view fails, and the view it pinned
     * before stays: the read's fetches still get it.
     */
    @Test
    void testRetriedPinOfAPageOutsideItsViewKeepsTheView() throws Exception {
        TableBucket tb = makeDvLeader(INITIAL_LEADER_EPOCH);
        put(tb, 0, 5, "a");
        long cut = getDvWhenReady(tb, pin(1, null)).getLogEndOffset();
        assertThatThrownBy(() -> getDvWhenReady(tb, pin(1, cut + 1)))
                .isInstanceOf(InvalidRequestException.class);
        assertThat(dvManager(tb).pinnedCutCount()).isEqualTo(1);
        assertThat(getDvWhenReady(tb, fetch(1, 0L, DEFAULT_LOG_PAGE_BYTES)).getLogEndOffset())
                .isEqualTo(cut);
    }

    // ------------------------------------------------------------------------------------------

    private TableBucket makeDvLeader(int leaderEpoch) throws Exception {
        Map<String, String> properties = new HashMap<>();
        properties.put(ConfigOptions.TABLE_DATALAKE_ENABLED.key(), "true");
        properties.put(ConfigOptions.TABLE_DATALAKE_DELETION_VECTORS_ENABLED.key(), "true");
        registerTableInZkClient(
                DV_TABLE_PATH,
                DATA1_SCHEMA_PK,
                DV_TABLE_ID,
                Collections.singletonList("a"),
                properties);
        TableBucket tb = new TableBucket(DV_TABLE_ID, 0);
        makeKvTableAsLeader(tb, DV_TABLE_PATH, leaderEpoch, false);
        assertThat(replicaManager.getReplicaOrException(tb).getKvTablet().isDvEnabled()).isTrue();
        return tb;
    }

    /** Writes keys {@code [from, to)} with value {@code value} and waits for the commit. */
    private void put(TableBucket tb, int from, int to, String value) throws Exception {
        List<Object[]> rows = new ArrayList<>();
        for (int k = from; k < to; k++) {
            rows.add(new Object[] {k, value});
        }
        CompletableFuture<List<PutKvResultForBucket>> future = new CompletableFuture<>();
        replicaManager.putRecordsToKv(
                20000,
                -1,
                Collections.singletonMap(tb, genKvRecordBatch(rows.toArray(new Object[0][]))),
                null,
                MergeMode.DEFAULT,
                PUT_KV_VERSION,
                future::complete);
        PutKvResultForBucket result = future.get(30, TimeUnit.SECONDS).get(0);
        assertThat(result.failed()).as(String.valueOf(result.getErrorMessage())).isFalse();
    }

    /** The whole log mask of a pin, once it is of high watermark {@code hw}. */
    private GetDvSnapshotResponse masksAt(TableBucket tb, long hw) throws Exception {
        long deadline = System.currentTimeMillis() + 60_000;
        for (long pinId = 1_000; ; pinId++) {
            // built masks are served again for a moment, so they may be of an earlier hw
            GetDvSnapshotResponse masks = getDvWhenReady(tb, pin(pinId, 0L));
            getDvWhenReady(tb, DvMaskRequest.release(pinId));
            if (masks.getLogEndOffset() == hw || System.currentTimeMillis() > deadline) {
                assertThat(masks.getLogEndOffset()).isEqualTo(hw);
                return masks;
            }
            Thread.sleep(20);
        }
    }

    /** A pin of view {@code pinId} that waits, with the log mask from {@code logFrom} if set. */
    private static DvMaskRequest pin(long pinId, @Nullable Long logFrom) {
        return DvMaskRequest.pin(
                pinId, true, Collections.emptyList(), logFrom, DEFAULT_LOG_PAGE_BYTES);
    }

    private static DvMaskRequest fetch(long pinId, @Nullable Long logFrom, int maxBytes) {
        return DvMaskRequest.fetch(pinId, Collections.emptyList(), logFrom, maxBytes);
    }

    private DerivedDvManager dvManager(TableBucket tb) {
        return replicaManager.getReplicaOrException(tb).getKvTablet().getDvManager();
    }

    /** A union read of the empty lake, retried while the bucket replays its log. */
    private GetDvSnapshotResponse getDvWhenReady(TableBucket tb, DvMaskRequest masks)
            throws Exception {
        long deadline = System.currentTimeMillis() + 60_000;
        while (true) {
            try {
                return replicaManager.getDvSnapshot(
                        tb.getTableId(), tb.getPartitionId(), tb.getBucket(), masks);
            } catch (RetriableException e) {
                if (System.currentTimeMillis() > deadline) {
                    throw e;
                }
                Thread.sleep(20);
            }
        }
    }

    private static Roaring64Bitmap bitmap(byte[] bytes) throws Exception {
        Roaring64Bitmap bitmap = new Roaring64Bitmap();
        if (bytes != null) {
            RoaringBitmapUtils.deserializeRoaringBitmap64(bitmap, bytes);
        }
        return bitmap;
    }

    private static List<Long> offsets(Roaring64Bitmap bitmap) {
        List<Long> out = new ArrayList<>();
        for (LongIterator it = bitmap.getLongIterator(); it.hasNext(); ) {
            out.add(it.next());
        }
        return out;
    }
}
