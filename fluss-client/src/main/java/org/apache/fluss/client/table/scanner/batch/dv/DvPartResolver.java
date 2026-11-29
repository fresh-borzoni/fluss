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

package org.apache.fluss.client.table.scanner.batch.dv;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.client.table.scanner.batch.dv.DvBucketPart.ReadMode;
import org.apache.fluss.client.table.scanner.batch.dv.DvBucketPartReader.ReadStats;

import static org.apache.fluss.utils.Preconditions.checkState;

/**
 * Performs the action of each resolving {@link DvPartState} of a part: fetches its masks of the
 * view, derives them from the keys, or checks the masks a restored part kept. Each action ends in a
 * {@link DvPartEvent}, which {@link DvPartMachine} applies; failures are events too, so no action
 * decides what follows.
 */
@Internal
final class DvPartResolver {

    private final DvPartMachine machine;
    private final DvBucketPart part;
    private final DvViewFetcher views;
    private final DvKeyFolder folder;
    private final ReadStats stats;

    DvPartResolver(DvPartMachine machine, DvBucketPartReader.Context context, ReadStats stats) {
        this.machine = machine;
        this.part = machine.part();
        this.views = new DvViewFetcher(part, context, stats);
        this.folder = new DvKeyFolder(part.getTableBucket(), context);
        this.stats = stats;
    }

    /** Runs the actions of the part's states until it has its masks, failed, or was closed. */
    void run() {
        while (machine.state().isResolving()) {
            machine.apply(act());
        }
    }

    /** Performs the action of the part's current state. */
    DvPartEvent act() {
        switch (machine.state()) {
            case FETCHING:
                return fetch();
            case DERIVING:
                return derive();
            case RESUMING:
                return checkKeptMasks();
            default:
                throw new IllegalStateException(
                        String.format(
                                "%s does not resolve in state %s.",
                                part.describe(), machine.state()));
        }
    }

    /** FETCHING: fetches the part's masks of its view. */
    private DvPartEvent fetch() {
        try {
            return DvPartEvent.masks(views.fetch());
        } catch (Exception e) {
            return DvPartEvent.of(e);
        }
    }

    /** DERIVING: derives the masks of the view from the keys. */
    private DvPartEvent derive() {
        long start = System.nanoTime();
        try {
            return DvPartEvent.derived(
                    folder.deriveMasks(
                            part.readAs(ReadMode.FOLDED),
                            part.getSnapshotLogOffset(),
                            part.getMaskLogEndOffset()));
        } catch (Exception e) {
            return DvPartEvent.failed(e);
        } finally {
            stats.deriveNanos += System.nanoTime() - start;
        }
    }

    /** RESUMING: checks the masks a restored part kept are of its view. */
    private DvPartEvent checkKeptMasks() {
        DvBucketMaskState stored = part.getMaskState();
        try {
            checkState(
                    stored != null && stored.getLogEndOffset() == part.getMaskLogEndOffset(),
                    "The masks kept by %s are of another view.",
                    part);
            return DvPartEvent.masks(stored);
        } catch (Exception e) {
            return DvPartEvent.failed(e);
        }
    }
}
