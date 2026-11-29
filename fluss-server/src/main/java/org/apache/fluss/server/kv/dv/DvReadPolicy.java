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

package org.apache.fluss.server.kv.dv;

import javax.annotation.Nullable;

import java.util.Collections;

/**
 * How a pin that does not wait ({@code client.scanner.deletion-vectors.wait-for-latest} = false) is
 * answered: a pure function of the bucket's state, the highest cut served and the clock. Such a pin
 * never waits for lake-position lookups.
 *
 * <ul>
 *   <li>While lookups are pending, a pin gets the covered state's latest frontier, or the lake
 *       snapshot alone up to its readable offset, or is not ready if neither is as new as the
 *       highest cut served. With none pending, the owner builds a frontier ({@link Action#BUILD}).
 *   <li>Across a switch or rebuild, the frontier of the state before is served until the new state
 *       has one of its own ({@link DvState#kept}).
 *   <li>No answer goes below the highest cut served ({@link ServedCuts}), so a bucket's reads never
 *       go back in time, also across a leader change.
 * </ul>
 */
final class DvReadPolicy {

    private DvReadPolicy() {}

    /** What the answer is. */
    enum Action {
        // serve the answer's masks
        SERVE,
        // no lookup is pending: the owner builds a frontier up to the first change that needs
        // one, and the read is not ready if that is below the served cut
        BUILD,
        // nothing exact to serve now: answered as not ready
        NOT_READY,
        // the bucket closed
        CLOSED
    }

    /** The answer to a pin that does not wait. */
    static final class Answer {
        final Action action;
        // SERVE: the masks and the snapshot they are of
        @Nullable final DvSnapshot masks;
        final long snapshotId;
        // for the request's log line: previous, ready or lake; null otherwise
        @Nullable final String frontier;
        // when the served frontier was built, for the request's log line
        final long builtAtNanos;
        // NOT_READY: why
        @Nullable final String notReadyCause;
        // what the caller starts
        final boolean startRecovery;
        final boolean startReplay;
        final boolean startResolve;

        private Answer(
                Action action,
                @Nullable DvSnapshot masks,
                long snapshotId,
                @Nullable String frontier,
                long builtAtNanos,
                @Nullable String notReadyCause,
                boolean startRecovery,
                boolean startReplay,
                boolean startResolve) {
            this.action = action;
            this.masks = masks;
            this.snapshotId = snapshotId;
            this.frontier = frontier;
            this.builtAtNanos = builtAtNanos;
            this.notReadyCause = notReadyCause;
            this.startRecovery = startRecovery;
            this.startReplay = startReplay;
            this.startResolve = startResolve;
        }

        private static Answer of(Action action) {
            return new Answer(action, null, -1, null, 0, null, false, false, false);
        }

        private static Answer serve(
                long snapshotId,
                DvSnapshot masks,
                String frontier,
                long builtAtNanos,
                boolean startResolve) {
            return new Answer(
                    Action.SERVE,
                    masks,
                    snapshotId,
                    frontier,
                    builtAtNanos,
                    null,
                    false,
                    false,
                    startResolve);
        }

        private static Answer notReady(String cause, boolean startRecovery, boolean startReplay) {
            return new Answer(
                    Action.NOT_READY, null, -1, null, 0, cause, startRecovery, startReplay, false);
        }

        private static Answer notReadyForLookups(boolean startResolve) {
            return new Answer(
                    Action.NOT_READY, null, -1, null, 0, "lookups", false, false, startResolve);
        }

        @Override
        public String toString() {
            return action
                    + (frontier == null ? "" : "(" + frontier + ")")
                    + (notReadyCause == null ? "" : "(" + notReadyCause + ")");
        }
    }

    /**
     * Answers a pin that does not wait.
     *
     * @param s the bucket's state
     * @param servedCut the highest cut served
     * @param hw the high watermark, which the served masks report
     * @param nowNanos the clock
     * @param reuseNanos how long the latest frontier serves such pins while no lookup is pending,
     *     before the owner builds a newer one
     */
    static Answer noWait(DvState s, long servedCut, long hw, long nowNanos, long reuseNanos) {
        if (s.kind == DvState.Kind.CLOSED) {
            return Answer.of(Action.CLOSED);
        }
        if (s.kind == DvState.Kind.UNRECOVERED) {
            return Answer.notReady("takeover", false, false);
        }
        // The covered state is still being derived: no frontier of its own yet.
        boolean deriving = !s.coversVersion || !s.changeListPresent || !s.lookupsDrained;
        DvFrontier kept = s.kept;
        if (deriving && kept != null && s.latest == null && kept.cut() >= servedCut) {
            // the snapshot before a switch, or the covered one before its change list was reset
            return Answer.serve(
                    kept.snapshotId,
                    kept.at(hw),
                    "previous",
                    kept.builtAtNanos,
                    s.changeListPresent && !s.lookupsDrained);
        }
        if (!s.coversVersion) {
            return Answer.notReady("rebuild", true, false);
        }
        if (!s.changeListPresent) {
            return Answer.notReady("replay", false, !s.replayRetryPending);
        }
        long covered = s.coveredSnapshotId;
        DvFrontier latest = s.latest;
        if (latest != null
                && latest.cut() >= servedCut
                && (!s.lookupsDrained || nowNanos - latest.builtAtNanos < reuseNanos)) {
            return Answer.serve(
                    covered, latest.at(hw), "ready", latest.builtAtNanos, !s.lookupsDrained);
        }
        if (s.lookupsDrained) {
            return Answer.of(Action.BUILD);
        }
        // the lookups pending go on in the background
        if (s.readableOffset >= servedCut) {
            // no frontier since a switch or rebuild and none kept: the lake snapshot alone is
            // exact without a lookup and no older than what was served
            return Answer.serve(covered, lakeOnly(s, hw), "lake", nowNanos, true);
        }
        // Nothing complete as new as what was served: the reader retries once the lookups are
        // done. A rebuild's lookups run without a nudge.
        return Answer.notReadyForLookups(!s.rebuiltLookups);
    }

    /** The lake snapshot alone: masks of the empty log range up to its readable offset. */
    static DvSnapshot lakeOnly(DvState s, long hw) {
        return new DvSnapshot(Collections.emptyMap(), null, s.readableOffset, s.readableOffset, hw);
    }

    /** Whether the latest frontier is of the covered snapshot and reaches a waiting pin's floor. */
    static boolean servesWaitingRead(DvState s, long floor) {
        DvFrontier latest = s.latest;
        return s.kind != DvState.Kind.CLOSED
                && s.kind != DvState.Kind.UNRECOVERED
                && s.coversVersion
                && latest != null
                && latest.snapshotId == s.coveredSnapshotId
                && latest.cut() >= floor;
    }
}
