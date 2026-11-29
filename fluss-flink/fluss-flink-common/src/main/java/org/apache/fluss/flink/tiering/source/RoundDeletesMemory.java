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

package org.apache.fluss.flink.tiering.source;

import javax.annotation.concurrent.GuardedBy;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.CancellationException;

import static org.apache.fluss.utils.Preconditions.checkArgument;

/**
 * The heap a tiering reader holds the rounds' deletes in until their delete files are written. A
 * fetch waits while other rounds use it up, but the round that took memory first always gets more,
 * so rounds never wait for each other in a cycle.
 */
final class RoundDeletesMemory {

    private final long capacity;

    // the memory each round holds, by the order it first took some
    @GuardedBy("this")
    private final Map<Object, Long> held = new LinkedHashMap<>();

    @GuardedBy("this")
    private long used;

    RoundDeletesMemory(long capacity) {
        checkArgument(capacity > 0, "The capacity must be positive: %s", capacity);
        this.capacity = capacity;
    }

    /**
     * Takes {@code bytes} for {@code round}, waiting while they do not fit, unless {@code round}
     * holds memory longest. Fails with a {@link CancellationException} if {@code canceled} says so
     * while it waits.
     */
    synchronized void acquire(Object round, long bytes, Canceled canceled)
            throws InterruptedException {
        checkArgument(bytes >= 0, "Cannot take %s bytes.", bytes);
        while (true) {
            if (canceled.canceled()) {
                throw new CancellationException("The fetch of a round's deletes was canceled.");
            }
            if (used + bytes <= capacity || held.isEmpty() || oldest() == round) {
                break;
            }
            // woken by release; the timeout rechecks the cancellation
            wait(1_000);
        }
        held.merge(round, bytes, Long::sum);
        used += bytes;
    }

    /** Frees what {@code round} holds. */
    synchronized void release(Object round) {
        Long bytes = held.remove(round);
        if (bytes != null) {
            used -= bytes;
            notifyAll();
        }
    }

    /** The bytes the rounds hold. */
    synchronized long used() {
        return used;
    }

    private Object oldest() {
        return held.keySet().iterator().next();
    }

    /** Whether a waiting fetch was canceled. */
    @FunctionalInterface
    interface Canceled {
        boolean canceled();
    }
}
