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

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests the memory a tiering reader holds the deletes of its rounds in. */
class RoundDeletesMemoryTest {

    // a waiting round runs on a thread of its own: a get() on the common pool may run it inline
    private ExecutorService waiter;

    @BeforeEach
    void beforeEach() {
        waiter = Executors.newSingleThreadExecutor();
    }

    @AfterEach
    void afterEach() {
        waiter.shutdownNow();
    }

    @Test
    void testTheOldestRoundAlwaysFitsAndOthersWait() throws Exception {
        RoundDeletesMemory memory = new RoundDeletesMemory(100);
        Object first = new Object();
        Object second = new Object();
        memory.acquire(first, 60, () -> false);
        memory.acquire(first, 60, () -> false);
        assertThat(memory.used()).isEqualTo(120);

        CompletableFuture<Void> waiting =
                CompletableFuture.runAsync(
                        () -> {
                            try {
                                memory.acquire(second, 10, () -> false);
                            } catch (InterruptedException e) {
                                throw new IllegalStateException(e);
                            }
                        },
                        waiter);
        assertThatThrownBy(() -> waiting.get(300, TimeUnit.MILLISECONDS))
                .isInstanceOf(TimeoutException.class);
        memory.release(first);
        waiting.get(10, TimeUnit.SECONDS);
        assertThat(memory.used()).isEqualTo(10);
        // the second round is the oldest now, so it fits whatever it takes
        memory.acquire(second, 500, () -> false);
        assertThat(memory.used()).isEqualTo(510);
        memory.release(second);
        assertThat(memory.used()).isZero();
    }

    /** A round that waits for memory stops once canceled, and one canceled takes none. */
    @Test
    void testCanceledRoundTakesNoMemory() throws Exception {
        RoundDeletesMemory memory = new RoundDeletesMemory(100);
        Object first = new Object();
        Object second = new Object();
        memory.acquire(first, 100, () -> false);
        AtomicBoolean canceled = new AtomicBoolean();
        CompletableFuture<Void> waiting =
                CompletableFuture.runAsync(
                        () -> {
                            try {
                                memory.acquire(second, 10, canceled::get);
                            } catch (InterruptedException e) {
                                throw new IllegalStateException(e);
                            }
                        },
                        waiter);
        canceled.set(true);
        assertThatThrownBy(() -> waiting.get(10, TimeUnit.SECONDS))
                .hasCauseInstanceOf(CancellationException.class);
        assertThatThrownBy(() -> memory.acquire(first, 1, () -> true))
                .isInstanceOf(CancellationException.class);
        assertThat(memory.used()).isEqualTo(100);
    }
}
