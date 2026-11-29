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

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Drops the files of removed change list ranges ({@link DvChangeListStore#dropDeletedFiles}) on the
 * change lists' share of the IO pool, so the next checkpoint does not carry them: changes keyed by
 * offset are rarely compacted away. Ranges an open snapshot may still read are retried after {@link
 * #RETRY_MS}.
 */
final class DvChangeListFileDrops {

    private static final Logger LOG = LoggerFactory.getLogger(DvChangeListFileDrops.class);

    static final long RETRY_MS = 1_000;

    private final DvOwner o;
    private final AtomicBoolean scheduled = new AtomicBoolean();

    DvChangeListFileDrops(DvOwner o) {
        this.o = o;
    }

    /** Drops the files of the ranges removed so far, soon; any thread. */
    void request() {
        schedule(0);
    }

    private void schedule(long delayMs) {
        if (o.closed || !scheduled.compareAndSet(false, true)) {
            return;
        }
        try {
            o.runtime.executeAfter(
                    delayMs, o.runtime.changeLists(), this::run, () -> scheduled.set(false));
        } catch (RejectedExecutionException e) {
            // the server shuts down
            scheduled.set(false);
        }
    }

    private void run() {
        scheduled.set(false);
        if (!o.leases.tryAcquire()) {
            return;
        }
        boolean left;
        try {
            left = o.db.changeListStore().dropDeletedFiles();
        } catch (IOException | RuntimeException e) {
            // the next removal tries again
            LOG.warn(
                    "Could not drop the files of removed deletion vector changes of {}.",
                    o.logName,
                    e);
            left = false;
        } finally {
            o.leases.release();
        }
        if (left) {
            schedule(RETRY_MS);
        }
    }
}
