/*
 * This file is a part of the Raknetify project, licensed under MIT.
 *
 * Copyright (c) 2022-2025 ishland
 * Copyright (c) 2026 pjscruggs
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to deal
 * in the Software without restriction, including without limitation the rights
 * to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
 * copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in
 * all copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
 * OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN
 * THE SOFTWARE.
 */

package com.ishland.raknetify.spigot;

import io.netty.util.concurrent.Future;
import io.netty.util.concurrent.ImmediateEventExecutor;

import org.jspecify.annotations.Nullable;

import java.util.function.Consumer;

/** Serializes enable generations against the previous owner's asynchronous shutdown. */
final class StartupGate {
    /** Identity of the only generation permitted to launch a new listener. */
    private @Nullable Attempt current;

    /** Sequence allocated once per enable, independent of the shared shutdown future. */
    private long generation;

    /** Remains in force even if disable runs again before a new owner is created. */
    private Future<Void> shutdown = ImmediateEventExecutor.INSTANCE.newSucceededFuture(null);

    /**
     * Starts a new generation and queues its continuation once the previous owner has stopped.
     *
     * @param schedule posts an action to the appropriate server tick
     * @param ready observes the current generation's shutdown outcome on that tick
     */
    void enable(final Consumer<Runnable> schedule, final Consumer<Attempt> ready) {
        final Attempt attempt = newAttempt();
        if (attempt.previousShutdown().isDone()) {
            enqueue(attempt, schedule, ready);
        } else {
            attempt.previousShutdown().addListener(ignored -> enqueue(attempt, schedule, ready));
        }
    }

    /**
     * Invalidates earlier callbacks and records the last owner before its shutdown is initiated.
     *
     * @param closing new shutdown barrier, or null if no listener was created
     */
    synchronized void disable(final @Nullable Future<Void> closing) {
        current = null;
        if (closing != null) {
            shutdown = closing;
        }
    }

    /**
     * Checks admission again at the actual bind, under the plugin lifecycle lock.
     *
     * @param attempt token for the deferred startup
     * @return whether the startup still owns the enable generation
     */
    synchronized boolean isCurrent(final Attempt attempt) {
        Attempt active = current;
        return active != null && active.generation() == attempt.generation();
    }

    /**
     * Captures a unique enable generation and its predecessor atomically.
     *
     * @return immutable admission token for this enable
     */
    private synchronized Attempt newAttempt() {
        Attempt attempt = new Attempt(++generation, shutdown);
        current = attempt;
        return attempt;
    }

    /**
     * Queues only the current startup; the action also rechecks admission when it runs.
     *
     * @param attempt deferred startup token
     * @param schedule posts an action to a server tick
     * @param ready observes the completed shutdown
     */
    private void enqueue(
            final Attempt attempt,
            final Consumer<Runnable> schedule,
            final Consumer<Attempt> ready) {
        if (isCurrent(attempt)) {
            schedule.accept(() -> {
                if (isCurrent(attempt)) {
                    ready.accept(attempt);
                }
            });
        }
    }

    /**
     * Token for one enable, distinguished by its generation even when the barrier is shared.
     *
     * @param generation sequence number of this enable
     * @param previousShutdown completion of the previous owner's teardown
     */
    record Attempt(long generation, Future<Void> previousShutdown) {}
}
