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

import static org.junit.jupiter.api.Assertions.*;

import io.netty.util.concurrent.ImmediateEventExecutor;
import io.netty.util.concurrent.Promise;

import org.junit.jupiter.api.Test;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;

/** Exercises lifecycle ordering with a controlled shutdown and a manually advanced server tick. */
class StartupGateTest {
    /**
     * A slow teardown keeps the replacement bind out of the tick queue until the port is released.
     */
    @Test
    void reenableWaitsForPreviousShutdownWithoutBlocking() {
        StartupGate gate = new StartupGate();
        Deque<Runnable> ticks = new ArrayDeque<>();
        List<StartupGate.Attempt> starts = new ArrayList<>();
        Promise<Void> closing = ImmediateEventExecutor.INSTANCE.newPromise();
        gate.enable(ticks::addLast, starts::add);
        ticks.removeFirst().run();
        assertEquals(1, starts.size());

        gate.disable(closing);
        gate.enable(ticks::addLast, starts::add);
        assertTrue(ticks.isEmpty());
        assertEquals(1, starts.size());

        closing.setSuccess(null);
        assertEquals(1, starts.size());
        ticks.removeFirst().run();
        assertEquals(2, starts.size());
        assertTrue(starts.get(1).previousShutdown().isSuccess());
    }

    /** Disabling a pending enable must preserve the older shutdown and invalidate its callback. */
    @Test
    void newerEnableReplacesPendingEnableButRetainsShutdownBarrier() {
        StartupGate gate = new StartupGate();
        Deque<Runnable> ticks = new ArrayDeque<>();
        List<String> starts = new ArrayList<>();
        Promise<Void> closing = ImmediateEventExecutor.INSTANCE.newPromise();

        gate.disable(closing);
        gate.enable(ticks::addLast, ignored -> starts.add("stale"));
        gate.disable(null);
        gate.enable(ticks::addLast, ignored -> starts.add("current"));
        assertTrue(ticks.isEmpty());

        closing.setSuccess(null);
        assertEquals(1, ticks.size());
        ticks.removeFirst().run();
        assertEquals(List.of("current"), starts);
    }

    /** A continuation already queued on a tick cannot bind after an intervening disable. */
    @Test
    void disableInvalidatesAnAlreadyScheduledStart() {
        StartupGate gate = new StartupGate();
        Deque<Runnable> ticks = new ArrayDeque<>();
        gate.enable(ticks::addLast, ignored -> fail("disabled generation started"));
        gate.disable(null);
        ticks.removeFirst().run();
    }

    /** A queued callback stays invalid when a new enable shares the same completed barrier. */
    @Test
    void queuedStartCannotJoinNewGenerationWithSameBarrier() {
        StartupGate gate = new StartupGate();
        Deque<Runnable> ticks = new ArrayDeque<>();
        List<String> starts = new ArrayList<>();
        gate.enable(ticks::addLast, ignored -> starts.add("stale"));
        gate.disable(null);
        gate.enable(ticks::addLast, ignored -> starts.add("current"));

        ticks.removeFirst().run();
        assertTrue(starts.isEmpty());
        ticks.removeFirst().run();
        assertEquals(List.of("current"), starts);
    }

    /** A failed teardown is surfaced as failure, not as permission to bind again. */
    @Test
    void teardownFailureReachesCurrentGeneration() {
        StartupGate gate = new StartupGate();
        Deque<Runnable> ticks = new ArrayDeque<>();
        List<StartupGate.Attempt> starts = new ArrayList<>();
        Promise<Void> closing = ImmediateEventExecutor.INSTANCE.newPromise();
        IllegalStateException failure = new IllegalStateException("cleanup failed");
        gate.disable(closing);
        gate.enable(ticks::addLast, starts::add);
        assertTrue(ticks.isEmpty());
        closing.setFailure(failure);
        ticks.removeFirst().run();
        assertFalse(starts.get(0).previousShutdown().isSuccess());
        assertSame(failure, starts.get(0).previousShutdown().cause());
    }
}
