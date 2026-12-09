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

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;

/** Verifies the two scheduler paths without starting a Minecraft server. */
class StartupSchedulerTest {
    /** Paper and Folia use the global API and do not execute the bind during enable. */
    @Test
    void globalSchedulerDefersWorkWithoutTouchingSpigot() {
        List<Runnable> queued = new ArrayList<>();
        List<String> events = new ArrayList<>();
        PaperServer server = () -> (plugin, task) -> queued.add(() -> task.accept(plugin));
        StartupScheduler.schedule(
                server,
                PaperServer.class,
                "plugin",
                String.class,
                () -> events.add("bind"),
                () -> fail("Spigot fallback"));
        assertTrue(events.isEmpty());
        assertEquals(1, queued.size());
        queued.get(0).run();
        assertEquals(List.of("bind"), events);
    }

    /** Legacy Spigot delegates to its own scheduler only when the Paper method is absent. */
    @Test
    void spigotUsesItsLegacyScheduler() {
        List<Runnable> queued = new ArrayList<>();
        List<String> events = new ArrayList<>();
        Runnable task = () -> events.add("bind");
        StartupScheduler.schedule(
                new Object(), Object.class, "plugin", String.class, task, () -> queued.add(task));
        assertTrue(events.isEmpty());
        assertEquals(1, queued.size());
        queued.get(0).run();
        assertEquals(List.of("bind"), events);
    }

    /** A Paper scheduling error must not trigger the unsupported Bukkit fallback on Folia. */
    @Test
    void globalFailureDoesNotFallBackToSpigot() {
        PaperServer server =
                () ->
                        (plugin, task) -> {
                            throw new IllegalStateException("scheduler shutting down");
                        };
        assertThrows(
                IllegalStateException.class,
                () ->
                        StartupScheduler.schedule(
                                server,
                                PaperServer.class,
                                "plugin",
                                String.class,
                                () -> fail("unexpected bind"),
                                () -> fail("Spigot fallback")));
    }

    /** Public fixture matching the scheduler accessor signature exposed by Paper. */
    @FunctionalInterface
    public interface PaperServer {
        /**
         * Supplies the fixture global scheduler.
         *
         * @return test scheduler
         */
        GlobalScheduler getGlobalRegionScheduler();
    }

    /** Fixture for the Paper API method used by Raknetify2, without a test dependency on Paper. */
    @FunctionalInterface
    public interface GlobalScheduler {
        /**
         * Queues the callback for later execution.
         *
         * @param plugin task owner
         * @param task scheduled callback
         */
        void run(String plugin, Consumer<String> task);
    }
}
