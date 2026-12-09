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

import org.bukkit.Server;
import org.bukkit.plugin.Plugin;

import java.lang.reflect.Method;
import java.util.function.Consumer;

/** Selects the global scheduler on Paper and Folia without linking Paper classes on Spigot. */
final class StartupScheduler {
    /** Utility class; scheduling has no persistent state. */
    private StartupScheduler() {}

    /**
     * Defers plugin lifecycle work until the server has entered its tick loop.
     *
     * @param plugin task owner
     * @param task startup or cleanup to run
     */
    static void runNextTick(final Plugin plugin, final Runnable task) {
        Server server = plugin.getServer();
        schedule(
                server,
                Server.class,
                plugin,
                Plugin.class,
                task,
                () -> server.getScheduler().runTask(plugin, task));
    }

    /**
     * Resolves the public API without a hard dependency on Paper scheduler classes.
     *
     * @param server scheduler provider
     * @param serverType public server API
     * @param plugin task owner
     * @param pluginType public plugin API
     * @param task deferred action
     * @param spigot fallback used only when the global scheduler API is absent
     * @throws IllegalStateException if the available global scheduler cannot be invoked
     */
    static void schedule(
            final Object server,
            final Class<?> serverType,
            final Object plugin,
            final Class<?> pluginType,
            final Runnable task,
            final Runnable spigot) {
        Method getter;
        try {
            getter = serverType.getMethod("getGlobalRegionScheduler");
        } catch (NoSuchMethodException unavailable) {
            spigot.run();
            return;
        }
        try {
            getter.getReturnType()
                    .getMethod("run", pluginType, Consumer.class)
                    .invoke(
                            getter.invoke(server),
                            plugin,
                            (Consumer<Object>) ignored -> task.run());
        } catch (ReflectiveOperationException exception) {
            throw new IllegalStateException("Cannot schedule on the global region", exception);
        }
    }
}
