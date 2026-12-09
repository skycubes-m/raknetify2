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

import com.ishland.raknetify.common.data.ProtocolMultiChannelMappings;
import com.ishland.raknetify.common.util.ConsoleMessages;

import org.bukkit.plugin.java.JavaPlugin;

import java.util.logging.Level;

/** Owns companion RakNet listeners for a tested Spigot or Paper server. */
public final class RaknetifySpigotPlugin extends JavaPlugin {
    /** Listener and event-loop owner, absent until the server finishes enabling plugins. */
    private @org.jspecify.annotations.Nullable SpigotListeners listeners;

    /** Prevents a new enable binding over a previous owner that is still shutting down. */
    private final StartupGate startup = new StartupGate();

    /**
     * Defers binding until the native TCP listener exists and the server can report its game
     * version.
     */
    @Override
    public synchronized void onEnable() {
        ProtocolMultiChannelMappings.init();
        if (getServer().getPluginManager().isPluginEnabled("voicechat")) {
            SpigotVoice.register(this);
        }
        startup.enable(this::scheduleStartup, this::startListeners);
    }

    /**
     * Starts the UDP transport or disables this plugin after closing every partially opened
     * listener.
     *
     * @param attempt fenced enable generation and its predecessor's shutdown outcome
     */
    private synchronized void startListeners(final StartupGate.Attempt attempt) {
        if (!isEnabled() || listeners != null || !startup.isCurrent(attempt)) {
            return;
        }
        try {
            if (!attempt.previousShutdown().isSuccess()) {
                throw new IllegalStateException(
                        "Cannot restart RakNet listeners after an unsuccessful shutdown",
                        attempt.previousShutdown().cause());
            }
            ServerAccess access = new ServerAccess(getServer());
            SpigotPacketEvents packetEvents =
                    SpigotPacketEvents.load(
                            getServer().getPluginManager().getPlugin("packetevents"));
            SpigotListeners owner =
                    new SpigotListeners(
                            access,
                            SpigotListeners.parsePortOverride(
                                    System.getProperty("raknetify.spigot.portOverride")),
                            packetEvents);
            listeners = owner;
            owner.bind().addListener(bound -> finishStartup(owner, bound.cause()));
        } catch (Exception exception) {
            getLogger().log(Level.SEVERE, ConsoleMessages.text("start_error"), exception);
            getServer().getPluginManager().disablePlugin(this);
        }
    }

    /**
     * Posts a startup continuation from either the server tick or the previous owner's event loop.
     *
     * @param task continuation with its own generation guard
     */
    private synchronized void scheduleStartup(final Runnable task) {
        if (isEnabled()) {
            StartupScheduler.runNextTick(this, task);
        }
    }

    /**
     * Reports binding only if this startup still owns the plugin's listeners.
     *
     * @param owner completed listener owner
     * @param failure bind failure, if any
     */
    private synchronized void finishStartup(
            final SpigotListeners owner,
            final @org.jspecify.annotations.Nullable Throwable failure) {
        if (listeners != owner) {
            return;
        }
        if (failure == null) {
            for (var address : owner.localAddresses()) {
                getLogger()
                        .info(
                                ConsoleMessages.text(
                                        "spigot_listening",
                                        address.getPort(),
                                        address.getAddress().getHostAddress()));
            }
            return;
        }
        owner.close();
        getLogger().log(Level.SEVERE, ConsoleMessages.text("start_error"), failure);
        // The bind future completes on Netty, never change the Bukkit lifecycle from there.
        try {
            StartupScheduler.runNextTick(this, () -> disableIfCurrent(owner));
        } catch (RuntimeException exception) {
            // The sockets are already closing, even if server shutdown rejects the callback.
            getLogger().log(Level.WARNING, ConsoleMessages.text("start_error"), exception);
        }
    }

    /**
     * Disables a failed startup only if no intervening shutdown replaced it.
     *
     * @param owner failed startup
     */
    private synchronized void disableIfCurrent(final SpigotListeners owner) {
        if (listeners == owner && isEnabled()) {
            getServer().getPluginManager().disablePlugin(this);
        }
    }

    /**
     * Closes only this plugin's UDP channels and event loops, including after a partial startup
     * failure.
     */
    @Override
    public synchronized void onDisable() {
        SpigotListeners owner = listeners;
        listeners = null;
        startup.disable(owner == null ? null : owner.termination());
        if (owner != null) {
            owner.close();
        }
    }
}
