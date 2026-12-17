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

import com.ishland.raknetify.common.connection.PlayLivenessWrite;
import com.ishland.raknetify.common.connection.RakNetSimpleMultiChannelCodec;
import com.ishland.raknetify.common.connection.SynchronizationLayer;

import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelOutboundHandlerAdapter;
import io.netty.channel.ChannelPromise;
import io.netty.channel.embedded.EmbeddedChannel;

import net.minecraft.network.protocol.common.ServerboundKeepAlivePacket;
import net.minecraft.network.protocol.game.ClientboundLoginPacket;
import net.minecraft.network.protocol.game.ClientboundRespawnPacket;
import net.minecraft.network.protocol.game.ClientboundStartConfigurationPacket;
import net.minecraft.network.protocol.game.ServerboundPlayerLoadedPacket;
import net.minecraft.network.protocol.ping.ClientboundPongResponsePacket;
import net.minecraft.network.protocol.ping.ServerboundPingRequestPacket;

import org.junit.jupiter.api.Test;

import java.security.KeyPairGenerator;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;

/** Verifies the RakNet-only observer forwards native play inputs without replaying early probes. */
class SpigotJoinDebugPingTest {
    /**
     * Keeps the same native packet available for STATUS and post-load PLAY; does not drop
     * keepalive.
     *
     * @throws NoSuchAlgorithmException if the JDK lacks the server key algorithm
     */
    @Test
    void skipsOnlyLoadingPlayProbes() throws NoSuchAlgorithmException {
        var channel = connection();
        try {
            var status = new ServerboundPingRequestPacket(100);
            assertTrue(channel.writeInbound(status));
            assertSame(status, channel.readInbound());

            beginWorldLoad(channel, new ClientboundLoginPacket());
            for (int tick = 0; tick < 20; tick++) {
                assertFalse(channel.writeInbound(new ServerboundPingRequestPacket(200 + tick)));
            }
            var keepAlive = new ServerboundKeepAlivePacket(1);
            assertTrue(channel.writeInbound(keepAlive));
            assertSame(keepAlive, channel.readInbound());

            finishWorldLoad(channel);
            var active = new ServerboundPingRequestPacket(300);
            assertTrue(channel.writeInbound(active));
            assertSame(active, channel.readInbound());
            assertNull(channel.readInbound());
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    /**
     * Respawn reinstates the hold; leaving PLAY does not apply the play-only packet rule.
     *
     * @throws NoSuchAlgorithmException if the JDK lacks the server key algorithm
     */
    @Test
    void reappliesAtRespawnAndClearsAtConfiguration() throws NoSuchAlgorithmException {
        var channel = connection();
        try {
            beginWorldLoad(channel, new ClientboundLoginPacket());
            finishWorldLoad(channel);
            beginWorldLoad(channel, new ClientboundRespawnPacket());
            assertFalse(channel.writeInbound(new ServerboundPingRequestPacket(10)));
            finishWorldLoad(channel);
            var resumed = new ServerboundPingRequestPacket(11);
            assertTrue(channel.writeInbound(resumed));
            assertSame(resumed, channel.readInbound());

            beginWorldLoad(channel, new ClientboundRespawnPacket());
            beginWorldLoad(channel, new ClientboundStartConfigurationPacket());
            var otherProtocol = new ServerboundPingRequestPacket(12);
            assertTrue(channel.writeInbound(otherProtocol));
            assertSame(otherProtocol, channel.readInbound());
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    /**
     * Resumes probes at the deadline, but keeps pongs ordered until the loaded packet arrives.
     *
     * @throws NoSuchAlgorithmException if the JDK lacks the server key algorithm
     */
    @Test
    void expiresDiagnosticPauseWithoutPromoting() throws NoSuchAlgorithmException {
        var clock = new AtomicLong();
        var channel = connection(clock::get);
        try {
            beginWorldLoad(channel, new ClientboundLoginPacket());
            var routes = new PongRoutes();
            channel.pipeline().addFirst(routes);
            clock.set(TimeUnit.SECONDS.toNanos(3) - 1);
            assertFalse(channel.writeInbound(new ServerboundPingRequestPacket(1)));
            clock.incrementAndGet();
            var resumed = new ServerboundPingRequestPacket(2);
            assertTrue(channel.writeInbound(resumed));
            assertSame(resumed, channel.readInbound());
            assertNull(channel.readOutbound());
            var ordered = new ClientboundPongResponsePacket(resumed.time());
            assertTrue(channel.writeOutbound(ordered));
            assertSame(ordered, channel.readOutbound());

            finishWorldLoad(channel);
            var active = new ClientboundPongResponsePacket(3);
            assertTrue(channel.writeOutbound(active));
            assertSame(active, channel.readOutbound());
            assertEquals(List.of(false, true), routes.independent);
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    /**
     * A late load still promotes exactly once; a later respawn gets its own finite pause.
     *
     * @throws NoSuchAlgorithmException if the JDK lacks the server key algorithm
     */
    @Test
    void lateLoadStillPromotesAndRespawnRestartsDiagnosticPause() throws NoSuchAlgorithmException {
        var clock = new AtomicLong();
        var channel = connection(clock::get);
        try {
            beginWorldLoad(channel, new ClientboundLoginPacket());
            clock.set(TimeUnit.SECONDS.toNanos(4));
            var resumed = new ServerboundPingRequestPacket(1);
            assertTrue(channel.writeInbound(resumed));
            assertSame(resumed, channel.readInbound());
            assertNull(channel.readOutbound());
            finishWorldLoad(channel);
            var duplicate = new ServerboundPlayerLoadedPacket();
            assertTrue(channel.writeInbound(duplicate));
            assertSame(duplicate, channel.readInbound());
            assertNull(channel.readOutbound());

            beginWorldLoad(channel, new ClientboundRespawnPacket());
            assertFalse(channel.writeInbound(new ServerboundPingRequestPacket(2)));
            clock.addAndGet(TimeUnit.SECONDS.toNanos(3));
            var respawned = new ServerboundPingRequestPacket(3);
            assertTrue(channel.writeInbound(respawned));
            assertSame(respawned, channel.readInbound());
            assertNull(channel.readOutbound());
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    /** Records whether each native pong can bypass the ordered channel before encoding. */
    private static final class PongRoutes extends ChannelOutboundHandlerAdapter {
        /** One routing decision per outbound diagnostic reply, in send order. */
        private final List<Boolean> independent = new ArrayList<>();

        /**
         * Observes the actual promise passed downstream without replacing it.
         *
         * @param ctx observer context before the plugin's packet handler
         * @param msg outgoing packet or control marker
         * @param promise completion carrying any play liveness marker
         * @throws Exception if the downstream write fails
         */
        @Override
        public void write(
                final ChannelHandlerContext ctx, final Object msg, final ChannelPromise promise)
                throws Exception {
            if (msg instanceof ClientboundPongResponsePacket) {
                independent.add(promise instanceof PlayLivenessWrite);
            }
            super.write(ctx, msg, promise);
        }
    }

    /**
     * Uses the actual plugin observer and guard, not a separate copy of the decision.
     *
     * @return embedded pipeline for one direct RakNet connection
     * @throws NoSuchAlgorithmException if RSA is not available
     */
    private static EmbeddedChannel connection() throws NoSuchAlgorithmException {
        return connection(() -> 0L);
    }

    /**
     * Drives elapsed time separately from the native world-loaded marker.
     *
     * @param nanoTime monotonic test clock
     * @return embedded pipeline for one direct RakNet connection
     * @throws NoSuchAlgorithmException if RSA is not available
     */
    private static EmbeddedChannel connection(final LongSupplier nanoTime)
            throws NoSuchAlgorithmException {
        var generator = KeyPairGenerator.getInstance("RSA");
        generator.initialize(2048);
        var cipher = new SpigotCipherState(generator.generateKeyPair().getPrivate());
        return new EmbeddedChannel(
                new SpigotPacketHandler(cipher, new SpigotTransportGuard(cipher), nanoTime));
    }

    /**
     * Drives a transition through the outbound observer and drains its ordering signal.
     *
     * @param channel direct RakNet application channel
     * @param packet native world or protocol transition fixture
     */
    private static void beginWorldLoad(final EmbeddedChannel channel, final Object packet) {
        assertTrue(channel.writeOutbound(packet));
        assertSame(SynchronizationLayer.SYNC_REQUEST_OBJECT, channel.readOutbound());
        assertSame(packet, channel.readOutbound());
    }

    /**
     * Drives the client's real phase notification through the inbound observer.
     *
     * @param channel direct RakNet application channel
     */
    private static void finishWorldLoad(final EmbeddedChannel channel) {
        var loaded = new ServerboundPlayerLoadedPacket();
        assertTrue(channel.writeInbound(loaded));
        assertSame(loaded, channel.readInbound());
        assertSame(RakNetSimpleMultiChannelCodec.SIGNAL_START_MULTICHANNEL, channel.readOutbound());
    }
}
