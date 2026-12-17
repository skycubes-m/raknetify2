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

import com.ishland.raknetify.common.connection.GracefulCloseHandler;
import com.ishland.raknetify.common.connection.PlayLivenessWrite;
import com.ishland.raknetify.common.connection.RakNetSimpleMultiChannelCodec;
import com.ishland.raknetify.common.connection.SynchronizationLayer;

import io.netty.channel.ChannelDuplexHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelPromise;
import io.netty.util.ReferenceCountUtil;

import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/**
 * Observes native packets at login and world boundaries while retaining the original packet
 * listener.
 */
final class SpigotPacketHandler extends ChannelDuplexHandler {
    /** Caps the optional probe pause independently of the client's load notification. */
    private static final long EARLY_DEBUG_PING_LIMIT_NANOS = TimeUnit.SECONDS.toNanos(3);

    /** Monotonic time source for the probe pause; unrelated to the ordering state machine. */
    private final LongSupplier nanoTime;

    /** Candidate encryption state, committed only after native challenge verification succeeds. */
    private final SpigotCipherState cipher;

    /** Shared pipeline reconciler for encryption and negotiated compression. */
    private final SpigotTransportGuard guard;

    /** Whether outgoing packet IDs currently belong to the play protocol. */
    private boolean play;

    /** True between the world's initial packet and the client's loaded notification. */
    private boolean awaitingPlayerLoaded;

    /** Monotonic start time of the current pause; only consulted while a load is pending. */
    private long loadStartedNanos;

    /** Prevents a liveness packet from overtaking world or protocol initialization. */
    private boolean playerLoaded;

    /**
     * Creates a packet observer for one connection without retaining player or world state.
     *
     * @param cipher key exchange state owned by this connection
     * @param guard inbound guard sharing compression and encryption decisions
     */
    SpigotPacketHandler(final SpigotCipherState cipher, final SpigotTransportGuard guard) {
        this(cipher, guard, System::nanoTime);
    }

    /**
     * Binds a connection to a monotonic time source for its bounded diagnostic pause.
     *
     * @param cipher key exchange state owned by this connection
     * @param guard inbound guard sharing compression and encryption decisions
     * @param nanoTime monotonic clock in nanoseconds
     */
    SpigotPacketHandler(
            final SpigotCipherState cipher,
            final SpigotTransportGuard guard,
            final LongSupplier nanoTime) {
        this.cipher = cipher;
        this.guard = guard;
        this.nanoTime = nanoTime;
    }

    /**
     * Identifies the protocol used by the native outbound encoder.
     *
     * @return whether play packet IDs and custom payload identifiers can be interpreted
     */
    boolean isPlaying() {
        return play;
    }

    /**
     * Omits optional game probes while the world loads and tracks native login and load boundaries.
     *
     * @param ctx context immediately before the native packet listener
     * @param msg decoded Minecraft packet
     * @throws Exception if key extraction, native processing, or handler reconciliation fails
     */
    @Override
    public void channelRead(final ChannelHandlerContext ctx, final Object msg) throws Exception {
        final String name = msg.getClass().getName();
        if (play
                && awaitingPlayerLoaded
                && "net.minecraft.network.protocol.ping.ServerboundPingRequestPacket".equals(name)
                && nanoTime.getAsLong() - loadStartedNanos < EARLY_DEBUG_PING_LIMIT_NANOS) {
            // F3 sends a new probe each tick and does not wait for a reply. Echoing those probes
            // on the initial ordered lane produces stale samples and adds traffic during terrain
            // delivery. This is not KeepAlive, and status requests never enter this PLAY branch.
            ReferenceCountUtil.release(msg);
            return;
        }
        if ("net.minecraft.network.protocol.login.ServerboundKeyPacket".equals(name)) {
            cipher.capture(msg);
        }
        ctx.fireChannelRead(msg);
        // The disconnect gate may have consumed this packet, or the native listener may have
        // initiated a close while handling it. Neither case should restart channel negotiation.
        if (GracefulCloseHandler.isApplicationClosing(ctx.channel())) {
            return;
        }
        guard.refresh(ctx.pipeline());
        if (awaitingPlayerLoaded
                && play
                && "net.minecraft.network.protocol.game.ServerboundPlayerLoadedPacket"
                        .equals(name)) {
            awaitingPlayerLoaded = false;
            playerLoaded = true;
            ctx.writeAndFlush(RakNetSimpleMultiChannelCodec.SIGNAL_START_MULTICHANNEL)
                    .addListener(network.ycc.raknet.RakNet.INTERNAL_WRITE_LISTENER);
        }
    }

    /**
     * Sends ordering barriers at world transitions and prevents redundant negotiated packet
     * compression.
     *
     * @param ctx outbound packet context before serialization
     * @param msg native packet or protocol-configuration task
     * @param promise completion notification retained by the server
     * @throws Exception if pipeline reconciliation or downstream serialization fails
     */
    @Override
    public void write(
            final ChannelHandlerContext ctx, final Object msg, final ChannelPromise promise)
            throws Exception {
        guard.refresh(ctx.pipeline());
        String name = msg.getClass().getName();
        if ("net.minecraft.network.protocol.login.ClientboundLoginCompressionPacket".equals(name)
                && guard.suppressCompression(ctx.pipeline())) {
            promise.trySuccess();
            guard.refresh(ctx.pipeline());
            return;
        }
        transition(ctx, name);
        final boolean liveness =
                play
                        && playerLoaded
                        && ("net.minecraft.network.protocol.common.ClientboundKeepAlivePacket"
                                        .equals(name)
                                || "net.minecraft.network.protocol.common.ClientboundPingPacket"
                                        .equals(name)
                                || "net.minecraft.network.protocol.ping.ClientboundPongResponsePacket"
                                        .equals(name));
        super.write(ctx, msg, liveness ? new PlayLivenessWrite(ctx, promise) : promise);
        guard.refresh(ctx.pipeline());
    }

    /**
     * Resets the ordering domains before a world or protocol transition. Independent routing
     * resumes only after the client reports that the new world is loaded.
     *
     * @param ctx outbound context through which control markers precede their corresponding packet
     * @param name complete native packet class name
     */
    private void transition(final ChannelHandlerContext ctx, final String name) {
        if ("net.minecraft.network.protocol.game.ClientboundLoginPacket".equals(name)
                || "net.minecraft.network.protocol.game.ClientboundCommandsPacket".equals(name)) {
            play = true;
        }
        if ("net.minecraft.network.protocol.game.ClientboundStartConfigurationPacket"
                .equals(name)) {
            play = false;
        }
        switch (name) {
            case "net.minecraft.network.protocol.game.ClientboundLoginPacket",
                    "net.minecraft.network.protocol.game.ClientboundRespawnPacket",
                    "net.minecraft.network.protocol.game.ClientboundStartConfigurationPacket" -> {
                playerLoaded = false;
                awaitingPlayerLoaded = play;
                if (awaitingPlayerLoaded) {
                    loadStartedNanos = nanoTime.getAsLong();
                }
                ctx.write(SynchronizationLayer.SYNC_REQUEST_OBJECT)
                        .addListener(network.ycc.raknet.RakNet.INTERNAL_WRITE_LISTENER);
            }
            default -> {}
        }
    }
}
