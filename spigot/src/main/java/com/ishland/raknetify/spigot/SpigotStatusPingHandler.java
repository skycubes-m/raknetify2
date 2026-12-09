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

import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.util.ReferenceCountUtil;

import org.jspecify.annotations.Nullable;

/** Answers the terminal Minecraft status ping without blocking the RakNet event loop. */
final class SpigotStatusPingHandler extends ChannelInboundHandlerAdapter {
    /** Selects a terminal pong only for a native STATUS ping. */
    @FunctionalInterface
    interface StatusReply {
        /**
         * Selects the response to a decoded packet.
         *
         * @param context current connection context
         * @param message decoded inbound packet
         * @return native response or null when the native listener still owns the packet
         * @throws ReflectiveOperationException if the native STATUS API is unavailable
         */
        @Nullable Object create(ChannelHandlerContext context, Object message)
                throws ReflectiveOperationException;
    }

    /** Resolves the native packet and protocol, independently of the transport close sequence. */
    private final StatusReply reply;

    /** Stops delivering buffered input once the last response has been sent. */
    private boolean closing;

    /** Retains native status selection on the live pipeline. */
    SpigotStatusPingHandler() {
        this(SpigotStatusPingHandler::statusReply);
    }

    /**
     * Allows testing the asynchronous close without loading the Minecraft server.
     *
     * @param reply one-shot status response factory
     */
    SpigotStatusPingHandler(final StatusReply reply) {
        this.reply = reply;
    }

    /**
     * Delivers the pong through the native encoder, then drains it before closing gracefully.
     *
     * @param context context before the native packet listener
     * @param message decoded inbound packet
     * @throws ReflectiveOperationException if the supported native STATUS API is unavailable
     */
    @Override
    public void channelRead(final ChannelHandlerContext context, final Object message)
            throws ReflectiveOperationException {
        if (closing) {
            ReferenceCountUtil.release(message);
            return;
        }
        final Object response;
        try {
            response = reply.create(context, message);
        } catch (ReflectiveOperationException | RuntimeException exception) {
            ReferenceCountUtil.release(message);
            throw exception;
        }
        if (response == null) {
            context.fireChannelRead(message);
            return;
        }
        closing = true;
        ReferenceCountUtil.release(message);
        SpigotDisconnectHandler.writeAndClose(context, response, context.voidPromise());
    }

    /**
     * Resolves the active listener rather than identifying STATUS by packet class alone: Minecraft
     * uses the same ping class for the in-game debug chart.
     *
     * @param context current connection context
     * @param message decoded packet
     * @return timestamp echo for the supported STATUS path only
     * @throws ReflectiveOperationException if a required native accessor or constructor is missing
     */
    private static @Nullable Object statusReply(
            final ChannelHandlerContext context, final Object message)
            throws ReflectiveOperationException {
        var request = message.getClass();
        if (!"net.minecraft.network.protocol.ping.ServerboundPingRequestPacket"
                .equals(request.getName())) {
            return null;
        }
        var connection = context.pipeline().get("packet_handler");
        if (connection == null) {
            return null;
        }
        var listener = connection.getClass().getMethod("getPacketListener").invoke(connection);
        if (listener == null
                || !"net.minecraft.server.network.ServerStatusPacketListenerImpl"
                        .equals(listener.getClass().getName())) {
            return null;
        }
        var pongType =
                Class.forName(
                        "net.minecraft.network.protocol.ping.ClientboundPongResponsePacket",
                        false,
                        request.getClassLoader());
        return pongType.getConstructor(long.class)
                .newInstance(request.getMethod("getTime").invoke(message));
    }
}
