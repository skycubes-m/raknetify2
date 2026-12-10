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

import io.netty.channel.ChannelDuplexHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelPromise;
import io.netty.util.ReferenceCountUtil;

import java.nio.channels.ClosedChannelException;
import java.util.Objects;
import java.util.function.Predicate;

/**
 * Drains terminal disconnect packets before invoking native callbacks that may wait for channel
 * closure.
 */
final class SpigotDisconnectHandler extends ChannelDuplexHandler {
    /** Selects native terminal packets before serialization. */
    private final Predicate<Object> terminalPacket;

    /** Use the native login and common protocol disconnect packets in production. */
    SpigotDisconnectHandler() {
        this(message -> isDisconnect(message.getClass().getName()));
    }

    /**
     * Select terminal packets without a Minecraft dependency in the channel tests.
     *
     * @param terminalPacket predicate for outbound terminal packets
     */
    SpigotDisconnectHandler(final Predicate<Object> terminalPacket) {
        this.terminalPacket = terminalPacket;
    }

    /**
     * Drops queued inbound packets after terminal shutdown has started, including buffered
     * keepalive replies that might request another disconnect.
     *
     * @param context this handler's connection context
     * @param message decoded inbound packet
     */
    @Override
    public void channelRead(final ChannelHandlerContext context, final Object message) {
        if (GracefulCloseHandler.isApplicationClosing(context.channel())) {
            ReferenceCountUtil.release(message);
        } else {
            context.fireChannelRead(message);
        }
    }

    /**
     * Prevents failed writes on a closing channel from re-entering the native exception handler,
     * which can synchronously close the channel on this same event loop.
     *
     * @param context this handler's connection context
     * @param cause failure raised by an earlier pipeline handler or write listener
     */
    @Override
    public void exceptionCaught(final ChannelHandlerContext context, final Throwable cause) {
        if (!(cause instanceof ClosedChannelException)
                || (!GracefulCloseHandler.isApplicationClosing(context.channel())
                        && context.channel().isOpen())) {
            context.fireExceptionCaught(cause);
        }
    }

    /**
     * Stops application traffic before forwarding a direct close to the transport.
     *
     * @param context this handler's connection context
     * @param promise completion of the requested close
     */
    @Override
    public void close(final ChannelHandlerContext context, final ChannelPromise promise) {
        GracefulCloseHandler.markApplicationClosing(context.channel());
        // The caller already owns this result; do not generate a second exception event.
        var unused = context.close(promise);
    }

    /**
     * Stops application traffic when the peer finishes the connection.
     *
     * @param context this handler's connection context
     */
    @Override
    public void channelInactive(final ChannelHandlerContext context) {
        GracefulCloseHandler.markApplicationClosing(context.channel());
        context.fireChannelInactive();
    }

    /**
     * Keeps ordinary packet promises unchanged and gives terminal packets an asynchronous close
     * sequence.
     *
     * @param context outbound context immediately before the native packet listener
     * @param message native packet to encode and send
     * @throws Exception if ordinary outbound forwarding fails
     * @param promise native send callback, completed after transport closure for disconnect packets
     */
    @Override
    public void write(
            final ChannelHandlerContext context, final Object message, final ChannelPromise promise)
            throws Exception {
        if (terminalPacket.test(message)) {
            writeAndClose(context, message, promise);
        } else if (GracefulCloseHandler.isApplicationClosing(context.channel())) {
            ReferenceCountUtil.release(message);
            if (!promise.isVoid()) {
                promise.tryFailure(new ClosedChannelException());
            }
        } else {
            super.write(context, message, promise);
        }
    }

    /**
     * Sends a terminal STATUS response through the same gate as native disconnect packets.
     *
     * @param context status handler's context on the same connection
     * @param response native pong packet
     */
    static void closeAfterStatusReply(final ChannelHandlerContext context, final Object response) {
        ChannelHandlerContext disconnectContext =
                Objects.requireNonNull(
                        context.pipeline().context(SpigotDisconnectHandler.class),
                        "RakNet disconnect handler missing");
        ((SpigotDisconnectHandler) disconnectContext.handler())
                .writeAndClose(disconnectContext, response, disconnectContext.voidPromise());
    }

    /**
     * Recognizes both native login and common-protocol terminal packets without linking Minecraft
     * classes.
     *
     * @param name complete native packet class name
     * @return true only for a packet that ends this connection
     */
    static boolean isDisconnect(final String name) {
        return "net.minecraft.network.protocol.login.ClientboundLoginDisconnectPacket".equals(name)
                || "net.minecraft.network.protocol.common.ClientboundDisconnectPacket".equals(name);
    }

    /**
     * Lets the transport drain the reason while keeping a blocking native close callback off the
     * live event loop. The lower graceful-close handler tracks the separate write promise and
     * bounds acknowledgement waiting.
     *
     * @param context outbound context before transport encoding and graceful close
     * @param message terminal packet whose ownership passes to the pipeline
     * @param promise original send completion, retaining the actual packet write outcome
     */
    private void writeAndClose(
            final ChannelHandlerContext context,
            final Object message,
            final ChannelPromise promise) {
        if (GracefulCloseHandler.isApplicationClosing(context.channel())) {
            ReferenceCountUtil.release(message);
            if (!promise.isVoid()) {
                // A duplicate may also carry Minecraft's blocking disconnect callback.
                context.channel()
                        .closeFuture()
                        .addListener(closed -> promise.tryFailure(new ClosedChannelException()));
            }
            return;
        }

        GracefulCloseHandler.markApplicationClosing(context.channel());
        ChannelPromise written = context.newPromise();
        context.writeAndFlush(message, written)
                .addListener(sent ->
                        context.channel()
                                .closeFuture()
                                .addListener(closed -> {
                                    if (sent.isSuccess()) {
                                        promise.trySuccess();
                                    } else {
                                        promise.tryFailure(sent.cause());
                                    }
                                }));
        context.close()
                .addListener(io.netty.channel.ChannelFutureListener.FIRE_EXCEPTION_ON_FAILURE);
    }
}
