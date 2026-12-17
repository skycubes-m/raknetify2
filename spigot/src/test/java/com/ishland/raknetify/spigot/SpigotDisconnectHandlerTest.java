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

import com.ishland.raknetify.common.connection.GracefulCloseHandler;
import com.ishland.raknetify.common.connection.SynchronizationLayer;

import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelDuplexHandler;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.ChannelOutboundHandlerAdapter;
import io.netty.channel.ChannelPromise;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.util.ReferenceCountUtil;
import io.netty.util.concurrent.BlockingOperationException;

import net.minecraft.network.protocol.game.ClientboundLoginPacket;
import net.minecraft.network.protocol.game.ServerboundPlayerLoadedPacket;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.channels.ClosedChannelException;
import java.security.GeneralSecurityException;
import java.security.KeyPairGenerator;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Reproduces native blocking-close callbacks with a deliberately unfinished asynchronous transport
 * close.
 */
class SpigotDisconnectHandlerTest {
    /**
     * Proves the fixture catches the original event-loop wait instead of relying on a fast socket
     * close.
     */
    @Test
    void unguardedCallbackReproducesBlockingClose() {
        DelayedClose close = new DelayedClose();
        EmbeddedChannel channel = new EmbeddedChannel(close);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        try {
            ChannelPromise sent = nativeCallback(channel, failure);
            sent.setSuccess();
            assertInstanceOf(BlockingOperationException.class, failure.get());
            close.finish();
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    /**
     * Holds the native callback until the actual close completes while delivering the terminal
     * bytes first.
     */
    @Test
    void terminalWriteClosesBeforeNativeCallback() {
        DelayedClose close = new DelayedClose();
        EmbeddedChannel channel =
                new EmbeddedChannel(close, new SpigotDisconnectHandler(message -> true));
        AtomicReference<Throwable> failure = new AtomicReference<>();
        try {
            ChannelPromise sent = nativeCallback(channel, failure);
            assertSame(sent, channel.writeAndFlush(Unpooled.buffer().writeByte(42), sent));
            assertFalse(sent.isDone());
            assertTrue(channel.isOpen());
            var bytes = (io.netty.buffer.ByteBuf) channel.readOutbound();
            assertEquals(42, bytes.readUnsignedByte());
            bytes.release();
            close.finish();
            assertTrue(sent.isSuccess());
            assertFalse(channel.isOpen());
            assertNull(failure.get());
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    /**
     * Preserves a failed packet write and releases its buffer even when native notification waits
     * for closure.
     */
    @Test
    void failedWriteRetainsCauseAfterClose() {
        DelayedClose close = new DelayedClose();
        IllegalStateException cause = new IllegalStateException("fixture write failure");
        EmbeddedChannel channel =
                new EmbeddedChannel(
                        close,
                        new FailedWrite(cause),
                        new SpigotDisconnectHandler(message -> true));
        var bytes = Unpooled.buffer().writeByte(42);
        try {
            ChannelPromise sent = channel.newPromise();
            assertSame(sent, channel.writeAndFlush(bytes, sent));
            assertEquals(0, bytes.refCnt());
            assertFalse(sent.isDone());
            close.finish();
            assertSame(cause, sent.cause());
            assertFalse(channel.isOpen());
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    /**
     * Keeps ordinary writes immediate and recognizes exactly the two supported terminal packet
     * types.
     */
    @Test
    void ordinaryWriteDoesNotClose() {
        EmbeddedChannel channel = new EmbeddedChannel(new SpigotDisconnectHandler());
        try {
            ChannelPromise sent = channel.newPromise();
            assertSame(sent, channel.writeAndFlush(Unpooled.buffer().writeByte(1), sent));
            assertTrue(sent.isSuccess());
            assertTrue(channel.isOpen());
            ReferenceCountUtil.release(channel.readOutbound());
            assertTrue(
                    SpigotDisconnectHandler.isDisconnect(
                            "net.minecraft.network.protocol.login.ClientboundLoginDisconnectPacket"));
            assertTrue(
                    SpigotDisconnectHandler.isDisconnect(
                            "net.minecraft.network.protocol.common.ClientboundDisconnectPacket"));
            assertFalse(
                    SpigotDisconnectHandler.isDisconnect(
                            "net.minecraft.network.protocol.game.ClientboundLoginPacket"));
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    /** A terminal packet gates repeated sends and buffered input without blocking the drain. */
    @Test
    void closingRejectsLateWritesAndOnlySendsOneTerminalPacket() {
        var close = new DelayedClose();
        var errorCount = new AtomicInteger();
        var channel =
                new EmbeddedChannel(
                        close,
                        new SpigotDisconnectHandler(message -> message instanceof TerminalPacket),
                        new ErrorCounter(errorCount));
        var packet = new TerminalPacket();
        try {
            var first = channel.newPromise();
            assertSame(first, channel.writeAndFlush(packet, first));
            assertSame(packet, channel.readOutbound());
            assertFalse(first.isDone());

            var duplicate = channel.newPromise();
            assertSame(duplicate, channel.writeAndFlush(new TerminalPacket(), duplicate));
            assertFalse(duplicate.isDone());
            assertEquals(1, close.calls);

            var inbound = Unpooled.buffer().writeByte(1);
            assertFalse(channel.writeInbound(inbound));
            assertEquals(0, inbound.refCnt());
            for (int i = 0; i < 32; i++) {
                var late = Unpooled.buffer().writeByte(i);
                var write =
                        channel.newPromise()
                                .addListener(ChannelFutureListener.FIRE_EXCEPTION_ON_FAILURE);
                assertSame(write, channel.writeAndFlush(late, write));
                assertInstanceOf(ClosedChannelException.class, write.cause());
                assertEquals(0, late.refCnt());
            }
            assertNull(channel.readOutbound());
            assertEquals(0, errorCount.get());

            close.finish();
            assertTrue(first.isSuccess());
            assertInstanceOf(ClosedChannelException.class, duplicate.cause());
            assertFalse(channel.isOpen());
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    /**
     * A direct close gates traffic, but does not hide unrelated errors from the native listener.
     */
    @Test
    void onlyExpectedClosedChannelFailuresAreSuppressed() {
        var close = new DelayedClose();
        var errors = new AtomicInteger();
        var channel =
                new EmbeddedChannel(close, new SpigotDisconnectHandler(), new ErrorCounter(errors));
        try {
            channel.pipeline().fireExceptionCaught(new ClosedChannelException());
            assertEquals(1, errors.get());
            assertFalse(channel.close().isDone());
            channel.pipeline().fireExceptionCaught(new ClosedChannelException());
            assertEquals(1, errors.get());
            channel.pipeline().fireExceptionCaught(new IllegalStateException("unexpected"));
            assertEquals(2, errors.get());
            close.finish();
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    /**
     * A transport-initiated close must gate the native handler while acknowledgement is pending.
     */
    @Test
    void transportCloseDoesNotReportExpectedWriteFailuresToMinecraft() {
        var acknowledgement = new AtomicReference<@Nullable ChannelPromise>();
        var transport =
                new ChannelOutboundHandlerAdapter() {
                    @Override
                    public void write(
                            final ChannelHandlerContext ctx,
                            final Object message,
                            final ChannelPromise promise) {
                        ReferenceCountUtil.release(message);
                        acknowledgement.set(promise);
                    }
                };
        var lower = new ChannelDuplexHandler();
        var errors = new AtomicInteger();
        var channel =
                new EmbeddedChannel(
                        transport,
                        new GracefulCloseHandler(),
                        lower,
                        new SpigotDisconnectHandler(),
                        new ErrorCounter(errors));
        try {
            var pending = channel.writeAndFlush(Unpooled.buffer().writeByte(1));
            var close = channel.pipeline().context(lower).close();
            assertTrue(channel.isOpen());
            assertFalse(close.isDone());
            assertFalse(pending.isDone());

            var late = Unpooled.buffer().writeByte(2);
            var rejected =
                    channel.newPromise()
                            .addListener(ChannelFutureListener.FIRE_EXCEPTION_ON_FAILURE);
            assertSame(rejected, channel.writeAndFlush(late, rejected));
            assertInstanceOf(ClosedChannelException.class, rejected.cause());
            assertEquals(0, late.refCnt());
            assertFalse(channel.writeInbound(Unpooled.buffer().writeByte(3)));
            assertEquals(0, errors.get());
            assertFalse(close.isDone());

            var ack = java.util.Objects.requireNonNull(acknowledgement.get());
            assertSame(ack, ack.setSuccess());
            assertTrue(pending.isSuccess());
            assertTrue(close.isSuccess());
            assertFalse(channel.isOpen());
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    /**
     * The packet observer runs before the inbound disconnect gate. A dropped load notification or a
     * close started by the native listener must not restart multichannel negotiation.
     *
     * @param alreadyClosing whether the close precedes delivery or begins inside the listener
     * @throws GeneralSecurityException if the fixture key cannot be generated
     */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void closePreventsLatePromotion(final boolean alreadyClosing) throws GeneralSecurityException {
        var key = KeyPairGenerator.getInstance("RSA").generateKeyPair().getPrivate();
        var cipher = new SpigotCipherState(key);
        var close = new DelayedClose();
        var delivered = new AtomicInteger();
        var listener =
                new ChannelInboundHandlerAdapter() {
                    @Override
                    public void channelRead(final ChannelHandlerContext ctx, final Object msg) {
                        delivered.incrementAndGet();
                        ctx.close().addListener(ChannelFutureListener.FIRE_EXCEPTION_ON_FAILURE);
                    }
                };
        var channel =
                new EmbeddedChannel(
                        close,
                        new SpigotPacketHandler(cipher, new SpigotTransportGuard(cipher)),
                        new SpigotDisconnectHandler(),
                        listener);
        try {
            var login = new ClientboundLoginPacket();
            assertTrue(channel.writeOutbound(login));
            assertSame(SynchronizationLayer.SYNC_REQUEST_OBJECT, channel.readOutbound());
            assertSame(login, channel.readOutbound());
            if (alreadyClosing) {
                assertFalse(channel.close().isDone());
            }
            assertFalse(channel.writeInbound(new ServerboundPlayerLoadedPacket()));
            assertEquals(alreadyClosing ? 0 : 1, delivered.get());
            assertTrue(channel.isOpen());
            assertEquals(1, close.calls);
            assertNull(channel.readOutbound(), "unexpected multichannel promotion while closing");
            close.finish();
            assertFalse(channel.isOpen());
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    /** Test terminal packet independent of any Minecraft packet implementation. */
    private static final class TerminalPacket {}

    /** Observes exceptions that would otherwise reach the server's native handler. */
    private static final class ErrorCounter extends ChannelInboundHandlerAdapter {
        private final AtomicInteger count;

        private ErrorCounter(final AtomicInteger count) {
            this.count = count;
        }

        @Override
        public void exceptionCaught(final ChannelHandlerContext context, final Throwable cause) {
            count.incrementAndGet();
        }
    }

    /**
     * Models the native connection's open-channel check followed by a blocking close on its send
     * callback.
     *
     * @param channel embedded channel whose event loop runs the callback
     * @param failure captures callback exceptions so the regression asserts them instead of logging
     *     them
     * @return promise whose completion runs the native close sequence
     */
    private static ChannelPromise nativeCallback(
            final EmbeddedChannel channel, final AtomicReference<Throwable> failure) {
        ChannelPromise promise = channel.newPromise();
        promise.addListener(completed -> {
            try {
                if (channel.isOpen()) {
                    channel.close().awaitUninterruptibly();
                }
            } catch (Throwable problem) {
                failure.set(problem);
            }
        });
        return promise;
    }

    /**
     * Holds a close request until the test explicitly finishes it, without depending on network
     * timing.
     */
    private static final class DelayedClose extends ChannelDuplexHandler {
        /** Context used to forward the held close below this handler. */
        private @org.jspecify.annotations.Nullable ChannelHandlerContext context;

        /** Original close completion that remains pending until finish is called. */
        private @org.jspecify.annotations.Nullable ChannelPromise promise;

        private int calls;

        /**
         * Retains one asynchronous close while allowing repeated closes after completion to finish
         * normally.
         *
         * @param context handler receiving the close request
         * @param promise original transport close result
         */
        @Override
        public void close(final ChannelHandlerContext context, final ChannelPromise promise) {
            if (!context.channel().isOpen()) {
                assertTrue(context.close(promise).isSuccess());
                return;
            }
            this.calls++;
            this.context = context;
            this.promise = promise;
        }

        /**
         * Completes the actual channel closure at the deterministic point chosen by the regression.
         */
        private void finish() {
            assertTrue(
                    java.util.Objects.requireNonNull(context, "No pending close context")
                            .close(
                                    java.util.Objects.requireNonNull(
                                            promise, "No pending close promise"))
                            .isSuccess());
        }
    }

    /** Models a transport write failure while retaining Netty's buffer-ownership contract. */
    private static final class FailedWrite extends ChannelDuplexHandler {
        /** Exact failure that the caller must observe after closure. */
        private final Throwable cause;

        /**
         * Retains the synthetic failure for one test pipeline.
         *
         * @param cause expected failure identity
         */
        private FailedWrite(final Throwable cause) {
            this.cause = cause;
        }

        /**
         * Releases the rejected bytes and fails the actual transport write.
         *
         * @param context outbound fixture context
         * @param message buffer whose ownership was transferred by the caller
         * @param promise transport write result
         */
        @Override
        public void write(
                final ChannelHandlerContext context,
                final Object message,
                final ChannelPromise promise) {
            ReferenceCountUtil.release(message);
            promise.setFailure(cause);
        }
    }
}
