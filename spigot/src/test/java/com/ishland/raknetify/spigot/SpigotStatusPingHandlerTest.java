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

import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelOutboundHandlerAdapter;
import io.netty.channel.ChannelPromise;
import io.netty.channel.embedded.EmbeddedChannel;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;

import java.util.Objects;

/** Checks that a status probe gets its reply before the asynchronous transport closes. */
class SpigotStatusPingHandlerTest {
    /** Holds the write until a synthetic transport acknowledgement arrives. */
    @Test
    void sendsOnePongAndReturnsBeforeTransportAcknowledgement() {
        DelayedWrite transport = new DelayedWrite();
        Object statusPing = new Object();
        Object pong = new Object();
        EmbeddedChannel channel =
                new EmbeddedChannel(
                        transport,
                        new GracefulCloseHandler(),
                        new SpigotDisconnectHandler(),
                        new SpigotStatusPingHandler(
                                (context, msg) -> Objects.equals(msg, statusPing) ? pong : null));
        try {
            assertFalse(channel.writeInbound(statusPing));
            assertSame(pong, channel.readOutbound());
            assertTrue(channel.isOpen());
            var buffered = Unpooled.buffer().writeByte(1);
            assertFalse(channel.writeInbound(statusPing, buffered));
            assertNull(channel.readOutbound());
            assertEquals(0, buffered.refCnt());
            transport.acknowledge();
            assertFalse(channel.isOpen());
            channel.checkException();
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    /** Leaves nonterminal traffic in the hands of the normal packet listener. */
    @Test
    void forwardsOrdinaryInput() {
        EmbeddedChannel channel = new EmbeddedChannel(new SpigotStatusPingHandler());
        try {
            Object message = new Object();
            assertTrue(channel.writeInbound(message));
            assertSame(message, channel.readInbound());
            assertNull(channel.readOutbound());
            assertTrue(channel.isOpen());
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    /** Models a packet sent to the peer whose reliable-write promise is not yet complete. */
    private static final class DelayedWrite extends ChannelOutboundHandlerAdapter {
        /** Application promise retained until peer acknowledgement. */
        private @Nullable ChannelPromise acknowledgement;

        /**
         * Delivers the message to the embedded outbound queue without resolving its real promise.
         *
         * @param context transport context
         * @param message packet to deliver
         * @param promise delayed reliable-write completion
         */
        @Override
        public void write(
                final ChannelHandlerContext context,
                final Object message,
                final ChannelPromise promise) {
            assertNull(acknowledgement);
            acknowledgement = promise;
            context.write(message).addListener(ChannelFutureListener.FIRE_EXCEPTION_ON_FAILURE);
        }

        /** Lets the graceful-close handler finish the pending close. */
        private void acknowledge() {
            Objects.requireNonNull(acknowledgement).setSuccess();
        }
    }
}
