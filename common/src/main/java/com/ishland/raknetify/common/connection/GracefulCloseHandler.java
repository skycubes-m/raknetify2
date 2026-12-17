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

package com.ishland.raknetify.common.connection;

import io.netty.channel.Channel;
import io.netty.channel.ChannelDuplexHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelPromise;
import io.netty.util.AttributeKey;
import io.netty.util.ReferenceCountUtil;
import io.netty.util.concurrent.ScheduledFuture;

import org.jspecify.annotations.Nullable;

import java.nio.channels.ClosedChannelException;
import java.util.concurrent.TimeUnit;

/**
 * Keeps a normal transport close behind outstanding application writes, including their reliable
 * retransmissions.
 */
public final class GracefulCloseHandler extends ChannelDuplexHandler {

    /** Shared by shutdown initiators on one application channel, not the UDP listener. */
    private static final AttributeKey<Boolean> APPLICATION_CLOSING =
            AttributeKey.valueOf(GracefulCloseHandler.class, "applicationClosing");

    /**
     * Announces terminal shutdown before failing application writes or starting transport drain.
     * This does not start the transport close or change the drain deadline.
     *
     * @param channel application channel whose remaining traffic should be rejected
     */
    public static void markApplicationClosing(final Channel channel) {
        channel.attr(APPLICATION_CLOSING).set(Boolean.TRUE);
    }

    /**
     * Closes the application gate and reserves the already accepted terminal write. A bundle fence
     * can hold it above this handler until the last outstanding transport ACK arrives. Reserve it
     * before encoding so the same close deadline covers both queuing and delivery.
     *
     * @param terminal private write promise owned by the application disconnect gate
     */
    public static void startTerminalWrite(final ChannelPromise terminal) {
        Channel channel = terminal.channel();
        markApplicationClosing(channel);
        var context = channel.pipeline().context(GracefulCloseHandler.class);
        if (context != null) {
            var drain = (GracefulCloseHandler) context.handler();
            drain.queuedTerminal = terminal;
            drain.pendingWrites++;
            terminal.addListener(result -> {
                drain.queuedTerminal = null;
                drain.writeCompleted(context);
            });
        }
    }

    /**
     * Checks whether either the transport or the application has begun terminal shutdown.
     *
     * @param channel application channel shared by the pipeline handlers
     * @return whether no further application packets should be accepted
     */
    public static boolean isApplicationClosing(final Channel channel) {
        return Boolean.TRUE.equals(channel.attr(APPLICATION_CLOSING).get());
    }

    /** Maximum extra drain time before the existing transport close procedure takes over. */
    private final long timeoutNanos;

    /** Application promises still waiting for transport completion on this channel's event loop. */
    private int pendingWrites;

    /** Terminal write still held above the transport, while new application writes are gated. */
    private @Nullable ChannelPromise queuedTerminal;

    /** First close request owns completion and sets the sole drain deadline. */
    private @Nullable ChannelPromise closingPromise;

    /**
     * Ensures drain completion, timeout and external closure cannot forward the same close twice.
     */
    private boolean closeForwarded;

    /** Bounded drain deadline, cancelled as soon as normal transport closing begins. */
    private @Nullable ScheduledFuture<?> timeout;

    /** Uses a three-second drain budget before the transport's existing close timeout. */
    public GracefulCloseHandler() {
        this(TimeUnit.SECONDS.toNanos(3));
    }

    /**
     * Allows deterministic deadline tests without sleeping or changing the production timeout.
     *
     * @param timeoutNanos nonnegative drain budget, with zero expiring on the next scheduled-task
     *     run
     * @throws IllegalArgumentException if the requested duration is negative
     */
    GracefulCloseHandler(final long timeoutNanos) {
        if (timeoutNanos < 0) {
            throw new IllegalArgumentException("Negative close drain timeout");
        }
        this.timeoutNanos = timeoutNanos;
    }

    /**
     * Tracks actual write completion rather than queue acceptance. RakNet resolves reliable writes
     * after acknowledgement.
     *
     * @param context application-side transport context
     * @param message owned outbound frame or control message
     * @param promise caller's write result, preserved even when it originally discards completion
     *     notifications
     */
    @Override
    public void write(
            final ChannelHandlerContext context,
            final Object message,
            final ChannelPromise promise) {
        // The application gate has already rejected new packets. Allow its accepted prefix to
        // leave the upper queues only until the terminal write reaches us or the deadline wins.
        if (this.closingPromise != null && (this.closeForwarded || this.queuedTerminal == null)) {
            ReferenceCountUtil.release(message);
            promise.tryFailure(new ClosedChannelException());
            return;
        }
        if (promise.equals(this.queuedTerminal)) {
            this.queuedTerminal = null;
        }
        ChannelPromise tracked = promise.unvoid();
        this.pendingWrites++;
        context.write(message, tracked).addListener(future -> writeCompleted(context));
    }

    /**
     * Releases a pending write and starts transport closing only after every earlier write has
     * completed.
     *
     * @param context channel event loop receiving the write promise notification
     */
    private void writeCompleted(final ChannelHandlerContext context) {
        this.pendingWrites--;
        if (this.pendingWrites == 0 && this.closingPromise != null) {
            finishClose(context);
        }
    }

    /**
     * Drains the existing writes before sending RakNet's close notification on its independent
     * ordering channel.
     *
     * @param context application channel whose lower transport handlers perform the eventual close
     * @param promise close completion observed by the caller
     */
    @Override
    public void close(final ChannelHandlerContext context, final ChannelPromise promise) {
        markApplicationClosing(context.channel());
        if (this.closingPromise != null) {
            relayClose(promise);
            return;
        }
        this.closingPromise = promise.unvoid();
        if (this.pendingWrites == 0) {
            finishClose(context);
            return;
        }
        this.timeout =
                context.executor()
                        .schedule(
                                () -> finishClose(context),
                                this.timeoutNanos,
                                TimeUnit.NANOSECONDS);
        // Bypass application flush suppression so the last reason is sent before the drain
        // deadline.
        context.flush();
    }

    /**
     * Makes repeated close requests observe the first request's outcome without extending its
     * deadline.
     *
     * @param promise additional caller's close completion notification
     */
    private void relayClose(final ChannelPromise promise) {
        java.util.Objects.requireNonNull(this.closingPromise, "No close request to relay")
                .addListener(future -> {
                    if (future.isSuccess()) {
                        promise.trySuccess();
                    } else {
                        promise.tryFailure(future.cause());
                    }
                });
    }

    /**
     * Forwards close once and removes the scheduled drain task on every completion path.
     *
     * @param context lower pipeline entry point for the actual transport close
     */
    private void finishClose(final ChannelHandlerContext context) {
        if (this.closeForwarded) {
            return;
        }
        this.closeForwarded = true;
        if (this.timeout != null) {
            this.timeout.cancel(false);
        }
        context.close(
                        java.util.Objects.requireNonNull(
                                this.closingPromise, "No close request to finish"))
                .addListener(io.netty.channel.ChannelFutureListener.FIRE_EXCEPTION_ON_FAILURE);
    }

    /**
     * Completes application cleanup when the peer or a lower transport handler closes
     * independently. Threaded RakNet channels forward socket inactivity without closing their own
     * application future.
     *
     * @param context inactive application channel
     */
    @Override
    public void channelInactive(final ChannelHandlerContext context) {
        markApplicationClosing(context.channel());
        if (this.closingPromise != null) {
            finishClose(context);
        } else {
            context.close()
                    .addListener(io.netty.channel.ChannelFutureListener.FIRE_EXCEPTION_ON_FAILURE);
        }
        context.fireChannelInactive();
    }

    /**
     * Prevents removing this handler from stranding an already requested close or its scheduled
     * task.
     *
     * @param context removed handler's remaining connection to the outbound pipeline
     */
    @Override
    public void handlerRemoved(final ChannelHandlerContext context) {
        if (this.closingPromise != null) {
            finishClose(context);
        }
    }
}
