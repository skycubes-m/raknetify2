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

import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelPromise;
import io.netty.channel.DefaultChannelPromise;

import java.util.Objects;

/** Identifies an independent, server-originated play liveness write without changing wire data. */
public final class PlayLivenessWrite extends DefaultChannelPromise {
    /** Original completion used if the codec keeps this packet on the ordered path. */
    private final ChannelPromise original;

    /**
     * Marks only packets identified by the direct server's native play pipeline.
     *
     * @param context connection and event loop owning the outgoing packet
     * @param original application promise receiving its final outcome
     */
    public PlayLivenessWrite(final ChannelHandlerContext context, final ChannelPromise original) {
        super(context.channel(), context.executor());
        this.original = original;
        addListener(result -> {
            if (result.isSuccess()) {
                original.trySuccess();
            } else {
                original.tryFailure(Objects.requireNonNull(result.cause()));
            }
        });
    }

    /**
     * Removes the local routing marker without changing application completion semantics.
     *
     * @param promise completion passed in by the packet encoder
     * @return ordinary completion without permission to bypass delivery barriers
     */
    static ChannelPromise ordinary(final ChannelPromise promise) {
        return promise instanceof PlayLivenessWrite marked ? marked.original : promise;
    }
}
