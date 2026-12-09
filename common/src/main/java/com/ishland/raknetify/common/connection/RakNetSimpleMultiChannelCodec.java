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

import com.ishland.raknetify.common.Constants;
import com.ishland.raknetify.common.connection.multichannel.ModPayloadOrdering;
import com.ishland.raknetify.common.util.ConsoleMessages;
import com.ishland.raknetify.common.util.MathUtil;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelDuplexHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelPromise;

import it.unimi.dsi.fastutil.ints.Int2IntMap;
import it.unimi.dsi.fastutil.ints.Int2IntOpenHashMap;
import it.unimi.dsi.fastutil.ints.IntOpenHashSet;

import network.ycc.raknet.frame.FrameData;
import network.ycc.raknet.packet.FramedPacket;

import org.jspecify.annotations.Nullable;

import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.Queue;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

/**
 * Wraps Minecraft payloads in RakNet frames and selects their ordering or reliability policy. The
 * channel event loop owns negotiation and pending writes. Override registration is synchronized
 * because protocol handlers can be installed from another thread.
 */
public class RakNetSimpleMultiChannelCodec extends ChannelDuplexHandler {

    /** Pipeline name used to locate the Minecraft-to-RakNet framing handler. */
    public static final String NAME = "raknetify-simple-multi-channel-data-codec";

    /** Local outbound marker requesting multichannel negotiation rather than a wire payload. */
    public static final Object SIGNAL_START_MULTICHANNEL = new Object();

    /** Clientbound group under construction from consecutive vanilla writes. */
    private final OutboundBundle bundle = new OutboundBundle();

    /** Frame identifier used to wrap and recognize Minecraft payloads. */
    private final int packetId;

    /** Server opt-in: postpone a bounded lane change until after world entry. */
    private final boolean deferredServerStart;

    /** Bounds the optional promotion; an expired attempt keeps the ordered lane. */
    private static final long SERVER_PROMOTION_SECONDS = 2;

    /** Caps retained packet bytes while the old lane drains. */
    private static final int SERVER_PROMOTION_MAX_BYTES = 4 * 1024 * 1024;

    /** Caps bookkeeping even when buffered packets are very small. */
    private static final int SERVER_PROMOTION_MAX_WRITES = 1024;

    /** Owns the retained payloads submitted after the fixed ordered prefix. */
    private final Queue<ServerPromotionWrite> serverPromotionWrites = new ArrayDeque<>();

    /** Total retained readable bytes for the active attempt. */
    private int serverPromotionBytes;

    /** Separates acknowledgements from previous play phases on the same connection. */
    private long nextServerAttempt;

    /** Active generation or zero after success, cancellation, or removal. */
    private long serverAttempt;

    /** Whether the marker for the active generation arrived. */
    private boolean serverMarkerAcknowledged;

    /** Deadline owned by the active generation. */
    private @Nullable ScheduledFuture<?> serverPromotionTimeout;

    /**
     * Creates a framing codec before any protocol-specific channel rules are installed.
     *
     * @param packetId RakNet frame identifier reserved for Minecraft payloads
     */
    public RakNetSimpleMultiChannelCodec(final int packetId) {
        this(packetId, false);
    }

    /**
     * Enables optional, non-blocking lane promotion on a direct server connection.
     *
     * @param packetId RakNet frame identifier reserved for Minecraft payloads
     * @param deferredServerStart whether to use the direct server’s post-load promotion
     */
    public RakNetSimpleMultiChannelCodec(final int packetId, final boolean deferredServerStart) {
        this.packetId = packetId;
        this.deferredServerStart = deferredServerStart;
    }

    /** Immutable classifier snapshot published after registration changes, in precedence order. */
    private volatile OverrideHandler[] handlers = new OverrideHandler[0];

    /** Serializes rare registration changes without locking the packet-processing path. */
    private final Object handlersLock = new Object();

    /**
     * Appends an override after the existing rules. Earlier nonzero results take precedence.
     *
     * @param handler packet classifier to consult during encoding
     * @return this codec for chained registration
     */
    public RakNetSimpleMultiChannelCodec addHandler(final OverrideHandler handler) {
        synchronized (handlersLock) {
            OverrideHandler[] updated = Arrays.copyOf(handlers, handlers.length + 1);
            updated[updated.length - 1] = handler;
            handlers = updated;
        }
        return this;
    }

    /**
     * Installs both play classifiers behind the proxy's current outbound protocol state. The state
     * is read on every write because an established connection can return to configuration.
     *
     * @param playing whether the proxy is currently encoding clientbound play packets
     * @param payload identifier-aware custom payload classifier
     * @param packets version-specific vanilla packet classifier
     */
    public void addPlayHandlers(
            final java.util.function.BooleanSupplier playing,
            final OverrideHandler payload,
            final OverrideHandler packets) {
        addHandler((bytes, quiet) -> {
            if (!playing.getAsBoolean()) {
                return 0;
            }
            int custom = payload.getChannelOverride(bytes, quiet);
            return custom != 0 ? custom : packets.getChannelOverride(bytes, quiet);
        });
    }

    /**
     * Removes a classifier when its protocol phase or integration is no longer active.
     *
     * @param handler previously registered classifier to remove
     */
    public void removeHandler(final OverrideHandler handler) {
        synchronized (handlersLock) {
            int index = Arrays.asList(handlers).indexOf(handler);
            if (index < 0) {
                return;
            }
            OverrideHandler[] updated = new OverrideHandler[handlers.length - 1];
            System.arraycopy(handlers, 0, updated, 0, index);
            System.arraycopy(handlers, index + 1, updated, index, updated.length - index);
            handlers = updated;
        }
    }

    /**
     * Finds the first registered classifier assignable to the requested type.
     *
     * @param <T> classifier type expected by the caller
     * @param clazz runtime type used to identify the classifier
     * @return the first matching classifier, or null when none is installed
     */
    public <T> @Nullable T getHandler(final Class<T> clazz) {
        for (OverrideHandler handler : handlers) {
            if (clazz.isInstance(handler)) {
                return clazz.cast(handler);
            }
        }
        return null;
    }

    /** Bound the extra traffic that can delay another lane behind an undeclared payload. */
    private static final int MAX_OPAQUE_SUCCESSOR_BYTES = 512;

    /** Limits the traffic moved to the opaque payload's reliable FIFO lane. */
    private static final int MAX_OPAQUE_SUCCESSORS = 3;

    /** Number of additional small gameplay packets eligible to follow the opaque payload. */
    private int opaqueSuccessors;

    /**
     * Delivery of the immediately preceding undeclared payload, cleared on each subsequent write.
     */
    private @Nullable ChannelPromise opaqueDelivery;

    /** Reliable FIFO lane chosen before compression for that payload. */
    private int opaqueLane;

    /** Whether the negotiation marker has completed and channel overrides may affect delivery. */
    private boolean isMultichannelEnabled;

    /** Whether Minecraft writes must wait for the multichannel negotiation marker. */
    private boolean queuePendingWrites;

    /** Single-channel packets whose delivery must precede independently ordered traffic. */
    private int pendingSingleChannelWrites;

    /** Whether the current negotiation marker has completed transport delivery. */
    private boolean negotiationAcknowledged;

    /** Owned encoded frames and their completion promises awaiting negotiation completion. */
    private final Queue<PendingWrite> pendingWrites = new ArrayDeque<>();

    /**
     * Fails outstanding negotiation-delayed writes and releases their retained frames.
     *
     * @param ctx context being removed from the pipeline
     * @throws Exception if superclass removal processing fails
     */
    @Override
    public void handlerRemoved(final ChannelHandlerContext ctx) throws Exception {
        super.handlerRemoved(ctx);
        opaqueDelivery = null;
        cancelServerPromotion();
        final var failure = new IllegalStateException("Channel closed");
        bundle.fail(failure);
        failServerPromotionWrites(failure);
        failPendingWrites(failure);
    }

    /**
     * Handles local negotiation markers and transfers Minecraft buffers into routed frames.
     * Consumed payload buffers are released after encoding. Unrelated pipeline messages pass
     * through.
     *
     * @param ctx outbound context used for allocation and frame delivery
     * @param msg Minecraft payload, local control marker, or unrelated pipeline message
     * @param promise completion notification for the outgoing write
     * @throws Exception if forwarding through the superclass fails
     */
    @Override
    public void write(
            final ChannelHandlerContext ctx, final Object msg, final ChannelPromise promise)
            throws Exception {
        if (!(msg instanceof ByteBuf)) {
            opaqueDelivery = null;
        }
        if (ignoreControl(ctx, msg)) {
            promise.trySuccess();
            return;
        }
        if (msg == SIGNAL_START_MULTICHANNEL) {
            startMultichannel(ctx, promise);
            return;
        }
        if (msg instanceof SynchronizationLayer.SyncRequest) {
            completeServerPromotion(ctx, false);
            if (this.isMultichannelEnabled) {
                if (Constants.DEBUG) {
                    System.out.println(
                            "Raknetify: [MultiChannellingDataCodec] Stopped multichannel");
                }
                this.isMultichannelEnabled = false;
                super.write(ctx, msg, promise);
            } else {
                promise.setSuccess();
            }
            return; // discard sync request when multichannel is not active
        }

        if (msg instanceof ByteBuf buf && buf.isReadable()) {
            try {
                writePayload(ctx, buf, promise);
            } catch (RuntimeException failure) {
                cancelServerPromotion();
                failServerPromotionWrites(failure);
                bundle.fail(failure);
                ctx.close().addListener(network.ycc.raknet.RakNet.INTERNAL_WRITE_LISTENER);
                throw failure;
            } finally {
                buf.release();
            }
            return;
        }

        opaqueDelivery = null;
        super.write(ctx, msg, promise);
    }

    /**
     * Keeps strict sessions out of multichannel negotiation and destructive phase resets.
     *
     * @param ctx connection owning the delivery policy
     * @param message local outbound control or application payload
     * @return whether the local control has no meaning in ordered compatibility mode
     */
    private static boolean ignoreControl(final ChannelHandlerContext ctx, final Object message) {
        return CompatibilityPolicy.isOrdered(ctx.channel())
                && (message == SIGNAL_START_MULTICHANNEL
                        || message instanceof SynchronizationLayer.SyncRequest);
    }

    /**
     * Starts channel negotiation and holds writes until the ordered marker has been delivered.
     *
     * @param ctx outbound context used to send the marker on channel seven
     * @param promise notification for accepting the local start request, not the peer
     *     acknowledgement
     */
    private void startMultichannel(final ChannelHandlerContext ctx, final ChannelPromise promise) {
        promise.trySuccess();
        if (this.isMultichannelEnabled) {
            return;
        }
        if (!this.isMultichannelAvailable()) {
            System.out.println(ConsoleMessages.text("multichannel_unavailable"));
            return;
        }
        if (deferredServerStart) {
            startServerPromotion(ctx);
            return;
        }
        final ByteBuf buf = ctx.alloc().buffer(1).writeByte(0);
        try {
            final FrameData frameData =
                    FrameData.create(ctx.alloc(), Constants.RAKNET_PING_PACKET_ID, buf);
            frameData.setOrderChannel(7);
            this.negotiationAcknowledged = false;
            this.queuePendingWrites = true;
            ctx.write(frameData)
                    .addListener(future -> {
                        if (!future.isSuccess()) {
                            failPendingWrites(future.cause());
                            ctx.close()
                                    .addListener(
                                            io.netty.channel.ChannelFutureListener
                                                    .FIRE_EXCEPTION_ON_FAILURE);
                            return;
                        }
                        negotiationAcknowledged = true;
                        finishNegotiation(ctx);
                    });
        } finally {
            buf.release();
        }
    }

    /**
     * Probes after world entry, then lets the fixed prefix on the old lane drain.
     *
     * @param ctx outgoing server pipeline that owns the attempt and its acknowledgements
     */
    private void startServerPromotion(final ChannelHandlerContext ctx) {
        if (serverAttempt != 0) {
            return;
        }
        final long attempt = ++nextServerAttempt;
        serverAttempt = attempt;
        serverMarkerAcknowledged = false;
        serverPromotionTimeout =
                ctx.executor()
                        .schedule(
                                () -> {
                                    if (serverAttempt == attempt) {
                                        completeServerPromotion(ctx, false);
                                    }
                                },
                                SERVER_PROMOTION_SECONDS,
                                TimeUnit.SECONDS);

        final ByteBuf marker = ctx.alloc().buffer(1).writeByte(0);
        try {
            final FrameData frame =
                    FrameData.create(ctx.alloc(), Constants.RAKNET_PING_PACKET_ID, marker);
            frame.setOrderChannel(7);
            ctx.writeAndFlush(frame)
                    .addListener(result -> {
                        if (serverAttempt != attempt) {
                            return;
                        }
                        if (!result.isSuccess()) {
                            completeServerPromotion(ctx, false);
                            return;
                        }
                        serverMarkerAcknowledged = true;
                        finishServerPromotion(ctx);
                    });
        } finally {
            marker.release();
        }
    }

    /** Invalidates late acknowledgements and releases the optional phase deadline. */
    private void cancelServerPromotion() {
        serverAttempt = 0;
        if (serverPromotionTimeout != null) {
            serverPromotionTimeout.cancel(false);
            serverPromotionTimeout = null;
        }
    }

    /**
     * Opens separate lanes only after the finite old-lane prefix and marker are acknowledged.
     *
     * @param ctx outgoing server pipeline
     */
    private void finishServerPromotion(final ChannelHandlerContext ctx) {
        if (serverAttempt != 0
                && serverMarkerAcknowledged
                && pendingSingleChannelWrites == 0
                && !bundle.active()) {
            completeServerPromotion(ctx, true);
        }
    }

    /**
     * Drains packets in submission order using either the new lanes or the original ordered lane.
     *
     * @param ctx outgoing server pipeline
     * @param promote whether the marker and old-lane prefix both arrived
     */
    private void completeServerPromotion(final ChannelHandlerContext ctx, final boolean promote) {
        if (serverAttempt == 0) {
            return;
        }
        cancelServerPromotion();
        isMultichannelEnabled = promote;

        ServerPromotionWrite pending;
        while ((pending = serverPromotionWrites.poll()) != null) {
            final ByteBuf bytes = pending.payload();
            serverPromotionBytes -= bytes.readableBytes();
            try {
                routePayload(ctx, bytes, pending.promise(), pending.route());
            } catch (RuntimeException failure) {
                pending.promise().tryFailure(failure);
                failServerPromotionWrites(failure);
                bundle.fail(failure);
                ctx.fireExceptionCaught(failure);
                ctx.close().addListener(network.ycc.raknet.RakNet.INTERNAL_WRITE_LISTENER);
                return;
            } finally {
                bytes.release();
            }
        }
        ctx.flush();
    }

    /**
     * Releases messages which cannot be delivered after a terminal pipeline failure.
     *
     * @param failure the cause supplied to original application promises
     */
    private void failServerPromotionWrites(final Throwable failure) {
        ServerPromotionWrite pending;
        while ((pending = serverPromotionWrites.poll()) != null) {
            serverPromotionBytes -= pending.payload().readableBytes();
            pending.payload().release();
            pending.promise().tryFailure(failure);
        }
    }

    /**
     * Tracks every pre-negotiation packet so a marker ACK cannot bypass an earlier lost frame.
     *
     * @param ctx outbound context forwarding the owned frame
     * @param frame encoded packet whose delivery may guard the next ordering phase
     * @param promise original application completion
     */
    private void writeFrame(
            final ChannelHandlerContext ctx, final FrameData frame, final ChannelPromise promise) {
        final ChannelPromise completion = promise.unvoid();
        if (!isMultichannelEnabled) {
            pendingSingleChannelWrites++;
            completion.addListener(future -> {
                pendingSingleChannelWrites--;
                if (deferredServerStart) {
                    if (future.isSuccess()) {
                        finishServerPromotion(ctx);
                    } else {
                        completeServerPromotion(ctx, false);
                    }
                }
                if (!future.isSuccess() && queuePendingWrites) {
                    failPendingWrites(future.cause());
                    ctx.close().addListener(network.ycc.raknet.RakNet.INTERNAL_WRITE_LISTENER);
                    return;
                }
                finishNegotiation(ctx);
            });
        }
        BundleDelivery.forward(ctx, frame, completion);
    }

    /**
     * Opens independent channels only after both the marker and all prior packets are delivered.
     *
     * @param ctx context draining retained application frames in submission order
     */
    private void finishNegotiation(final ChannelHandlerContext ctx) {
        if (!queuePendingWrites || !negotiationAcknowledged || pendingSingleChannelWrites != 0) {
            return;
        }
        isMultichannelEnabled = true;
        if (Constants.DEBUG) {
            System.out.println("Raknetify: [MultiChannellingDataCodec] Started multichannel");
        }
        flushPendingWrites(ctx);
        ctx.flush();
    }

    /**
     * Removes and releases each held frame before notifying its caller, including already cancelled
     * writes. Emptying the queue also prevents a late marker acknowledgement from forwarding
     * released frames.
     *
     * @param failure negotiation or channel-removal cause preserved on every unfinished write
     */
    private void failPendingWrites(final Throwable failure) {
        PendingWrite pendingWrite;
        while ((pendingWrite = this.pendingWrites.poll()) != null) {
            pendingWrite.frameData.release();
            pendingWrite.promise.tryFailure(failure);
        }
    }

    /**
     * Classifies each encoded write while its native packet capture is still active. An updated
     * client receives a complete vanilla bundle in a single reliable envelope.
     *
     * @param ctx outbound application connection
     * @param buf encoded Minecraft packet owned by the caller
     * @param promise original packet completion
     */
    private void writePayload(
            final ChannelHandlerContext ctx, final ByteBuf buf, final ChannelPromise promise) {
        if (CompatibilityPolicy.isOrdered(ctx.channel())) {
            opaqueDelivery = null;
            writeFrame(
                    ctx,
                    FrameData.create(ctx.alloc(), packetId, buf),
                    PlayLivenessWrite.ordinary(promise));
            return;
        }
        // Marked control packets never consult the opaque-payload classifier on a promoted lane.
        if (canBypassGameplay(promise)) {
            emit(ctx, routedFrame(ctx, buf, -1), promise);
            return;
        }
        final int route = getChannelOverride(buf, !isMultichannelEnabled);
        if (!holdForServerPromotion(ctx, buf, promise, route)) {
            routePayload(ctx, buf, promise, route);
        }
    }

    /**
     * Protects the fixed old-lane prefix without pausing any incomplete old-lane bundle.
     *
     * @param ctx outgoing pipeline
     * @param buf packet bytes owned by the caller
     * @param promise original write completion
     * @param route classifier result from the source protocol phase
     * @return whether the active promotion took ownership of a retained copy
     */
    private boolean holdForServerPromotion(
            final ChannelHandlerContext ctx,
            final ByteBuf buf,
            final ChannelPromise promise,
            final int route) {
        if (serverAttempt == 0 || bundle.active()) {
            return false;
        }
        final int bytes = buf.readableBytes();
        if (serverPromotionWrites.size() >= SERVER_PROMOTION_MAX_WRITES
                || bytes > SERVER_PROMOTION_MAX_BYTES - serverPromotionBytes) {
            // Resume ordered delivery instead of letting a second queue grow unbounded.
            completeServerPromotion(ctx, false);
            return false;
        }
        serverPromotionBytes += bytes;
        serverPromotionWrites.add(new ServerPromotionWrite(buf.retainedSlice(), route, promise));
        return true;
    }

    /**
     * Checks whether a typed liveness write is independent of ordered world state.
     *
     * @param promise completion identifying a native server liveness packet if marked
     * @return whether the packet may use reliable unordered delivery
     */
    private boolean canBypassGameplay(final ChannelPromise promise) {
        return deferredServerStart
                && isMultichannelEnabled
                && !bundle.active()
                && promise instanceof PlayLivenessWrite;
    }

    /**
     * Encodes a payload using the phase classification captured when it entered the codec.
     *
     * @param ctx outgoing pipeline
     * @param buf packet bytes owned by the caller
     * @param promise original write completion
     * @param route classifier result from the source protocol phase
     */
    private void routePayload(
            final ChannelHandlerContext ctx,
            final ByteBuf buf,
            final ChannelPromise promise,
            final int route) {
        if (canBypassGameplay(promise)) {
            // A typed server-side control frame never inherits an opaque payload's lane.
            emit(ctx, routedFrame(ctx, buf, -1), promise);
            return;
        }
        if (route == Integer.MIN_VALUE) {
            opaqueDelivery = null;
            delimiter(ctx, buf, promise);
            return;
        }
        final int lane = isMultichannelEnabled || queuePendingWrites ? route : 0;
        if (bundle.active()) {
            bundle.append(buf, lane, PlayLivenessWrite.ordinary(promise));
            return;
        }
        // Before promotion (and inside a bundle), the local marker must not escape to delivery.
        writeStandalone(ctx, buf, lane, PlayLivenessWrite.ordinary(promise));
    }

    /**
     * Carries a short sequence of small reliable successors on an outstanding opaque payload’s FIFO
     * lane. Each migrated packet retains its own fence.
     *
     * @param ctx outbound application context
     * @param buf encoded game packet
     * @param lane logical route selected for this write
     * @param promise original write completion
     */
    private void writeStandalone(
            final ChannelHandlerContext ctx,
            final ByteBuf buf,
            final int lane,
            final ChannelPromise promise) {
        if (ModPayloadOrdering.isBackground(lane)) {
            writeBackground(ctx, buf, lane, promise);
            return;
        }
        boolean follows = acceptsOpaqueSuccessor(lane, buf.readableBytes());
        final FrameData frame = routedFrame(ctx, buf, follows ? opaqueLane : lane);
        ChannelPromise completion = promise;
        if (follows || ModPayloadOrdering.requiresFence(lane)) {
            completion = new FencedWritePromise(ctx, promise);
        }
        if (lane == ModPayloadOrdering.UNDECLARED) {
            opaqueDelivery = completion;
            opaqueSuccessors = MAX_OPAQUE_SUCCESSORS;
            opaqueLane = frame.getOrderChannel();
        }
        emit(ctx, frame, completion);
    }

    /**
     * Checks whether the next write can use the outstanding opaque payload's order lane.
     *
     * @param lane natural route of the new write
     * @param bytes encoded size before compression
     * @return whether the write may use the same reliable FIFO lane
     */
    private boolean acceptsOpaqueSuccessor(final int lane, final int bytes) {
        if (opaqueDelivery == null) {
            return false;
        }
        if (opaqueDelivery.isDone() || lane < 0 || bytes > MAX_OPAQUE_SUCCESSOR_BYTES) {
            opaqueDelivery = null;
            return false;
        }
        if (--opaqueSuccessors == 0) {
            opaqueDelivery = null;
        }
        return true;
    }

    /**
     * Copies one encoded packet into its selected reliable lane or independent delivery policy.
     *
     * @param ctx allocator for the owned transport frame
     * @param buf original packet bytes left owned by the caller
     * @param lane selected ordering or delivery policy
     * @return owned frame retaining the ordinary game packet identifier
     */
    private FrameData routedFrame(
            final ChannelHandlerContext ctx, final ByteBuf buf, final int lane) {
        final FrameData frame = FrameData.create(ctx.alloc(), packetId, buf);
        if (ModPayloadOrdering.requiresFence(lane)) {
            frame.setOrderChannel(BundleDelivery.preferredFenceLane(ctx.pipeline()));
        } else if (lane >= 0) {
            frame.setOrderChannel(lane);
        } else {
            frame.setReliability(
                    lane == -1
                            ? FramedPacket.Reliability.RELIABLE
                            : FramedPacket.Reliability.UNRELIABLE);
        }
        return frame;
    }

    /**
     * Assigns DH traffic its own FIFO without changing the next gameplay write's routing.
     *
     * @param ctx outbound game connection
     * @param buf encoded DH payload still owned by the caller
     * @param route DH terrain or control route
     * @param promise DH write completion
     */
    private void writeBackground(
            final ChannelHandlerContext ctx,
            final ByteBuf buf,
            final int route,
            final ChannelPromise promise) {
        final FrameData frame = routedFrame(ctx, buf, Constants.BACKGROUND_TERRAIN_CHANNEL);
        emit(
                ctx,
                frame,
                route == ModPayloadOrdering.BACKGROUND_CONTROL
                        ? new FencedWritePromise(ctx, promise)
                        : promise);
    }

    /**
     * Opens or closes an advertised clientbound bundle. Older peers retain their historical
     * per-member delivery. The vanilla play delimiter has no fields and uses packet ID zero.
     *
     * @param ctx outbound game context
     * @param buf classified delimiter bytes
     * @param promise delimiter's original completion
     */
    private void delimiter(
            final ChannelHandlerContext ctx, final ByteBuf buf, final ChannelPromise promise) {
        if (!Boolean.TRUE.equals(ctx.channel().attr(BundleWire.PEER).get())
                || buf.readableBytes() != 1
                || buf.getByte(buf.readerIndex()) != 0) {
            promise.trySuccess();
        } else if (bundle.active()) {
            finishBundle(ctx, promise);
        } else {
            bundle.open(ctx, buf, promise);
        }
    }

    /**
     * Sends the vanilla envelope independently of the detached DH members.
     *
     * @param ctx outbound game context
     * @param closing original closing delimiter completion
     */
    private void finishBundle(final ChannelHandlerContext ctx, final ChannelPromise closing) {
        final var delivery = ctx.newPromise();
        final FrameData envelope = bundle.finish(ctx, closing, delivery);
        final var background = bundle.takeBackground();
        emit(ctx, envelope, delivery);
        for (var member : background) {
            try {
                writeBackground(ctx, member.packet(), member.lane(), member.promise());
            } catch (RuntimeException failure) {
                member.promise().tryFailure(failure);
            } finally {
                member.packet().release();
            }
        }
    }

    /**
     * Preserves the negotiation barrier for ordinary packets and completed bundles alike.
     *
     * @param ctx outbound application context
     * @param frame completed frame whose ownership transfers to the queue or transport
     * @param promise transport delivery completion
     */
    private void emit(
            final ChannelHandlerContext ctx, final FrameData frame, final ChannelPromise promise) {
        if (queuePendingWrites) {
            pendingWrites.add(new PendingWrite(frame, promise));
        } else {
            writeFrame(ctx, frame, promise);
        }
    }

    /**
     * Resumes ordinary writes and drains retained frames in their original submission order.
     * Forwarding failures are reported to the pipeline.
     *
     * @param ctx outbound context that receives the queued frames
     */
    private void flushPendingWrites(final ChannelHandlerContext ctx) {
        this.queuePendingWrites = false;
        PendingWrite pendingWrite;
        while ((pendingWrite = this.pendingWrites.poll()) != null) {
            try {
                super.write(ctx, pendingWrite.frameData, pendingWrite.promise);
            } catch (Throwable t) {
                ctx.fireExceptionCaught(t);
            }
        }
    }

    /**
     * Checks whether any protocol classifier has been installed for negotiation.
     *
     * @return true when at least one override handler is registered
     */
    protected boolean isMultichannelAvailable() {
        return handlers.length != 0;
    }

    /**
     * Consults classifiers in registration order and uses the first nonzero decision.
     *
     * @param buf Minecraft payload inspected without consuming its reader index
     * @param suppressWarning whether classifiers should suppress unknown-packet diagnostics
     * @return ordering channel, -1 for reliable unordered, -2 for unreliable, or Integer.MIN_VALUE
     *     to discard
     */
    protected int getChannelOverride(final ByteBuf buf, final boolean suppressWarning) {
        for (OverrideHandler handler : handlers) {
            final int override = handler.getChannelOverride(buf, suppressWarning);
            if (override != 0) {
                return override;
            }
        }
        return 0;
    }

    /**
     * Unwraps complete Minecraft frames, consumes negotiation markers, and forwards other traffic.
     * A forwarded frame retains its own reference before the input reference is released.
     *
     * @param ctx inbound context receiving decoded payloads
     * @param msg incoming frame or unrelated pipeline message
     * @throws Exception if superclass inbound processing fails
     */
    @Override
    public void channelRead(final ChannelHandlerContext ctx, final Object msg) throws Exception {
        if (msg instanceof FrameData packet && !packet.isFragment() && packet.getDataSize() > 0) {
            try {
                if (packetId == packet.getPacketId()) {
                    ctx.fireChannelRead(packet.createData().skipBytes(1));
                } else if (packet.getPacketId() == BundleWire.SINGLE
                        || packet.getPacketId() == BundleWire.MIXED) {
                    BundleWire.unpack(ctx, packet);
                } else if (packet.getPacketId() == Constants.RAKNET_PING_PACKET_ID) {
                    return;
                } else {
                    ctx.fireChannelRead(packet.retain());
                }
            } finally {
                packet.release();
            }
            return;
        }
        super.channelRead(ctx, msg);
    }

    /** Classifies a Minecraft packet without changing the payload reader index. */
    @FunctionalInterface
    public interface OverrideHandler {
        /**
         * Selects a delivery policy while allowing later classifiers to handle the default channel.
         *
         * @param buf payload beginning with the Minecraft packet ID, which must remain unconsumed
         * @param suppressWarning whether an unknown packet should be inspected without a diagnostic
         * @return zero to defer, a positive ordering channel, -1 for reliable unordered, -2 for
         *     unreliable, or Integer.MIN_VALUE to discard the packet
         */
        int getChannelOverride(ByteBuf buf, boolean suppressWarning);
    }

    /** Uses a protocol-specific packet-ID table and warns once for each unknown packet ID. */
    public static class PacketIdBasedOverrideHandler implements OverrideHandler {

        /**
         * Packet IDs already reported as unknown, preventing repeated diagnostics on a connection.
         */
        private final IntOpenHashSet unknownPacketIds = new IntOpenHashSet();

        /** Private copy of the packet-ID routes supplied for this protocol direction. */
        private final Int2IntOpenHashMap channelMapping;

        /** Human-readable protocol and direction included in unknown-packet diagnostics. */
        private final String descriptiveProtocolStatus;

        /**
         * Snapshots the routing table so later caller changes do not alter an active classifier.
         *
         * @param channelMapping packet IDs mapped to ordering channels or special delivery policies
         * @param descriptiveProtocolStatus protocol and direction to identify in diagnostics
         */
        public PacketIdBasedOverrideHandler(
                final Int2IntMap channelMapping, final String descriptiveProtocolStatus) {
            this.channelMapping = new Int2IntOpenHashMap(channelMapping);
            this.descriptiveProtocolStatus = descriptiveProtocolStatus;
        }

        /**
         * Reads the packet ID from a slice and looks up its delivery policy. An explicit unknown
         * sentinel falls back to channel seven, with at most one warning per ID.
         *
         * @param buf Minecraft payload whose reader index remains unchanged
         * @param suppressWarning whether an unknown ID should be handled silently
         * @return table policy, or channel seven for an Integer.MAX_VALUE table entry
         */
        @Override
        public int getChannelOverride(final ByteBuf buf, final boolean suppressWarning) {
            final ByteBuf slice = buf.slice();
            final int packetId = MathUtil.readVarInt(slice);
            final int override = this.channelMapping.get(packetId);
            if (override == Integer.MAX_VALUE) {
                if (!suppressWarning) {
                    if (this.unknownPacketIds.add(packetId)) {
                        System.err.println(
                                ConsoleMessages.text(
                                        "packet_unknown", packetId, descriptiveProtocolStatus));
                    }
                }
                return 7;
            }
            return override;
        }
    }

    /**
     * Keeps an owned frame paired with the write promise while negotiation delays delivery.
     *
     * @param frameData encoded frame released on removal or transferred when the queue drains
     * @param promise completion notification belonging to the original Minecraft write
     */
    private record PendingWrite(FrameData frameData, ChannelPromise promise) {}

    /**
     * A later packet held for the bounded server promotion, with its source protocol route.
     *
     * @param payload retained Minecraft bytes
     * @param route classifier decision from the source protocol phase
     * @param promise original application completion
     */
    private record ServerPromotionWrite(ByteBuf payload, int route, ChannelPromise promise) {}
}
