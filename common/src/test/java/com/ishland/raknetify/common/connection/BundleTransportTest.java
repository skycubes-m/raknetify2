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

import static org.junit.jupiter.api.Assertions.*;

import com.ishland.raknetify.common.Constants;
import com.ishland.raknetify.common.connection.multichannel.ModPayloadOrdering;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelOutboundHandlerAdapter;
import io.netty.channel.ChannelPromise;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.CorruptedFrameException;

import network.ycc.raknet.frame.FrameData;
import network.ycc.raknet.packet.FramedPacket;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;

/**
 * Exercises real encoded bundles under independent lane delivery and deliberately delayed
 * acknowledgements.
 */
class BundleTransportTest {
    /**
     * Starts the production multichannel codec with test packet IDs denoting their natural lanes.
     *
     * @param peer whether the receiving client advertised envelope support
     * @return ready server with the negotiation marker already acknowledged
     */
    private static EmbeddedChannel server(final boolean peer) {
        final var codec = new RakNetSimpleMultiChannelCodec(0xfd);
        codec.addHandler((bytes, quiet) -> {
            int id = bytes.getUnsignedByte(bytes.readerIndex());
            return switch (id) {
                case 0 -> Integer.MIN_VALUE;
                case 5 -> ModPayloadOrdering.FENCED;
                case 6 -> ModPayloadOrdering.UNDECLARED;
                default -> id;
            };
        });
        EmbeddedChannel server = new EmbeddedChannel(new BundleDelivery(), codec);
        server.attr(BundleWire.PEER).set(peer);
        server.writeOutbound(RakNetSimpleMultiChannelCodec.SIGNAL_START_MULTICHANNEL);
        ((FrameData) server.readOutbound()).release();
        return server;
    }

    /**
     * Constructs a receiving endpoint with the capability it would advertise at login.
     *
     * @return client decoder ready for ordinary and bundled frames
     */
    private static EmbeddedChannel client() {
        EmbeddedChannel client = new EmbeddedChannel(new RakNetSimpleMultiChannelCodec(0xfd));
        client.attr(BundleWire.RECEIVER).set(true);
        return client;
    }

    /**
     * Submits vanilla packet bytes, including real one-byte zero delimiters.
     *
     * @param server sending endpoint
     * @param ids packet IDs in application write order
     */
    private static void send(final EmbeddedChannel server, final int... ids) {
        for (int id : ids) {
            server.writeOutbound(Unpooled.buffer(1).writeByte(id));
        }
    }

    /**
     * Verifies every vanilla packet delivered to the receiver, including the precise bundle
     * boundaries.
     *
     * @param client receiving endpoint
     * @param expected complete expected ordered sequence of decoded packet IDs
     */
    private static void expect(final EmbeddedChannel client, final int... expected) {
        for (int id : expected) {
            ByteBuf bytes = client.readInbound();
            try {
                assertEquals(1, bytes.readableBytes());
                assertEquals(id, bytes.readUnsignedByte());
            } finally {
                bytes.release();
            }
        }
        assertNull(client.readInbound());
    }

    /** A bundle containing only an opaque payload still has dependencies outside the envelope. */
    @Test
    void opaqueBundleMemberFencesTheWholeEnvelope() {
        var server = server(true);
        var client = client();
        try {
            send(server, 0, 6, 0);
            FrameData envelope = server.readOutbound();
            assertEquals(BundleWire.MIXED, envelope.getPacketId());
            client.writeInbound(envelope);
            expect(client, 0, 6, 0);
        } finally {
            server.finishAndReleaseAll();
            client.finishAndReleaseAll();
        }
    }

    /** Reversing independent lane delivery cannot splice a chunk update into an entity bundle. */
    @Test
    void singleLaneBundleSurvivesReversal() {
        EmbeddedChannel server = server(true);
        EmbeddedChannel client = client();
        try {
            send(server, 0, 2, 2, 0, 7);
            FrameData bundle = server.readOutbound();
            assertEquals(BundleWire.SINGLE, bundle.getPacketId());
            assertEquals(2, bundle.getOrderChannel());
            client.writeInbound((Object) server.readOutbound());
            client.writeInbound(bundle);
            expect(client, 7, 0, 2, 2, 0);
        } finally {
            server.finishAndReleaseAll();
            client.finishAndReleaseAll();
        }
    }

    /**
     * Checks both acknowledgement orders while a mixed bundle waits behind two lanes.
     *
     * @param remainingLane lane with a delayed receipt
     */
    @ParameterizedTest
    @ValueSource(ints = {2, 7})
    void mixedBundlePreservesBothPredecessorsAndBlocksSuccessors(final int remainingLane) {
        EmbeddedChannel server = server(true);
        EmbeddedChannel client = client();
        Receipts receipts = new Receipts();
        server.pipeline().addFirst(receipts);
        try {
            int otherLane = remainingLane == 2 ? 7 : 2;
            send(server, remainingLane, otherLane, 0, 2, 7, 0, 3);
            FrameData first = server.readOutbound();
            client.writeInbound((Object) server.readOutbound());
            receipts.pending.removeLast().setSuccess();
            assertEquals(remainingLane == 2 ? 1 : 0, server.outboundMessages().size());
            client.writeInbound(first);
            receipts.pending.removeFirst().setSuccess();
            FrameData group = server.readOutbound();
            assertEquals(BundleWire.MIXED, group.getPacketId());
            assertNull(server.readOutbound());
            client.writeInbound(group);
            receipts.pending.removeFirst().setSuccess();
            client.writeInbound((Object) server.readOutbound());
            receipts.pending.removeFirst().setSuccess();
            expect(client, otherLane, remainingLane, 0, 2, 7, 0, 3);
        } finally {
            server.finishAndReleaseAll();
            client.finishAndReleaseAll();
        }
    }

    /**
     * A terminal write queued behind a mixed bundle gets the original drain budget, never a second
     * timeout. A late bundle acknowledgement cannot reopen an expired channel.
     *
     * @param expire whether the deadline expires before the bundle acknowledgement
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void closeDrainsQueuedTerminalWrite(final boolean expire) {
        var server = server(true);
        var receipts = new Receipts();
        var drain = expire ? new GracefulCloseHandler(0) : new GracefulCloseHandler();
        server.pipeline().addFirst(receipts, drain);
        try {
            for (int id : new int[] {0, 2, 7, 0}) {
                assertFalse(server.writeAndFlush(Unpooled.buffer(1).writeByte(id)).isDone());
            }
            FrameData group = server.readOutbound();
            try {
                assertEquals(BundleWire.MIXED, group.getPacketId());
            } finally {
                group.release();
            }
            var bundle = receipts.pending.removeFirst();
            var terminal = server.newPromise();
            GracefulCloseHandler.startTerminalWrite(terminal);
            assertFalse(server.writeAndFlush(Unpooled.buffer(1).writeByte(3), terminal).isDone());
            assertNull(server.readOutbound());
            var close = server.pipeline().close();
            if (expire) {
                server.runScheduledPendingTasks();
                assertTrue(close.isSuccess());
                assertInstanceOf(java.nio.channels.ClosedChannelException.class, terminal.cause());
                bundle.setSuccess();
                assertNull(server.readOutbound());
            } else {
                assertFalse(close.isDone());
                bundle.setSuccess();
                assertTrue(server.isOpen());
                assertFalse(terminal.isDone());
                assertOutboundPayload(server, 3, 3);
                receipts.pending.removeFirst().setSuccess();
                assertTrue(terminal.isSuccess());
                assertTrue(close.isSuccess());
            }
            assertFalse(server.isOpen());
            assertTrue(receipts.pending.isEmpty());
        } finally {
            server.finishAndReleaseAll();
        }
    }

    /**
     * A mod boundary survives frame replacement by authenticated encryption.
     *
     * @param encrypted whether the actual frame encryption handlers replace outbound frames
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void mixedModPacketFencesBothSidesWithoutChangingTheWire(final boolean encrypted) {
        EmbeddedChannel server = server(false);
        EmbeddedChannel client = client();
        Receipts receipts = new Receipts();
        server.pipeline().addFirst(receipts);
        if (encrypted) {
            var key = new javax.crypto.spec.SecretKeySpec(new byte[16], "AES");
            server.pipeline()
                    .addAfter(
                            server.pipeline().context(BundleDelivery.class).name(),
                            "cipher",
                            new MultiChannellingEncryption(key, false));
            client.pipeline()
                    .addBefore(
                            client.pipeline().context(RakNetSimpleMultiChannelCodec.class).name(),
                            "cipher",
                            new MultiChannellingEncryption(key, true));
        }
        try {
            send(server, 2, 7, 5, 3);
            FrameData first = server.readOutbound();
            client.writeInbound((Object) server.readOutbound());
            receipts.pending.removeLast().setSuccess();
            assertNull(server.readOutbound());
            client.writeInbound(first);
            receipts.pending.removeFirst().setSuccess();
            FrameData mixed = server.readOutbound();
            assertEquals(0xfd, mixed.getPacketId());
            assertEquals(0, mixed.getOrderChannel());
            assertNull(server.readOutbound());
            client.writeInbound(mixed);
            receipts.pending.removeFirst().setSuccess();
            client.writeInbound((Object) server.readOutbound());
            receipts.pending.removeFirst().setSuccess();
            expect(client, 7, 2, 5, 3);
        } finally {
            server.finishAndReleaseAll();
            client.finishAndReleaseAll();
        }
    }

    /**
     * A fenced payload may follow terrain immediately on its FIFO lane. A receipt for the payload
     * alone cannot release the next entity update while terrain is still missing.
     *
     * @param success whether the delayed terrain frame is ultimately delivered
     */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void fenceSharesThePredecessorLaneButWaitsForItsDelivery(final boolean success) {
        var server = server(true);
        var receipts = new Receipts();
        server.pipeline().addFirst(receipts);
        try {
            var terrainWrite = server.writeAndFlush(Unpooled.buffer(1).writeByte(7));
            var fence = server.writeAndFlush(Unpooled.buffer(1).writeByte(5));
            var entity = server.writeAndFlush(Unpooled.buffer(1).writeByte(2));
            assertEquals(2, receipts.pending.size());
            FrameData terrain = server.readOutbound();
            FrameData payload = server.readOutbound();
            try {
                assertEquals(7, terrain.getOrderChannel());
                assertEquals(7, payload.getOrderChannel());
            } finally {
                terrain.release();
                payload.release();
            }
            receipts.pending.removeLast().setSuccess();
            assertFalse(fence.isDone());
            assertNull(server.readOutbound());
            var first = receipts.pending.removeFirst();
            if (success) {
                first.setSuccess();
                assertTrue(fence.isSuccess());
                FrameData next = server.readOutbound();
                assertEquals(2, next.getOrderChannel());
                next.release();
                receipts.pending.removeFirst().setSuccess();
                assertTrue(entity.isSuccess());
            } else {
                var failure = new java.io.IOException("Undelivered terrain");
                first.setFailure(failure);
                assertSame(failure, terrainWrite.cause());
                assertSame(failure, fence.cause());
                assertSame(failure, entity.cause());
                assertFalse(server.isActive());
            }
        } finally {
            server.finishAndReleaseAll();
        }
    }

    /**
     * Queued gameplay shares the fence's FIFO stream when its ACK is late.
     *
     * @param existingLane whether the fence shares the lane of an unacknowledged predecessor
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void shortBacklogProgressesBeforeFenceAcknowledgement(final boolean existingLane) {
        var server = server(true);
        var client = client();
        var receipts = new Receipts();
        server.pipeline().addFirst(receipts);
        try {
            int lane = existingLane ? 2 : 0;
            if (existingLane) {
                send(server, 2);
                client.writeInbound((Object) server.readOutbound());
                expect(client, 2);
            }
            send(server, 6);
            client.writeInbound((Object) server.readOutbound());
            send(server, 2, 7, 2, 7, 2, 7, 2, 7, 2);
            assertEquals(existingLane ? 11 : 10, receipts.pending.size());
            for (int i = 0; i < 9; i++) {
                FrameData frame = server.readOutbound();
                assertEquals(lane, frame.getOrderChannel());
                client.writeInbound(frame);
            }
            expect(client, 6, 2, 7, 2, 7, 2, 7, 2, 7, 2);
            var oldest = receipts.pending.removeFirst();
            while (!receipts.pending.isEmpty()) {
                receipts.pending.removeFirst().setSuccess();
            }
            oldest.setSuccess();
            send(server, 2, 7);
            FrameData entity = server.readOutbound();
            FrameData terrain = server.readOutbound();
            try {
                assertEquals(2, entity.getOrderChannel());
                assertEquals(7, terrain.getOrderChannel());
            } finally {
                entity.release();
                terrain.release();
            }
        } finally {
            while (!receipts.pending.isEmpty()) {
                receipts.pending.removeFirst().trySuccess();
            }
            server.finishAndReleaseAll();
            client.finishAndReleaseAll();
        }
    }

    /** A busy lane can carry a mod update as soon as the other lane has drained. */
    @Test
    void modFenceUsesTheRemainingLaneAfterPartialAcknowledgements() {
        var server = server(true);
        var receipts = new Receipts();
        server.pipeline().addFirst(receipts);
        try {
            send(server, 7, 2, 2, 7);
            for (int i = 0; i < 4; i++) {
                ((FrameData) server.readOutbound()).release();
            }
            var terrain = receipts.pending.removeLast();
            receipts.pending.removeLast().setSuccess();
            assertEquals(0, BundleDelivery.preferredFenceLane(server.pipeline()));
            receipts.pending.removeLast().setSuccess();
            var fence = server.writeAndFlush(Unpooled.buffer(1).writeByte(5));
            var next = server.writeAndFlush(Unpooled.buffer(1).writeByte(3));
            FrameData payload = server.readOutbound();
            assertNotNull(payload);
            assertEquals(7, payload.getOrderChannel());
            payload.release();
            receipts.pending.removeLast().setSuccess();
            terrain.setSuccess();
            assertFalse(fence.isDone());
            assertNull(server.readOutbound());
            receipts.pending.removeFirst().setSuccess();
            assertTrue(fence.isSuccess());
            assertEquals(1, server.outboundMessages().size());
            receipts.pending.removeFirst().setSuccess();
            assertTrue(next.isSuccess());
        } finally {
            server.finishAndReleaseAll();
        }
    }

    /** Same-lane fences can travel together while a late fragment still holds the next lane. */
    @Test
    void sameLaneFencesShareOneAcknowledgementRound() {
        EmbeddedChannel server = server(true);
        var receipts = new Receipts();
        server.pipeline().addFirst(receipts);
        try {
            var first = server.writeAndFlush(Unpooled.buffer(1).writeByte(5));
            var second = server.writeAndFlush(Unpooled.buffer(1).writeByte(5));
            send(server, 3, 5);
            assertEquals(2, receipts.pending.size());
            receipts.pending.removeLast().setSuccess();
            assertFalse(first.isDone());
            assertFalse(second.isDone());
            assertEquals(2, server.outboundMessages().size());
            receipts.pending.removeFirst().setSuccess();
            assertTrue(first.isSuccess());
            assertTrue(second.isSuccess());
            assertEquals(3, server.outboundMessages().size());
            receipts.pending.removeFirst().setSuccess();
            assertEquals(4, server.outboundMessages().size());
            receipts.pending.removeFirst().setSuccess();
        } finally {
            server.finishAndReleaseAll();
        }
    }

    /** A pair of mixed envelopes on different lanes still requires two delivery rounds. */
    @Test
    void mixedEnvelopesOnDifferentLanesStayExclusive() {
        var receipts = new Receipts();
        var server = new EmbeddedChannel(receipts, new BundleDelivery());
        try {
            for (int lane : new int[] {2, 7}) {
                ByteBuf body = Unpooled.buffer(1).writeByte(0);
                try {
                    FrameData data = FrameData.create(server.alloc(), BundleWire.MIXED, body);
                    data.setOrderChannel(lane);
                    server.writeOutbound(data);
                } finally {
                    body.release();
                }
            }
            assertEquals(1, receipts.pending.size());
            assertEquals(1, server.outboundMessages().size());
            receipts.pending.removeFirst().setSuccess();
            assertEquals(2, server.outboundMessages().size());
            receipts.pending.removeFirst().setSuccess();
        } finally {
            server.finishAndReleaseAll();
        }
    }

    /**
     * A missing first ACK limits both scheduling windows. A failed fence fails the prefix.
     *
     * @param count writes submitted while the first ACK is missing
     * @param window maximum writes allowed in flight
     */
    @ParameterizedTest
    @CsvSource({"100, 32", "700, 512"})
    void missingFenceBoundsReceiptsAndFailureClosesTheRun(final int count, final int window) {
        EmbeddedChannel server = server(true);
        var receipts = new Receipts();
        server.pipeline().addFirst(receipts);
        try {
            var writes = new java.util.ArrayList<io.netty.channel.ChannelFuture>();
            for (int i = 0; i < count; i++) {
                writes.add(server.writeAndFlush(Unpooled.buffer(1).writeByte(5)));
            }
            int submitted = receipts.pending.size();
            assertEquals(window, submitted);
            var missing = receipts.pending.removeFirst();
            while (!receipts.pending.isEmpty()) {
                receipts.pending.removeLast().setSuccess();
            }
            assertEquals(submitted, server.outboundMessages().size());
            assertTrue(writes.stream().noneMatch(io.netty.channel.ChannelFuture::isDone));
            var closedWhenPendingWriteFailed = new java.util.concurrent.atomic.AtomicBoolean();
            var observed = writes.get(writes.size() - 1);
            assertSame(
                    observed,
                    observed.addListener(result ->
                            closedWhenPendingWriteFailed.set(
                                    GracefulCloseHandler.isApplicationClosing(server))));
            var failure = new java.io.IOException("Missing fenced frame");
            missing.setFailure(failure);
            assertTrue(closedWhenPendingWriteFailed.get());
            writes.forEach(write -> assertSame(failure, write.cause()));
            assertFalse(server.isActive());
        } finally {
            server.finishAndReleaseAll();
        }
    }

    /** Starting a compression dictionary must retain a mod packet's delivery boundary. */
    @Test
    void compressionStartupPreservesModFence() {
        EmbeddedChannel server =
                new EmbeddedChannel(
                        new MultiChannelingStreamingCompression(0xfd, 0xfe), new BundleDelivery());
        EmbeddedChannel client =
                new EmbeddedChannel(new MultiChannelingStreamingCompression(0xfd, 0xfe));
        try {
            client.flushOutbound();
            server.writeInbound((Object) client.readOutbound());
            server.flushOutbound();
            FrameData control;
            while ((control = server.readOutbound()) != null) {
                client.writeInbound(control);
            }
            Receipts receipts = new Receipts();
            server.pipeline().addFirst(receipts);
            ChannelHandlerContext context =
                    server.pipeline().context(MultiChannelingStreamingCompression.class);
            ChannelPromise original = server.newPromise();
            ByteBuf body = Unpooled.buffer().writeZero(64);
            FrameData data = FrameData.create(server.alloc(), 0xfd, body);
            data.setOrderChannel(1);
            body.release();
            assertFalse(server.write(data, new FencedWritePromise(context, original)).isDone());
            server.flush();
            FrameData dictionary = server.readOutbound();
            FrameData compressed = server.readOutbound();
            assertNotNull(dictionary);
            assertNotNull(compressed);
            assertEquals(0xfe, compressed.getPacketId());
            assertEquals(dictionary.getOrderChannel(), compressed.getOrderChannel());
            receipts.pending.removeLast().setSuccess();
            assertFalse(original.isDone());
            client.writeInbound(dictionary);
            client.writeInbound(compressed);
            receipts.pending.removeFirst().setSuccess();
            assertTrue(original.isSuccess());
            FrameData decoded = client.readInbound();
            assertNotNull(decoded);
            assertEquals(65, decoded.getDataSize());
            decoded.release();
        } finally {
            server.finishAndReleaseAll();
            client.finishAndReleaseAll();
        }
    }

    /** Peers that never advertised bundle support receive their original per-member framing. */
    @Test
    void unannouncedClientGetsLegacyFrames() {
        EmbeddedChannel server = server(false);
        EmbeddedChannel client = client();
        try {
            send(server, 0, 2, 7, 0);
            client.writeInbound((Object) server.readOutbound());
            client.writeInbound((Object) server.readOutbound());
            assertNull(server.readOutbound());
            expect(client, 2, 7);
        } finally {
            server.finishAndReleaseAll();
            client.finishAndReleaseAll();
        }
    }

    /**
     * A truncated member is rejected before the vanilla decoder sees even the opening delimiter.
     */
    @Test
    void malformedGroupDeliversNothing() {
        EmbeddedChannel client = client();
        ByteBuf bytes = Unpooled.buffer().writeByte(1).writeByte(0).writeInt(8).writeByte(2);
        FrameData group = FrameData.create(client.alloc(), BundleWire.SINGLE, bytes);
        bytes.release();
        try {
            assertThrows(CorruptedFrameException.class, () -> client.writeInbound(group));
            assertNull(client.readInbound());
            assertEquals(0, group.refCnt());
        } finally {
            client.finishAndReleaseAll();
        }
    }

    /** New chunks do not extend the prefix whose acknowledgement gates promotion. */
    @Test
    void serverPromotesWhileTerrainWritesContinue() {
        var receipts = new Receipts();
        var codec = new RakNetSimpleMultiChannelCodec(0xfd, true);
        codec.addHandler((bytes, quiet) -> bytes.getUnsignedByte(bytes.readerIndex()));
        var server = new EmbeddedChannel(receipts, new BundleDelivery(), codec);
        try {
            send(server, 2, 7);
            assertOutboundLane(server, 0xfd, 0);
            assertOutboundLane(server, 0xfd, 0);
            server.writeOutbound(RakNetSimpleMultiChannelCodec.SIGNAL_START_MULTICHANNEL);
            assertOutboundLane(server, Constants.RAKNET_PING_PACKET_ID, 7);

            var first = receipts.pending.removeFirst();
            var second = receipts.pending.removeFirst();
            var marker = receipts.pending.removeFirst();
            var deliveredLanes = new ArrayList<Integer>();
            send(server, 7);
            marker.setSuccess();
            collectGameLanes(server, deliveredLanes);
            first.setSuccess();
            send(server, 7);
            collectGameLanes(server, deliveredLanes);
            assertTrue(
                    deliveredLanes.stream().allMatch(lane -> lane == 0),
                    "A partially acknowledged prefix cannot be overtaken");
            second.setSuccess();

            // Promotion happens while later chunk delivery is still outstanding.
            send(server, 2);
            collectGameLanes(server, deliveredLanes);
            assertEquals(
                    List.of(7, 7, 2),
                    deliveredLanes,
                    "Later traffic must not keep an acknowledged prefix from promoting");
            assertEquals(3, receipts.pending.size());
            receipts.pending.forEach(ChannelPromise::setSuccess);
        } finally {
            server.finishAndReleaseAll();
        }
    }

    /**
     * Failed promotion falls back without dropping or reordering any buffered packet.
     *
     * @param overflow whether the byte cap aborts promotion before the deadline
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void serverPromotionFallsBackToOrderedDelivery(final boolean overflow) {
        var receipts = new Receipts();
        var codec = new RakNetSimpleMultiChannelCodec(0xfd, true);
        codec.addHandler((bytes, quiet) -> bytes.getUnsignedByte(bytes.readerIndex()));
        var server = new EmbeddedChannel(receipts, new BundleDelivery(), codec);
        try {
            server.writeOutbound(RakNetSimpleMultiChannelCodec.SIGNAL_START_MULTICHANNEL);
            assertOutboundLane(server, Constants.RAKNET_PING_PACKET_ID, 7);
            var marker = receipts.pending.removeFirst();
            send(server, 7);
            assertNull(server.readOutbound());
            if (overflow) {
                var large = Unpooled.buffer(4 * 1024 * 1024);
                large.writeByte(2).writeZero(large.writableBytes());
                assertFalse(server.writeAndFlush(large).isDone());
            } else {
                server.advanceTimeBy(3, java.util.concurrent.TimeUnit.SECONDS);
                server.runScheduledPendingTasks();
                send(server, 2);
            }
            assertOutboundPayload(server, 0, 7);
            assertOutboundPayload(server, 0, 2);
            marker.setSuccess();
            send(server, 7);
            assertOutboundPayload(server, 0, 7);
            receipts.pending.forEach(ChannelPromise::setSuccess);
        } finally {
            server.finishAndReleaseAll();
        }
    }

    /**
     * Records delivered game lanes without acknowledging the frames.
     *
     * @param server outgoing transport fixture
     * @param lanes delivery lanes in submission order
     */
    private static void collectGameLanes(final EmbeddedChannel server, final List<Integer> lanes) {
        FrameData frame;
        while ((frame = server.readOutbound()) != null) {
            try {
                assertEquals(0xfd, frame.getPacketId());
                lanes.add(frame.getOrderChannel());
            } finally {
                frame.release();
            }
        }
    }

    /**
     * Reads one game frame and verifies its original packet type as well as its FIFO lane.
     *
     * @param server outgoing transport fixture
     * @param lane expected ordering channel
     * @param type expected original Minecraft packet ID
     */
    private static void assertOutboundPayload(
            final EmbeddedChannel server, final int lane, final int type) {
        FrameData frame = server.readOutbound();
        assertNotNull(frame);
        var data = frame.createData();
        try {
            assertEquals(lane, frame.getOrderChannel());
            assertEquals(0xfd, data.readUnsignedByte());
            assertEquals(type, data.readUnsignedByte());
        } finally {
            data.release();
            frame.release();
        }
    }

    /** A reset invalidates the previous world's marker even after a successor starts. */
    @Test
    void serverPromotionRejectsThePreviousWorldsMarker() {
        var receipts = new Receipts();
        var codec = new RakNetSimpleMultiChannelCodec(0xfd, true);
        codec.addHandler((bytes, quiet) -> bytes.getUnsignedByte(bytes.readerIndex()));
        var server = new EmbeddedChannel(receipts, new BundleDelivery(), codec);
        try {
            server.writeOutbound(RakNetSimpleMultiChannelCodec.SIGNAL_START_MULTICHANNEL);
            assertOutboundLane(server, Constants.RAKNET_PING_PACKET_ID, 7);
            var oldMarker = receipts.pending.removeFirst();
            server.writeOutbound(SynchronizationLayer.SYNC_REQUEST_OBJECT);
            server.writeOutbound(RakNetSimpleMultiChannelCodec.SIGNAL_START_MULTICHANNEL);
            assertOutboundLane(server, Constants.RAKNET_PING_PACKET_ID, 7);
            var currentMarker = receipts.pending.removeFirst();
            oldMarker.setSuccess();

            var original = server.newPromise();
            var marked = new PlayLivenessWrite(server.pipeline().context(codec), original);
            assertFalse(server.writeAndFlush(Unpooled.buffer(1).writeByte(4), marked).isDone());
            assertNull(server.readOutbound());
            assertFalse(original.isDone());

            currentMarker.setSuccess();
            FrameData control = server.readOutbound();
            assertNotNull(control);
            try {
                assertEquals(FramedPacket.Reliability.RELIABLE, control.getReliability());
            } finally {
                control.release();
            }
            receipts.pending.removeFirst().setSuccess();
            assertTrue(original.isSuccess());
            send(server, 7);
            assertOutboundLane(server, 0xfd, 7);
            receipts.pending.removeFirst().setSuccess();
        } finally {
            server.finishAndReleaseAll();
        }
    }

    /**
     * A reset drains retained packets using their old protocol route before sending new traffic.
     */
    @Test
    void serverPromotionFlushesOnWorldReset() {
        var receipts = new Receipts();
        var codec = new RakNetSimpleMultiChannelCodec(0xfd, true);
        codec.addHandler((bytes, quiet) -> bytes.getUnsignedByte(bytes.readerIndex()));
        var server = new EmbeddedChannel(receipts, new BundleDelivery(), codec);
        try {
            server.writeOutbound(RakNetSimpleMultiChannelCodec.SIGNAL_START_MULTICHANNEL);
            assertOutboundLane(server, Constants.RAKNET_PING_PACKET_ID, 7);
            var oldMarker = receipts.pending.removeFirst();
            send(server, 7);
            assertNull(server.readOutbound());
            server.writeOutbound(SynchronizationLayer.SYNC_REQUEST_OBJECT);
            send(server, 2);
            assertOutboundPayload(server, 0, 7);
            assertOutboundPayload(server, 0, 2);
            oldMarker.setSuccess();
            send(server, 7);
            assertOutboundPayload(server, 0, 7);
            receipts.pending.forEach(ChannelPromise::setSuccess);
        } finally {
            server.finishAndReleaseAll();
        }
    }

    /** Removal releases retained packets and a late acknowledgement cannot revive the drain. */
    @Test
    void serverPromotionReleasesHeldPayloadOnRemoval() {
        var receipts = new Receipts();
        var codec = new RakNetSimpleMultiChannelCodec(0xfd, true);
        var server = new EmbeddedChannel(receipts, new BundleDelivery(), codec);
        codec.addHandler((bytes, quiet) -> bytes.getUnsignedByte(bytes.readerIndex()));
        try {
            server.writeOutbound(RakNetSimpleMultiChannelCodec.SIGNAL_START_MULTICHANNEL);
            assertOutboundLane(server, Constants.RAKNET_PING_PACKET_ID, 7);
            var marker = receipts.pending.removeFirst();
            var payload = Unpooled.buffer(1).writeByte(7);
            var delivery = server.writeAndFlush(payload);
            assertNull(server.readOutbound());
            assertEquals(1, payload.refCnt());
            server.pipeline().remove(codec);
            marker.setSuccess();
            assertEquals(0, payload.refCnt());
            assertTrue(delivery.isDone());
            assertFalse(delivery.isSuccess());
            assertNull(server.readOutbound());
        } finally {
            server.finishAndReleaseAll();
        }
    }

    /** Bypassing the mixed bundle for marked liveness must not release ordinary successors. */
    @Test
    void serverPlayLivenessBypassesGameplayFence() {
        var receipts = new Receipts();
        var codec = new RakNetSimpleMultiChannelCodec(0xfd, true);
        codec.addHandler((bytes, quiet) -> {
            int id = bytes.getUnsignedByte(bytes.readerIndex());
            return id == 0 ? Integer.MIN_VALUE : id;
        });
        var server = new EmbeddedChannel(receipts, new BundleDelivery(), codec);
        server.attr(BundleWire.PEER).set(true);
        try {
            server.writeOutbound(RakNetSimpleMultiChannelCodec.SIGNAL_START_MULTICHANNEL);
            assertOutboundLane(server, Constants.RAKNET_PING_PACKET_ID, 7);
            receipts.pending.removeFirst().setSuccess();
            send(server, 0, 2, 7, 0, 3);
            assertOutboundLane(server, BundleWire.MIXED, 2);
            assertNull(server.readOutbound());

            final var original = server.newPromise();
            final var marked = new PlayLivenessWrite(server.pipeline().context(codec), original);
            assertFalse(server.writeAndFlush(Unpooled.buffer(1).writeByte(4), marked).isDone());
            FrameData control = server.readOutbound();
            assertNotNull(control);
            try {
                assertEquals(0xfd, control.getPacketId());
                assertEquals(FramedPacket.Reliability.RELIABLE, control.getReliability());
            } finally {
                control.release();
            }
            receipts.pending.removeLast().setSuccess();
            assertTrue(original.isSuccess());
            assertNull(server.readOutbound());

            receipts.pending.removeFirst().setSuccess();
            assertOutboundLane(server, 0xfd, 3);
            receipts.pending.removeFirst().setSuccess();
        } finally {
            server.finishAndReleaseAll();
        }
    }

    /**
     * Reads and releases one transport frame while checking its wire identifier and order lane.
     *
     * @param server outgoing transport fixture
     * @param id expected frame identifier
     * @param lane expected ordering channel
     */
    private static void assertOutboundLane(
            final EmbeddedChannel server, final int id, final int lane) {
        FrameData frame = server.readOutbound();
        assertNotNull(frame);
        try {
            assertEquals(id, frame.getPacketId());
            assertEquals(lane, frame.getOrderChannel());
        } finally {
            frame.release();
        }
    }

    /**
     * Separates transport delivery from acknowledgement so the fixture controls each dependency.
     */
    private static final class Receipts extends ChannelOutboundHandlerAdapter {
        /** Original write acknowledgements outstanding on the simulated link. */
        private final java.util.Deque<ChannelPromise> pending = new ArrayDeque<>();

        /**
         * Forwards the actual frame while retaining its independent acknowledgement.
         *
         * @param ctx outbound fixture transport
         * @param msg owned production frame
         * @param promise acknowledgement released by the test after delivery
         */
        @Override
        public void write(
                final ChannelHandlerContext ctx, final Object msg, final ChannelPromise promise) {
            pending.addLast(promise);
            ctx.write(msg).addListener(network.ycc.raknet.RakNet.INTERNAL_WRITE_LISTENER);
        }
    }
}
