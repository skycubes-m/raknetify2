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

import com.google.errorprone.annotations.Keep;

import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.util.NetUtil;

import org.junit.jupiter.api.Test;

import java.net.BindException;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.net.SocketException;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

/**
 * Uses real loopback sockets to verify listener ownership after normal and failed plugin startup.
 */
class SpigotListenersTest {
    /** Accepts absent configuration and both valid socket-range boundaries. */
    @Test
    void parsesOptionalPortAndValidBoundaries() {
        assertEquals(0, SpigotListeners.parsePortOverride(null));
        for (int port : new int[] {1, 25570, 65535}) {
            assertEquals(port, SpigotListeners.parsePortOverride(Integer.toString(port)));
        }
    }

    /** Rejects malformed or unusable explicit values instead of binding an unintended UDP port. */
    @Test
    void rejectsInvalidExplicitPorts() {
        for (String value : List.of("", "udp", "0", "-1", "65536", "2147483648", " 25570 ")) {
            assertThrows(
                    IllegalArgumentException.class, () -> SpigotListeners.parsePortOverride(value));
        }
    }

    /**
     * An override retains the native address and TCP socket while leaving the old UDP port alone.
     *
     * @throws Exception if loopback sockets or the synthetic native metadata cannot be created
     */
    @Test
    void overrideBindsSeparateUdpAndReleasesItOnClose() throws Exception {
        NioEventLoopGroup group = new NioEventLoopGroup(1);
        try (PortPair ports = reservePortPair(group);
                DatagramSocket reservation =
                        new DatagramSocket(new InetSocketAddress(NetUtil.LOCALHOST4, 0))) {
            int udpPort = reservation.getLocalPort();
            InetSocketAddress expected = new InetSocketAddress(NetUtil.LOCALHOST4, udpPort);
            SpigotListeners listeners =
                    new SpigotListeners(new ServerAccess(new CraftFacade(ports.tcp())), udpPort);
            try {
                reservation.close();
                listeners.bind().get(5, TimeUnit.SECONDS);
                assertEquals(List.of(expected), listeners.localAddresses());
                assertTrue(ports.tcp().channel().isActive());
                assertFalse(ports.udp().isClosed());
                try (DatagramSocket duplicate = new DatagramSocket(null)) {
                    assertThrows(BindException.class, () -> duplicate.bind(expected));
                }
            } finally {
                closeAndWait(listeners);
            }
            assertTrue(ports.tcp().channel().isActive());
            try (DatagramSocket replacement = new DatagramSocket(expected)) {
                assertEquals(udpPort, replacement.getLocalPort());
            }
        } finally {
            group.shutdownGracefully(0, 5, TimeUnit.SECONDS).sync();
        }
    }

    /**
     * A busy override fails without falling back to the TCP port or closing another service.
     *
     * @throws Exception if the fixture cannot reserve its independent sockets
     */
    @Test
    void overrideConflictPreservesTcpAndExistingUdpServices() throws Exception {
        NioEventLoopGroup group = new NioEventLoopGroup(1);
        try (PortPair ports = reservePortPair(group);
                DatagramSocket occupied =
                        new DatagramSocket(new InetSocketAddress(NetUtil.LOCALHOST4, 0))) {
            SpigotListeners listeners =
                    new SpigotListeners(
                            new ServerAccess(new CraftFacade(ports.tcp())),
                            occupied.getLocalPort());
            try {
                assertThrows(
                        ExecutionException.class, () -> listeners.bind().get(5, TimeUnit.SECONDS));
            } finally {
                closeAndWait(listeners);
            }
            assertTrue(ports.tcp().channel().isActive());
            assertFalse(ports.udp().isClosed());
            assertFalse(occupied.isClosed());
        } finally {
            group.shutdownGracefully(0, 5, TimeUnit.SECONDS).sync();
        }
    }

    /**
     * Plugin disable releases UDP for a subsequent listener while retaining the native TCP channel.
     *
     * @throws Exception if the fixture cannot bind its disposable loopback sockets
     */
    @Test
    void disableReleasesUdpAndPreservesTcp() throws Exception {
        NioEventLoopGroup group = new NioEventLoopGroup(1);
        try (PortPair ports = reservePortPair(group)) {
            ChannelFuture tcp = ports.tcp();
            SpigotListeners listeners = new SpigotListeners(new ServerAccess(new CraftFacade(tcp)));
            try {
                ports.udp().close();
                listeners.bind().get(5, TimeUnit.SECONDS);
                assertTrue(tcp.channel().isActive());
                assertTimeout(Duration.ofSeconds(3), listeners::close);
                listeners.termination().get(5, TimeUnit.SECONDS);
                assertTrue(tcp.channel().isActive());
                try (DatagramSocket replacement = new DatagramSocket(null)) {
                    replacement.bind(tcp.channel().localAddress());
                    assertEquals(ports.udpPort(), replacement.getLocalPort());
                }
            } finally {
                closeAndWait(listeners);
            }
        } finally {
            group.shutdownGracefully(0, 5, TimeUnit.SECONDS).sync();
        }
    }

    /**
     * A conflicting UDP service stays bound and native TCP remains usable after partial startup
     * cleanup.
     *
     * @throws Exception if the fixture cannot bind its disposable loopback sockets
     */
    @Test
    void bindFailureDoesNotCloseAnotherServicesSocket() throws Exception {
        NioEventLoopGroup group = new NioEventLoopGroup(1);
        try (PortPair ports = reservePortPair(group)) {
            ChannelFuture tcp = ports.tcp();
            SpigotListeners listeners = new SpigotListeners(new ServerAccess(new CraftFacade(tcp)));
            try {
                assertThrows(
                        ExecutionException.class, () -> listeners.bind().get(5, TimeUnit.SECONDS));
                closeAndWait(listeners);
                assertTrue(tcp.channel().isActive());
                assertFalse(ports.udp().isClosed());
            } finally {
                closeAndWait(listeners);
            }
        } finally {
            group.shutdownGracefully(0, 5, TimeUnit.SECONDS).sync();
        }
    }

    /**
     * Closing without waiting for a bind result releases the socket and both loops.
     *
     * @throws Exception if the loopback fixture or cleanup fails
     */
    @Test
    void closingDuringStartupReleasesUdp() throws Exception {
        NioEventLoopGroup group = new NioEventLoopGroup(1);
        try (PortPair ports = reservePortPair(group)) {
            SpigotListeners listeners =
                    new SpigotListeners(new ServerAccess(new CraftFacade(ports.tcp())));
            ports.udp().close();
            var bind = listeners.bind();
            closeAndWait(listeners);
            assertTrue(bind.isDone());
            assertTrue(ports.tcp().channel().isActive());
            try (DatagramSocket probe = new DatagramSocket(null)) {
                probe.bind(ports.tcp().channel().localAddress());
                assertEquals(ports.udpPort(), probe.getLocalPort());
            }
        } finally {
            group.shutdownGracefully(0, 5, TimeUnit.SECONDS).sync();
        }
    }

    /**
     * Awaits asynchronous cleanup on the test thread, never the server thread.
     *
     * @param listeners plugin-owned listener group
     * @throws Exception if shutdown failed or exceeded its test budget
     */
    private static void closeAndWait(final SpigotListeners listeners) throws Exception {
        listeners.close();
        listeners.termination().get(5, TimeUnit.SECONDS);
    }

    /**
     * Reserves both protocols instead of assuming an ephemeral TCP port is also free for UDP.
     * Independent retry candidates avoid walking consecutive ports in a protocol-specific exclusion
     * range.
     *
     * @param group fixture-owned Netty event loop
     * @return simultaneously bound loopback sockets owned by the caller
     * @throws SocketException if UDP cannot allocate an ephemeral loopback port
     * @throws IllegalStateException if no pair can be reserved or TCP fails for another reason
     */
    private static PortPair reservePortPair(final NioEventLoopGroup group) throws SocketException {
        for (int attempt = 0; attempt < 20; attempt++) {
            final int candidate =
                    attempt == 0 ? 0 : ThreadLocalRandom.current().nextInt(49152, 65536);
            final DatagramSocket udp;
            try {
                udp = new DatagramSocket(new InetSocketAddress(NetUtil.LOCALHOST4, candidate));
            } catch (BindException unavailable) {
                continue;
            }
            ChannelFuture tcp = tcpListener(group, udp.getLocalPort());
            tcp.awaitUninterruptibly();
            if (tcp.isSuccess()) {
                return new PortPair(tcp, udp, udp.getLocalPort());
            }
            udp.close();
            tcp.channel().close().syncUninterruptibly();
            if (!(tcp.cause() instanceof BindException)) {
                throw new IllegalStateException("Cannot reserve fixture TCP listener", tcp.cause());
            }
        }
        throw new IllegalStateException("Cannot reserve a loopback TCP/UDP port pair");
    }

    /**
     * Owns both protocols until the test deliberately hands the UDP reservation to the plugin.
     *
     * @param tcp bound native-style listener inspected by the plugin
     * @param udp reservation retained for the intentional bind-conflict test
     * @param udpPort reserved port retained after the UDP socket is closed
     */
    private record PortPair(ChannelFuture tcp, DatagramSocket udp, int udpPort)
            implements AutoCloseable {
        /** Releases both fixture sockets after successful assertions or an exception. */
        @Override
        public void close() {
            udp.close();
            tcp.channel().close().syncUninterruptibly();
        }
    }

    /**
     * Creates the same Netty acceptor structure inspected by production listener discovery.
     *
     * @param group fixture-owned I/O loop
     * @param port port whose UDP socket is already reserved by this fixture
     * @return pending bind future retaining the native TCP channel
     */
    private static ChannelFuture tcpListener(final NioEventLoopGroup group, final int port) {
        return new ServerBootstrap()
                .group(group)
                .channel(NioServerSocketChannel.class)
                .childHandler(new CloseAcceptedChannel())
                .bind(NetUtil.LOCALHOST4, port);
    }

    /** Closes incidental connections without constructing a Minecraft login session. */
    private static final class CloseAcceptedChannel extends ChannelInitializer<Channel> {
        /**
         * Releases an unexpected TCP child and reports any failure to close its socket.
         *
         * @param channel accepted fixture connection
         */
        @Override
        protected void initChannel(final Channel channel) {
            channel.close().addListener(ChannelFutureListener.FIRE_EXCEPTION_ON_FAILURE);
        }
    }

    /** Minimal CraftServer accessor contract around a fixture-owned native listener. */
    public static final class CraftFacade {
        /** Native facade retaining the fixture's actual TCP channel. */
        private final NativeFacade nativeServer;

        /**
         * Wraps the native listener metadata used for this test only.
         *
         * @param listener successfully bound TCP listener
         * @throws Exception if the synthetic login key cannot be generated
         */
        CraftFacade(final ChannelFuture listener) throws Exception {
            nativeServer = new NativeFacade(listener);
        }

        /**
         * Exposes the same public native-server accessor used on Spigot and Paper.
         *
         * @return fixture server with no players or worlds
         */
        public NativeFacade getServer() {
            return nativeServer;
        }
    }

    /**
     * Supplies only the verified server metadata needed before opening a companion UDP listener.
     */
    public static final class NativeFacade {
        /** Immutable fixture listener inventory. */
        private final ListenerFacade connection;

        /** Synthetic RSA key unrelated to any account or production server. */
        private final KeyPair key;

        /**
         * Builds a server metadata facade around one real loopback listener.
         *
         * @param listener successfully bound fixture TCP listener
         * @throws Exception if RSA key generation is unavailable
         */
        NativeFacade(final ChannelFuture listener) throws Exception {
            connection = new ListenerFacade(listener);
            KeyPairGenerator generator = KeyPairGenerator.getInstance("RSA");
            generator.initialize(2048);
            key = generator.generateKeyPair();
        }

        /**
         * Identifies the tested native server version independently of Bukkit API version
         * formatting.
         *
         * @return supported Minecraft release
         */
        public String getServerVersion() {
            return "26.3";
        }

        /**
         * Supplies the same key ownership contract as the actual Minecraft server.
         *
         * @return synthetic login key
         */
        public KeyPair getKeyPair() {
            return key;
        }

        /**
         * Returns the object owning native listener futures.
         *
         * @return fixture listener inventory
         */
        public ListenerFacade getConnection() {
            return connection;
        }
    }

    /** Matches the native listener field layout while retaining real Netty channels. */
    public static final class ListenerFacade {
        /** Native TCP futures that must never be closed by UDP cleanup. */
        @Keep private final List<ChannelFuture> channels;

        /**
         * Keeps the bound listener available for reflective discovery.
         *
         * @param listener fixture TCP bind future
         */
        ListenerFacade(final ChannelFuture listener) {
            channels = List.of(listener);
        }
    }
}
