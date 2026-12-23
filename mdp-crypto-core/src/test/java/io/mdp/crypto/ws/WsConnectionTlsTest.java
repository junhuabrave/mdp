package io.mdp.crypto.ws;

import java.io.InputStream;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.cert.X509Certificate;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import javax.net.ssl.KeyManagerFactory;

import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.codec.http.HttpObjectAggregator;
import io.netty.handler.codec.http.HttpServerCodec;
import io.netty.handler.codec.http.websocketx.WebSocketServerProtocolHandler;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslContextBuilder;
import org.agrona.concurrent.OffsetEpochNanoClock;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** A trusted certificate is not enough: it must be for the host we meant to reach. */
@Timeout(60)
class WsConnectionTlsTest
{
    private static final char[] PASSWORD = "test-only".toCharArray();

    @TempDir
    Path tmp;

    @Test
    void connectsWhenTheCertificateIsForThisHost() throws Exception
    {
        final int[] result = connect("localhost", (opened, attempts) -> opened > 0);
        assertEquals(1, result[0]);
    }

    @Test
    void refusesATrustedCertificateForAnotherHost() throws Exception
    {
        final int[] result = connect("other.example", (opened, attempts) -> opened > 0 || attempts >= 3);
        assertEquals(0, result[0], "connected to a server that is not the host we asked for");
        assertTrue(result[1] >= 3, "it keeps retrying, as after any failed connection");
    }

    private interface Until
    {
        boolean done(int opened, int attempts);
    }

    /** Connects to a local server that holds a certificate for {@code certificateHost}; returns {opened, attempts}. */
    private int[] connect(final String certificateHost, final Until until) throws Exception
    {
        final KeyStore keys = selfSigned(certificateHost);
        final KeyManagerFactory keyManagers = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        keyManagers.init(keys, PASSWORD);
        final SslContext serverTls = SslContextBuilder.forServer(keyManagers).build();
        final AtomicInteger attempts = new AtomicInteger();
        final AtomicInteger opened = new AtomicInteger();
        final NioEventLoopGroup group = new NioEventLoopGroup(1);
        try
        {
            final Channel server = new ServerBootstrap().group(group).channel(NioServerSocketChannel.class)
                .childHandler(new ChannelInitializer<SocketChannel>()
                {
                    protected void initChannel(final SocketChannel ch)
                    {
                        attempts.incrementAndGet();
                        ch.pipeline().addLast(serverTls.newHandler(ch.alloc()), new HttpServerCodec(),
                            new HttpObjectAggregator(65536), new WebSocketServerProtocolHandler("/ws"));
                    }
                }).bind("localhost", 0).sync().channel();
            final int port = ((java.net.InetSocketAddress)server.localAddress()).getPort();
            final SslContext clientTls = WsConnection.verifyingHost(
                SslContextBuilder.forClient().trustManager((X509Certificate)keys.getCertificate("test")));
            try (WsConnection ws = new WsConnection("tls-test", URI.create("wss://localhost:" + port + "/ws"),
                new OffsetEpochNanoClock(), 1024 * 1024, 64 * 1024, 20, 50, 10_000, clientTls))
            {
                ws.start();
                await(() ->
                {
                    ws.poll((type, buffer, index, length) ->
                    {
                        if (type == WsConnection.MSG_OPEN)
                        {
                            opened.incrementAndGet();
                        }
                    }, 10);
                    return until.done(opened.get(), attempts.get());
                });
                return new int[]{ opened.get(), attempts.get() };
            }
        }
        finally
        {
            group.shutdownGracefully(0, 1, TimeUnit.SECONDS).sync();
        }
    }

    private KeyStore selfSigned(final String host) throws Exception
    {
        final Path file = tmp.resolve("keys.p12");
        final Process keytool = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "keytool").toString(),
            "-genkeypair", "-alias", "test", "-keyalg", "EC", "-groupname", "secp256r1", "-dname", "CN=" + host,
            "-ext", "SAN=dns:" + host, "-validity", "2", "-storetype", "PKCS12", "-keystore", file.toString(),
            "-storepass", new String(PASSWORD)).redirectErrorStream(true).start();
        final String output = new String(keytool.getInputStream().readAllBytes());
        assertEquals(0, keytool.waitFor(), output);
        final KeyStore keys = KeyStore.getInstance("PKCS12");
        try (InputStream in = Files.newInputStream(file))
        {
            keys.load(in, PASSWORD);
        }
        return keys;
    }

    private static void await(final BooleanSupplier condition) throws InterruptedException
    {
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (!condition.getAsBoolean())
        {
            assertTrue(System.nanoTime() < deadline, "timed out");
            Thread.sleep(5);
        }
    }
}
