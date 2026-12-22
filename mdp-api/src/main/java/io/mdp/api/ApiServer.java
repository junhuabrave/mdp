package io.mdp.api;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;

import io.aeron.Aeron;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.WriteBufferWaterMark;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.codec.http.HttpObjectAggregator;
import io.netty.handler.codec.http.HttpServerCodec;
import io.netty.handler.codec.http.websocketx.WebSocketFrameAggregator;
import io.netty.handler.codec.http.websocketx.WebSocketServerProtocolConfig;
import io.netty.handler.codec.http.websocketx.WebSocketServerProtocolHandler;
import io.netty.handler.timeout.IdleStateHandler;
import org.agrona.CloseHelper;
import org.agrona.concurrent.AgentRunner;
import org.agrona.concurrent.BackoffIdleStrategy;

/**
 * The market data API: normalized streams in (Aeron), client subscriptions out (JSON over WebSocket).
 * It shares nothing with the feeds but the stream contract. It keeps no state worth saving, so restarting it
 * means rejoining the streams and letting clients subscribe again.
 */
public final class ApiServer implements AutoCloseable
{
    public static final String PATH = "/v1/stream";
    private static final System.Logger LOG = System.getLogger("mdp.api");
    private static final int MAX_REQUEST_BYTES = 64 * 1024;

    private final List<AutoCloseable> closeables = new ArrayList<>();
    private final CountDownLatch terminated = new CountDownLatch(1);
    private final AtomicInteger connections = new AtomicInteger();
    private Channel serverChannel;

    private ApiServer()
    {
    }

    public static ApiServer start(final ApiConfig config) throws IOException
    {
        final ApiServer server = new ApiServer();
        try
        {
            server.run(config);
            return server;
        }
        catch (final IOException | RuntimeException ex)
        {
            server.close();
            throw ex;
        }
    }

    private void run(final ApiConfig config) throws IOException
    {
        // must match mdp.book.depth at the feeds: books are addressed by level
        final int depth = config.getInt("api.book.depth", 10);
        final InstrumentDirectory directory = InstrumentDirectory.load(config.requirePath("api.instruments.file"), depth);
        final Entitlements entitlements = Entitlements.load(config.requirePath("api.entitlements.file"));

        final Aeron.Context context = new Aeron.Context()
            .errorHandler((t) -> LOG.log(System.Logger.Level.ERROR, "Aeron error", t));
        context.driverTimeoutMs(config.getInt("api.aeron.driverTimeoutMillis", 10_000));
        final String aeronDir = config.get("api.aeron.dir", null);
        if (null != aeronDir)
        {
            context.aeronDirectoryName(aeronDir);
        }
        final Aeron aeron = Aeron.connect(context);
        closeables.add(aeron);

        final ApiMetrics metrics = new ApiMetrics(aeron);
        final Shard shard = new Shard(aeron, directory, metrics, depth,
            config.getInt("api.client.maxSubscriptions", 500),
            config.getInt("api.client.slowTimeoutMillis", 10_000));
        addFeeds(config, aeron, directory, metrics, shard, depth);

        final AgentRunner runner = new AgentRunner(new BackoffIdleStrategy(),
            (t) -> LOG.log(System.Logger.Level.ERROR, "shard error", t), null, shard);
        final Thread shardThread = new Thread(() ->
        {
            try
            {
                runner.run();
            }
            finally
            {
                terminated.countDown();
            }
        }, shard.roleName());
        final NioEventLoopGroup acceptor = new NioEventLoopGroup(1);
        final NioEventLoopGroup io = new NioEventLoopGroup(config.getInt("api.io.threads", 2));
        // closed in reverse order: the shard says goodbye to clients before the network threads stop
        closeables.add(() -> shutdown(acceptor, io));
        shardThread.start();
        closeables.add(runner);
        listen(config, shard, entitlements, acceptor, io);
    }

    private void addFeeds(
        final ApiConfig config,
        final Aeron aeron,
        final InstrumentDirectory directory,
        final ApiMetrics metrics,
        final Shard shard,
        final int depth)
    {
        final List<String> venues = List.of(config.require("api.venues").split("\\s*,\\s*"));
        for (final Instrument i : directory.all())
        {
            if (!venues.contains(i.venue))
            {
                throw new IllegalArgumentException(i.symbol + " is at venue " + i.venue + ", which is not in api.venues");
            }
        }
        for (final String venue : venues)
        {
            final String prefix = "api.venue." + venue + ".";
            // Untethered: if this process falls behind, Aeron drops it, and the feed never waits (design §3.4).
            final String channel = config.get(prefix + "channel", "aeron:ipc?tether=false");
            shard.addFeed(new VenueFeed(venue, config.requireInt(prefix + "venueId"),
                aeron.addSubscription(channel, config.requireInt(prefix + "streamId")),
                aeron.addSubscription(config.get(prefix + "snapshot.channel", channel),
                    config.requireInt(prefix + "snapshot.streamId")),
                directory, shard, metrics, depth, config.getInt("api.recoveryBufferBytes", 64 * 1024 * 1024)));
        }
    }

    private void listen(
        final ApiConfig config,
        final Shard shard,
        final Entitlements entitlements,
        final NioEventLoopGroup acceptor,
        final NioEventLoopGroup io)
    {
        final int maxClients = config.getInt("api.maxClients", 1000);
        final int queueBytes = config.getInt("api.client.queueBytes", 256 * 1024);
        final ServerBootstrap bootstrap = new ServerBootstrap()
            .group(acceptor, io)
            .channel(NioServerSocketChannel.class)
            .childOption(ChannelOption.TCP_NODELAY, true)
            .childOption(ChannelOption.WRITE_BUFFER_WATER_MARK, new WriteBufferWaterMark(queueBytes / 4, queueBytes))
            .childHandler(new ChannelInitializer<SocketChannel>()
            {
                protected void initChannel(final SocketChannel channel)
                {
                    channel.closeFuture().addListener((f) -> connections.decrementAndGet());
                    if (connections.incrementAndGet() > maxClients)
                    {
                        channel.close();
                        return;
                    }
                    channel.pipeline()
                        .addLast(new IdleStateHandler(60, 20, 0))
                        .addLast(new HttpServerCodec())
                        .addLast(new HttpObjectAggregator(MAX_REQUEST_BYTES))
                        .addLast(new WebSocketServerProtocolHandler(WebSocketServerProtocolConfig.newBuilder()
                            .websocketPath(PATH)
                            .maxFramePayloadLength(MAX_REQUEST_BYTES)
                            // By default close() first sends a close frame and waits for it to go out, which
                            // for a stuck client is never. We send our own where the client should get one.
                            .sendCloseFrame(null)
                            .build()))
                        .addLast(new WebSocketFrameAggregator(MAX_REQUEST_BYTES))
                        .addLast(new ClientHandler(shard, entitlements));
                }
            });
        serverChannel = bootstrap.bind(new InetSocketAddress(
            config.get("api.host", "127.0.0.1"), config.getInt("api.port", 8090))).syncUninterruptibly().channel();
        LOG.log(System.Logger.Level.INFO, "API listening on " + serverChannel.localAddress() + PATH);
    }

    private void shutdown(final NioEventLoopGroup acceptor, final NioEventLoopGroup io)
    {
        // the network threads must outlive the goodbyes: see ClientHandler.sayGoodbye
        final long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(ClientHandler.CLOSE_TIMEOUT_MILLIS);
        while (connections.get() > 0 && System.nanoTime() < deadline)
        {
            LockSupport.parkNanos(1_000_000);
        }
        acceptor.shutdownGracefully(0, 2, TimeUnit.SECONDS);
        io.shutdownGracefully(100, 2000, TimeUnit.MILLISECONDS).awaitUninterruptibly(3, TimeUnit.SECONDS);
    }

    public int port()
    {
        return ((InetSocketAddress)serverChannel.localAddress()).getPort();
    }

    /** Returns when the server stops, whether closed or because the media driver went away. */
    public void awaitTermination() throws InterruptedException
    {
        terminated.await();
    }

    public void close()
    {
        if (null != serverChannel)
        {
            serverChannel.close().awaitUninterruptibly(1, TimeUnit.SECONDS);
        }
        for (int i = closeables.size() - 1; i >= 0; i--)
        {
            CloseHelper.quietClose(closeables.get(i));
        }
        closeables.clear();
        terminated.countDown();
    }
}
