package io.mdp.binance;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

import io.netty.bootstrap.ServerBootstrap;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.channel.group.ChannelGroup;
import io.netty.channel.group.DefaultChannelGroup;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.codec.http.DefaultFullHttpResponse;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.FullHttpResponse;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpObjectAggregator;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpServerCodec;
import io.netty.handler.codec.http.HttpVersion;
import io.netty.handler.codec.http.QueryStringDecoder;
import io.netty.handler.codec.http.websocketx.TextWebSocketFrame;
import io.netty.handler.codec.http.websocketx.WebSocketServerProtocolConfig;
import io.netty.handler.codec.http.websocketx.WebSocketServerProtocolHandler;
import io.netty.util.concurrent.GlobalEventExecutor;

/**
 * A local stand-in for Binance spot market data (design §5.7): a WebSocket combined stream at
 * {@code /stream} and {@code GET /api/v3/depth}. It keeps a real book per symbol, so tests can compare
 * the handler's books with the venue's, and it can script each failure case: a dropped diff (update-id
 * gap), a stale snapshot, held snapshot responses, HTTP 429/418, and disconnects.
 * <p>
 * Prices and sizes are mantissas at exponent -8, the precision Binance prints. Thread safe.
 */
public final class FakeBinanceVenue implements AutoCloseable
{
    public record DepthRequest(String symbol, int limit, long timeNs)
    {
    }

    public record Response(int status, String body, Map<String, String> headers)
    {
        public static Response status(final int status, final int retryAfterSeconds)
        {
            return new Response(status, "{\"code\":-1003,\"msg\":\"Too many requests.\"}",
                Map.of("Retry-After", String.valueOf(retryAfterSeconds)));
        }
    }

    private static final class Book
    {
        final TreeMap<Long, Long> bids = new TreeMap<>(Collections.reverseOrder());
        final TreeMap<Long, Long> asks = new TreeMap<>();
        long lastId = 1000;
        boolean dropNext;
        String frozenSnapshot;
    }

    private final Object lock = new Object();
    private final Map<String, Book> books = new ConcurrentHashMap<>();
    private final ConcurrentLinkedDeque<Function<DepthRequest, Response>> scripted = new ConcurrentLinkedDeque<>();
    private final List<DepthRequest> depthRequests = Collections.synchronizedList(new ArrayList<>());
    private final List<Runnable> held = new ArrayList<>();
    private final ChannelGroup clients = new DefaultChannelGroup(GlobalEventExecutor.INSTANCE);
    private final AtomicInteger connects = new AtomicInteger();
    private final Random random = new Random(7);
    private final NioEventLoopGroup group = new NioEventLoopGroup(2);
    private final Channel server;
    private volatile boolean holdSnapshots;

    public FakeBinanceVenue(final String... symbols)
    {
        for (final String s : symbols)
        {
            books.put(s, new Book());
        }
        server = new ServerBootstrap()
            .group(group)
            .channel(NioServerSocketChannel.class)
            .childHandler(new ChannelInitializer<SocketChannel>()
            {
                protected void initChannel(final SocketChannel ch)
                {
                    ch.pipeline().addLast(new HttpServerCodec());
                    ch.pipeline().addLast(new HttpObjectAggregator(64 * 1024));
                    ch.pipeline().addLast(new WebSocketServerProtocolHandler(WebSocketServerProtocolConfig.newBuilder()
                        .websocketPath("/stream").checkStartsWith(true).build()));
                    ch.pipeline().addLast(new Handler());
                }
            })
            .bind("127.0.0.1", 0).syncUninterruptibly().channel();
    }

    public int port()
    {
        return ((java.net.InetSocketAddress)server.localAddress()).getPort();
    }

    public String wsUrl()
    {
        return "ws://127.0.0.1:" + port();
    }

    public String restUrl()
    {
        return "http://127.0.0.1:" + port();
    }

    // ------------------------------------------------------------------ book and stream

    /** Fills a symbol's book with {@code levels} levels per side around {@code mid}, {@code tick} apart. */
    public void seed(final String symbol, final long mid, final long tick, final int levels)
    {
        synchronized (lock)
        {
            final Book b = books.get(symbol);
            for (int i = 1; i <= levels; i++)
            {
                b.bids.put(mid - i * tick, 100_000_000L + random.nextInt(1_000_000_000));
                b.asks.put(mid + i * tick, 100_000_000L + random.nextInt(1_000_000_000));
            }
        }
    }

    /**
     * Applies one diff event (absolute sizes, 0 deletes) and streams it. The event consumes 1 to 3 update
     * ids, as one Binance event can cover several book updates.
     */
    public void update(final String symbol, final long[][] bids, final long[][] asks)
    {
        synchronized (lock)
        {
            final Book b = books.get(symbol);
            for (final long[] l : bids)
            {
                apply(b.bids, l[0], l[1]);
            }
            for (final long[] l : asks)
            {
                apply(b.asks, l[0], l[1]);
            }
            final long first = b.lastId + 1;
            b.lastId += 1 + random.nextInt(3);
            if (b.dropNext)
            {
                b.dropNext = false;
                return;
            }
            final String data = "{\"e\":\"depthUpdate\",\"E\":" + System.currentTimeMillis() + ",\"s\":\"" + symbol +
                "\",\"U\":" + first + ",\"u\":" + b.lastId + ",\"b\":" + levels(bids) + ",\"a\":" + levels(asks) + "}";
            broadcast(symbol.toLowerCase() + "@depth@100ms", data);
        }
    }

    /** A random diff of 1 to 4 levels within {@code range} ticks of {@code mid}; a third of them are deletes. */
    public void randomUpdate(final String symbol, final long mid, final long tick, final int range)
    {
        final List<long[]> bids = new ArrayList<>();
        final List<long[]> asks = new ArrayList<>();
        final int n = 1 + random.nextInt(4);
        for (int i = 0; i < n; i++)
        {
            final long size = random.nextInt(3) == 0 ? 0 : 1 + random.nextInt(2_000_000_000);
            final long offset = (1 + random.nextInt(range)) * tick;
            if (random.nextBoolean())
            {
                bids.add(new long[]{ mid - offset, size });
            }
            else
            {
                asks.add(new long[]{ mid + offset, size });
            }
        }
        update(symbol, bids.toArray(new long[0][]), asks.toArray(new long[0][]));
    }

    public void trade(final String symbol, final long tradeId, final long price, final long qty, final boolean buyerMaker)
    {
        synchronized (lock)
        {
            final long now = System.currentTimeMillis();
            broadcast(symbol.toLowerCase() + "@trade", "{\"e\":\"trade\",\"E\":" + now + ",\"s\":\"" + symbol +
                "\",\"t\":" + tradeId + ",\"p\":\"" + decimal(price) + "\",\"q\":\"" + decimal(qty) + "\",\"T\":" + now +
                ",\"m\":" + buyerMaker + ",\"M\":true}");
        }
    }

    /** The next diff for this symbol is applied to the book but never sent: an update-id gap. */
    public void dropNextUpdate(final String symbol)
    {
        synchronized (lock)
        {
            books.get(symbol).dropNext = true;
        }
    }

    /** Captures the current snapshot and serves it to the next depth request for this symbol (stale). */
    public void freezeSnapshot(final String symbol)
    {
        synchronized (lock)
        {
            final Book b = books.get(symbol);
            b.frozenSnapshot = snapshotJson(b, 5000);
        }
    }

    /** Top {@code n} levels of one side, best first, as {@code [price, size]}. */
    public List<long[]> top(final String symbol, final boolean bid, final int n)
    {
        synchronized (lock)
        {
            final Book b = books.get(symbol);
            final List<long[]> out = new ArrayList<>();
            for (final Map.Entry<Long, Long> e : (bid ? b.bids : b.asks).entrySet())
            {
                if (out.size() == n)
                {
                    break;
                }
                out.add(new long[]{ e.getKey(), e.getValue() });
            }
            return out;
        }
    }

    // ------------------------------------------------------------------ failure scripting

    /** The next depth request is answered by {@code response} instead of the book. */
    public void scriptNext(final Function<DepthRequest, Response> response)
    {
        scripted.add(response);
    }

    /** While true, depth requests get no answer until {@link #releaseSnapshots()}. */
    public void holdSnapshots(final boolean hold)
    {
        holdSnapshots = hold;
    }

    public void releaseSnapshots()
    {
        final List<Runnable> toRun;
        synchronized (held)
        {
            holdSnapshots = false;
            toRun = new ArrayList<>(held);
            held.clear();
        }
        toRun.forEach(Runnable::run);
    }

    public void disconnectAll()
    {
        clients.close().syncUninterruptibly();
    }

    public List<DepthRequest> depthRequests()
    {
        synchronized (depthRequests)
        {
            return new ArrayList<>(depthRequests);
        }
    }

    public int connects()
    {
        return connects.get();
    }

    public int connectedClients()
    {
        return clients.size();
    }

    public void close()
    {
        clients.close().awaitUninterruptibly();
        server.close().awaitUninterruptibly();
        group.shutdownGracefully(0, 1, java.util.concurrent.TimeUnit.SECONDS).awaitUninterruptibly();
    }

    // ------------------------------------------------------------------ internals

    private void broadcast(final String stream, final String data)
    {
        clients.writeAndFlush(new TextWebSocketFrame("{\"stream\":\"" + stream + "\",\"data\":" + data + "}"));
    }

    private static void apply(final NavigableMap<Long, Long> side, final long price, final long size)
    {
        if (size == 0)
        {
            side.remove(price);
        }
        else
        {
            side.put(price, size);
        }
    }

    private static String levels(final long[][] levels)
    {
        final StringBuilder sb = new StringBuilder("[");
        for (final long[] l : levels)
        {
            sb.append(sb.length() > 1 ? "," : "").append("[\"").append(decimal(l[0])).append("\",\"")
                .append(decimal(l[1])).append("\"]");
        }
        return sb.append(']').toString();
    }

    static String decimal(final long mantissa)
    {
        return String.format("%d.%08d", mantissa / 100_000_000L, mantissa % 100_000_000L);
    }

    private static String snapshotJson(final Book b, final int limit)
    {
        return "{\"lastUpdateId\":" + b.lastId + ",\"bids\":" + side(b.bids, limit) + ",\"asks\":" + side(b.asks, limit) + "}";
    }

    private static String side(final NavigableMap<Long, Long> side, final int limit)
    {
        final List<long[]> levels = new ArrayList<>();
        for (final Map.Entry<Long, Long> e : side.entrySet())
        {
            if (levels.size() == limit)
            {
                break;
            }
            levels.add(new long[]{ e.getKey(), e.getValue() });
        }
        return levels(levels.toArray(new long[0][]));
    }

    private Response depth(final DepthRequest request)
    {
        final Function<DepthRequest, Response> script = scripted.poll();
        if (null != script)
        {
            return script.apply(request);
        }
        synchronized (lock)
        {
            final Book b = books.get(request.symbol());
            if (null == b)
            {
                return new Response(400, "{\"code\":-1121,\"msg\":\"Invalid symbol.\"}", Map.of());
            }
            if (null != b.frozenSnapshot)
            {
                final String frozen = b.frozenSnapshot;
                b.frozenSnapshot = null;
                return new Response(200, frozen, Map.of());
            }
            return new Response(200, snapshotJson(b, request.limit()), Map.of());
        }
    }

    private final class Handler extends SimpleChannelInboundHandler<FullHttpRequest>
    {
        private final Set<Channel> seen = new HashSet<>();

        protected void channelRead0(final ChannelHandlerContext ctx, final FullHttpRequest request)
        {
            final QueryStringDecoder q = new QueryStringDecoder(request.uri());
            if (!"/api/v3/depth".equals(q.path()))
            {
                send(ctx, new Response(404, "{}", Map.of()));
                return;
            }
            final String symbol = q.parameters().getOrDefault("symbol", List.of("")).get(0);
            final int limit = Integer.parseInt(q.parameters().getOrDefault("limit", List.of("100")).get(0));
            final DepthRequest dr = new DepthRequest(symbol, limit, System.nanoTime());
            depthRequests.add(dr);
            synchronized (held)
            {
                if (holdSnapshots)
                {
                    held.add(() -> send(ctx, depth(dr)));
                    return;
                }
            }
            send(ctx, depth(dr));
        }

        public void userEventTriggered(final ChannelHandlerContext ctx, final Object evt) throws Exception
        {
            if (evt instanceof WebSocketServerProtocolHandler.HandshakeComplete && seen.add(ctx.channel()))
            {
                connects.incrementAndGet();
                clients.add(ctx.channel());
            }
            super.userEventTriggered(ctx, evt);
        }

        private void send(final ChannelHandlerContext ctx, final Response r)
        {
            final FullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1,
                HttpResponseStatus.valueOf(r.status()), Unpooled.copiedBuffer(r.body(), StandardCharsets.US_ASCII));
            response.headers().set(HttpHeaderNames.CONTENT_TYPE, "application/json");
            response.headers().set(HttpHeaderNames.CONTENT_LENGTH, response.content().readableBytes());
            response.headers().set("X-MBX-USED-WEIGHT-1M", "5");
            r.headers().forEach((k, v) -> response.headers().set(k, v));
            ctx.writeAndFlush(response);
        }
    }
}
