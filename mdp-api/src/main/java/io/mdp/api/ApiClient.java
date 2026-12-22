package io.mdp.api;

import java.io.IOException;
import java.math.BigDecimal;
import java.net.URI;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import javax.net.ssl.SSLException;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.netty.bootstrap.Bootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.handler.codec.http.HttpClientCodec;
import io.netty.handler.codec.http.HttpObjectAggregator;
import io.netty.handler.codec.http.websocketx.CloseWebSocketFrame;
import io.netty.handler.codec.http.websocketx.TextWebSocketFrame;
import io.netty.handler.codec.http.websocketx.WebSocketClientProtocolConfig;
import io.netty.handler.codec.http.websocketx.WebSocketClientProtocolHandler;
import io.netty.handler.codec.http.websocketx.WebSocketFrame;
import io.netty.handler.codec.http.websocketx.WebSocketFrameAggregator;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslContextBuilder;
import io.netty.util.concurrent.DefaultThreadFactory;

/**
 * Reference client: how a consumer of the API keeps books. Used by the demo command and by the tests.
 * It knows only the JSON protocol, nothing of the server's classes.
 * <p>
 * It uses Netty rather than the JDK's WebSocket client. When a connection is cut with messages unread, that one
 * can lose the last message or the close frame, fail with an InternalError, or never report the close at all.
 */
public final class ApiClient implements AutoCloseable
{
    /** A client-side book: replaced by snapshots, changed by updates that are numbered without holes. */
    public static final class Book
    {
        public final TreeMap<BigDecimal, String> bids = new TreeMap<>(Comparator.reverseOrder());
        public final TreeMap<BigDecimal, String> asks = new TreeMap<>();
        public String state = "none";
        public long bookSeq;
        public int snapshots;
        public int updates;
        /** Updates that did not follow the last message. The server promises there are none. */
        public int sequenceErrors;

        private void onSnapshot(final JsonNode m)
        {
            bids.clear();
            asks.clear();
            apply(m);
            bookSeq = m.get("bookSeq").asLong();
            state = m.get("state").asText();
            snapshots++;
        }

        private void onUpdate(final JsonNode m)
        {
            final long seq = m.get("bookSeq").asLong();
            if (seq != bookSeq + 1)
            {
                sequenceErrors++;
            }
            bookSeq = seq;
            apply(m);
            updates++;
        }

        private void apply(final JsonNode m)
        {
            apply(bids, m.get("bids"));
            apply(asks, m.get("asks"));
        }

        private static void apply(final TreeMap<BigDecimal, String> side, final JsonNode levels)
        {
            for (final JsonNode level : levels)
            {
                final BigDecimal price = new BigDecimal(level.get(0).asText());
                if ("0".equals(level.get(1).asText()))
                {
                    side.remove(price);
                }
                else
                {
                    side.put(price, level.get(1).asText() + "/" + level.get(2).asInt());
                }
            }
        }

        public String toString()
        {
            return "bids=" + bids + " asks=" + asks;
        }
    }

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final int MAX_MESSAGE_BYTES = 16 * 1024 * 1024;
    private static final int TIMEOUT_MILLIS = 5000;

    private final Map<String, Book> books = new ConcurrentHashMap<>();
    private final CompletableFuture<Integer> closed = new CompletableFuture<>();
    private final Consumer<JsonNode> onMessage;
    private final EventLoopGroup group = new NioEventLoopGroup(1, new DefaultThreadFactory("mdp-api-client", true));
    private final Channel channel;

    /**
     * Connects, or throws.
     *
     * @param onMessage sees every message after the books are updated; called on the connection's thread, so it
     *                  must not send
     */
    public ApiClient(final URI uri, final Consumer<JsonNode> onMessage)
    {
        this.onMessage = onMessage;
        final CompletableFuture<Void> open = new CompletableFuture<>();
        closed.whenComplete((code, error) ->
        {
            open.completeExceptionally(null != error ? error : new IOException("connection closed during the handshake"));
            group.shutdownGracefully(0, 1, TimeUnit.SECONDS);
        });
        try
        {
            final boolean secure = "wss".equalsIgnoreCase(uri.getScheme());
            final int port = uri.getPort() > 0 ? uri.getPort() : secure ? 443 : 80;
            final ChannelFuture connect = bootstrap(uri, port, secure, open).connect(uri.getHost(), port);
            channel = connect.syncUninterruptibly().channel();
            open.join();
        }
        catch (final SSLException ex)
        {
            group.shutdownGracefully(0, 1, TimeUnit.SECONDS);
            throw new IllegalStateException(ex);
        }
        catch (final Throwable ex)
        {
            group.shutdownGracefully(0, 1, TimeUnit.SECONDS);
            throw ex;
        }
    }

    private Bootstrap bootstrap(
        final URI uri, final int port, final boolean secure, final CompletableFuture<Void> open) throws SSLException
    {
        // Netty does not check that the certificate is for this host unless told to
        final SslContext ssl = secure ?
            SslContextBuilder.forClient().endpointIdentificationAlgorithm("HTTPS").build() : null;
        return new Bootstrap()
            .group(group)
            .channel(NioSocketChannel.class)
            .option(ChannelOption.TCP_NODELAY, true)
            .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, TIMEOUT_MILLIS)
            .handler(new ChannelInitializer<SocketChannel>()
            {
                protected void initChannel(final SocketChannel ch)
                {
                    if (null != ssl)
                    {
                        ch.pipeline().addLast(ssl.newHandler(ch.alloc(), uri.getHost(), port));
                    }
                    ch.pipeline()
                        .addLast(new HttpClientCodec())
                        .addLast(new HttpObjectAggregator(64 * 1024))
                        .addLast(new WebSocketClientProtocolHandler(WebSocketClientProtocolConfig.newBuilder()
                            .webSocketUri(uri)
                            .maxFramePayloadLength(MAX_MESSAGE_BYTES)
                            .handshakeTimeoutMillis(TIMEOUT_MILLIS)
                            .handleCloseFrames(false) // FrameHandler does: it wants the code
                            .sendCloseFrame(null)
                            .build()))
                        .addLast(new WebSocketFrameAggregator(MAX_MESSAGE_BYTES))
                        .addLast(new FrameHandler(open));
                }
            });
    }

    /** On the connection's thread. Pings are answered by Netty. */
    private final class FrameHandler extends SimpleChannelInboundHandler<WebSocketFrame>
    {
        private final CompletableFuture<Void> open;
        private int closeCode = 1006;
        private Throwable failure;

        private FrameHandler(final CompletableFuture<Void> open)
        {
            this.open = open;
        }

        public void userEventTriggered(final ChannelHandlerContext ctx, final Object event)
        {
            if (event == WebSocketClientProtocolHandler.ClientHandshakeStateEvent.HANDSHAKE_COMPLETE)
            {
                open.complete(null);
            }
        }

        protected void channelRead0(final ChannelHandlerContext ctx, final WebSocketFrame frame)
        {
            if (frame instanceof final TextWebSocketFrame text)
            {
                final JsonNode message;
                try
                {
                    message = JSON.readTree(text.text());
                }
                catch (final IOException ex) // not to be mistaken for a network error
                {
                    throw new IllegalStateException("bad message: " + text.text(), ex);
                }
                onMessage(message);
            }
            else if (frame instanceof final CloseWebSocketFrame close)
            {
                closeCode = close.statusCode() < 0 ? 1005 : close.statusCode();
                ctx.writeAndFlush(close.retain()).addListener(ChannelFutureListener.CLOSE);
            }
        }

        public void channelInactive(final ChannelHandlerContext ctx)
        {
            if (null == failure)
            {
                closed.complete(closeCode);
            }
            else
            {
                closed.completeExceptionally(failure);
            }
        }

        public void exceptionCaught(final ChannelHandlerContext ctx, final Throwable cause)
        {
            // An IOException is the network's way to say closed, once open. Anything else is a failed handshake,
            // a bad message or a bug in our own message handler, and must surface.
            if (null == failure && !(open.isDone() && cause instanceof IOException))
            {
                failure = cause;
            }
            ctx.close();
        }
    }

    public void authenticate(final String token)
    {
        send(Map.of("op", "auth", "token", token));
    }

    public void subscribe(final Collection<String> symbols, final Collection<String> channels)
    {
        send(Map.of("op", "subscribe", "symbols", symbols, "channels", channels));
    }

    public void unsubscribe(final Collection<String> symbols)
    {
        send(Map.of("op", "unsubscribe", "symbols", symbols));
    }

    public void send(final Map<String, ?> request)
    {
        try
        {
            sendText(JSON.writeValueAsString(request));
        }
        catch (final IOException ex)
        {
            throw new IllegalArgumentException(ex);
        }
    }

    public void sendText(final String text)
    {
        channel.writeAndFlush(new TextWebSocketFrame(text)).syncUninterruptibly();
    }

    /** Access from {@code onMessage}, or once the connection is quiet. */
    public Book book(final String symbol)
    {
        return books.computeIfAbsent(symbol, (s) -> new Book());
    }

    /** Stop taking data off the socket, as a stuck client would. */
    public void pauseReading()
    {
        channel.config().setAutoRead(false);
    }

    public void resumeReading()
    {
        channel.config().setAutoRead(true);
    }

    /** Completes with the close code; 1006 if the connection just went away. */
    public CompletableFuture<Integer> closed()
    {
        return closed;
    }

    private void onMessage(final JsonNode m)
    {
        switch (m.get("type").asText())
        {
            case "snapshot" -> book(m.get("symbol").asText()).onSnapshot(m);
            case "update" -> book(m.get("symbol").asText()).onUpdate(m);
            case "status" -> book(m.get("symbol").asText()).state = m.get("state").asText();
            default ->
            {
            }
        }
        onMessage.accept(m);
    }

    public void close()
    {
        channel.close(); // without a goodbye
    }

    /** Demo: prints each symbol's best prices once a second until the server goes away. */
    static void demo(final URI uri, final String token, final List<String> symbols) throws InterruptedException
    {
        final Map<String, String> lines = new ConcurrentHashMap<>();
        final Map<String, Book> view = new ConcurrentHashMap<>();
        final ApiClient client = new ApiClient(uri, (m) ->
        {
            final String type = m.get("type").asText();
            final Book b = m.has("symbol") ? view.get(m.get("symbol").asText()) : null;
            if (null != b)
            {
                lines.put(m.get("symbol").asText(), String.format("%-5s bid %s ask %s | snapshots %d updates %d sequence errors %d",
                    b.state, b.bids.firstEntry(), b.asks.firstEntry(), b.snapshots, b.updates, b.sequenceErrors));
            }
            if (!List.of("trade", "update", "snapshot").contains(type))
            {
                System.out.println(m);
            }
        });
        symbols.forEach((s) -> view.put(s, client.book(s)));
        client.authenticate(token);
        client.subscribe(symbols, List.of("book", "trades"));
        while (!client.closed().isDone())
        {
            TimeUnit.SECONDS.sleep(1);
            symbols.forEach((s) -> System.out.println(s + " " + lines.get(s)));
        }
        System.out.println("connection closed, code " + client.closed().join());
    }
}
