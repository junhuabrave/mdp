package io.mdp.crypto.ws;

import java.net.URI;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

import javax.net.ssl.SSLException;

import io.netty.bootstrap.Bootstrap;
import io.netty.buffer.ByteBuf;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.ChannelPipeline;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.handler.codec.http.HttpClientCodec;
import io.netty.handler.codec.http.HttpObjectAggregator;
import io.netty.handler.codec.http.websocketx.BinaryWebSocketFrame;
import io.netty.handler.codec.http.websocketx.TextWebSocketFrame;
import io.netty.handler.codec.http.websocketx.WebSocketClientProtocolConfig;
import io.netty.handler.codec.http.websocketx.WebSocketClientProtocolHandler;
import io.netty.handler.codec.http.websocketx.WebSocketFrame;
import io.netty.handler.codec.http.websocketx.WebSocketFrameAggregator;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslContextBuilder;
import io.netty.handler.timeout.IdleStateEvent;
import io.netty.handler.timeout.IdleStateHandler;
import io.netty.util.concurrent.DefaultThreadFactory;
import org.agrona.BufferUtil;
import org.agrona.concurrent.EpochNanoClock;
import org.agrona.concurrent.MessageHandler;
import org.agrona.concurrent.UnsafeBuffer;
import org.agrona.concurrent.ringbuffer.OneToOneRingBuffer;
import org.agrona.concurrent.ringbuffer.RingBufferDescriptor;

/**
 * A self-healing WebSocket client session. Netty's event-loop thread receives frames and copies each one,
 * stamped with its receive time, into a single-producer ring buffer; the feed thread drains it with
 * {@link #poll}. This keeps venue decoding on the feed thread, one thread per channel as for CME, and
 * keeps that thread allocation-free.
 * <p>
 * Records in the ring: {@link #MSG_OPEN} (handshake done), {@link #MSG_FRAME} ({@code [receiveTimeNs:8][payload]}),
 * {@link #MSG_CLOSED}. Ping frames are answered by Netty. A read-idle timeout closes a silent connection, and
 * any close is followed by a reconnect after a jittered exponential backoff. A full ring loses a frame, so it
 * closes the connection and sets {@link #pollOverflow()}: the venue sees a disconnect and resyncs, rather than
 * running on a book with a hole in it.
 */
public final class WsConnection implements AutoCloseable
{
    public static final int MSG_OPEN = 1;
    public static final int MSG_FRAME = 2;
    public static final int MSG_CLOSED = 3;
    public static final int FRAME_HEADER = 8;

    private static final System.Logger LOG = System.getLogger("mdp.ws");

    private final String name;
    private final URI uri;
    private final EpochNanoClock clock;
    private final OneToOneRingBuffer ring;
    private final EventLoopGroup group;
    private final SslContext sslContext;
    private final long reconnectMinMs;
    private final long reconnectMaxMs;
    private final long idleTimeoutMs;
    private final int maxFrameBytes;
    private final UnsafeBuffer wrapper = new UnsafeBuffer(0, 0);
    private byte[] heapScratch = new byte[0];
    private volatile boolean overflow;
    private volatile boolean closed;
    private volatile Channel channel;
    private int attempts;

    /**
     * @param ringBytes     capacity of the hand-off ring (power of two)
     * @param idleTimeoutMs close the connection after this long with no inbound frame (venues ping every ~20 s)
     */
    public WsConnection(
        final String name,
        final URI uri,
        final EpochNanoClock clock,
        final int ringBytes,
        final int maxFrameBytes,
        final long reconnectMinMs,
        final long reconnectMaxMs,
        final long idleTimeoutMs)
    {
        this(name, uri, clock, ringBytes, maxFrameBytes, reconnectMinMs, reconnectMaxMs, idleTimeoutMs,
            "wss".equalsIgnoreCase(uri.getScheme()) ? verifyingHost(SslContextBuilder.forClient()) : null);
    }

    /** @param sslContext null for a plain connection */
    WsConnection(
        final String name,
        final URI uri,
        final EpochNanoClock clock,
        final int ringBytes,
        final int maxFrameBytes,
        final long reconnectMinMs,
        final long reconnectMaxMs,
        final long idleTimeoutMs,
        final SslContext sslContext)
    {
        this.name = name;
        this.uri = uri;
        this.clock = clock;
        this.maxFrameBytes = maxFrameBytes;
        this.reconnectMinMs = reconnectMinMs;
        this.reconnectMaxMs = reconnectMaxMs;
        this.idleTimeoutMs = idleTimeoutMs;
        this.ring = new OneToOneRingBuffer(new UnsafeBuffer(
            BufferUtil.allocateDirectAligned(ringBytes + RingBufferDescriptor.TRAILER_LENGTH, 64)));
        if (ring.maxMsgLength() < maxFrameBytes + FRAME_HEADER)
        {
            throw new IllegalArgumentException("ring too small for frames of " + maxFrameBytes + " bytes");
        }
        // one event-loop thread: the ring's single producer, across reconnects too
        this.group = new NioEventLoopGroup(1, new DefaultThreadFactory("mdp-ws-" + name, true));
        this.sslContext = sslContext;
    }

    /**
     * Netty checks that the certificate is trusted, but not that it is for the host we connect to, unless told
     * to. Without this, anyone holding any valid certificate could pose as the venue.
     */
    static SslContext verifyingHost(final SslContextBuilder client)
    {
        try
        {
            return client.endpointIdentificationAlgorithm("HTTPS").build();
        }
        catch (final SSLException ex)
        {
            throw new IllegalStateException(ex);
        }
    }

    public String name()
    {
        return name;
    }

    public void start()
    {
        group.execute(this::connect);
    }

    /** Drains up to {@code limit} records into {@code handler}; call from the feed thread only. */
    public int poll(final MessageHandler handler, final int limit)
    {
        return ring.read(handler, limit);
    }

    /** True once after the ring overflowed and a frame was lost. */
    public boolean pollOverflow()
    {
        if (overflow)
        {
            overflow = false;
            return true;
        }
        return false;
    }

    /** Closes the current connection; a reconnect follows. Thread safe. */
    public void reconnect()
    {
        final Channel ch = channel;
        if (null != ch)
        {
            ch.close();
        }
    }

    public void close()
    {
        closed = true;
        final Channel ch = channel;
        if (null != ch)
        {
            ch.close().awaitUninterruptibly(1, TimeUnit.SECONDS);
        }
        group.shutdownGracefully(0, 1, TimeUnit.SECONDS).awaitUninterruptibly(2, TimeUnit.SECONDS);
    }

    // ------------------------------------------------------------------ event-loop thread

    private void connect()
    {
        if (closed)
        {
            return;
        }
        final int port = uri.getPort() > 0 ? uri.getPort() : null != sslContext ? 443 : 80;
        final Bootstrap bootstrap = new Bootstrap()
            .group(group)
            .channel(NioSocketChannel.class)
            .option(ChannelOption.TCP_NODELAY, true)
            .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, 10_000)
            .handler(new ChannelInitializer<SocketChannel>()
            {
                protected void initChannel(final SocketChannel ch)
                {
                    final ChannelPipeline p = ch.pipeline();
                    if (null != sslContext)
                    {
                        p.addLast(sslContext.newHandler(ch.alloc(), uri.getHost(), port));
                    }
                    p.addLast(new HttpClientCodec());
                    p.addLast(new HttpObjectAggregator(64 * 1024));
                    p.addLast(new IdleStateHandler(idleTimeoutMs, 0, 0, TimeUnit.MILLISECONDS));
                    p.addLast(new WebSocketClientProtocolHandler(WebSocketClientProtocolConfig.newBuilder()
                        .webSocketUri(uri)
                        .maxFramePayloadLength(maxFrameBytes)
                        .handshakeTimeoutMillis(10_000)
                        .build()));
                    p.addLast(new WebSocketFrameAggregator(maxFrameBytes));
                    p.addLast(new FrameHandler());
                }
            });
        final ChannelFuture future = bootstrap.connect(uri.getHost(), port);
        channel = future.channel();
        future.addListener(f ->
        {
            if (!f.isSuccess())
            {
                LOG.log(System.Logger.Level.WARNING, name + ": connect to " + uri.getHost() + " failed: " + f.cause());
                scheduleReconnect();
            }
        });
    }

    private void scheduleReconnect()
    {
        if (closed)
        {
            return;
        }
        final long ceiling = Math.min(reconnectMaxMs, reconnectMinMs << Math.min(attempts, 20));
        final long delay = ceiling / 2 + ThreadLocalRandom.current().nextLong(ceiling / 2 + 1);
        attempts++;
        group.schedule(this::connect, delay, TimeUnit.MILLISECONDS);
    }

    private void signal(final int msgType)
    {
        // lifecycle records must not be lost: wait briefly for the feed thread to make room
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(1);
        final long now = clock.nanoTime();
        while (!closed)
        {
            final int index = ring.tryClaim(msgType, FRAME_HEADER);
            if (index > 0)
            {
                ring.buffer().putLong(index, now);
                ring.commit(index);
                return;
            }
            if (System.nanoTime() > deadline)
            {
                overflow = true;
                return;
            }
            Thread.onSpinWait();
        }
    }

    private void onFrame(final ChannelHandlerContext ctx, final ByteBuf content, final long receiveTimeNs)
    {
        final int length = content.readableBytes();
        final int index = ring.tryClaim(MSG_FRAME, FRAME_HEADER + length);
        if (index <= 0)
        {
            LOG.log(System.Logger.Level.WARNING, name + ": hand-off ring full, frame lost; reconnecting");
            overflow = true;
            ctx.close();
            return;
        }
        final UnsafeBuffer dst = (UnsafeBuffer)ring.buffer();
        dst.putLong(index, receiveTimeNs);
        final int at = index + FRAME_HEADER;
        final int from = content.readerIndex();
        if (content.hasMemoryAddress())
        {
            wrapper.wrap(content.memoryAddress() + from, length);
            dst.putBytes(at, wrapper, 0, length);
        }
        else if (content.hasArray())
        {
            dst.putBytes(at, content.array(), content.arrayOffset() + from, length);
        }
        else
        {
            if (heapScratch.length < length)
            {
                heapScratch = new byte[Math.max(length, heapScratch.length * 2)];
            }
            content.getBytes(from, heapScratch, 0, length);
            dst.putBytes(at, heapScratch, 0, length);
        }
        ring.commit(index);
    }

    private final class FrameHandler extends SimpleChannelInboundHandler<WebSocketFrame>
    {
        private boolean open;

        protected void channelRead0(final ChannelHandlerContext ctx, final WebSocketFrame frame)
        {
            if (frame instanceof TextWebSocketFrame || frame instanceof BinaryWebSocketFrame)
            {
                onFrame(ctx, frame.content(), clock.nanoTime());
            }
        }

        public void userEventTriggered(final ChannelHandlerContext ctx, final Object evt) throws Exception
        {
            if (evt == WebSocketClientProtocolHandler.ClientHandshakeStateEvent.HANDSHAKE_COMPLETE)
            {
                open = true;
                attempts = 0;
                LOG.log(System.Logger.Level.INFO, name + ": connected to " + uri.getHost());
                signal(MSG_OPEN);
            }
            else if (evt instanceof IdleStateEvent)
            {
                LOG.log(System.Logger.Level.WARNING, name + ": no data for " + idleTimeoutMs + " ms, reconnecting");
                ctx.close();
            }
            super.userEventTriggered(ctx, evt);
        }

        public void channelInactive(final ChannelHandlerContext ctx) throws Exception
        {
            if (open)
            {
                open = false;
                LOG.log(closed ? System.Logger.Level.INFO : System.Logger.Level.WARNING, name + ": disconnected");
                signal(MSG_CLOSED);
            }
            scheduleReconnect();
            super.channelInactive(ctx);
        }

        public void exceptionCaught(final ChannelHandlerContext ctx, final Throwable cause)
        {
            LOG.log(System.Logger.Level.WARNING, name + ": " + cause);
            ctx.close();
        }
    }
}
