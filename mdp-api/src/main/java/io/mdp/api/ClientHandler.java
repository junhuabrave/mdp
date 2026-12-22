package io.mdp.api;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.handler.codec.http.DefaultFullHttpResponse;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpVersion;
import io.netty.handler.codec.http.websocketx.CloseWebSocketFrame;
import io.netty.handler.codec.http.websocketx.PingWebSocketFrame;
import io.netty.handler.codec.http.websocketx.TextWebSocketFrame;
import io.netty.handler.codec.http.websocketx.WebSocketCloseStatus;
import io.netty.handler.codec.http.websocketx.WebSocketFrame;
import io.netty.handler.codec.http.websocketx.WebSocketServerProtocolHandler;
import io.netty.handler.timeout.IdleState;
import io.netty.handler.timeout.IdleStateEvent;
import io.netty.util.ReferenceCountUtil;

/**
 * Parses and authenticates one client's requests on its network thread and hands them to the shard. Never
 * touches books. The token is a message, not part of the URL, so it stays out of proxy and access logs.
 */
final class ClientHandler extends ChannelInboundHandlerAdapter
{
    private static final System.Logger LOG = System.getLogger("mdp.api");
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final int MAX_REQUESTS_IN_FLIGHT = 64;
    private static final long AUTH_TIMEOUT_SECONDS = 5;
    static final long CLOSE_TIMEOUT_MILLIS = 1000;

    private final Shard shard;
    private final Entitlements entitlements;
    private boolean upgraded;
    private boolean closing;
    private Session session;
    private ScheduledFuture<?> authTimeout;

    ClientHandler(final Shard shard, final Entitlements entitlements)
    {
        this.shard = shard;
        this.entitlements = entitlements;
    }

    public void userEventTriggered(final ChannelHandlerContext ctx, final Object event)
    {
        if (event instanceof WebSocketServerProtocolHandler.HandshakeComplete)
        {
            upgraded = true;
            authTimeout = ctx.executor().schedule(
                () -> close(ctx, WebSocketCloseStatus.POLICY_VIOLATION, "authentication timeout"),
                AUTH_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        }
        else if (event instanceof final IdleStateEvent idle)
        {
            if (idle.state() == IdleState.WRITER_IDLE && upgraded)
            {
                ctx.writeAndFlush(new PingWebSocketFrame());
            }
            else if (idle.state() == IdleState.READER_IDLE)
            {
                ctx.close(); // not even a pong
            }
        }
    }

    public void channelRead(final ChannelHandlerContext ctx, final Object message)
    {
        try
        {
            if (closing)
            {
                return; // only the client's answer to our close frame matters now, and Netty handles that
            }
            if (message instanceof final TextWebSocketFrame text)
            {
                onRequest(ctx, text.text());
            }
            else if (message instanceof WebSocketFrame)
            {
                close(ctx, WebSocketCloseStatus.INVALID_MESSAGE_TYPE, "text frames only");
            }
            else if (message instanceof FullHttpRequest)
            {
                final DefaultFullHttpResponse response =
                    new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.NOT_FOUND);
                response.headers().set(HttpHeaderNames.CONTENT_LENGTH, 0);
                ctx.writeAndFlush(response).addListener(ChannelFutureListener.CLOSE);
            }
        }
        finally
        {
            ReferenceCountUtil.release(message);
        }
    }

    private void onRequest(final ChannelHandlerContext ctx, final String text)
    {
        final JsonNode request;
        try
        {
            request = JSON.readTree(text);
        }
        catch (final JsonProcessingException ex)
        {
            error(ctx, null, "bad_request", "not valid JSON");
            return;
        }
        final JsonNode id = request.get("id");
        if (null != id && !(id.isIntegralNumber() || id.isTextual() && id.textValue().length() <= 64))
        {
            error(ctx, null, "bad_request", "id must be an integer or a string of up to 64 characters");
            return;
        }
        final String op = request.path("op").asText();
        if (null == session)
        {
            if ("auth".equals(op))
            {
                authenticate(ctx, id, request);
            }
            else
            {
                error(ctx, id, "not_authenticated", "send {\"op\":\"auth\",\"token\":\"...\"} first");
            }
            return;
        }
        switch (op)
        {
            case "subscribe", "unsubscribe" -> onSubscription(ctx, id, request, "subscribe".equals(op));
            case "auth" -> error(ctx, id, "bad_request", "already authenticated");
            default -> error(ctx, id, "bad_request", "op must be auth, subscribe or unsubscribe");
        }
    }

    private void authenticate(final ChannelHandlerContext ctx, final JsonNode id, final JsonNode request)
    {
        final Entitlements.User user = entitlements.authenticate(request.path("token").asText());
        if (null == user)
        {
            LOG.log(System.Logger.Level.WARNING, "rejected token from " + ctx.channel().remoteAddress());
            close(ctx, WebSocketCloseStatus.POLICY_VIOLATION, "invalid token");
            return;
        }
        authTimeout.cancel(false);
        session = new Session(ctx.channel(), user);
        final var reply = JSON.createObjectNode().put("type", "authenticated").put("user", user.name());
        if (null != id)
        {
            reply.set("id", id);
        }
        ctx.writeAndFlush(new TextWebSocketFrame(reply.toString()));
        shard.submit(new Shard.Request.Opened(session));
    }

    private void onSubscription(
        final ChannelHandlerContext ctx, final JsonNode id, final JsonNode request, final boolean subscribe)
    {
        final Set<String> symbols = strings(request.path("symbols"));
        if (null == symbols || symbols.isEmpty())
        {
            error(ctx, id, "bad_request", "symbols must be a non-empty array of strings");
            return;
        }
        int types = 0;
        if (request.has("channels"))
        {
            final Set<String> channels = strings(request.path("channels"));
            for (final String name : null == channels ? List.<String>of() : channels)
            {
                final DataType type = DataType.ofWireName(name);
                if (null == type)
                {
                    types = 0;
                    break;
                }
                types |= type.bit;
            }
            if (types == 0)
            {
                error(ctx, id, "bad_request", "channels must be some of book, bbo, trades");
                return;
            }
        }
        else
        {
            types = subscribe ? DataType.BOOK.bit : ~0;
        }
        if (session.requestsInFlight.incrementAndGet() > MAX_REQUESTS_IN_FLIGHT)
        {
            close(ctx, WebSocketCloseStatus.POLICY_VIOLATION, "too many requests");
            return;
        }
        final List<String> list = new ArrayList<>(symbols);
        shard.submit(subscribe ? new Shard.Request.Subscribe(session, id, list, types) :
            new Shard.Request.Unsubscribe(session, id, list, types));
    }

    private static Set<String> strings(final JsonNode array)
    {
        if (!array.isArray())
        {
            return null;
        }
        final Set<String> values = new LinkedHashSet<>();
        for (final JsonNode value : array)
        {
            if (!value.isTextual())
            {
                return null;
            }
            values.add(value.textValue());
        }
        return values;
    }

    /** Stop reading requests from a client that does not read our replies. */
    public void channelWritabilityChanged(final ChannelHandlerContext ctx)
    {
        ctx.channel().config().setAutoRead(ctx.channel().isWritable());
        ctx.fireChannelWritabilityChanged();
    }

    public void channelInactive(final ChannelHandlerContext ctx)
    {
        if (null != authTimeout)
        {
            authTimeout.cancel(false);
        }
        if (null != session)
        {
            shard.submit(new Shard.Request.Closed(session));
        }
        ctx.fireChannelInactive();
    }

    public void exceptionCaught(final ChannelHandlerContext ctx, final Throwable cause)
    {
        LOG.log(System.Logger.Level.DEBUG, "closing client connection", cause);
        ctx.close();
    }

    private static void error(final ChannelHandlerContext ctx, final JsonNode id, final String code, final String message)
    {
        ctx.writeAndFlush(new TextWebSocketFrame(Shard.errorMessage(id, null, code, message).toString()));
    }

    private void close(final ChannelHandlerContext ctx, final WebSocketCloseStatus status, final String reason)
    {
        if (closing)
        {
            return;
        }
        closing = true;
        if (null != session)
        {
            shard.submit(new Shard.Request.Closed(session)); // no more market data
        }
        sayGoodbye(ctx.channel(), new CloseWebSocketFrame(status.code(), reason));
    }

    /**
     * Sends a close frame and leaves the client a moment to read up to it. The connection is closed when the
     * client answers (by Netty's handler) or when the time is up. Closing at once can cost the client the
     * reason, along with anything else it had not read yet.
     */
    static void sayGoodbye(final Channel channel, final CloseWebSocketFrame frame)
    {
        channel.writeAndFlush(frame);
        final ScheduledFuture<?> timeout =
            channel.eventLoop().schedule(() -> channel.close(), CLOSE_TIMEOUT_MILLIS, TimeUnit.MILLISECONDS);
        channel.closeFuture().addListener((f) -> timeout.cancel(false));
    }
}
