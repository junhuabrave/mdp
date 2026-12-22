package io.mdp.api;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.aeron.Aeron;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufUtil;
import io.netty.buffer.Unpooled;
import io.netty.handler.codec.http.websocketx.CloseWebSocketFrame;
import io.netty.handler.codec.http.websocketx.TextWebSocketFrame;
import io.netty.handler.codec.http.websocketx.WebSocketCloseStatus;
import org.agrona.concurrent.Agent;
import org.agrona.concurrent.AgentTerminationException;
import org.agrona.concurrent.ManyToOneConcurrentLinkedQueue;

/**
 * The thread that owns the books, the subscriber lists and every subscription request (design §4.1; the MVP
 * has one shard, so it also reads the streams itself).
 * <p>
 * Because requests and market data are handled on the same thread, a subscriber's snapshot and its first
 * update cannot have anything between them (§4.2). It never blocks on a client: a client that cannot keep up
 * is switched to conflation, which means it is owed current state, not a backlog (§4.3.1).
 */
final class Shard implements Agent
{
    /** Work handed over by the network threads. */
    sealed interface Request
    {
        record Opened(Session session) implements Request
        {
        }

        record Subscribe(Session session, JsonNode id, List<String> symbols, int types) implements Request
        {
        }

        /** No types means all of them. */
        record Unsubscribe(Session session, JsonNode id, List<String> symbols, int types) implements Request
        {
        }

        record Closed(Session session) implements Request
        {
        }
    }

    private static final System.Logger LOG = System.getLogger("mdp.api");
    private static final System.Logger AUDIT = System.getLogger("mdp.api.audit");
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final int REQUESTS_PER_CYCLE = 32;

    private final Aeron aeron;
    private final InstrumentDirectory directory;
    private final List<VenueFeed> feeds = new ArrayList<>();
    private final ApiMetrics metrics;
    private final int maxSubscriptions;
    private final long slowClientTimeoutNs;
    private final Messages messages = new Messages();
    private final ManyToOneConcurrentLinkedQueue<Request> requests = new ManyToOneConcurrentLinkedQueue<>();
    private final Set<Session> sessions = new LinkedHashSet<>();
    private final List<Session> conflated = new ArrayList<>();
    private final List<Session> toFlush = new ArrayList<>();
    private final Ladder newBids;
    private final Ladder newAsks;
    private int subscriptionCount;

    Shard(
        final Aeron aeron,
        final InstrumentDirectory directory,
        final ApiMetrics metrics,
        final int depth,
        final int maxSubscriptions,
        final long slowClientTimeoutMillis)
    {
        this.aeron = aeron;
        this.directory = directory;
        this.metrics = metrics;
        this.maxSubscriptions = maxSubscriptions;
        this.slowClientTimeoutNs = TimeUnit.MILLISECONDS.toNanos(slowClientTimeoutMillis);
        this.newBids = new Ladder(depth, true);
        this.newAsks = new Ladder(depth, false);
    }

    void addFeed(final VenueFeed feed)
    {
        feeds.add(feed);
    }

    /** Called by network threads. */
    void submit(final Request request)
    {
        requests.offer(request);
    }

    public int doWork()
    {
        if (aeron.isClosed())
        {
            // The media driver is gone. Clients must not go on looking at frozen books: drop them and stop.
            throw new AgentTerminationException("Aeron client closed");
        }
        int work = 0;
        for (final VenueFeed feed : feeds)
        {
            work += feed.poll();
        }
        for (int i = 0; i < REQUESTS_PER_CYCLE; i++)
        {
            final Request request = requests.poll();
            if (null == request)
            {
                break;
            }
            handle(request);
            work++;
        }
        if (!conflated.isEmpty())
        {
            work += serveConflated(System.nanoTime());
        }
        for (final Session session : toFlush)
        {
            session.needsFlush = false;
            session.channel.flush();
        }
        toFlush.clear();
        return work;
    }

    public void onClose()
    {
        for (Request request = requests.poll(); null != request; request = requests.poll())
        {
            if (request instanceof final Request.Opened opened)
            {
                sessions.add(opened.session());
            }
        }
        for (final Session session : sessions)
        {
            session.channel.writeAndFlush(new CloseWebSocketFrame(WebSocketCloseStatus.ENDPOINT_UNAVAILABLE))
                .addListener(io.netty.channel.ChannelFutureListener.CLOSE);
        }
        sessions.clear();
    }

    public String roleName()
    {
        return "api-shard";
    }

    // ------------------------------------------------------------------ market data, from VenueFeed

    /** An event is complete and may have changed this book: publish the difference. */
    void onBook(final Instrument i, final long receiveTimeNs)
    {
        if (!i.live)
        {
            return; // clients keep the last good book, marked stale, until a fresh snapshot
        }
        final boolean ordered = newBids.copyFrom(i.book) & newAsks.copyFrom(i.book);
        final boolean bestChanged = !i.bids.sameBest(newBids) || !i.asks.sameBest(newAsks);
        final boolean asUpdate = ordered && i.comparable &&
            i.priceExponent == i.book.priceExponent() && i.sizeExponent == i.book.sizeExponent();
        ByteBuf update = null;
        if (asUpdate && hasSubscribers(i, DataType.BOOK.bit))
        {
            update = messages.update(i, i.bookSeq + 1, receiveTimeNs, newBids, newAsks);
            if (null == update)
            {
                return; // the event left the visible book as it was
            }
        }
        accept(i, ordered, receiveTimeNs);
        if (null != update)
        {
            publish(i, DataType.BOOK.bit, DataType.BOOK.bit, update);
        }
        else if (!asUpdate && hasSubscribers(i, DataType.BOOK.bit))
        {
            publish(i, DataType.BOOK.bit, DataType.BOOK.bit, messages.snapshot(i));
        }
        if ((bestChanged || !asUpdate) && hasSubscribers(i, DataType.BBO.bit))
        {
            publish(i, DataType.BBO.bit, DataType.BBO.bit, messages.bbo(i));
        }
    }

    void onLive(final Instrument i, final long receiveTimeNs)
    {
        final boolean ordered = newBids.copyFrom(i.book) & newAsks.copyFrom(i.book);
        i.live = true;
        accept(i, ordered, receiveTimeNs);
        if (hasSubscribers(i, DataType.BOOK.bit))
        {
            publish(i, DataType.BOOK.bit, DataType.BOOK.bit, messages.snapshot(i));
        }
        if (hasSubscribers(i, DataType.BBO.bit))
        {
            publish(i, DataType.BBO.bit, DataType.BBO.bit, messages.bbo(i));
        }
        publishStatus(i);
    }

    void onStale(final Instrument i, final String reason)
    {
        i.live = false;
        i.staleReason = reason;
        publishStatus(i);
    }

    void publishStatus(final Instrument i)
    {
        if (!i.subscriptions.isEmpty())
        {
            publish(i, ~0, Subscription.STATUS, messages.status(i));
        }
    }

    void onTrade(final Instrument i, final io.mdp.sbe.TradeDecoder trade)
    {
        if (hasSubscribers(i, DataType.TRADES.bit))
        {
            publish(i, DataType.TRADES.bit, 0, messages.trade(i, trade));
        }
    }

    private void accept(final Instrument i, final boolean ordered, final long receiveTimeNs)
    {
        i.bids.copyFrom(newBids);
        i.asks.copyFrom(newAsks);
        i.priceExponent = i.book.priceExponent();
        i.sizeExponent = i.book.sizeExponent();
        i.comparable = ordered;
        i.receiveTimeNs = receiveTimeNs;
        i.bookSeq++;
    }

    private static boolean hasSubscribers(final Instrument i, final int types)
    {
        for (int s = 0; s < i.subscriptions.size(); s++)
        {
            if ((i.subscriptions.get(s).types & types) != 0)
            {
                return true;
            }
        }
        return false;
    }

    // ------------------------------------------------------------------ fan-out

    /**
     * Sends one encoded message to every subscriber of the given types.
     *
     * @param pendingBit what a client that cannot take it is owed instead; 0 for a trade
     */
    private void publish(final Instrument i, final int types, final int pendingBit, final ByteBuf message)
    {
        for (int s = 0; s < i.subscriptions.size(); s++)
        {
            final Subscription subscription = i.subscriptions.get(s);
            if ((subscription.types & types) == 0 || subscription.session.closing)
            {
                continue;
            }
            if (canSend(subscription.session))
            {
                send(subscription.session, message.retainedDuplicate());
            }
            else if (pendingBit == 0)
            {
                subscription.tradesPending++;
                subscription.lastTrade = ByteBufUtil.getBytes(message);
            }
            else
            {
                subscription.pending |= pendingBit;
            }
        }
        message.release();
    }

    /** A conflated client gets nothing directly until it has been given all it is owed, so order is kept. */
    private boolean canSend(final Session session)
    {
        if (session.conflated)
        {
            return false;
        }
        if (session.channel.isWritable())
        {
            return true;
        }
        conflate(session);
        return false;
    }

    private void conflate(final Session session)
    {
        session.conflated = true;
        session.blockedSinceNs = System.nanoTime();
        conflated.add(session);
        ApiMetrics.add(metrics.conflations, 1);
    }

    private void send(final Session session, final ByteBuf message)
    {
        session.channel.write(new TextWebSocketFrame(message));
        ApiMetrics.add(metrics.messages, 1);
        if (!session.needsFlush)
        {
            session.needsFlush = true;
            toFlush.add(session);
        }
    }

    private int serveConflated(final long nowNs)
    {
        int work = 0;
        for (int c = conflated.size() - 1; c >= 0; c--)
        {
            final Session session = conflated.get(c);
            if (session.closing)
            {
                conflated.remove(c);
            }
            else if (session.channel.isWritable())
            {
                session.blockedSinceNs = nowNs;
                if (sendPending(session))
                {
                    session.conflated = false;
                    conflated.remove(c);
                }
                work++;
            }
            else if (nowNs - session.blockedSinceNs > slowClientTimeoutNs)
            {
                LOG.log(System.Logger.Level.WARNING, "disconnecting slow client " + session);
                ApiMetrics.add(metrics.slowDisconnects, 1);
                conflated.remove(c);
                session.closing = true;
                session.channel.close(); // a close frame would only wait behind the backlog
            }
        }
        return work;
    }

    /** @return true if the client has caught up */
    private boolean sendPending(final Session session)
    {
        for (final Subscription s : session.subscriptions.values())
        {
            if (!s.hasPending())
            {
                continue;
            }
            if (!session.channel.isWritable())
            {
                return false;
            }
            if ((s.pending & DataType.BOOK.bit) != 0)
            {
                send(session, messages.snapshot(s.instrument));
            }
            if ((s.pending & DataType.BBO.bit) != 0)
            {
                send(session, messages.bbo(s.instrument));
            }
            if ((s.pending & Subscription.STATUS) != 0)
            {
                send(session, messages.status(s.instrument));
            }
            if (s.tradesPending > 0)
            {
                if (s.tradesPending > 1)
                {
                    send(session, messages.tradesDropped(s.instrument, s.tradesPending - 1));
                    ApiMetrics.add(metrics.tradesDropped, s.tradesPending - 1);
                }
                send(session, Unpooled.wrappedBuffer(s.lastTrade));
            }
            s.clear(~0);
        }
        return true;
    }

    // ------------------------------------------------------------------ requests

    private void handle(final Request request)
    {
        switch (request)
        {
            case final Request.Opened r ->
            {
                sessions.add(r.session());
                metrics.clients.setRelease(sessions.size());
                audit(r.session(), "connected", null, 0);
            }
            case final Request.Subscribe r ->
            {
                r.session().requestsInFlight.decrementAndGet();
                for (final String symbol : r.symbols())
                {
                    subscribe(r.session(), r.id(), symbol, r.types());
                }
            }
            case final Request.Unsubscribe r ->
            {
                r.session().requestsInFlight.decrementAndGet();
                for (final String symbol : r.symbols())
                {
                    unsubscribe(r.session(), r.id(), symbol, r.types());
                }
            }
            case final Request.Closed r -> close(r.session());
        }
    }

    private void subscribe(final Session session, final JsonNode id, final String symbol, final int types)
    {
        if (session.closing)
        {
            return;
        }
        final Instrument i = directory.find(symbol);
        if (null == i)
        {
            error(session, id, symbol, "unknown_symbol", "no such symbol");
            return;
        }
        for (final DataType type : DataType.values())
        {
            if ((types & type.bit) != 0 && !session.user.allows(i, type))
            {
                ApiMetrics.add(metrics.denied, 1);
                audit(session, "denied", symbol, types);
                error(session, id, symbol, "not_entitled", "not entitled to " + type.wireName());
                return;
            }
        }
        Subscription s = session.subscriptions.get(i);
        if (null == s)
        {
            if (session.subscriptions.size() >= maxSubscriptions)
            {
                error(session, id, symbol, "too_many_subscriptions", "limit is " + maxSubscriptions);
                return;
            }
            s = new Subscription(session, i);
            session.subscriptions.put(i, s);
            i.subscriptions.add(s);
            metrics.subscriptions.setRelease(++subscriptionCount);
        }
        s.types |= types;
        audit(session, "subscribe", symbol, types);
        acknowledge(session, id, "subscribed", symbol, s.types);

        // Current state now, updates from the next event on: nothing can fall in between (design §4.2).
        // Subscribing again is how a client asks for a fresh snapshot, so this is not limited to new types.
        s.pending |= types & (DataType.BOOK.bit | DataType.BBO.bit);
        if (types == DataType.TRADES.bit)
        {
            s.pending |= Subscription.STATUS;
        }
        if (canSend(session) && !sendPending(session))
        {
            conflate(session); // filled up part way: the rest follows when there is room
        }
    }

    private void unsubscribe(final Session session, final JsonNode id, final String symbol, final int types)
    {
        final Instrument i = directory.find(symbol);
        final Subscription s = null == i ? null : session.subscriptions.get(i);
        if (null == s)
        {
            error(session, id, symbol, "not_subscribed", "no subscription to remove");
            return;
        }
        s.types &= ~types;
        s.clear(types);
        audit(session, "unsubscribe", symbol, types);
        if (s.types == 0)
        {
            session.subscriptions.remove(i);
            remove(s);
        }
        acknowledge(session, id, "unsubscribed", symbol, s.types);
    }

    private void remove(final Subscription s)
    {
        s.instrument.subscriptions.remove(s);
        metrics.subscriptions.setRelease(--subscriptionCount);
    }

    private void close(final Session session)
    {
        session.closing = true;
        if (sessions.remove(session))
        {
            session.subscriptions.values().forEach(this::remove);
            session.subscriptions.clear();
            metrics.clients.setRelease(sessions.size());
            audit(session, "disconnected", null, 0);
        }
    }

    /** {@code types}: what the client is subscribed to for this symbol after the request. */
    private void acknowledge(
        final Session session, final JsonNode id, final String type, final String symbol, final int types)
    {
        final ObjectNode reply = JSON.createObjectNode().put("type", type);
        if (null != id)
        {
            reply.set("id", id);
        }
        reply.put("symbol", symbol);
        final ArrayNode channels = reply.putArray("channels");
        for (final DataType t : DataType.values())
        {
            if ((types & t.bit) != 0)
            {
                channels.add(t.wireName());
            }
        }
        send(session, utf8(reply));
    }

    private void error(
        final Session session, final JsonNode id, final String symbol, final String code, final String message)
    {
        send(session, utf8(errorMessage(id, symbol, code, message)));
    }

    static ObjectNode errorMessage(final JsonNode id, final String symbol, final String code, final String message)
    {
        final ObjectNode reply = JSON.createObjectNode().put("type", "error");
        if (null != id)
        {
            reply.set("id", id);
        }
        if (null != symbol)
        {
            reply.put("symbol", symbol);
        }
        return reply.put("code", code).put("message", message);
    }

    private static ByteBuf utf8(final ObjectNode node)
    {
        return Unpooled.copiedBuffer(node.toString(), java.nio.charset.StandardCharsets.UTF_8);
    }

    /** Usage log for exchange reporting (design §4.4); written on the client's network thread, not here. */
    private static void audit(final Session session, final String action, final String symbol, final int types)
    {
        session.channel.eventLoop().execute(() ->
        {
            final StringBuilder line = new StringBuilder("user=").append(session.user.name())
                .append(" session=").append(session.channel.id().asShortText()).append(" action=").append(action);
            if (null != symbol)
            {
                line.append(" symbol=").append(symbol).append(" channels=");
                String separator = "";
                for (final DataType t : DataType.values())
                {
                    if ((types & t.bit) != 0)
                    {
                        line.append(separator).append(t.wireName());
                        separator = "|";
                    }
                }
            }
            AUDIT.log(System.Logger.Level.INFO, line.toString());
        });
    }
}
