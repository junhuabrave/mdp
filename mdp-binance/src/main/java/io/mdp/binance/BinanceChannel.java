package io.mdp.binance;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;

import io.mdp.core.api.ChannelContext;
import io.mdp.core.api.FeedChannel;
import io.mdp.core.config.MdpConfig;
import io.mdp.core.metrics.MetricsRegistry;
import io.mdp.core.sink.FeedEvents;
import io.mdp.core.sink.NormalizedSink;
import io.mdp.crypto.book.PriceBook;
import io.mdp.crypto.json.Decimals;
import io.mdp.crypto.json.Json;
import io.mdp.crypto.json.LevelArrays;
import io.mdp.crypto.rest.ResyncScheduler;
import io.mdp.crypto.rest.SnapshotFetcher;
import io.mdp.crypto.rest.WeightBudget;
import io.mdp.crypto.sink.BookEmitter;
import io.mdp.crypto.ws.WsConnection;
import io.mdp.sbe.AggressorSide;
import io.mdp.sbe.FeedEventType;
import io.mdp.sbe.Side;
import org.agrona.DirectBuffer;
import org.agrona.ExpandableRingBuffer;
import org.agrona.MutableDirectBuffer;
import org.agrona.concurrent.EpochNanoClock;
import org.agrona.concurrent.MessageHandler;
import org.agrona.concurrent.UnsafeBuffer;
import org.agrona.concurrent.status.AtomicCounter;

/**
 * One Binance spot WebSocket connection and the books of its symbols (design §5.2). Per symbol:
 * <ol>
 *   <li>Buffer depth diffs from the stream and note the first event's {@code U}.</li>
 *   <li>Request a REST snapshot through the {@link ResyncScheduler} (rate limited, §5.5).</li>
 *   <li>If the snapshot's {@code lastUpdateId} is below that {@code U}, request another one.</li>
 *   <li>Load the snapshot, then replay the buffered diffs: drop those with {@code u <= lastUpdateId}, and
 *       require each applied event to have {@code U <= lastUpdateId + 1}, then {@code U == previous u + 1}.</li>
 *   <li>Live: a later event with {@code U > previous u + 1} is a gap. Only that symbol goes stale and resyncs.</li>
 * </ol>
 * A disconnect makes every symbol of the connection stale; they resync once it reconnects. Quantities are
 * absolute and 0 deletes a level; the full book is kept in a {@link PriceBook} and the top
 * {@code mdp.book.depth} levels are published as CME-style level updates.
 * <p>
 * Settings (channel settings {@code mdp.channel.<id>.binance.*} override the {@code mdp.binance.*} ones):
 * <ul>
 *   <li>{@code binance.symbols}: comma-separated, e.g. {@code BTCUSDT,ETHUSDT}</li>
 *   <li>{@code mdp.binance.ws.url} (default {@code wss://data-stream.binance.vision}), {@code mdp.binance.rest.url}
 *       (default {@code https://data-api.binance.vision}); these are the market-data-only endpoints</li>
 *   <li>{@code mdp.binance.symbol.<SYMBOL>.instrumentId} (default {@code channelId * 1000 + position}),
 *       {@code .priceExponent} and {@code .sizeExponent} (default -8, which is exact for every Binance
 *       number), {@code .tickSize} and {@code .lotSize} (decimal strings, published in the definition)</li>
 *   <li>{@code mdp.binance.snapshot.limit} (default 1000, weight 50: on liquid books with fine ticks such as BTCUSDT
 *       at 0.01, 100 levels span about a dollar and the top 10 soon moves past them; see {@link PriceBook#covered()}), {@code mdp.binance.snapshot.maxInFlight} (2),
 *       {@code mdp.binance.depthStream} ({@code @depth@100ms}), {@code mdp.binance.trades} (true)</li>
 * </ul>
 * All methods run on the feed thread. Steady-state processing does not allocate.
 */
public final class BinanceChannel implements FeedChannel
{
    enum State
    {
        DISCONNECTED, BUFFERING, LIVE, FAILED
    }

    private static final System.Logger LOG = System.getLogger("mdp.binance");
    private static final long NONE = Long.MIN_VALUE;
    private static final long MS_TO_NS = 1_000_000L;

    private static final byte[] DATA = bytes("data");
    private static final byte[] EVENT = bytes("e");
    private static final byte[] SYMBOL = bytes("s");
    private static final byte[] FIRST_ID = bytes("U");
    private static final byte[] LAST_ID = bytes("u");
    private static final byte[] EVENT_TIME = bytes("E");
    private static final byte[] BIDS_DIFF = bytes("b");
    private static final byte[] ASKS_DIFF = bytes("a");
    private static final byte[] DEPTH_UPDATE = bytes("depthUpdate");
    private static final byte[] TRADE = bytes("trade");
    private static final byte[] TRADE_ID = bytes("t");
    private static final byte[] PRICE = bytes("p");
    private static final byte[] QUANTITY = bytes("q");
    private static final byte[] TRADE_TIME = bytes("T");
    private static final byte[] BUYER_MAKER = bytes("m");
    private static final byte[] LAST_UPDATE_ID = bytes("lastUpdateId");
    private static final byte[] BIDS = bytes("bids");
    private static final byte[] ASKS = bytes("asks");

    private final int channelId;
    private final int venueId;
    private final NormalizedSink sink;
    private final EpochNanoClock clock;
    private final Symbol[] symbols;
    private final WsConnection ws;
    private final SnapshotFetcher fetcher;
    private final WeightBudget budget;
    private final ResyncScheduler scheduler;
    private final BookEmitter emitter;
    private final int snapshotLimit;
    private final int pollLimit;
    private final UnsafeBuffer scratch;

    private final MessageHandler frameHandler = this::onWsRecord;
    private final MessageHandler snapshotHandler = this::onSnapshotRecord;
    private final ResyncScheduler.Issuer issuer = this::issueSnapshot;
    private final ExpandableRingBuffer.MessageConsumer replayer = this::replayOne;
    private final LevelArrays.LevelConsumer bidSetter = (price, size) -> this.current.book.set(Side.BUY, price, size);
    private final LevelArrays.LevelConsumer askSetter = (price, size) -> this.current.book.set(Side.SELL, price, size);
    private final LevelArrays.LevelConsumer bidLoader = (price, size) -> this.current.book.snapshotLevel(Side.BUY, price, size);
    private final LevelArrays.LevelConsumer askLoader = (price, size) -> this.current.book.snapshotLevel(Side.SELL, price, size);

    private final AtomicCounter frames;
    private final AtomicCounter depthEvents;
    private final AtomicCounter trades;
    private final AtomicCounter gaps;
    private final AtomicCounter duplicates;
    private final AtomicCounter snapshotsRequested;
    private final AtomicCounter snapshotsApplied;
    private final AtomicCounter snapshotsTooOld;
    private final AtomicCounter coverageResyncs;
    private final AtomicCounter parseErrors;
    private final AtomicCounter bufferOverflows;
    private final AtomicCounter disconnects;

    /** Sees every depth event of a connected session, in arrival order. For verification tools and tests. */
    interface DepthTap
    {
        void onDepth(int symbolIndex, DirectBuffer buffer, int from, int to);
    }

    DepthTap depthTap;
    private boolean started;
    private boolean connected;
    private long nowNs;
    private long frameSeq;
    private long requestSeq;
    private Symbol current;
    private boolean replayFailed;
    /** Symbol of the record being handled, to know whom a dropped message belonged to. */
    private Symbol touched;
    private boolean staleNoticeLost;

    public BinanceChannel(final ChannelContext ctx, final int venueId, final WeightBudget budget)
    {
        final MdpConfig config = ctx.config();
        this.channelId = ctx.channelId();
        this.venueId = venueId;
        this.sink = ctx.sink();
        this.clock = ctx.clock();
        this.budget = budget;
        this.pollLimit = config.getInt("mdp.pollLimit", 16);
        this.emitter = new BookEmitter(sink, venueId, channelId);

        final String symbolList = setting(config, "binance.symbols", null);
        if (null == symbolList || symbolList.isBlank())
        {
            throw new IllegalArgumentException("no symbols: set mdp.binance.symbols or mdp.channel." + channelId +
                ".binance.symbols");
        }
        final int depth = config.getInt("mdp.book.depth", 10);
        snapshotLimit = config.getInt("mdp.binance.snapshot.limit", 1000);
        if (snapshotLimit <= depth)
        {
            throw new IllegalArgumentException("mdp.binance.snapshot.limit must exceed mdp.book.depth");
        }
        final int capacity = config.getInt("mdp.binance.book.capacity", Math.max(1000, 2 * snapshotLimit));
        final int bufferBytes = config.getInt("mdp.binance.syncBufferBytes", 4 * 1024 * 1024);
        final String restBase = setting(config, "binance.rest.url", "https://data-api.binance.vision");
        final String depthStream = config.get("mdp.binance.depthStream", "@depth@100ms");
        final boolean withTrades = config.getBoolean("mdp.binance.trades", true);

        final List<Symbol> list = new ArrayList<>();
        final StringBuilder streams = new StringBuilder();
        for (final String raw : symbolList.split(","))
        {
            final String name = raw.trim().toUpperCase(Locale.ROOT);
            if (name.isEmpty())
            {
                continue;
            }
            final Symbol s = new Symbol(list.size(), name, config, depth, capacity, bufferBytes, restBase);
            list.add(s);
            final String lower = name.toLowerCase(Locale.ROOT);
            streams.append(streams.isEmpty() ? "" : "/").append(lower).append(depthStream);
            if (withTrades)
            {
                streams.append('/').append(lower).append("@trade");
            }
        }
        symbols = list.toArray(new Symbol[0]);

        final String wsBase = setting(config, "binance.ws.url", "wss://data-stream.binance.vision");
        final int maxFrame = config.getInt("mdp.binance.ws.maxFrameBytes", 256 * 1024);
        ws = new WsConnection("binance-" + channelId, URI.create(wsBase + "/stream?streams=" + streams),
            clock,
            config.getInt("mdp.binance.ws.ringBytes", 16 * 1024 * 1024),
            maxFrame,
            config.getLong("mdp.binance.ws.reconnectMinMillis", 250),
            config.getLong("mdp.binance.ws.reconnectMaxMillis", 30_000),
            config.getLong("mdp.binance.ws.idleTimeoutMillis", 60_000));
        fetcher = new SnapshotFetcher("binance-" + channelId, config.getInt("mdp.binance.rest.ringBytes", 16 * 1024 * 1024),
            "X-MBX-USED-WEIGHT-1M", Duration.ofMillis(config.getLong("mdp.binance.rest.timeoutMillis", 10_000)));
        scheduler = new ResyncScheduler(budget, snapshotWeight(snapshotLimit),
            config.getInt("mdp.binance.snapshot.maxInFlight", 2), symbols.length);
        scratch = new UnsafeBuffer(new byte[maxFrame + 8]);

        final MetricsRegistry m = ctx.metrics();
        final String ch = String.valueOf(channelId);
        frames = m.counter("mdp.crypto.frames", "channel", ch);
        depthEvents = m.counter("mdp.crypto.depth_events", "channel", ch);
        trades = m.counter("mdp.crypto.trades", "channel", ch);
        gaps = m.counter("mdp.crypto.gaps", "channel", ch);
        duplicates = m.counter("mdp.crypto.duplicates", "channel", ch);
        snapshotsRequested = m.counter("mdp.crypto.snapshots.requested", "channel", ch);
        snapshotsApplied = m.counter("mdp.crypto.snapshots.applied", "channel", ch);
        snapshotsTooOld = m.counter("mdp.crypto.snapshots.too_old", "channel", ch);
        coverageResyncs = m.counter("mdp.crypto.coverage_resyncs", "channel", ch);
        parseErrors = m.counter("mdp.crypto.parse_errors", "channel", ch);
        bufferOverflows = m.counter("mdp.crypto.sync_buffer_overflows", "channel", ch);
        disconnects = m.counter("mdp.crypto.disconnects", "channel", ch);
        LOG.log(System.Logger.Level.INFO, "channel " + channelId + ": " + symbols.length + " symbols, " + ws.name() +
            " -> " + wsBase + ", snapshots from " + restBase + " (limit " + snapshotLimit + ")");
    }

    /** Request weight of {@code GET /api/v3/depth} by limit (Binance spot docs). */
    static int snapshotWeight(final int limit)
    {
        return limit <= 100 ? 5 : limit <= 500 ? 25 : limit <= 1000 ? 50 : 250;
    }

    public int channelId()
    {
        return channelId;
    }

    public int doWork(final long nowNs)
    {
        this.nowNs = nowNs;
        if (!started)
        {
            started = true;
            publishDefinitions();
            ws.start();
        }
        int work = ws.poll(frameHandler, pollLimit);
        if (ws.pollOverflow())
        {
            onClosed();
        }
        work += fetcher.poll(snapshotHandler, 2);
        if (staleNoticeLost)
        {
            checkSinkDrop();
        }
        if (connected)
        {
            work += scheduler.poll(nowNs, issuer);
        }
        return work;
    }

    public void close()
    {
        ws.close();
        fetcher.close();
    }

    // ------------------------------------------------------------------ inspection (tests, tools)

    public int symbolCount()
    {
        return symbols.length;
    }

    public long instrumentId(final int index)
    {
        return symbols[index].instrumentId;
    }

    public boolean isLive(final int index)
    {
        return symbols[index].state == State.LIVE;
    }

    public boolean allLive()
    {
        for (final Symbol s : symbols)
        {
            if (s.state != State.LIVE)
            {
                return false;
            }
        }
        return true;
    }

    public PriceBook book(final int index)
    {
        return symbols[index].book;
    }

    public long gaps()
    {
        return gaps.get();
    }

    public long snapshotsRequested()
    {
        return snapshotsRequested.get();
    }

    public long snapshotsApplied()
    {
        return snapshotsApplied.get();
    }

    public long snapshotsTooOld()
    {
        return snapshotsTooOld.get();
    }

    public long coverageResyncs()
    {
        return coverageResyncs.get();
    }

    public long disconnects()
    {
        return disconnects.get();
    }

    public long parseErrors()
    {
        return parseErrors.get();
    }

    public long depthEvents()
    {
        return depthEvents.get();
    }

    public long tradesSeen()
    {
        return trades.get();
    }

    // ------------------------------------------------------------------ WebSocket records

    private void onWsRecord(final int msgTypeId, final MutableDirectBuffer buffer, final int index, final int length)
    {
        switch (msgTypeId)
        {
            case WsConnection.MSG_FRAME ->
            {
                frames.increment();
                frameSeq++;
                final long receiveTimeNs = buffer.getLong(index);
                final int start = Json.skipWhitespace(buffer, index + WsConnection.FRAME_HEADER, index + length);
                touched = null;
                onFrame(buffer, start, index + length, receiveTimeNs);
            }
            case WsConnection.MSG_OPEN -> onOpen();
            case WsConnection.MSG_CLOSED -> onClosed();
            default ->
            {
            }
        }
        checkSinkDrop();
    }

    /**
     * Output lost to back-pressure leaves downstream books wrong, so the symbol concerned goes stale and starts
     * over, or all of them if it is not known which (see {@link NormalizedSink#pollDropped()}).
     */
    private void checkSinkDrop()
    {
        if (!sink.pollDropped() && !staleNoticeLost)
        {
            return;
        }
        final Symbol s = staleNoticeLost ? null : touched;
        LOG.log(System.Logger.Level.WARNING, "channel " + channelId + ": output dropped under back-pressure, resyncing " +
            (null == s ? "every symbol" : s.name));
        if (null == s)
        {
            FeedEvents.emit(sink, venueId, channelId, FeedEventType.BOOK_STALE, 0, 0, 0, clock.nanoTime());
            for (final Symbol each : symbols)
            {
                resync(each, 0, 0);
            }
        }
        else
        {
            if (s.state != State.LIVE) // resync announces it only for a live symbol
            {
                FeedEvents.emit(sink, venueId, channelId, FeedEventType.BOOK_STALE, s.instrumentId, 0, 0, clock.nanoTime());
            }
            resync(s, 0, 0);
        }
        staleNoticeLost = sink.pollDropped();
    }

    private void onOpen()
    {
        connected = true;
        FeedEvents.emit(sink, venueId, channelId, FeedEventType.LINE_UP, 0, 0, 0, 0, clock.nanoTime());
        for (final Symbol s : symbols)
        {
            if (s.state != State.FAILED)
            {
                s.startBuffering();
            }
        }
    }

    private void onClosed()
    {
        if (!connected)
        {
            return;
        }
        connected = false;
        disconnects.increment();
        final long timeNs = clock.nanoTime();
        FeedEvents.emit(sink, venueId, channelId, FeedEventType.LINE_DOWN, 0, 0, 0, 0, timeNs);
        scheduler.cancelAll();
        for (final Symbol s : symbols)
        {
            if (s.state == State.LIVE)
            {
                FeedEvents.emit(sink, venueId, channelId, FeedEventType.BOOK_STALE, s.instrumentId, 0, 0, timeNs);
            }
            if (s.state != State.FAILED)
            {
                s.state = State.DISCONNECTED;
            }
            s.requestId = 0;
            s.awaitingSnapshot = false;
            s.clearBuffer();
        }
    }

    private void onFrame(final DirectBuffer b, final int start, final int end, final long receiveTimeNs)
    {
        if (!connected)
        {
            return;
        }
        final int data = Json.valueOf(b, start, end, DATA);
        if (data < 0)
        {
            return; // subscription acks and other control messages
        }
        final int dataEnd = Json.skipValue(b, data, end);
        if (dataEnd < 0)
        {
            parseErrors.increment();
            return;
        }
        final int type = Json.valueOf(b, data, dataEnd, EVENT);
        if (Json.stringEquals(b, type, dataEnd, DEPTH_UPDATE))
        {
            onDepth(b, data, dataEnd, receiveTimeNs);
        }
        else if (Json.stringEquals(b, type, dataEnd, TRADE))
        {
            onTrade(b, data, dataEnd, receiveTimeNs);
        }
    }

    private void onDepth(final DirectBuffer b, final int data, final int end, final long receiveTimeNs)
    {
        final Symbol s = lookup(b, Json.valueOf(b, data, end, SYMBOL), end);
        if (null == s)
        {
            return;
        }
        touched = s;
        depthEvents.increment();
        if (null != depthTap)
        {
            depthTap.onDepth(s.index, b, data, end);
        }
        final long first = Json.parseLong(b, Json.valueOf(b, data, end, FIRST_ID), end);
        final long last = Json.parseLong(b, Json.valueOf(b, data, end, LAST_ID), end);
        if (first == Json.NO_VALUE || last == Json.NO_VALUE)
        {
            parseErrors.increment();
            resync(s, first, last);
            return;
        }
        switch (s.state)
        {
            case BUFFERING -> bufferEvent(s, b, data, end, receiveTimeNs, first);
            case LIVE ->
            {
                if (last <= s.lastId)
                {
                    duplicates.increment();
                }
                else if (first > s.lastId + 1)
                {
                    gaps.increment();
                    LOG.log(System.Logger.Level.WARNING, s.name + ": update-id gap " + (s.lastId + 1) + ".." +
                        (first - 1) + ", resyncing");
                    resync(s, s.lastId + 1, first - 1);
                    bufferEvent(s, b, data, end, receiveTimeNs, first);
                }
                else if (!apply(s, b, data, end, receiveTimeNs, last))
                {
                    resync(s, last, last);
                }
            }
            default ->
            {
            }
        }
    }

    /** Applies one diff to a live (or just-loaded) book. @return false if the symbol must resync */
    private boolean apply(
        final Symbol s, final DirectBuffer b, final int data, final int end, final long receiveTimeNs, final long last)
    {
        final long eventTime = Json.parseLong(b, Json.valueOf(b, data, end, EVENT_TIME), end);
        current = s;
        emitter.begin(s.instrumentId, s.priceExponent, s.sizeExponent, last, frameSeq,
            eventTime == Json.NO_VALUE ? 0 : eventTime * MS_TO_NS, receiveTimeNs, false);
        final int bids = LevelArrays.forEach(b, Json.valueOf(b, data, end, BIDS_DIFF), end,
            s.priceExponent, s.sizeExponent, bidSetter);
        final int asks = bids < 0 ? -1 : LevelArrays.forEach(b, Json.valueOf(b, data, end, ASKS_DIFF), end,
            s.priceExponent, s.sizeExponent, askSetter);
        emitter.end();
        s.lastId = last;
        if (bids < 0 || asks < 0)
        {
            parseErrors.increment();
            LOG.log(System.Logger.Level.WARNING, s.name + ": malformed depth event, resyncing");
            return false;
        }
        if (!s.book.covered())
        {
            coverageResyncs.increment();
            LOG.log(System.Logger.Level.INFO, s.name + ": top of book reached past the snapshot depth, resyncing");
            return false;
        }
        return true;
    }

    private void bufferEvent(
        final Symbol s, final DirectBuffer b, final int data, final int end, final long receiveTimeNs, final long first)
    {
        final int length = end - data;
        scratch.putLong(0, receiveTimeNs);
        scratch.putBytes(8, b, data, length);
        if (!s.buffer.append(scratch, 0, length + 8))
        {
            bufferOverflows.increment();
            s.clearBuffer(); // start over from this event; a pending snapshot is checked against it
            s.firstId = NONE;
            if (!s.buffer.append(scratch, 0, length + 8))
            {
                return;
            }
        }
        if (s.firstId == NONE)
        {
            s.firstId = first;
        }
        requestSnapshot(s);
    }

    /** Leaves the symbol stale and buffering; the next diff requests a fresh snapshot. */
    private void resync(final Symbol s, final long fromSeq, final long toSeq)
    {
        if (s.state == State.LIVE)
        {
            FeedEvents.emit(sink, venueId, channelId, FeedEventType.BOOK_STALE, s.instrumentId,
                Math.max(0, fromSeq), Math.max(0, toSeq), clock.nanoTime());
        }
        if (s.state == State.LIVE || s.state == State.BUFFERING)
        {
            s.state = State.BUFFERING;
            s.clearBuffer();
            s.firstId = NONE;
        }
    }

    private void onTrade(final DirectBuffer b, final int data, final int end, final long receiveTimeNs)
    {
        final Symbol s = lookup(b, Json.valueOf(b, data, end, SYMBOL), end);
        if (null == s)
        {
            return;
        }
        touched = s;
        final long tradeId = Json.parseLong(b, Json.valueOf(b, data, end, TRADE_ID), end);
        final long price = Decimals.parseQuoted(b, Json.valueOf(b, data, end, PRICE), end, s.priceExponent);
        final long size = Decimals.parseQuoted(b, Json.valueOf(b, data, end, QUANTITY), end, s.sizeExponent);
        final long tradeTime = Json.parseLong(b, Json.valueOf(b, data, end, TRADE_TIME), end);
        if (tradeId == Json.NO_VALUE || price == Decimals.INVALID || size == Decimals.INVALID)
        {
            parseErrors.increment();
            return;
        }
        trades.increment();
        final boolean buyerIsMaker = Json.isTrue(b, Json.valueOf(b, data, end, BUYER_MAKER), end);
        sink.trade()
            .venueId(venueId)
            .aggressorSide(buyerIsMaker ? AggressorSide.SELL : AggressorSide.BUY)
            .priceExponent((byte)s.priceExponent)
            .channelId(channelId)
            .instrumentId(s.instrumentId)
            .priceMantissa(price)
            .size(size)
            .numOrders(0)
            .tradeId(tradeId)
            .instrumentSeq(tradeId)
            .packetSeq(frameSeq)
            .exchangeTimeNs(tradeTime == Json.NO_VALUE ? 0 : tradeTime * MS_TO_NS)
            .receiveTimeNs(receiveTimeNs)
            .sizeExponent((byte)s.sizeExponent)
            .flags().clear().lastInEvent(true);
        sink.commit();
    }

    // ------------------------------------------------------------------ snapshots

    private void requestSnapshot(final Symbol s)
    {
        if (!s.awaitingSnapshot)
        {
            s.awaitingSnapshot = true;
            scheduler.request(s.index);
        }
    }

    private void issueSnapshot(final int index)
    {
        final Symbol s = symbols[index];
        s.requestId = ++requestSeq;
        snapshotsRequested.increment();
        fetcher.get(s.requestId, index, s.snapshotUrl);
    }

    private void onSnapshotRecord(final int status, final MutableDirectBuffer b, final int index, final int length)
    {
        touched = symbols[b.getInt(index + SnapshotFetcher.TAG_OFFSET)];
        applySnapshot(status, b, index, length);
        checkSinkDrop();
    }

    private void applySnapshot(final int status, final MutableDirectBuffer b, final int index, final int length)
    {
        scheduler.onComplete();
        budget.onResponse(status, b.getInt(index + SnapshotFetcher.USED_WEIGHT_OFFSET),
            b.getInt(index + SnapshotFetcher.RETRY_AFTER_OFFSET), nowNs);
        final Symbol s = symbols[b.getInt(index + SnapshotFetcher.TAG_OFFSET)];
        if (b.getLong(index + SnapshotFetcher.REQUEST_ID_OFFSET) != s.requestId || s.state != State.BUFFERING)
        {
            return; // superseded by a disconnect
        }
        s.requestId = 0;
        s.awaitingSnapshot = false;

        if (status != 200)
        {
            if (status == 429 || status == 418)
            {
                requestSnapshot(s); // the budget holds it back until Retry-After
            }
            else if (status >= 400 && status < 500)
            {
                fail(s, "snapshot request rejected with HTTP " + status);
            }
            else
            {
                budget.pauseUntil(nowNs + 1_000_000_000L);
                requestSnapshot(s);
            }
            return;
        }
        if (s.firstId == NONE)
        {
            return; // nothing buffered since a resync: the next diff requests a fresh snapshot
        }

        final int start = Json.skipWhitespace(b, index + SnapshotFetcher.BODY_OFFSET, index + length);
        final int end = index + length;
        final long lastUpdateId = Json.parseLong(b, Json.valueOf(b, start, end, LAST_UPDATE_ID), end);
        if (lastUpdateId == Json.NO_VALUE)
        {
            fail(s, "snapshot without lastUpdateId");
            return;
        }
        if (lastUpdateId < s.firstId)
        {
            snapshotsTooOld.increment();
            requestSnapshot(s);
            return;
        }

        current = s;
        s.book.beginSnapshot();
        final int bidLevels = LevelArrays.forEach(b, Json.valueOf(b, start, end, BIDS), end,
            s.priceExponent, s.sizeExponent, bidLoader);
        final int askLevels = LevelArrays.forEach(b, Json.valueOf(b, start, end, ASKS), end,
            s.priceExponent, s.sizeExponent, askLoader);
        if (bidLevels < 0 || askLevels < 0)
        {
            fail(s, "snapshot does not parse at priceExponent " + s.priceExponent + ", sizeExponent " + s.sizeExponent);
            return;
        }
        final long timeNs = clock.nanoTime();
        emitter.begin(s.instrumentId, s.priceExponent, s.sizeExponent, lastUpdateId, 0, 0, timeNs, true);
        s.book.endSnapshot(bidLevels, askLevels, snapshotLimit);
        emitter.end();
        s.lastId = lastUpdateId;
        snapshotsApplied.increment();

        replayFailed = false;
        current = s;
        s.buffer.forEach(replayer, Integer.MAX_VALUE);
        s.clearBuffer();
        if (replayFailed)
        {
            s.firstId = NONE; // stays BUFFERING; the next diff requests another snapshot
            return;
        }
        s.state = State.LIVE;
        s.firstId = NONE;
        FeedEvents.emit(sink, venueId, channelId, FeedEventType.RECOVERY_COMPLETE, s.instrumentId,
            lastUpdateId, s.lastId, clock.nanoTime());
    }

    private boolean replayOne(final MutableDirectBuffer b, final int offset, final int length, final int headOffset)
    {
        final Symbol s = current;
        final long receiveTimeNs = b.getLong(offset);
        final int data = offset + 8;
        final int end = offset + length;
        final long first = Json.parseLong(b, Json.valueOf(b, data, end, FIRST_ID), end);
        final long last = Json.parseLong(b, Json.valueOf(b, data, end, LAST_ID), end);
        if (last <= s.lastId)
        {
            return true; // already in the snapshot
        }
        if (first > s.lastId + 1)
        {
            gaps.increment();
            replayFailed = true;
            return false;
        }
        if (!apply(s, b, data, end, receiveTimeNs, last))
        {
            replayFailed = true;
            return false;
        }
        current = s;
        return true;
    }

    private void fail(final Symbol s, final String reason)
    {
        LOG.log(System.Logger.Level.ERROR, s.name + ": " + reason + "; symbol disabled (stale) until restart");
        s.state = State.FAILED;
        s.clearBuffer();
    }

    // ------------------------------------------------------------------ helpers

    private void publishDefinitions()
    {
        final long timeNs = clock.nanoTime();
        final byte[] securityType = Arrays.copyOf(bytes("CRYPTO"), 8);
        final byte[] currency = new byte[3];
        for (final Symbol s : symbols)
        {
            sink.instrumentDefinition()
                .venueId(venueId)
                .priceExponent((byte)s.priceExponent)
                .channelId(channelId)
                .instrumentId(s.instrumentId)
                .minPriceIncrement(s.tickSize)
                .displayFactor(0)
                .putSymbol(Arrays.copyOf(s.nameBytes, 32), 0)
                .putSecurityType(securityType, 0)
                .putCurrency(currency, 0)
                .exchangeTimeNs(0)
                .receiveTimeNs(timeNs)
                .lotSize(s.lotSize)
                .sizeExponent((byte)s.sizeExponent);
            sink.commit();
        }
    }

    private Symbol lookup(final DirectBuffer b, final int pos, final int end)
    {
        if (pos < 0 || b.getByte(pos) != '"')
        {
            return null;
        }
        final int close = Json.stringEnd(b, pos, end);
        for (final Symbol s : symbols)
        {
            if (Json.equals(b, pos + 1, close, s.nameBytes))
            {
                return s;
            }
        }
        return null;
    }

    private String setting(final MdpConfig config, final String name, final String defaultValue)
    {
        return config.channelSetting(channelId, name, config.get("mdp." + name, defaultValue));
    }

    private static byte[] bytes(final String s)
    {
        return s.getBytes(StandardCharsets.US_ASCII);
    }

    private final class Symbol
    {
        final int index;
        final String name;
        final byte[] nameBytes;
        final long instrumentId;
        final int priceExponent;
        final int sizeExponent;
        final long tickSize;
        final long lotSize;
        final String snapshotUrl;
        final PriceBook book;
        final ExpandableRingBuffer buffer;
        State state = State.DISCONNECTED;
        long firstId = NONE;
        long lastId;
        long requestId;
        boolean awaitingSnapshot;

        Symbol(
            final int index,
            final String name,
            final MdpConfig config,
            final int depth,
            final int capacity,
            final int bufferBytes,
            final String restBase)
        {
            final String prefix = "mdp.binance.symbol." + name + ".";
            this.index = index;
            this.name = name;
            this.nameBytes = bytes(name);
            this.instrumentId = config.getLong(prefix + "instrumentId", channelId * 1000L + index + 1);
            this.priceExponent = config.getInt(prefix + "priceExponent", -8);
            this.sizeExponent = config.getInt(prefix + "sizeExponent", -8);
            this.tickSize = decimal(config.get(prefix + "tickSize", null), priceExponent);
            this.lotSize = decimal(config.get(prefix + "lotSize", null), sizeExponent);
            this.snapshotUrl = restBase + "/api/v3/depth?symbol=" + name + "&limit=" + snapshotLimit;
            this.book = new PriceBook(depth, capacity);
            this.book.listener(emitter);
            this.buffer = new ExpandableRingBuffer(Math.min(64 * 1024, bufferBytes), bufferBytes, true);
        }

        /** Empties the sync buffer, keeping its current capacity (no reallocation). */
        void clearBuffer()
        {
            buffer.reset(buffer.capacity());
        }

        void startBuffering()
        {
            state = State.BUFFERING;
            clearBuffer();
            firstId = NONE;
            requestId = 0;
            awaitingSnapshot = false;
        }

        private static long decimal(final String value, final int exponent)
        {
            if (null == value)
            {
                return 0;
            }
            final UnsafeBuffer b = new UnsafeBuffer(bytes(value));
            final long mantissa = Decimals.parse(b, 0, b.capacity(), exponent);
            if (mantissa == Decimals.INVALID)
            {
                throw new IllegalArgumentException(value + " does not fit exponent " + exponent);
            }
            return mantissa;
        }
    }
}
