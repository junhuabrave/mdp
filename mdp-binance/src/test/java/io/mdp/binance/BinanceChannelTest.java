package io.mdp.binance;

import java.lang.management.ManagementFactory;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;

import io.mdp.client.book.BookListener;
import io.mdp.client.book.BookManager;
import io.mdp.client.book.PriceLevelBook;
import io.mdp.client.consumer.NormalizedDispatcher;
import io.mdp.core.api.ChannelContext;
import io.mdp.core.config.MdpConfig;
import io.mdp.core.metrics.MetricsRegistry;
import io.mdp.core.sink.AbstractNormalizedSink;
import io.mdp.core.sink.BackPressurePolicy;
import io.mdp.core.sink.NormalizedSink;
import io.mdp.sbe.BookType;
import io.mdp.sbe.BookUpdateEncoder;
import io.mdp.sbe.FeedEventDecoder;
import io.mdp.sbe.FeedEventType;
import io.mdp.sbe.Side;
import io.mdp.sbe.TradeDecoder;
import org.agrona.MutableDirectBuffer;
import org.agrona.concurrent.SystemEpochNanoClock;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * {@link BinanceChannel} against {@link FakeBinanceVenue}: initial sync of five symbols while the stream
 * is busy, and each failure case of design §5.2 and §5.5. The test thread is the feed thread.
 */
class BinanceChannelTest
{
    private static final String[] SYMBOLS = { "BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT", "XRPUSDT" };
    private static final long MID = 6_500_000_000_000L; // 65,000.00000000
    private static final long TICK = 1_000_000L;        // 0.01
    private static final int DEPTH = 10;
    private static final long TIMEOUT_MS = 10_000;

    private final List<String> events = Collections.synchronizedList(new ArrayList<>());
    private final List<Long> tradeIds = new ArrayList<>();
    private FakeBinanceVenue venue;
    private BinanceChannel channel;
    private BookManager books;
    private boolean dropNextBookUpdate;

    @AfterEach
    void tearDown()
    {
        if (null != channel)
        {
            channel.close();
        }
        if (null != venue)
        {
            venue.close();
        }
    }

    private void start(final String... extraConfig)
    {
        venue = new FakeBinanceVenue(SYMBOLS);
        for (final String s : SYMBOLS)
        {
            venue.seed(s, MID, TICK, 150);
        }
        startChannel(extraConfig);
    }

    private void startChannel(final String... extraConfig)
    {
        final List<String> kv = new ArrayList<>(List.of(
            "mdp.protocol", "binance-spot",
            "mdp.binance.symbols", String.join(",", SYMBOLS),
            "mdp.binance.ws.url", venue.wsUrl(),
            "mdp.binance.rest.url", venue.restUrl(),
            "mdp.binance.ws.reconnectMinMillis", "50",
            "mdp.binance.ws.reconnectMaxMillis", "200",
            "mdp.binance.ws.ringBytes", String.valueOf(4 * 1024 * 1024),
            "mdp.binance.rest.ringBytes", String.valueOf(4 * 1024 * 1024),
            "mdp.book.depth", String.valueOf(DEPTH)));
        kv.addAll(List.of(extraConfig));
        final MdpConfig config = MdpConfig.of(kv.toArray(new String[0]));
        final MetricsRegistry metrics = MetricsRegistry.local();
        books = new BookManager(DEPTH, new BookListener()
        {
            public void onFeedEvent(final FeedEventDecoder event)
            {
                events.add(event.eventType() + ":" + event.instrumentId());
            }

            public void onTrade(final TradeDecoder trade)
            {
                tradeIds.add(trade.tradeId());
            }
        });
        final NormalizedSink sink = new DroppingSink(new NormalizedDispatcher(books), metrics);
        channel = (BinanceChannel)new BinanceSpotProtocol().newChannel(
            new ChannelContext(1, sink, metrics, config, new SystemEpochNanoClock(), null));
    }

    @Test
    void syncsFiveSymbolsWhileTheStreamIsBusyAndTracksTheVenue()
    {
        start();
        // keep the stream busy during the sync, so buffering, the U/u checks and replay all run
        pumpWhilePublishing(() -> channel.allLive(), 3);
        assertBooksLive();

        for (int i = 0; i < 5_000; i++)
        {
            venue.randomUpdate(SYMBOLS[i % SYMBOLS.length], MID, TICK, 40);
            if (i % 50 == 0)
            {
                pumpOnce();
            }
        }
        venue.trade("BTCUSDT", 77, MID, 12_345_678L, true);
        awaitBooksMatchVenue();
        pump(() -> tradeIds.contains(77L), "trade");

        assertEquals(0, channel.gaps());
        assertEquals(SYMBOLS.length, channel.snapshotsApplied());
        assertEquals(0, channel.parseErrors());
        assertEquals(0, channel.coverageResyncs());
        assertTrue(channel.depthEvents() > 5_000);
    }

    @Test
    void snapshotOlderThanTheFirstBufferedEventIsFetchedAgain()
    {
        venue = new FakeBinanceVenue(SYMBOLS);
        for (final String s : SYMBOLS)
        {
            venue.seed(s, MID, TICK, 150);
        }
        venue.freezeSnapshot("ETHUSDT"); // taken before the connection exists: older than anything it will buffer
        startChannel();
        pumpWhilePublishing(() -> channel.allLive(), 3);

        assertTrue(channel.snapshotsTooOld() >= 1, "stale snapshot detected");
        assertEquals(SYMBOLS.length, channel.snapshotsApplied(), "the stale one was not applied");
        awaitBooksMatchVenue();
    }

    @Test
    void updateIdGapMakesOnlyThatSymbolStaleUntilItResyncs()
    {
        start();
        pumpWhilePublishing(() -> channel.allLive(), 3);
        events.clear();

        venue.dropNextUpdate("SOLUSDT");
        venue.randomUpdate("SOLUSDT", MID, TICK, 40); // never sent
        venue.randomUpdate("SOLUSDT", MID, TICK, 40); // U jumps: gap
        final long sol = channel.instrumentId(2);
        pump(() -> events.contains(FeedEventType.BOOK_STALE + ":" + sol), "SOLUSDT stale");
        for (int i = 0; i < SYMBOLS.length; i++)
        {
            if (i != 2)
            {
                assertTrue(channel.isLive(i), SYMBOLS[i] + " unaffected");
                assertFalse(books.book(BookType.MBP, channel.instrumentId(i)).isStale());
            }
        }
        assertTrue(books.book(BookType.MBP, sol).isStale());

        pumpWhilePublishing(() -> channel.allLive(), 1);
        assertEquals(1, channel.gaps());
        assertEquals(1, events.stream().filter(e -> e.startsWith(FeedEventType.BOOK_STALE.name())).count(),
            "only one symbol went stale");
        awaitBooksMatchVenue();
    }

    @Test
    void disconnectDuringSyncResyncsEverySymbolAndIgnoresLateSnapshots()
    {
        venue = new FakeBinanceVenue(SYMBOLS);
        for (final String s : SYMBOLS)
        {
            venue.seed(s, MID, TICK, 150);
        }
        venue.holdSnapshots(true);
        startChannel();
        pumpWhilePublishing(() -> venue.depthRequests().size() >= 2, 1);

        venue.disconnectAll();
        pump(() -> channel.disconnects() == 1, "disconnect seen");
        venue.releaseSnapshots(); // answers to requests from the dead session must be ignored
        pumpWhilePublishing(() -> channel.allLive(), 3);

        assertTrue(venue.connects() >= 2, "reconnected");
        assertEquals(SYMBOLS.length, channel.snapshotsApplied(), "only snapshots of the new session applied");
        assertTrue(events.contains(FeedEventType.LINE_DOWN + ":0"));
        awaitBooksMatchVenue();
    }

    @Test
    void rateLimitPausesSnapshotsForRetryAfterAndABanStopsThemLonger()
    {
        venue = new FakeBinanceVenue(SYMBOLS);
        for (final String s : SYMBOLS)
        {
            venue.seed(s, MID, TICK, 150);
        }
        venue.scriptNext(r -> FakeBinanceVenue.Response.status(429, 1));
        startChannel("mdp.binance.snapshot.maxInFlight", "1");
        pumpWhilePublishing(() -> channel.allLive(), 3);

        List<FakeBinanceVenue.DepthRequest> requests = venue.depthRequests();
        assertTrue(requests.get(1).timeNs() - requests.get(0).timeNs() >= TimeUnit.MILLISECONDS.toNanos(950),
            "no request within Retry-After of a 429");

        // a gap needs a new snapshot, which is answered with a ban
        venue.scriptNext(r -> FakeBinanceVenue.Response.status(418, 2));
        final int before = requests.size();
        venue.dropNextUpdate("BTCUSDT");
        venue.randomUpdate("BTCUSDT", MID, TICK, 40);
        venue.randomUpdate("BTCUSDT", MID, TICK, 40);
        pumpWhilePublishing(() -> channel.allLive() && venue.depthRequests().size() >= before + 2, 1);
        requests = venue.depthRequests();
        assertTrue(requests.get(before + 1).timeNs() - requests.get(before).timeNs() >= TimeUnit.MILLISECONDS.toNanos(1_950),
            "no request within Retry-After of a 418");
        awaitBooksMatchVenue();
    }

    @Test
    void topOfBookReachingPastTheSnapshotTriggersAResync()
    {
        // snapshot limit 15 with depth 10: removing the best 6 bids leaves only 9 known levels above the boundary
        start("mdp.binance.snapshot.limit", "15");
        pumpWhilePublishing(() -> channel.allLive(), 1);
        final List<long[]> bids = venue.top("BNBUSDT", true, 6);
        for (final long[] level : bids)
        {
            venue.update("BNBUSDT", new long[][]{ { level[0], 0 } }, new long[0][]);
        }
        pump(() -> channel.coverageResyncs() == 1, "coverage resync");
        pumpWhilePublishing(() -> channel.allLive(), 1);
        assertEquals(SYMBOLS.length + 1, channel.snapshotsApplied());
        awaitBooksMatchVenue();
    }

    /** Dispatches inline, but refuses a book update on request, as a full transport would. */
    private final class DroppingSink extends AbstractNormalizedSink
    {
        private final UnsafeBuffer buffer = new UnsafeBuffer(ByteBuffer.allocateDirect(512));
        private final NormalizedDispatcher dispatcher;
        private int length;

        DroppingSink(final NormalizedDispatcher dispatcher, final MetricsRegistry metrics)
        {
            super(BackPressurePolicy.DROP_AND_MARK_STALE, metrics, "test");
            this.dispatcher = dispatcher;
        }

        protected boolean tryClaim(final int templateId, final int length)
        {
            if (dropNextBookUpdate && templateId == BookUpdateEncoder.TEMPLATE_ID)
            {
                dropNextBookUpdate = false;
                return false;
            }
            this.length = length;
            return true;
        }

        protected MutableDirectBuffer claimBuffer()
        {
            return buffer;
        }

        protected int claimOffset()
        {
            return 0;
        }

        protected void commitClaim()
        {
            dispatcher.onMessage(buffer, 0, length);
        }
    }

    @Test
    void outputDroppedUnderBackPressureResyncsThatSymbol()
    {
        start();
        pumpWhilePublishing(() -> channel.allLive(), 3);
        awaitBooksMatchVenue();
        events.clear();

        dropNextBookUpdate = true;
        final long[] best = venue.top("ETHUSDT", true, 1).get(0);
        venue.update("ETHUSDT", new long[][]{ { best[0], best[1] + 5 } }, new long[0][]);
        final long eth = channel.instrumentId(1);
        pump(() -> events.contains(FeedEventType.BOOK_STALE + ":" + eth), "ETHUSDT stale");
        assertTrue(books.book(BookType.MBP, eth).isStale());
        assertTrue(channel.isLive(0) && channel.isLive(2), "the others are unaffected");

        pumpWhilePublishing(() -> channel.allLive(), 1);
        assertEquals(SYMBOLS.length + 1, channel.snapshotsApplied());
        awaitBooksMatchVenue();
    }

    @Test
    void steadyStateProcessingDoesNotAllocate()
    {
        start();
        pumpWhilePublishing(() -> channel.allLive(), 2);
        final com.sun.management.ThreadMXBean threads =
            (com.sun.management.ThreadMXBean)ManagementFactory.getThreadMXBean();
        // The JVM itself allocates a few small one-off objects on this thread while it compiles the code, at
        // points that vary by machine. So warm up until a whole round is clean: anything the feed allocates
        // per message, or even once in a round's 20,000 messages, shows in every round and still fails.
        long allocated = -1;
        for (int round = 0; round < 20 && allocated != 0; round++)
        {
            allocated = 0;
            for (int i = 0; i < 20_000; i++)
            {
                venue.randomUpdate(SYMBOLS[i % SYMBOLS.length], MID, TICK, 40);
                if (i % 20 == 0)
                {
                    final long before = threads.getCurrentThreadAllocatedBytes();
                    channel.doWork(System.nanoTime());
                    allocated += threads.getCurrentThreadAllocatedBytes() - before;
                }
            }
            final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (System.nanoTime() < deadline)
            {
                final long before = threads.getCurrentThreadAllocatedBytes();
                final int work = channel.doWork(System.nanoTime());
                allocated += threads.getCurrentThreadAllocatedBytes() - before;
                if (work == 0 && booksMatchVenue())
                {
                    break;
                }
            }
        }
        assertTrue(channel.allLive());
        assertEquals(0, channel.gaps());
        assertEquals(0, allocated, "bytes allocated by the feed thread in steady state");
    }

    // ------------------------------------------------------------------ helpers

    private void pumpOnce()
    {
        channel.doWork(System.nanoTime());
    }

    private void pump(final BooleanSupplier until, final String what)
    {
        final long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(TIMEOUT_MS);
        while (!until.getAsBoolean())
        {
            if (System.nanoTime() > deadline)
            {
                fail("timed out waiting for " + what + "; events " + events);
            }
            if (channel.doWork(System.nanoTime()) == 0)
            {
                LockSupport.parkNanos(50_000);
            }
        }
    }

    /** Pumps until the condition holds, publishing about {@code perMs} random updates per millisecond. */
    private void pumpWhilePublishing(final BooleanSupplier until, final int perMs)
    {
        final long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(TIMEOUT_MS);
        long nextPublish = System.nanoTime();
        int i = 0;
        while (!until.getAsBoolean())
        {
            if (System.nanoTime() > deadline)
            {
                fail("timed out; live=" + channel.allLive() + " requests=" + venue.depthRequests().size() +
                    " events=" + events);
            }
            if (System.nanoTime() >= nextPublish)
            {
                for (int k = 0; k < perMs; k++)
                {
                    venue.randomUpdate(SYMBOLS[i++ % SYMBOLS.length], MID, TICK, 40);
                }
                nextPublish = System.nanoTime() + 1_000_000;
            }
            if (channel.doWork(System.nanoTime()) == 0)
            {
                LockSupport.parkNanos(50_000);
            }
        }
    }

    private void assertBooksLive()
    {
        for (int i = 0; i < SYMBOLS.length; i++)
        {
            final PriceLevelBook book = books.book(BookType.MBP, channel.instrumentId(i));
            assertFalse(null == book || book.isStale(), SYMBOLS[i] + " live downstream");
        }
    }

    /** Waits until every downstream book equals the venue's top N (the stream may still be in flight). */
    private void awaitBooksMatchVenue()
    {
        pump(this::booksMatchVenue, "books to match the venue");
        assertBooksLive();
        assertTrue(channel.allLive());
    }

    private boolean booksMatchVenue()
    {
        for (int i = 0; i < SYMBOLS.length; i++)
        {
            final PriceLevelBook book = books.book(BookType.MBP, channel.instrumentId(i));
            if (null == book || !sideMatches(book, Side.BUY, venue.top(SYMBOLS[i], true, DEPTH)) ||
                !sideMatches(book, Side.SELL, venue.top(SYMBOLS[i], false, DEPTH)))
            {
                return false;
            }
        }
        return true;
    }

    private static boolean sideMatches(final PriceLevelBook book, final Side side, final List<long[]> venueLevels)
    {
        if (book.levels(side) != venueLevels.size())
        {
            return false;
        }
        for (int l = 1; l <= venueLevels.size(); l++)
        {
            if (book.price(side, l) != venueLevels.get(l - 1)[0] || book.size(side, l) != venueLevels.get(l - 1)[1])
            {
                return false;
            }
        }
        return true;
    }
}
