package io.mdp.api;

import java.math.BigDecimal;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;

import com.fasterxml.jackson.databind.JsonNode;
import io.aeron.Aeron;
import io.aeron.driver.MediaDriver;
import io.aeron.driver.ThreadingMode;
import io.mdp.client.book.PriceLevelBook;
import io.mdp.sbe.FeedEventType;
import io.mdp.sbe.Side;
import io.mdp.sbe.TradingStatus;
import io.mdp.sbe.UpdateAction;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The API over real Aeron streams and real sockets, fed by a {@link FakeFeed}. */
@Timeout(60)
class ApiServerTest
{
    private static final String A = "A@X";
    private static final String B = "B@X";

    /** A client and everything it was sent. */
    private static final class Client implements AutoCloseable
    {
        final List<JsonNode> received = Collections.synchronizedList(new ArrayList<>());
        final ApiClient api;

        Client(final ApiServer server, final String token)
        {
            api = new ApiClient(URI.create("ws://127.0.0.1:" + server.port() + ApiServer.PATH), received::add);
            if (null != token)
            {
                api.authenticate(token);
            }
        }

        List<JsonNode> of(final String type)
        {
            synchronized (received)
            {
                return received.stream().filter((m) -> type.equals(m.get("type").asText())).toList();
            }
        }

        JsonNode await(final String type)
        {
            return await(type, 1);
        }

        /** Waits for the n-th message of a type and returns it. */
        JsonNode await(final String type, final int n)
        {
            ApiServerTest.await(type + " #" + n + " in " + received, () -> of(type).size() >= n);
            return of(type).get(n - 1);
        }

        public void close()
        {
            api.close();
        }
    }

    @TempDir
    Path tmp;
    private MediaDriver driver;
    private Aeron aeron;
    private ApiServer server;
    private FakeFeed feed;

    @BeforeEach
    void setUp() throws Exception
    {
        driver = MediaDriver.launch(new MediaDriver.Context()
            .aeronDirectoryName(Files.createDirectories(tmp.resolve("aeron")).toString())
            .threadingMode(ThreadingMode.SHARED).dirDeleteOnStart(true).dirDeleteOnShutdown(true));
        aeron = Aeron.connect(new Aeron.Context().aeronDirectoryName(driver.aeronDirectoryName())
            .errorHandler((t) -> { })); // the default handler exits the JVM when the driver goes away
        Files.writeString(tmp.resolve("instruments"), "A@X=X,1,future\nB@X=X,2,future\n");
        Files.writeString(tmp.resolve("entitlements"),
            "user.full.tokenSha256=" + Entitlements.sha256("full") + "\nuser.full.allow=*:*:*\n" +
            "user.l1.tokenSha256=" + Entitlements.sha256("l1") + "\nuser.l1.allow=X:future:l1\n");
        start();
    }

    private void start(final String... extra) throws Exception
    {
        final List<String> settings = new ArrayList<>(List.of(
            "api.port", "0",
            "api.aeron.dir", driver.aeronDirectoryName(),
            "api.instruments.file", tmp.resolve("instruments").toString(),
            "api.entitlements.file", tmp.resolve("entitlements").toString(),
            "api.venues", "X",
            "api.venue.X.venueId", "9",
            "api.venue.X.streamId", "1001",
            "api.venue.X.snapshot.streamId", "1002"));
        settings.addAll(List.of(extra));
        server = ApiServer.start(ApiConfig.of(settings.toArray(new String[0])));
        feed = new FakeFeed(aeron, 9, 1001, 1002);
    }

    private void restart(final String... extra) throws Exception
    {
        feed.close();
        server.close();
        start(extra);
    }

    @AfterEach
    void tearDown()
    {
        server.close();
        aeron.close();
        driver.close();
    }

    private Client subscriber(final String... channels)
    {
        final Client client = new Client(server, "full");
        client.api.subscribe(List.of(A, B), List.of(channels));
        client.await("subscribed", 2);
        return client;
    }

    @Test
    void snapshotThenNumberedUpdates()
    {
        try (Client early = subscriber("book"))
        {
            assertEquals("awaiting_data", early.await("snapshot").get("reason").asText());
            feed.open(1, 10_000);
            await("live", () -> "live".equals(early.api.book(A).state));
            feed.update(1, Side.BUY, UpdateAction.NEW, 1, 9_990, 7, true);
            feed.update(1, Side.SELL, UpdateAction.DELETE, 1, 0, 0, true);
            await("early has both", () -> early.api.book(A).updates == 2);

            try (Client late = subscriber("book"))
            {
                final JsonNode snapshot = late.await("snapshot");
                assertEquals("live", snapshot.get("state").asText());
                assertEquals("[[\"99.9\",\"0.007\",1],[\"99.75\",\"1\",1],[\"99.5\",\"2\",1]]", snapshot.get("bids").toString());
                assertEquals("[[\"100.5\",\"3\",1]]", snapshot.get("asks").toString());
                feed.update(1, Side.BUY, UpdateAction.CHANGE, 1, 9_990, 8, true);
                await("both", () -> early.api.book(A).updates == 3 && late.api.book(A).updates == 1);
                assertBook(late, A, 1);
                assertBook(early, A, 1);
                assertEquals(early.api.book(A).bookSeq, late.api.book(A).bookSeq);
            }
        }
    }

    @Test
    void anEventIsPublishedWholeEvenWhenItsLastChangeIsForAnotherInstrument()
    {
        feed.open(1, 10_000);
        feed.open(2, 20_000);
        try (Client client = subscriber("book"))
        {
            await("live", () -> "live".equals(client.api.book(A).state) && "live".equals(client.api.book(B).state));
            final int updates = client.api.book(A).updates;
            feed.update(1, Side.BUY, UpdateAction.CHANGE, 1, 9_975, 11, false);
            feed.update(1, Side.BUY, UpdateAction.CHANGE, 2, 9_950, 12, false);
            feed.update(2, Side.BUY, UpdateAction.CHANGE, 1, 19_975, 13, true);
            await("B", () -> client.api.book(B).updates == 1);
            await("A", () -> client.api.book(A).updates > updates);
            assertEquals(updates + 1, client.api.book(A).updates, "one update for the event, not one per level");
            assertBook(client, A, 1);
            assertBook(client, B, 2);

            // no end-of-event flag at all: published once the stream is quiet
            feed.update(1, Side.BUY, UpdateAction.CHANGE, 1, 9_975, 21, false);
            await("quiet flush", () -> client.api.book(A).updates == updates + 2);
            assertBook(client, A, 1);
        }
    }

    @Test
    void entitlementsAndRequestErrors() throws Exception
    {
        try (Client client = new Client(server, null))
        {
            client.api.subscribe(List.of(A), List.of("bbo"));
            assertEquals("not_authenticated", client.await("error", 1).get("code").asText());
            client.api.authenticate("l1");
            assertEquals("l1", client.await("authenticated").get("user").asText());
            client.api.subscribe(List.of(A), List.of("book"));
            assertEquals("not_entitled", client.await("error", 2).get("code").asText());
            client.api.subscribe(List.of(A), List.of("bbo", "trades"));
            assertEquals("not_entitled", client.await("error", 3).get("code").asText(), "all or nothing");
            client.api.subscribe(List.of("NOPE@X"), List.of("bbo"));
            assertEquals("unknown_symbol", client.await("error", 4).get("code").asText());
            client.api.sendText("{nonsense");
            assertEquals("bad_request", client.await("error", 5).get("code").asText());
            client.api.sendText("[]");
            assertEquals("bad_request", client.await("error", 6).get("code").asText());
            client.api.subscribe(List.of(A), List.of("everything"));
            assertEquals("bad_request", client.await("error", 7).get("code").asText());
            client.api.subscribe(List.of(A), List.of("bbo"));
            assertEquals("[\"bbo\"]", client.await("subscribed").get("channels").toString());

            feed.open(1, 10_000);
            feed.trade(1, 10_000, 1, 1);
            await("bbo", () -> client.of("bbo").stream().anyMatch((m) -> "live".equals(m.get("state").asText())));
            client.api.unsubscribe(List.of(A));
            client.await("unsubscribed");
            assertTrue(client.of("snapshot").isEmpty() && client.of("trade").isEmpty(), "only what it asked for");
            final int before = client.received.size();
            feed.update(1, Side.BUY, UpdateAction.CHANGE, 1, 9_975, 99, true);
            Thread.sleep(200);
            assertEquals(before, client.received.size(), "nothing after unsubscribing");
        }
        try (Client intruder = new Client(server, "wrong"))
        {
            assertEquals(1008, intruder.api.closed().get(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void staleReasonsAndRecovery()
    {
        feed.open(1, 10_000);
        try (Client client = subscriber("book", "trades"))
        {
            await("live", () -> "live".equals(client.api.book(A).state));
            feed.status(1, TradingStatus.HALT);
            await("halt", () -> hasStatus(client, "live", null, "halt"));
            feed.trade(1, 10_025, 1_500, 77);
            final JsonNode trade = client.await("trade");
            assertEquals("100.25", trade.get("price").asText());
            assertEquals("1.5", trade.get("size").asText());
            assertEquals("buy", trade.get("side").asText());

            feed.event(FeedEventType.BOOK_STALE, 1);
            await("feed stale", () -> hasStatus(client, "stale", "feed_stale", "halt"));
            feed.event(FeedEventType.RECOVERY_COMPLETE, 1);
            await("live again", () -> "live".equals(client.api.book(A).state));

            feed.lose();
            feed.update(1, Side.BUY, UpdateAction.CHANGE, 1, 9_975, 55, true);
            await("gap", () -> hasStatus(client, "stale", "stream_gap", "halt"));
            feed.image(1, false);
            await("recovered", () -> "live".equals(client.api.book(A).state));
            assertBook(client, A, 1);

            // the feed process goes away: the last book must not go on looking live
            feed.close();
            await("feed gone", () -> hasStatus(client, "stale", "feed_disconnected", "halt"));
            feed = new FakeFeed(aeron, 9, 1001, 1002);
            feed.open(1, 11_000);
            await("feed back", () -> "live".equals(client.api.book(A).state));
            assertBook(client, A, 1);
            assertEquals(0, client.api.book(A).sequenceErrors);
        }
    }

    @Test
    void aQuietInstrumentComesFromTheSnapshotLoop()
    {
        // B was set up before this API instance existed and does not trade now
        feed.truth(2).apply(Side.BUY, UpdateAction.NEW, 1, 5_000, 3, 1);
        feed.open(1, 10_000);
        feed.image(2, false);
        try (Client client = subscriber("book"))
        {
            await("B live", () -> "live".equals(client.api.book(B).state));
            assertBook(client, B, 2);
        }
    }

    @Test
    void aStreamOfAnotherVenueIsIgnored() throws Exception
    {
        feed.close();
        try (Client client = subscriber("book"); FakeFeed other = new FakeFeed(aeron, 8, 1001, 1002))
        {
            other.open(1, 10_000);
            Thread.sleep(300);
            assertEquals("stale", client.api.book(A).state);
        }
    }

    @Test
    void aSlowClientIsConflatedAndTheOthersAreNot() throws Exception
    {
        feed.open(1, 10_000);
        try (Client fast = subscriber("book", "trades"); Client slow = subscriber("book", "trades"))
        {
            await("live", () -> "live".equals(fast.api.book(A).state) && "live".equals(slow.api.book(A).state));
            slow.api.pauseReading();
            // how much the socket buffers swallow depends on the machine: go on until it is conflated, and then some
            int events = 0;
            for (int more = 2_000; more > 0; more -= counter("mdp.api.conflations") > 0 ? 1 : 0)
            {
                final int n = ++events;
                assertTrue(n < 200_000, "never conflated");
                for (int level = 1; level <= 2; level++)
                {
                    feed.update(1, Side.BUY, UpdateAction.CHANGE, level, 10_000 - level * 25L - n % 7, n * 10L + level, false);
                    feed.update(1, Side.SELL, UpdateAction.CHANGE, level, 10_000 + level * 25L + n % 7, n * 10L + level,
                        level == 2);
                }
                feed.trade(1, 10_000, 1, n);
                LockSupport.parkNanos(20_000);
            }
            final int sent = events;
            await("fast client has the last trade", () -> lastTradeId(fast) == sent);
            assertBook(fast, A, 1);
            assertEquals(sent, trades(fast), "every trade is delivered or accounted for");

            slow.api.resumeReading();
            await("slow client has the last trade", () -> lastTradeId(slow) == sent);
            assertBook(slow, A, 1);
            assertEquals(sent, trades(slow), "every trade is delivered or accounted for");
            assertFalse(slow.of("trades_dropped").isEmpty(), "it was conflated");
            assertTrue(slow.api.book(A).snapshots > 1);
            assertTrue(slow.api.book(A).updates < fast.api.book(A).updates, "the fast one was not held back");
        }
    }

    private static int lastTradeId(final Client client)
    {
        final List<JsonNode> trades = client.of("trade");
        return trades.isEmpty() ? 0 : trades.getLast().get("tradeId").asInt();
    }

    private static long trades(final Client client)
    {
        return client.of("trade").size() +
            client.of("trades_dropped").stream().mapToLong((m) -> m.get("count").asLong()).sum();
    }

    @Test
    void aStuckClientIsDisconnected() throws Exception
    {
        restart("api.client.slowTimeoutMillis", "300");
        feed.open(1, 10_000);
        try (Client fast = subscriber("book"); Client stuck = subscriber("book", "trades"))
        {
            stuck.api.pauseReading();
            for (int n = 1; counter("mdp.api.slow_disconnects") == 0; n++)
            {
                assertTrue(n < 500_000, "never disconnected");
                feed.trade(1, 10_000, 1, n);
                LockSupport.parkNanos(20_000);
            }
            // while it is still not reading: its connection and backlog must not stay until it does
            await("connection released", () -> counter("mdp.api.clients") == 1);
            stuck.api.resumeReading();
            assertEquals(1006, stuck.api.closed().get(10, TimeUnit.SECONDS), "cut off without a close frame");
            feed.update(1, Side.BUY, UpdateAction.CHANGE, 1, 9_975, 5, true);
            await("fast is fine", () -> fast.api.book(A).updates == 1);
            assertFalse(fast.api.closed().isDone());
        }
    }

    /** Shutting down says goodbye the same way, but this needs no restart per try, and it takes many to lose the race. */
    @Test
    void aClientWithUnreadMessagesStillLearnsWhyItWasClosed() throws Exception
    {
        for (int round = 0; round < 200; round++)
        {
            try (Client client = new Client(server, null))
            {
                client.api.pauseReading();
                for (int n = 0; n < 50; n++)
                {
                    client.api.unsubscribe(List.of(A)); // each is answered with an error: not authenticated
                }
                client.api.authenticate("wrong");
                Thread.sleep(5);
                client.api.resumeReading();
                assertEquals(1008, client.api.closed().get(5, TimeUnit.SECONDS), "round " + round);
            }
        }
    }

    @Test
    void clientsAreDroppedWhenTheMediaDriverDies() throws Exception
    {
        feed.open(1, 10_000);
        restartWithShortDriverTimeout();
        try (Client client = subscriber("book"))
        {
            driver.close();
            assertEquals(1001, client.api.closed().get(30, TimeUnit.SECONDS));
            server.awaitTermination();
        }
    }

    private void restartWithShortDriverTimeout() throws Exception
    {
        restart("api.aeron.driverTimeoutMillis", "1000");
    }

    /** Reads a counter the way the observer sidecar does: from the media driver's shared memory. */
    private long counter(final String label)
    {
        final long[] value = { 0 };
        aeron.countersReader().forEach((v, id, l) -> value[0] += label.equals(l) ? v : 0);
        return value[0];
    }

    private static boolean hasStatus(final Client client, final String state, final String reason, final String trading)
    {
        final List<JsonNode> all = client.of("status").stream().filter((m) -> A.equals(m.get("symbol").asText())).toList();
        if (all.isEmpty())
        {
            return false;
        }
        final JsonNode last = all.getLast();
        return state.equals(last.get("state").asText()) && trading.equals(last.get("trading").asText()) &&
            (null == reason || reason.equals(last.path("reason").asText()));
    }

    private void assertBook(final Client client, final String symbol, final long id)
    {
        final ApiClient.Book book = client.api.book(symbol);
        assertEquals(0, book.sequenceErrors);
        assertEquals(levels(feed.truth(id), Side.BUY), plain(book.bids), "bids");
        assertEquals(levels(feed.truth(id), Side.SELL), plain(book.asks), "asks");
    }

    private static List<String> levels(final PriceLevelBook book, final Side side)
    {
        final List<String> levels = new ArrayList<>();
        for (int l = 1; l <= book.levels(side); l++)
        {
            levels.add(plain(BigDecimal.valueOf(book.price(side, l), 2)) + " " +
                plain(BigDecimal.valueOf(book.size(side, l), 3)) + "/" + book.orders(side, l));
        }
        return levels;
    }

    private static List<String> plain(final TreeMap<BigDecimal, String> side)
    {
        return side.entrySet().stream().map((e) -> plain(e.getKey()) + " " + e.getValue()).toList();
    }

    private static String plain(final BigDecimal value)
    {
        return value.stripTrailingZeros().toPlainString();
    }

    static void await(final String what, final BooleanSupplier condition)
    {
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (!condition.getAsBoolean())
        {
            assertTrue(System.nanoTime() < deadline, "timed out waiting for " + what);
            LockSupport.parkNanos(1_000_000);
        }
    }
}
