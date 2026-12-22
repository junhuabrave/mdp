package io.mdp.app;

import java.math.BigDecimal;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;

import io.aeron.driver.MediaDriver;
import io.aeron.driver.ThreadingMode;
import io.mdp.api.ApiClient;
import io.mdp.api.ApiConfig;
import io.mdp.api.ApiServer;
import io.mdp.app.sim.FeedSimulator;
import io.mdp.binance.FakeBinanceVenue;
import io.mdp.client.book.BookListener;
import io.mdp.client.book.PriceLevelBook;
import io.mdp.core.config.MdpConfig;
import io.mdp.sbe.Side;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Acceptance test of the serving layer (docs/DESIGN-API-CRYPTO.md §8, step 3): one client session holds a CME
 * future and a Binance pair, and restarting the API is invisible to the feeds. The API is in this module's
 * tests only; no feed module depends on it (the build checks).
 */
class ApiDeploymentTest
{
    private static final String CME = "ESZ6@CME";
    private static final String BINANCE = "BTCUSDT@BINANCE";
    private static final long MID = 6_500_000_000_000L;
    private static final long TICK = 1_000_000L;

    @Test
    @Timeout(90)
    void oneSessionSpansVenuesAndApiRestartsDoNotDisturbTheFeeds(@TempDir final Path tmp) throws Exception
    {
        final String aeronDir = Files.createDirectories(tmp.resolve("aeron")).toString();
        final MediaDriver driver = MediaDriver.launch(new MediaDriver.Context()
            .aeronDirectoryName(aeronDir)
            .threadingMode(ThreadingMode.SHARED)
            .dirDeleteOnStart(true)
            .dirDeleteOnShutdown(true));
        final FakeBinanceVenue venue = new FakeBinanceVenue("BTCUSDT");
        venue.seed("BTCUSDT", MID, TICK, 150);

        // independent consumers that must not notice anything the API does
        // The output windows (half a term) hold more than the whole test sends. With a smaller one, a CI machine
        // that freezes for a second makes the simulator catch up in one burst, and the normalizer drops messages
        // by design. SnapshotPublisherAgentTest covers crossing terms; StreamIsolationTest covers stuck consumers.
        final FeedHandlerApp cmeWatch = FeedHandlerApp.start(consumer(aeronDir, 1001), new BookListener() { });
        final FeedHandlerApp binanceWatch = FeedHandlerApp.start(consumer(aeronDir, 1011), new BookListener() { });
        final FeedHandlerApp cme = FeedHandlerApp.start(MdpConfig.of(
            "mdp.mode", "normalizer",
            "mdp.protocol", "cme-mdp3",
            "mdp.channels", "310",
            "mdp.aeron.dir", aeronDir,
            "mdp.channel.310.incremental.A", "udp://127.0.0.1:41500",
            "mdp.channel.310.incremental.B", "udp://127.0.0.1:41501",
            "mdp.channel.310.snapshot.A", "udp://127.0.0.1:41510",
            "mdp.output.aeron.channel", "aeron:ipc?term-length=8m", // see below
            "mdp.output.aeron.streamId", "1001",
            "mdp.output.snapshot.streamId", "1002",
            "mdp.output.snapshot.intervalMillis", "100",
            "mdp.idle.receiver", "backoff"), new BookListener() { });
        final FeedHandlerApp binance = FeedHandlerApp.start(MdpConfig.of(
            "mdp.mode", "normalizer",
            "mdp.protocol", "binance-spot",
            "mdp.channels", "1",
            "mdp.aeron.dir", aeronDir,
            "mdp.binance.symbols", "BTCUSDT",
            "mdp.binance.ws.url", venue.wsUrl(),
            "mdp.binance.rest.url", venue.restUrl(),
            "mdp.output.aeron.channel", "aeron:ipc?term-length=8m",
            "mdp.output.aeron.streamId", "1011",
            "mdp.output.snapshot.streamId", "1012",
            "mdp.output.snapshot.intervalMillis", "100",
            "mdp.idle.receiver", "backoff"), new BookListener() { });

        final AtomicBoolean publishing = new AtomicBoolean(true);
        final Thread binanceVenue = new Thread(() ->
        {
            for (int i = 0; publishing.get(); i++)
            {
                venue.randomUpdate("BTCUSDT", MID, TICK, 40);
                if (i % 7 == 0)
                {
                    venue.trade("BTCUSDT", i, MID, 1_000_000, i % 2 == 0);
                }
                LockSupport.parkNanos(200_000);
            }
        });
        final Thread cmeVenue = new Thread(() ->
        {
            try
            {
                new FeedSimulator(MdpConfig.of(
                    "sim.protocol", "cme-mdp3",
                    "sim.channel", "310",
                    "sim.incremental.A", "udp://127.0.0.1:41500",
                    "sim.incremental.B", "udp://127.0.0.1:41501",
                    "sim.snapshot.A", "udp://127.0.0.1:41510",
                    "sim.rate", "3000",
                    "sim.instruments", "4",
                    "sim.snapshot.intervalMillis", "200",
                    "sim.durationSeconds", "6")).run();
            }
            catch (final Exception ex)
            {
                throw new IllegalStateException(ex);
            }
        });

        ApiServer api = null;
        try
        {
            api = ApiServer.start(apiConfig(aeronDir));
            binanceVenue.start();
            cmeVenue.start();

            final ApiClient first = connect(api);
            await("both books live and moving", () -> isMoving(first));
            api.close(); // with clients connected and both venues busy
            assertEquals(1001, first.closed().get(5, TimeUnit.SECONDS), "the client is told the server is going away");

            api = ApiServer.start(apiConfig(aeronDir));
            final ApiClient second = connect(api);
            await("both books live and moving after the restart", () -> isMoving(second));

            cmeVenue.join();
            publishing.set(false);
            binanceVenue.join();
            Thread.sleep(700); // let everything drain

            assertSameBook(cmeWatch.bookManager().book(1), second.book(CME));
            assertSameBook(binanceWatch.bookManager().book(1001), second.book(BINANCE));
            assertEquals(0, second.book(CME).sequenceErrors + second.book(BINANCE).sequenceErrors);
            assertTrue(cmeWatch.recoveringStream().lastStreamSeq() > 1000);
            assertTrue(binanceWatch.recoveringStream().lastStreamSeq() > 1000);
            assertEquals(0, cmeWatch.recoveringStream().gaps(), "the CME stream was not disturbed");
            assertEquals(0, binanceWatch.recoveringStream().gaps(), "the Binance stream was not disturbed");
            assertEquals(1, venue.connects(), "the Binance session was not disturbed");
            assertFalse(cmeWatch.bookManager().book(1).isStale());
            second.close();
        }
        finally
        {
            publishing.set(false);
            if (null != api)
            {
                api.close();
            }
            cme.close();
            binance.close();
            cmeWatch.close();
            binanceWatch.close();
            venue.close();
            driver.close();
        }
    }

    private static MdpConfig consumer(final String aeronDir, final int streamId)
    {
        return MdpConfig.of(
            "mdp.mode", "consumer",
            "mdp.aeron.dir", aeronDir,
            "mdp.input.aeron.channel", "aeron:ipc?tether=false",
            "mdp.input.aeron.streamId", String.valueOf(streamId),
            "mdp.input.snapshot.streamId", String.valueOf(streamId + 1),
            "mdp.idle.consumer", "backoff");
    }

    /** The shipped example files, so they are tested too. */
    private static ApiConfig apiConfig(final String aeronDir)
    {
        final Path config = Path.of("..", "config").toAbsolutePath();
        return ApiConfig.of(
            "api.port", "0",
            "api.aeron.dir", aeronDir,
            "api.instruments.file", config.resolve("api-instruments.properties").toString(),
            "api.entitlements.file", config.resolve("api-entitlements.properties").toString(),
            "api.venues", "CME,BINANCE",
            "api.venue.CME.venueId", "1",
            "api.venue.CME.streamId", "1001",
            "api.venue.CME.snapshot.streamId", "1002",
            "api.venue.BINANCE.venueId", "3",
            "api.venue.BINANCE.streamId", "1011",
            "api.venue.BINANCE.snapshot.streamId", "1012");
    }

    private static ApiClient connect(final ApiServer api)
    {
        final ApiClient client = new ApiClient(URI.create("ws://127.0.0.1:" + api.port() + ApiServer.PATH), (m) -> { });
        client.authenticate("demo-token");
        client.subscribe(List.of(CME, BINANCE), List.of("book", "trades"));
        return client;
    }

    private static boolean isMoving(final ApiClient client)
    {
        return "live".equals(client.book(CME).state) && client.book(CME).updates > 50 &&
            "live".equals(client.book(BINANCE).state) && client.book(BINANCE).updates > 50;
    }

    private static void assertSameBook(final PriceLevelBook expected, final ApiClient.Book actual)
    {
        assertEquals(levels(expected, Side.BUY), levels(actual.bids));
        assertEquals(levels(expected, Side.SELL), levels(actual.asks));
    }

    private static List<String> levels(final PriceLevelBook book, final Side side)
    {
        final List<String> levels = new ArrayList<>();
        for (int l = 1; l <= book.levels(side); l++)
        {
            levels.add(plain(BigDecimal.valueOf(book.price(side, l), -book.priceExponent())) + " " +
                plain(BigDecimal.valueOf(book.size(side, l), -book.sizeExponent())) + "/" + book.orders(side, l));
        }
        return levels;
    }

    private static List<String> levels(final TreeMap<BigDecimal, String> side)
    {
        return side.entrySet().stream().map((e) -> plain(e.getKey()) + " " + e.getValue()).toList();
    }

    private static String plain(final BigDecimal value)
    {
        return value.stripTrailingZeros().toPlainString();
    }

    private static void await(final String what, final BooleanSupplier condition)
    {
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (!condition.getAsBoolean())
        {
            assertTrue(System.nanoTime() < deadline, "timed out waiting for " + what);
            LockSupport.parkNanos(5_000_000);
        }
    }
}
