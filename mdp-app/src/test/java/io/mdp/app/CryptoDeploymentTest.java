package io.mdp.app;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;

import io.aeron.driver.MediaDriver;
import io.aeron.driver.ThreadingMode;
import io.mdp.binance.FakeBinanceVenue;
import io.mdp.client.book.BookListener;
import io.mdp.client.book.PriceLevelBook;
import io.mdp.core.config.MdpConfig;
import io.mdp.sbe.FeedEventDecoder;
import io.mdp.sbe.Side;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A crypto venue through the real launcher: a Binance normalizer (against the fake venue) publishes the
 * normalized stream and its snapshot loop over Aeron; one consumer is there from the start and one joins
 * while the venue is busy. Both must end with the venue's books, with nothing venue-specific downstream.
 */
class CryptoDeploymentTest
{
    private static final String[] SYMBOLS = { "BTCUSDT", "ETHUSDT", "SOLUSDT" };
    private static final long MID = 6_500_000_000_000L;
    private static final long TICK = 1_000_000L;

    private static final class Activity implements BookListener
    {
        final AtomicLong lastNs = new AtomicLong(System.nanoTime());
        final List<String> events = Collections.synchronizedList(new ArrayList<>());

        public void onBookChanged(final PriceLevelBook book, final boolean endOfEvent, final long receiveTimeNs)
        {
            lastNs.set(System.nanoTime());
        }

        public void onFeedEvent(final FeedEventDecoder event)
        {
            events.add(event.eventType() + ":" + event.instrumentId() + "@" + event.streamSeq());
            lastNs.set(System.nanoTime());
        }
    }

    @Test
    void binanceNormalizerServesEarlyAndLateConsumers(@TempDir final Path tmp) throws Exception
    {
        final String aeronDir = Files.createDirectories(tmp.resolve("aeron")).toString();
        final MediaDriver driver = MediaDriver.launch(new MediaDriver.Context()
            .aeronDirectoryName(aeronDir)
            .threadingMode(ThreadingMode.SHARED)
            .dirDeleteOnStart(true)
            .dirDeleteOnShutdown(true));
        final FakeBinanceVenue venue = new FakeBinanceVenue(SYMBOLS);
        for (final String s : SYMBOLS)
        {
            venue.seed(s, MID, TICK, 150);
        }

        final MdpConfig normalizerConfig = MdpConfig.of(
            "mdp.mode", "normalizer",
            "mdp.protocol", "binance-spot",
            "mdp.channels", "1",
            "mdp.aeron.dir", aeronDir,
            "mdp.binance.symbols", String.join(",", SYMBOLS),
            "mdp.binance.ws.url", venue.wsUrl(),
            "mdp.binance.rest.url", venue.restUrl(),
            "mdp.output.aeron.streamId", "1001",
            "mdp.output.snapshot.streamId", "1002",
            "mdp.output.snapshot.intervalMillis", "100",
            "mdp.idle.receiver", "backoff");
        final MdpConfig consumerConfig = MdpConfig.of(
            "mdp.mode", "consumer",
            "mdp.aeron.dir", aeronDir,
            "mdp.input.aeron.channel", "aeron:ipc?tether=false",
            "mdp.input.aeron.streamId", "1001",
            "mdp.input.snapshot.streamId", "1002",
            "mdp.idle.consumer", "backoff");

        final AtomicBoolean publishing = new AtomicBoolean(true);
        final Thread publisher = new Thread(() ->
        {
            int i = 0;
            while (publishing.get())
            {
                venue.randomUpdate(SYMBOLS[i++ % SYMBOLS.length], MID, TICK, 40);
                if (i % 7 == 0)
                {
                    venue.trade(SYMBOLS[i % SYMBOLS.length], i, MID, 1_000_000, i % 2 == 0);
                }
                LockSupport.parkNanos(200_000);
            }
        });

        final Activity earlyActivity = new Activity();
        final Activity lateActivity = new Activity();
        final FeedHandlerApp early = FeedHandlerApp.start(consumerConfig, earlyActivity);
        final FeedHandlerApp normalizer = FeedHandlerApp.start(normalizerConfig, new BookListener() {});
        FeedHandlerApp late = null;
        try
        {
            publisher.start();
            Thread.sleep(1000);
            late = FeedHandlerApp.start(consumerConfig, lateActivity);
            Thread.sleep(1000);
            publishing.set(false);
            publisher.join();
            awaitQuiet(lateActivity, 500, 20_000);
            awaitQuiet(earlyActivity, 500, 20_000);
        }
        finally
        {
            publishing.set(false);
            normalizer.close();
            early.close();
            if (null != late)
            {
                late.close();
            }
            venue.close();
            driver.close();
        }

        assertTrue(late.recoveringStream().firstStreamSeq() > 1, "late consumer joined mid-stream");
        assertTrue(late.recoveringStream().imagesApplied() >= SYMBOLS.length);
        assertEquals(0, late.recoveringStream().gaps());
        for (int i = 0; i < SYMBOLS.length; i++)
        {
            final long instrumentId = 1001 + i;
            final PriceLevelBook e = early.bookManager().book(instrumentId);
            final PriceLevelBook l = late.bookManager().book(instrumentId);
            assertNotNull(e, SYMBOLS[i]);
            assertNotNull(l, SYMBOLS[i]);
            assertFalse(e.isStale(), SYMBOLS[i] + " live (early); events " + earlyActivity.events);
            assertFalse(l.isStale(), SYMBOLS[i] + " live (late)");
            assertEquals(-8, e.priceExponent());
            assertEquals(-8, e.sizeExponent());
            assertMatchesVenue(e, venue.top(SYMBOLS[i], true, 10), venue.top(SYMBOLS[i], false, 10));
            assertEquals(e.toString(), l.toString(), SYMBOLS[i]);
        }
    }

    private static void assertMatchesVenue(final PriceLevelBook book, final List<long[]> bids, final List<long[]> asks)
    {
        assertEquals(bids.size(), book.levels(Side.BUY));
        assertEquals(asks.size(), book.levels(Side.SELL));
        for (int l = 1; l <= bids.size(); l++)
        {
            assertEquals(bids.get(l - 1)[0], book.price(Side.BUY, l), "bid price " + l);
            assertEquals(bids.get(l - 1)[1], book.size(Side.BUY, l), "bid size " + l);
        }
        for (int l = 1; l <= asks.size(); l++)
        {
            assertEquals(asks.get(l - 1)[0], book.price(Side.SELL, l), "ask price " + l);
            assertEquals(asks.get(l - 1)[1], book.size(Side.SELL, l), "ask size " + l);
        }
    }

    private static void awaitQuiet(final Activity activity, final long quietMillis, final long timeoutMillis)
        throws InterruptedException
    {
        final long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
        Thread.sleep(quietMillis);
        while (System.nanoTime() - activity.lastNs.get() < TimeUnit.MILLISECONDS.toNanos(quietMillis))
        {
            if (System.nanoTime() > deadline)
            {
                throw new AssertionError("still busy after " + timeoutMillis + " ms");
            }
            Thread.sleep(50);
        }
    }
}
