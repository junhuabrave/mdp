package io.mdp.binance;

import java.math.BigDecimal;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Random;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import io.mdp.client.book.BookListener;
import io.mdp.client.book.BookManager;
import io.mdp.client.book.PriceLevelBook;
import io.mdp.client.consumer.MarketDataListener;
import io.mdp.client.consumer.NormalizedDispatcher;
import io.mdp.core.api.ChannelContext;
import io.mdp.core.config.MdpConfig;
import io.mdp.core.metrics.MetricsRegistry;
import io.mdp.core.sink.DirectDispatchSink;
import io.mdp.sbe.BookType;
import io.mdp.sbe.Side;
import org.agrona.concurrent.SystemEpochNanoClock;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * Live acceptance check for delivery step 2 (needs network access to Binance's market-data endpoints):
 * syncs five symbols from {@code data-stream.binance.vision} / {@code data-api.binance.vision}, then at
 * random checkpoints fetches a fresh {@code GET /api/v3/depth}, brings it forward with the same diffs in an
 * independent reference book (BigDecimal and TreeMap, none of the handler's code), and compares the top 10
 * with the downstream book the handler has been maintaining since startup.
 * <pre>./gradlew :mdp-binance:test --tests '*BinanceLiveCheck*' -Dmdp.live=true [-Dmdp.live.seconds=60]</pre>
 */
@EnabledIfSystemProperty(named = "mdp.live", matches = "true")
class BinanceLiveCheck
{
    private static final String[] SYMBOLS = { "BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT", "XRPUSDT" };
    private static final String REST = "https://data-api.binance.vision";
    private static final int DEPTH = 10;
    private static final Pattern LEVEL = Pattern.compile("\\[\"([0-9.]+)\",\"([0-9.]+)\"\\]");
    private static final Pattern FIRST = Pattern.compile("\"U\":(\\d+)");
    private static final Pattern LAST = Pattern.compile("\"u\":(\\d+)");

    private final List<String> recorded = Collections.synchronizedList(new ArrayList<>());
    private volatile int recording = -1;

    @Test
    void liveBooksMatchFreshSnapshotsBroughtForward() throws Exception
    {
        final MdpConfig config = MdpConfig.of(
            "mdp.protocol", "binance-spot",
            "mdp.binance.symbols", String.join(",", SYMBOLS),
            "mdp.book.depth", String.valueOf(DEPTH));
        final MetricsRegistry metrics = MetricsRegistry.local();
        final BookManager books = new BookManager(DEPTH, new BookListener() { });
        final DirectDispatchSink sink = new DirectDispatchSink(
            new NormalizedDispatcher(MarketDataListener.composite(books)), metrics, "live");
        final BinanceChannel channel = (BinanceChannel)new BinanceSpotProtocol().newChannel(
            new ChannelContext(1, sink, metrics, config, new SystemEpochNanoClock(), null));
        channel.depthTap = (index, b, from, to) ->
        {
            if (index == recording)
            {
                recorded.add(b.getStringWithoutLengthAscii(from, to - from));
            }
        };
        final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();
        final Random random = new Random();
        final long seconds = Long.getLong("mdp.live.seconds", 60);
        int matched = 0;
        int skipped = 0;
        try
        {
            pump(channel, TimeUnit.SECONDS.toNanos(60), channel::allLive);
            System.out.printf("synced %d symbols: %d snapshots requested, %d applied, %d too old%n",
                SYMBOLS.length, channel.snapshotsRequested(), channel.snapshotsApplied(), channel.snapshotsTooOld());

            final long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(seconds);
            while (System.nanoTime() < end)
            {
                pump(channel, TimeUnit.MILLISECONDS.toNanos(2_000 + random.nextInt(4_000)), () -> false);
                final int index = random.nextInt(SYMBOLS.length);
                final long gapsBefore = channel.gaps() + channel.coverageResyncs() + channel.disconnects();
                recorded.clear();
                recording = index;
                pump(channel, TimeUnit.MILLISECONDS.toNanos(300), () -> false);

                // the feed thread is paused while the snapshot is fetched; frames queue in the hand-off ring
                final String body = http.send(HttpRequest.newBuilder(URI.create(
                        REST + "/api/v3/depth?symbol=" + SYMBOLS[index] + "&limit=1000")).GET().build(),
                    HttpResponse.BodyHandlers.ofString(StandardCharsets.US_ASCII)).body();
                pump(channel, TimeUnit.MILLISECONDS.toNanos(1_500), () -> false);
                recording = -1;

                final Reference ref = Reference.fromSnapshot(body);
                final List<String> events;
                synchronized (recorded)
                {
                    events = new ArrayList<>(recorded);
                }
                final String verdict = ref.bringForward(events);
                if (null != verdict || channel.gaps() + channel.coverageResyncs() + channel.disconnects() != gapsBefore ||
                    !channel.isLive(index))
                {
                    skipped++;
                    System.out.printf("checkpoint %s skipped: %s%n", SYMBOLS[index],
                        null != verdict ? verdict : "symbol resynced during the checkpoint");
                    continue;
                }
                final PriceLevelBook book = books.book(BookType.MBP, channel.instrumentId(index));
                assertSide(SYMBOLS[index], book, Side.BUY, ref.bids);
                assertSide(SYMBOLS[index], book, Side.SELL, ref.asks);
                matched++;
                System.out.printf("checkpoint %s matched: snapshot %d brought forward with %d diffs to %d; best %s / %s%n",
                    SYMBOLS[index], ref.snapshotId, ref.applied, ref.lastId,
                    ref.bids.firstKey().toPlainString(), ref.asks.firstKey().toPlainString());
            }
            System.out.printf("%d checkpoints matched, %d skipped; %d depth events, %d trades, %d gaps, %d coverage " +
                    "resyncs, %d disconnects, %d parse errors%n", matched, skipped, channel.depthEvents(),
                channel.tradesSeen(), channel.gaps(), channel.coverageResyncs(), channel.disconnects(),
                channel.parseErrors());
        }
        finally
        {
            channel.close();
        }
        assertTrue(matched >= 3, "matched " + matched + " checkpoints");
        assertEquals(0, channel.parseErrors());
    }

    private static void pump(final BinanceChannel channel, final long forNs, final java.util.function.BooleanSupplier until)
    {
        final long deadline = System.nanoTime() + forNs;
        while (!until.getAsBoolean())
        {
            if (System.nanoTime() > deadline)
            {
                if (until.getAsBoolean() || forNs < TimeUnit.SECONDS.toNanos(60))
                {
                    return;
                }
                fail("not live after 60 s: snapshots requested " + channel.snapshotsRequested() + ", applied " +
                    channel.snapshotsApplied() + ", disconnects " + channel.disconnects());
            }
            if (channel.doWork(System.nanoTime()) == 0)
            {
                LockSupport.parkNanos(100_000);
            }
        }
    }

    private static void assertSide(
        final String symbol, final PriceLevelBook book, final Side side, final NavigableMap<BigDecimal, BigDecimal> ref)
    {
        int level = 1;
        for (final Map.Entry<BigDecimal, BigDecimal> e : ref.entrySet())
        {
            if (level > DEPTH)
            {
                break;
            }
            assertEquals(mantissa(e.getKey()), book.price(side, level), symbol + " " + side + " price at " + level);
            assertEquals(mantissa(e.getValue()), book.size(side, level), symbol + " " + side + " size at " + level);
            level++;
        }
    }

    private static long mantissa(final BigDecimal d)
    {
        return d.movePointRight(8).longValueExact();
    }

    /** Independent reference book: the documented Binance procedure, written as plainly as possible. */
    private static final class Reference
    {
        final TreeMap<BigDecimal, BigDecimal> bids = new TreeMap<>(Collections.reverseOrder());
        final TreeMap<BigDecimal, BigDecimal> asks = new TreeMap<>();
        long snapshotId;
        long lastId;
        int applied;

        static Reference fromSnapshot(final String json)
        {
            final Reference r = new Reference();
            final Matcher id = Pattern.compile("\"lastUpdateId\":(\\d+)").matcher(json);
            if (!id.find())
            {
                throw new IllegalStateException("bad snapshot: " + json.substring(0, Math.min(200, json.length())));
            }
            r.snapshotId = r.lastId = Long.parseLong(id.group(1));
            final int asksAt = json.indexOf("\"asks\"");
            levels(json.substring(json.indexOf("\"bids\""), asksAt), r.bids);
            levels(json.substring(asksAt), r.asks);
            return r;
        }

        /** @return null if brought forward, else why the checkpoint cannot be used */
        String bringForward(final List<String> events)
        {
            boolean first = true;
            for (final String e : events)
            {
                final long u0 = number(FIRST, e);
                final long u1 = number(LAST, e);
                if (u1 <= lastId)
                {
                    continue;
                }
                if (u0 > lastId + 1)
                {
                    return first ? "snapshot older than the recorded diffs" : "gap in recorded diffs";
                }
                first = false;
                final int asksAt = e.indexOf("\"a\":");
                levels(e.substring(e.indexOf("\"b\":"), asksAt), bids);
                levels(e.substring(asksAt), asks);
                lastId = u1;
                applied++;
            }
            if (first && !events.isEmpty() && number(LAST, events.get(events.size() - 1)) < snapshotId)
            {
                return "snapshot newer than every recorded diff";
            }
            return null;
        }

        private static long number(final Pattern p, final String s)
        {
            final Matcher m = p.matcher(s);
            if (!m.find())
            {
                throw new IllegalStateException("no " + p + " in " + s);
            }
            return Long.parseLong(m.group(1));
        }

        private static void levels(final String json, final TreeMap<BigDecimal, BigDecimal> side)
        {
            final Matcher m = LEVEL.matcher(json);
            while (m.find())
            {
                final BigDecimal price = new BigDecimal(m.group(1)).stripTrailingZeros();
                final BigDecimal size = new BigDecimal(m.group(2));
                if (size.signum() == 0)
                {
                    side.remove(price);
                }
                else
                {
                    side.put(price, size);
                }
            }
        }
    }
}
