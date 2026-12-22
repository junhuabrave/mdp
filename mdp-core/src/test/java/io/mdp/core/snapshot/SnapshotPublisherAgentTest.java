package io.mdp.core.snapshot;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.locks.LockSupport;

import io.aeron.Aeron;
import io.aeron.ExclusivePublication;
import io.aeron.Subscription;
import io.aeron.driver.MediaDriver;
import io.aeron.driver.ThreadingMode;
import io.mdp.client.book.BookListener;
import io.mdp.client.book.PriceLevelBook;
import io.mdp.client.stream.RecoveringBookStream;
import io.mdp.core.metrics.MetricsRegistry;
import io.mdp.core.sink.AeronSink;
import io.mdp.core.sink.BackPressurePolicy;
import io.mdp.core.sink.FeedEvents;
import io.mdp.sbe.BookType;
import io.mdp.sbe.FeedEventType;
import io.mdp.sbe.Side;
import io.mdp.sbe.UpdateAction;
import org.agrona.concurrent.SystemEpochNanoClock;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The normalizer's output side over real Aeron IPC with the smallest terms, driven step by step on one thread. */
class SnapshotPublisherAgentTest
{
    private static final int VENUE = 1;
    private static final int CHANNEL = 310;
    private static final long X = 7;
    private static final long Y = 8;

    @TempDir
    Path tmp;
    private MediaDriver driver;
    private Aeron aeron;
    private MetricsRegistry metrics;
    private ExclusivePublication out;
    private AeronSink sink;
    private SnapshotPublisherAgent publisher;
    private Subscription incremental;
    private Subscription snapshot;
    private final RecoveringBookStream consumer = new RecoveringBookStream(10, new BookListener() { }, 1 << 20);

    @BeforeEach
    void setUp() throws Exception
    {
        driver = MediaDriver.launch(new MediaDriver.Context()
            .aeronDirectoryName(Files.createDirectories(tmp.resolve("aeron")).toString())
            .threadingMode(ThreadingMode.SHARED).dirDeleteOnStart(true).dirDeleteOnShutdown(true));
        aeron = Aeron.connect(new Aeron.Context().aeronDirectoryName(driver.aeronDirectoryName()));
        metrics = MetricsRegistry.local();
        final Subscription input = aeron.addSubscription("aeron:ipc", 1);
        incremental = aeron.addSubscription("aeron:ipc", 1);
        snapshot = aeron.addSubscription("aeron:ipc", 2);
        out = aeron.addExclusivePublication("aeron:ipc?term-length=64k", 1);
        final ExclusivePublication images = aeron.addExclusivePublication("aeron:ipc?term-length=64k", 2);
        while (input.imageCount() == 0 || incremental.imageCount() == 0 || snapshot.imageCount() == 0)
        {
            LockSupport.parkNanos(100_000);
        }
        sink = new AeronSink(out, BackPressurePolicy.DROP_AND_MARK_STALE, metrics, "normalized");
        publisher = new SnapshotPublisherAgent(input,
            new AeronSink(images, BackPressurePolicy.DROP_AND_MARK_STALE, metrics, "snapshot"),
            VENUE, 10, 0, 8, new SystemEpochNanoClock(), metrics);
    }

    @AfterEach
    void tearDown()
    {
        aeron.close();
        driver.close();
    }

    private void update(final long id, final UpdateAction action, final long price, final long size)
    {
        sink.bookUpdate().venueId(VENUE).bookType(BookType.MBP).side(Side.BUY).action(action).level((short)1)
            .priceExponent((byte)-2).channelId(CHANNEL).instrumentId(id).priceMantissa(price).size(size).numOrders(1)
            .orderId(0).instrumentSeq(0).packetSeq(0).exchangeTimeNs(0).receiveTimeNs(0);
        sink.commit();
    }

    private void event(final FeedEventType type, final long id)
    {
        FeedEvents.emit(sink, VENUE, CHANNEL, type, id, 0, 0, 0);
    }

    private void poll()
    {
        for (int i = 0; i < 50; i++)
        {
            publisher.doWork();
            incremental.poll((b, o, l, h) -> consumer.onIncremental(b, o, l), 1000);
            snapshot.poll((b, o, l, h) -> consumer.onSnapshot(b, o, l), 1000);
        }
        // everything is read; the driver opens the window again on its own thread
        while (out.availableWindow() < 16 * 1024)
        {
            LockSupport.parkNanos(100_000);
        }
    }

    @Test
    void aTermChangeLosesNothing()
    {
        update(X, UpdateAction.NEW, 1000, 1);
        for (int i = 0; i < 5_000; i++) // more than ten terms
        {
            update(X, UpdateAction.CHANGE, 1000, i + 1);
            if (i % 50 == 0)
            {
                poll();
            }
        }
        poll();
        assertFalse(sink.pollDropped());
        assertEquals(0, consumer.gaps());
        assertEquals(5_000, consumer.books().book(X).size(Side.BUY, 1));
    }

    @Test
    void imagesResumeAfterADropOnceTheBooksConcernedAreKnown()
    {
        update(X, UpdateAction.NEW, 1000, 1);
        update(Y, UpdateAction.NEW, 2000, 1);
        event(FeedEventType.RECOVERY_COMPLETE, 0);
        poll();
        assertFalse(consumer.books().book(X).isStale());

        // nobody reads: the window fills and an update of X is lost
        int n = 1;
        while (!sink.pollDropped())
        {
            update(X, UpdateAction.CHANGE, 1000, ++n);
        }
        poll();
        update(Y, UpdateAction.CHANGE, 2000, 5); // makes the hole visible
        poll();
        assertEquals(1, consumer.gaps());
        assertTrue(consumer.books().book(X).isStale());
        assertTrue(consumer.books().book(Y).isStale(), "no image while it is not known which book is wrong");

        event(FeedEventType.BOOK_STALE, X); // what the decoder does after a drop
        poll();
        assertFalse(consumer.books().book(Y).isStale(), "Y was never affected");
        assertEquals(5, consumer.books().book(Y).size(Side.BUY, 1));
        assertTrue(consumer.books().book(X).isStale(), "X has not been rebuilt yet");

        update(X, UpdateAction.CLEAR, 0, 0);
        update(X, UpdateAction.NEW, 1000, 777);
        event(FeedEventType.RECOVERY_COMPLETE, X);
        poll();
        final PriceLevelBook x = consumer.books().book(X);
        assertFalse(x.isStale());
        assertEquals(777, x.size(Side.BUY, 1));
        assertEquals(1, x.levels(Side.BUY));
    }
}
