package io.mdp.crypto.book;

import java.util.Map;
import java.util.NavigableMap;
import java.util.Random;
import java.util.TreeMap;

import io.mdp.client.book.PriceLevelBook;
import io.mdp.sbe.Side;
import io.mdp.sbe.UpdateAction;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PriceBookTest
{
    private static final int DEPTH = 5;

    /** Feeds the emitted level updates into the consumer-side book, as the normalized stream would. */
    private static PriceBook.LevelListener into(final PriceLevelBook downstream)
    {
        return new PriceBook.LevelListener()
        {
            public void onClear()
            {
                downstream.apply(Side.BUY, UpdateAction.CLEAR, 0, 0, 0, 0);
            }

            public void onLevel(final Side side, final UpdateAction action, final int level, final long price, final long size)
            {
                downstream.apply(side, action, level, price, size, 0);
            }
        };
    }

    @Test
    void emittedLevelUpdatesRebuildTheTopOfAFullDepthBook()
    {
        final Random random = new Random(42);
        for (int run = 0; run < 20; run++)
        {
            final PriceBook book = new PriceBook(DEPTH, 1000);
            final PriceLevelBook downstream = new PriceLevelBook(1, 1, DEPTH);
            book.listener(into(downstream));
            final TreeMap<Long, Long> bids = new TreeMap<>();
            final TreeMap<Long, Long> asks = new TreeMap<>();

            // start from a snapshot that is the whole book
            book.beginSnapshot();
            for (int i = 0; i < 8; i++)
            {
                put(book, bids, Side.BUY, 1000 - random.nextInt(30), 1 + random.nextInt(100), true);
                put(book, asks, Side.SELL, 1001 + random.nextInt(30), 1 + random.nextInt(100), true);
            }
            book.endSnapshot(bids.size(), asks.size(), 1000);
            assertTop(downstream, bids, asks);

            for (int i = 0; i < 5_000; i++)
            {
                final boolean bid = random.nextBoolean();
                final long price = bid ? 1000 - random.nextInt(30) : 1001 + random.nextInt(30);
                final long size = random.nextInt(3) == 0 ? 0 : 1 + random.nextInt(100);
                put(book, bid ? bids : asks, bid ? Side.BUY : Side.SELL, price, size, false);
                assertTrue(book.covered());
                assertTop(downstream, bids, asks);
            }
        }
    }

    @Test
    void truncatedSnapshotLosesCoverageWhenTheTopReachesPastIt()
    {
        final PriceBook book = new PriceBook(3, 100);
        book.beginSnapshot();
        for (int i = 0; i < 5; i++)
        {
            book.snapshotLevel(Side.BUY, 100 - i, 10);
            book.snapshotLevel(Side.SELL, 101 + i, 10);
        }
        book.endSnapshot(5, 5, 5); // both sides came back full: deeper levels are unknown
        assertTrue(book.covered());

        book.set(Side.BUY, 100, 0);
        book.set(Side.BUY, 99, 0);
        assertTrue(book.covered(), "levels 98, 97, 96 are still inside the snapshot");
        book.set(Side.BUY, 98, 0);
        assertFalse(book.covered(), "the third level would come from below the snapshot boundary");

        book.set(Side.BUY, 101 - 6, 7); // a level below the boundary is learned from a diff, but not those around it
        assertFalse(book.covered());
    }

    @Test
    void sideShorterThanTheLimitIsComplete()
    {
        final PriceBook book = new PriceBook(3, 100);
        book.beginSnapshot();
        book.snapshotLevel(Side.BUY, 100, 1);
        book.snapshotLevel(Side.SELL, 101, 1);
        book.endSnapshot(1, 1, 5);
        book.set(Side.BUY, 100, 0);
        assertTrue(book.covered(), "an empty side of a complete book is not missing anything");
    }

    @Test
    void fullCapacityForgetsTheWorstLevelAndNarrowsCoverage()
    {
        final PriceBook book = new PriceBook(2, 4);
        book.beginSnapshot();
        book.endSnapshot(0, 0, 10);
        for (int i = 0; i < 4; i++)
        {
            book.set(Side.SELL, 100 + i, 1);
        }
        book.set(Side.SELL, 99, 1); // pushes 103 out
        assertEquals(4, book.levels(Side.SELL));
        assertEquals(99, book.price(Side.SELL, 1));
        assertTrue(book.covered());
        book.set(Side.SELL, 99, 0);
        book.set(Side.SELL, 100, 0);
        book.set(Side.SELL, 101, 0);
        assertFalse(book.covered(), "only 102 is known; 103 was forgotten");
    }

    private static void put(
        final PriceBook book,
        final TreeMap<Long, Long> model,
        final Side side,
        final long price,
        final long size,
        final boolean snapshot)
    {
        if (snapshot)
        {
            book.snapshotLevel(side, price, size);
        }
        else
        {
            book.set(side, price, size);
        }
        if (size == 0)
        {
            model.remove(price);
        }
        else
        {
            model.put(price, size);
        }
    }

    private static void assertTop(final PriceLevelBook downstream, final TreeMap<Long, Long> bids, final TreeMap<Long, Long> asks)
    {
        assertSide(downstream, Side.BUY, bids.descendingMap());
        assertSide(downstream, Side.SELL, asks);
    }

    private static void assertSide(final PriceLevelBook downstream, final Side side, final NavigableMap<Long, Long> model)
    {
        int level = 1;
        for (final Map.Entry<Long, Long> e : model.entrySet())
        {
            if (level > DEPTH && level > downstream.depth())
            {
                break;
            }
            if (level > downstream.depth())
            {
                break;
            }
            assertEquals(e.getKey(), downstream.price(side, level), side + " price at level " + level);
            assertEquals(e.getValue(), downstream.size(side, level), side + " size at level " + level);
            level++;
        }
        assertEquals(Math.min(model.size(), downstream.depth()), downstream.levels(side), side + " level count");
    }
}
