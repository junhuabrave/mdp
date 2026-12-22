package io.mdp.crypto.book;

import java.util.Arrays;

import io.mdp.sbe.Side;
import io.mdp.sbe.UpdateAction;

/**
 * Full-depth, price-keyed book for venues that publish absolute quantity per price (Binance, Coinbase),
 * which emits level-addressed changes for the top N levels with CME semantics (design §5.3):
 * <ul>
 *   <li>a new price inside the top N gives {@code NEW} at its level; downstream shifts the rest down
 *       and drops whatever falls past level N</li>
 *   <li>a size change inside the top N gives {@code CHANGE}</li>
 *   <li>a removal inside the top N gives {@code DELETE}, then {@code NEW} at level N for the level that
 *       moves up from below (the refill)</li>
 * </ul>
 * Changes deeper than N update the internal book only.
 * <p>
 * <b>Coverage.</b> A REST snapshot holds only the best {@code limit} levels per side, and the venue sends
 * changes only for levels that change, so a level below the snapshot boundary that never changes is
 * unknown. The book remembers the boundary per side and reports {@link #covered()} false when the top N
 * would reach past it; the caller must then resync. The same happens if the book's capacity forces it
 * to forget its worst levels.
 * <p>
 * Each side is two sorted primitive arrays searched by binary search; updates cluster near the top, so
 * shifts are short. No allocation after construction. Not thread safe.
 */
public final class PriceBook
{
    /** Receives the level-addressed changes. Levels are 1-based. */
    public interface LevelListener
    {
        void onClear();

        void onLevel(Side side, UpdateAction action, int level, long price, long size);
    }

    private static final LevelListener NO_LISTENER = new LevelListener()
    {
        public void onClear()
        {
        }

        public void onLevel(final Side side, final UpdateAction action, final int level, final long price, final long size)
        {
        }
    };

    private final int depth;
    private final Ladder bids;
    private final Ladder asks;
    private LevelListener listener = NO_LISTENER;

    /**
     * @param depth    top N levels emitted
     * @param capacity levels held per side; at least the snapshot limit
     */
    public PriceBook(final int depth, final int capacity)
    {
        if (capacity < depth)
        {
            throw new IllegalArgumentException("capacity " + capacity + " < depth " + depth);
        }
        this.depth = depth;
        this.bids = new Ladder(Side.BUY, capacity);
        this.asks = new Ladder(Side.SELL, capacity);
    }

    public void listener(final LevelListener listener)
    {
        this.listener = null == listener ? NO_LISTENER : listener;
    }

    public int depth()
    {
        return depth;
    }

    /** Starts loading a snapshot: empties the book without emitting anything. */
    public void beginSnapshot()
    {
        bids.clear();
        asks.clear();
    }

    /** Adds one snapshot level. Levels may come in any order; zero sizes are ignored. */
    public void snapshotLevel(final Side side, final long price, final long size)
    {
        if (size > 0)
        {
            ladder(side).put(price, size, false);
        }
    }

    /**
     * Ends a snapshot: emits {@code CLEAR} and the top N levels as {@code NEW}, and records the coverage
     * boundary. A side that returned fewer levels than {@code limit} is complete.
     */
    public void endSnapshot(final int bidLevelsReceived, final int askLevelsReceived, final int limit)
    {
        bids.boundaryFromSnapshot(bidLevelsReceived >= limit);
        asks.boundaryFromSnapshot(askLevelsReceived >= limit);
        listener.onClear();
        bids.emitTop();
        asks.emitTop();
    }

    /** Sets the absolute size at a price; 0 removes the level (removing an unknown level is normal). */
    public void set(final Side side, final long price, final long size)
    {
        ladder(side).put(price, size, true);
    }

    /** True if the top N levels of both sides are known to be complete (see class comment). */
    public boolean covered()
    {
        return bids.covered() && asks.covered();
    }

    public int levels(final Side side)
    {
        return ladder(side).count;
    }

    /** Price at a 1-based rank over the full internal depth. */
    public long price(final Side side, final int rank)
    {
        final Ladder l = ladder(side);
        return l.priceOf(l.keys[rank - 1]);
    }

    public long size(final Side side, final int rank)
    {
        return ladder(side).sizes[rank - 1];
    }

    private Ladder ladder(final Side side)
    {
        return side == Side.BUY ? bids : asks;
    }

    /** One side, stored best first under a key where smaller is better (bids are negated). */
    private final class Ladder
    {
        final Side side;
        final boolean negate;
        final long[] keys;
        final long[] sizes;
        int count;
        boolean bounded;
        long boundaryKey;

        Ladder(final Side side, final int capacity)
        {
            this.side = side;
            this.negate = side == Side.BUY;
            this.keys = new long[capacity];
            this.sizes = new long[capacity];
        }

        long keyOf(final long price)
        {
            return negate ? -price : price;
        }

        long priceOf(final long key)
        {
            return negate ? -key : key;
        }

        void clear()
        {
            count = 0;
            bounded = false;
        }

        void boundaryFromSnapshot(final boolean truncated)
        {
            if (truncated && count > 0)
            {
                shrinkBoundary(keys[count - 1]); // keeps a tighter boundary set by a capacity overflow while loading
            }
        }

        /** Keys at or better than the boundary are complete. */
        void shrinkBoundary(final long key)
        {
            if (!bounded || key < boundaryKey)
            {
                boundaryKey = key;
            }
            bounded = true;
        }

        boolean covered()
        {
            if (!bounded)
            {
                return true;
            }
            if (count < depth)
            {
                return false;
            }
            return keys[depth - 1] <= boundaryKey;
        }

        void put(final long price, final long size, final boolean emit)
        {
            final long key = keyOf(price);
            final int idx = Arrays.binarySearch(keys, 0, count, key);
            if (idx >= 0)
            {
                if (size > 0)
                {
                    sizes[idx] = size;
                    if (emit && idx < depth)
                    {
                        listener.onLevel(side, UpdateAction.CHANGE, idx + 1, price, size);
                    }
                }
                else
                {
                    remove(idx);
                    if (emit && idx < depth)
                    {
                        listener.onLevel(side, UpdateAction.DELETE, idx + 1, price, 0);
                        if (count >= depth)
                        {
                            listener.onLevel(side, UpdateAction.NEW, depth, priceOf(keys[depth - 1]), sizes[depth - 1]);
                        }
                    }
                }
                return;
            }
            if (size <= 0)
            {
                return;
            }
            final int ins = -idx - 1;
            if (count == keys.length)
            {
                if (ins == count)
                {
                    shrinkBoundary(keys[count - 1]); // cannot hold it: forget everything past our worst level
                    return;
                }
                count--; // drop the worst level
                shrinkBoundary(keys[count - 1]);
            }
            final int move = count - ins;
            if (move > 0)
            {
                System.arraycopy(keys, ins, keys, ins + 1, move);
                System.arraycopy(sizes, ins, sizes, ins + 1, move);
            }
            keys[ins] = key;
            sizes[ins] = size;
            count++;
            if (emit && ins < depth)
            {
                listener.onLevel(side, UpdateAction.NEW, ins + 1, price, size);
            }
        }

        void remove(final int idx)
        {
            final int move = count - idx - 1;
            if (move > 0)
            {
                System.arraycopy(keys, idx + 1, keys, idx, move);
                System.arraycopy(sizes, idx + 1, sizes, idx, move);
            }
            count--;
        }

        void emitTop()
        {
            final int n = Math.min(depth, count);
            for (int i = 0; i < n; i++)
            {
                listener.onLevel(side, UpdateAction.NEW, i + 1, priceOf(keys[i]), sizes[i]);
            }
        }
    }
}
