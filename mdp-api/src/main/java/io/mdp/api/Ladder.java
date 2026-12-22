package io.mdp.api;

import io.mdp.client.book.PriceLevelBook;
import io.mdp.sbe.Side;

/** One side of a published book, best price first. */
final class Ladder
{
    final long[] prices;
    final long[] sizes;
    final int[] orders;
    final boolean bid;
    int count;

    Ladder(final int depth, final boolean bid)
    {
        this.prices = new long[depth];
        this.sizes = new long[depth];
        this.orders = new int[depth];
        this.bid = bid;
    }

    /** @return false if the levels are not strictly ordered by price, so they cannot be compared by price */
    boolean copyFrom(final PriceLevelBook book)
    {
        final Side side = bid ? Side.BUY : Side.SELL;
        final int levels = Math.min(prices.length, book.levels(side));
        boolean ordered = true;
        count = 0;
        for (int level = 1; level <= levels; level++)
        {
            final long price = book.price(side, level);
            if (price == PriceLevelBook.NULL_PRICE)
            {
                ordered = false; // a hole: a level was set beyond the end of the book
                continue;
            }
            if (count > 0 && !isBetter(prices[count - 1], price))
            {
                ordered = false;
            }
            prices[count] = price;
            sizes[count] = book.size(side, level);
            orders[count] = book.orders(side, level);
            count++;
        }
        return ordered;
    }

    void copyFrom(final Ladder other)
    {
        System.arraycopy(other.prices, 0, prices, 0, other.count);
        System.arraycopy(other.sizes, 0, sizes, 0, other.count);
        System.arraycopy(other.orders, 0, orders, 0, other.count);
        count = other.count;
    }

    boolean sameBest(final Ladder other)
    {
        return count == 0 || other.count == 0 ? count == other.count :
            prices[0] == other.prices[0] && sizes[0] == other.sizes[0] && orders[0] == other.orders[0];
    }

    boolean isBetter(final long price, final long than)
    {
        return bid ? price > than : price < than;
    }

    @FunctionalInterface
    interface ChangeHandler
    {
        /** A price now has this size; size 0 means it left the visible book. */
        void onLevel(long price, long size, int orders);
    }

    /** Price-keyed changes that turn {@code before} into {@code after}; both must be ordered. */
    static int diff(final Ladder before, final Ladder after, final ChangeHandler handler)
    {
        int changes = 0;
        int i = 0;
        int j = 0;
        while (i < before.count || j < after.count)
        {
            if (j == after.count || i < before.count && before.isBetter(before.prices[i], after.prices[j]))
            {
                handler.onLevel(before.prices[i], 0, 0);
                changes++;
                i++;
            }
            else if (i == before.count || after.isBetter(after.prices[j], before.prices[i]))
            {
                handler.onLevel(after.prices[j], after.sizes[j], after.orders[j]);
                changes++;
                j++;
            }
            else
            {
                if (before.sizes[i] != after.sizes[j] || before.orders[i] != after.orders[j])
                {
                    handler.onLevel(after.prices[j], after.sizes[j], after.orders[j]);
                    changes++;
                }
                i++;
                j++;
            }
        }
        return changes;
    }
}
