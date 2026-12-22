package io.mdp.crypto.json;

import org.agrona.DirectBuffer;

/**
 * Iterates a JSON array of {@code ["price","size", ...]} pairs, the common shape of crypto book levels
 * (Binance {@code b}/{@code a}/{@code bids}/{@code asks}). Extra elements in each pair are ignored.
 */
public final class LevelArrays
{
    public interface LevelConsumer
    {
        void onLevel(long price, long size);
    }

    private LevelArrays()
    {
    }

    /**
     * @param pos position of the outer '['
     * @return number of levels, or -1 if malformed or a number does not fit the exponents
     */
    public static int forEach(
        final DirectBuffer b,
        final int pos,
        final int end,
        final int priceExponent,
        final int sizeExponent,
        final LevelConsumer consumer)
    {
        if (pos < 0 || pos >= end || b.getByte(pos) != '[')
        {
            return -1;
        }
        int count = 0;
        int i = Json.skipWhitespace(b, pos + 1, end);
        while (i < end)
        {
            final byte c = b.getByte(i);
            if (c == ']')
            {
                return count;
            }
            if (c == ',')
            {
                i = Json.skipWhitespace(b, i + 1, end);
                continue;
            }
            if (c != '[')
            {
                return -1;
            }
            final int priceAt = Json.skipWhitespace(b, i + 1, end);
            final long price = Decimals.parseQuoted(b, priceAt, end, priceExponent);
            int next = Json.skipValue(b, priceAt, end);
            if (price == Decimals.INVALID || next < 0)
            {
                return -1;
            }
            next = Json.skipWhitespace(b, next, end);
            if (next >= end || b.getByte(next) != ',')
            {
                return -1;
            }
            final int sizeAt = Json.skipWhitespace(b, next + 1, end);
            final long size = Decimals.parseQuoted(b, sizeAt, end, sizeExponent);
            if (size == Decimals.INVALID)
            {
                return -1;
            }
            final int pairEnd = Json.skipValue(b, i, end);
            if (pairEnd < 0)
            {
                return -1;
            }
            consumer.onLevel(price, size);
            count++;
            i = Json.skipWhitespace(b, pairEnd, end);
        }
        return -1;
    }
}
