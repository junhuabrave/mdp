package io.mdp.crypto.json;

import org.agrona.DirectBuffer;

/**
 * Parses decimal strings such as {@code "65000.01000000"} straight into a mantissa at a fixed exponent,
 * with no {@code BigDecimal} and no {@code double}: {@code "65000.01"} at exponent -2 is {@code 6500001}.
 * Allocation-free.
 */
public final class Decimals
{
    /** Returned for malformed input, a value that overflows, or digits finer than the exponent allows. */
    public static final long INVALID = Long.MIN_VALUE;

    private static final long[] POW10 = new long[19];

    static
    {
        POW10[0] = 1;
        for (int i = 1; i < POW10.length; i++)
        {
            POW10[i] = POW10[i - 1] * 10;
        }
    }

    private Decimals()
    {
    }

    /**
     * @param from     first character (not a quote)
     * @param to       end, exclusive
     * @param exponent target exponent, between -18 and 0
     */
    public static long parse(final DirectBuffer b, final int from, final int to, final int exponent)
    {
        if (from >= to || exponent > 0 || exponent < -18)
        {
            return INVALID;
        }
        final int scale = -exponent;
        int pos = from;
        boolean negative = false;
        if (b.getByte(pos) == '-')
        {
            negative = true;
            pos++;
        }
        long value = 0;
        int fractionDigits = -1; // -1 until the decimal point
        int digits = 0;
        for (; pos < to; pos++)
        {
            final byte c = b.getByte(pos);
            if (c == '.')
            {
                if (fractionDigits >= 0)
                {
                    return INVALID;
                }
                fractionDigits = 0;
                continue;
            }
            if (c < '0' || c > '9')
            {
                return INVALID;
            }
            digits++;
            if (fractionDigits >= 0)
            {
                if (fractionDigits >= scale)
                {
                    if (c != '0')
                    {
                        return INVALID; // finer than the exponent: would lose precision
                    }
                    continue;
                }
                fractionDigits++;
            }
            if (value > (Long.MAX_VALUE - 9) / 10)
            {
                return INVALID;
            }
            value = value * 10 + (c - '0');
        }
        if (digits == 0)
        {
            return INVALID;
        }
        final int missing = scale - Math.max(fractionDigits, 0);
        if (missing > 0)
        {
            if (value > Long.MAX_VALUE / POW10[missing])
            {
                return INVALID;
            }
            value *= POW10[missing];
        }
        return negative ? -value : value;
    }

    /** Parses the quoted decimal string whose opening quote is at {@code pos}. */
    public static long parseQuoted(final DirectBuffer b, final int pos, final int end, final int exponent)
    {
        if (pos < 0 || pos >= end || b.getByte(pos) != '"')
        {
            return INVALID;
        }
        final int close = Json.stringEnd(b, pos, end);
        return close < 0 ? INVALID : parse(b, pos + 1, close, exponent);
    }

    /** Exponent implied by a decimal string's significant fraction digits, e.g. "0.01000000" gives -2. */
    public static int exponentOf(final String decimal)
    {
        final int dot = decimal.indexOf('.');
        if (dot < 0)
        {
            return 0;
        }
        int last = decimal.length() - 1;
        while (last > dot && decimal.charAt(last) == '0')
        {
            last--;
        }
        return -(last - dot);
    }
}
