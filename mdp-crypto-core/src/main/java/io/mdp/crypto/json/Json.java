package io.mdp.crypto.json;

import org.agrona.DirectBuffer;

/**
 * Minimal, allocation-free JSON scanning over a {@link DirectBuffer}, for venue messages whose shape is
 * known. Positions are absolute buffer indices; {@code end} is exclusive. Methods return -1 on malformed
 * input. Not a validating parser: it finds what it is asked for and skips the rest.
 */
public final class Json
{
    public static final long NO_VALUE = Long.MIN_VALUE;

    private Json()
    {
    }

    public static int skipWhitespace(final DirectBuffer b, int pos, final int end)
    {
        while (pos < end)
        {
            final byte c = b.getByte(pos);
            if (c != ' ' && c != '\n' && c != '\r' && c != '\t')
            {
                return pos;
            }
            pos++;
        }
        return pos;
    }

    /**
     * Finds a key among the direct members of the object starting at {@code objStart} (its '{').
     * @return the position of the key's value, or -1
     */
    public static int valueOf(final DirectBuffer b, final int objStart, final int end, final byte[] key)
    {
        if (objStart < 0 || objStart >= end || b.getByte(objStart) != '{')
        {
            return -1;
        }
        int pos = skipWhitespace(b, objStart + 1, end);
        while (pos < end)
        {
            final byte c = b.getByte(pos);
            if (c == '}')
            {
                return -1;
            }
            if (c != '"')
            {
                return -1;
            }
            final int keyEnd = stringEnd(b, pos, end);
            if (keyEnd < 0)
            {
                return -1;
            }
            final boolean match = equals(b, pos + 1, keyEnd, key);
            pos = skipWhitespace(b, keyEnd + 1, end);
            if (pos >= end || b.getByte(pos) != ':')
            {
                return -1;
            }
            pos = skipWhitespace(b, pos + 1, end);
            if (match)
            {
                return pos;
            }
            pos = skipValue(b, pos, end);
            if (pos < 0)
            {
                return -1;
            }
            pos = skipWhitespace(b, pos, end);
            if (pos < end && b.getByte(pos) == ',')
            {
                pos = skipWhitespace(b, pos + 1, end);
            }
        }
        return -1;
    }

    /** @return position of the closing quote of the string starting at {@code pos} (its opening quote) */
    public static int stringEnd(final DirectBuffer b, final int pos, final int end)
    {
        int i = pos + 1;
        while (i < end)
        {
            final byte c = b.getByte(i);
            if (c == '\\')
            {
                i += 2;
                continue;
            }
            if (c == '"')
            {
                return i;
            }
            i++;
        }
        return -1;
    }

    /** @return the position just after the value starting at {@code pos} */
    public static int skipValue(final DirectBuffer b, final int pos, final int end)
    {
        if (pos >= end)
        {
            return -1;
        }
        final byte first = b.getByte(pos);
        if (first == '"')
        {
            final int e = stringEnd(b, pos, end);
            return e < 0 ? -1 : e + 1;
        }
        if (first == '{' || first == '[')
        {
            int depth = 0;
            int i = pos;
            while (i < end)
            {
                final byte c = b.getByte(i);
                if (c == '"')
                {
                    i = stringEnd(b, i, end);
                    if (i < 0)
                    {
                        return -1;
                    }
                }
                else if (c == '{' || c == '[')
                {
                    depth++;
                }
                else if (c == '}' || c == ']')
                {
                    if (--depth == 0)
                    {
                        return i + 1;
                    }
                }
                i++;
            }
            return -1;
        }
        int i = pos;
        while (i < end)
        {
            final byte c = b.getByte(i);
            if (c == ',' || c == '}' || c == ']' || c == ' ' || c == '\n' || c == '\r' || c == '\t')
            {
                break;
            }
            i++;
        }
        return i;
    }

    /** True if the bytes {@code [from, to)} equal {@code expected}. */
    public static boolean equals(final DirectBuffer b, final int from, final int to, final byte[] expected)
    {
        if (to - from != expected.length)
        {
            return false;
        }
        for (int i = 0; i < expected.length; i++)
        {
            if (b.getByte(from + i) != expected[i])
            {
                return false;
            }
        }
        return true;
    }

    /** True if the value at {@code pos} is the string {@code expected}. */
    public static boolean stringEquals(final DirectBuffer b, final int pos, final int end, final byte[] expected)
    {
        if (pos < 0 || pos >= end || b.getByte(pos) != '"')
        {
            return false;
        }
        final int e = stringEnd(b, pos, end);
        return e > 0 && equals(b, pos + 1, e, expected);
    }

    /** Parses an integer number (optionally quoted) at {@code pos}; {@link #NO_VALUE} if absent or malformed. */
    public static long parseLong(final DirectBuffer b, int pos, final int end)
    {
        if (pos < 0 || pos >= end)
        {
            return NO_VALUE;
        }
        if (b.getByte(pos) == '"')
        {
            pos++;
        }
        boolean negative = false;
        if (pos < end && b.getByte(pos) == '-')
        {
            negative = true;
            pos++;
        }
        long value = 0;
        int digits = 0;
        while (pos < end)
        {
            final byte c = b.getByte(pos);
            if (c < '0' || c > '9')
            {
                break;
            }
            if (value > (Long.MAX_VALUE - 9) / 10)
            {
                return NO_VALUE;
            }
            value = value * 10 + (c - '0');
            digits++;
            pos++;
        }
        return digits == 0 ? NO_VALUE : negative ? -value : value;
    }

    /** True if the value at {@code pos} is the literal {@code true}. */
    public static boolean isTrue(final DirectBuffer b, final int pos, final int end)
    {
        return pos >= 0 && pos + 4 <= end && b.getByte(pos) == 't';
    }
}
