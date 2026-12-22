package io.mdp.crypto.json;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class JsonTest
{
    private static UnsafeBuffer buf(final String s)
    {
        return new UnsafeBuffer(s.getBytes(StandardCharsets.US_ASCII));
    }

    private static byte[] key(final String s)
    {
        return s.getBytes(StandardCharsets.US_ASCII);
    }

    @Test
    void findsMembersOfTheRightObjectOnly()
    {
        final String json = "{\"stream\":\"btcusdt@depth\",\"data\":{\"e\":\"depthUpdate\",\"E\":1700000000123," +
            "\"s\":\"BTCUSDT\",\"U\":157,\"u\":160,\"b\":[[\"0.0024\",\"10\"]],\"a\":[[\"0.0026\",\"100\"],[\"0.0027\",\"0\"]]}}";
        final UnsafeBuffer b = buf(json);
        final int end = b.capacity();
        assertEquals(-1, Json.valueOf(b, 0, end, key("e")), "e is nested inside data, not a top-level member");
        final int data = Json.valueOf(b, 0, end, key("data"));
        final int dataEnd = Json.skipValue(b, data, end);
        assertEquals(end - 1, dataEnd);
        assertTrue(Json.stringEquals(b, Json.valueOf(b, data, dataEnd, key("e")), dataEnd, key("depthUpdate")));
        assertEquals(1700000000123L, Json.parseLong(b, Json.valueOf(b, data, dataEnd, key("E")), dataEnd));
        assertEquals(157, Json.parseLong(b, Json.valueOf(b, data, dataEnd, key("U")), dataEnd));
        assertEquals(160, Json.parseLong(b, Json.valueOf(b, data, dataEnd, key("u")), dataEnd));

        final List<long[]> asks = new ArrayList<>();
        final int n = LevelArrays.forEach(b, Json.valueOf(b, data, dataEnd, key("a")), dataEnd, -4, 0,
            (p, s) -> asks.add(new long[]{ p, s }));
        assertEquals(2, n);
        assertEquals(26, asks.get(0)[0]);
        assertEquals(100, asks.get(0)[1]);
        assertEquals(0, asks.get(1)[1]);
    }

    @Test
    void skipsStringsWithEscapesAndNestedValues()
    {
        final UnsafeBuffer b = buf("{\"x\":\"a\\\"}b\",\"y\":[{\"z\":[1,2]},\"]\"],\"m\":true}");
        final int end = b.capacity();
        assertTrue(Json.isTrue(b, Json.valueOf(b, 0, end, key("m")), end));
        assertEquals(-1, Json.valueOf(b, 0, end, key("z")));
    }

    @Test
    void decimalsParseExactlyOrNotAtAll()
    {
        assertEquals(6500001, parse("65000.01000000", -2));
        assertEquals(6500001000000L, parse("65000.01000000", -8));
        assertEquals(5_000_000, parse("5", -6));
        assertEquals(120, parse("0.012", -4));
        assertEquals(-15, parse("-1.5", -1));
        assertEquals(Decimals.INVALID, parse("65000.015", -2), "finer than the exponent");
        assertEquals(Decimals.INVALID, parse("1.2.3", -2));
        assertEquals(Decimals.INVALID, parse("", -2));
        assertEquals(Decimals.INVALID, parse("abc", -2));
        assertEquals(Decimals.INVALID, parse("99999999999999999999", 0), "overflow");
        assertEquals(-2, Decimals.exponentOf("0.01000000"));
        assertEquals(0, Decimals.exponentOf("1.00000000"));
        assertFalse(Json.isTrue(buf("false"), 0, 5));
    }

    private static long parse(final String s, final int exponent)
    {
        final UnsafeBuffer b = buf(s);
        return Decimals.parse(b, 0, b.capacity(), exponent);
    }
}
