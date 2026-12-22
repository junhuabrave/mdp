package io.mdp.api;

import java.math.BigDecimal;
import java.util.Properties;
import java.util.Random;
import java.util.TreeMap;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class EncodingTest
{
    @Test
    void decimalsAreExact()
    {
        assertEquals("0", Messages.decimalText(0, -8));
        assertEquals("65000.01", Messages.decimalText(6_500_001_000_000L, -8));
        assertEquals("65000", Messages.decimalText(6_500_000_000_000L, -8));
        assertEquals("0.00000001", Messages.decimalText(1, -8));
        assertEquals("-0.25", Messages.decimalText(-250_000_000L, -9));
        assertEquals("1200", Messages.decimalText(12, 2));
        assertEquals("120", Messages.decimalText(120, 0));

        final Random random = new Random(7);
        for (int i = 0; i < 20_000; i++)
        {
            final long mantissa = i == 0 ? Long.MIN_VALUE : random.nextLong() >> random.nextInt(63);
            final int exponent = random.nextInt(24) - 20;
            final String text = Messages.decimalText(mantissa, exponent);
            assertEquals(0, BigDecimal.valueOf(mantissa, -exponent).compareTo(new BigDecimal(text)), text);
            assertFalse(text.contains(".") && text.endsWith("0"), text);
        }
    }

    @Test
    void applyingADiffGivesTheNewLadder()
    {
        final Random random = new Random(11);
        for (int run = 0; run < 5_000; run++)
        {
            final boolean bid = random.nextBoolean();
            final Ladder before = randomLadder(random, bid);
            final Ladder after = randomLadder(random, bid);
            final TreeMap<Long, String> client = levels(before);
            Ladder.diff(before, after, (price, size, orders) ->
            {
                if (size == 0)
                {
                    assertNotNull(client.remove(price), "removes only levels the client has");
                }
                else
                {
                    client.put(price, size + "/" + orders);
                }
            });
            assertEquals(levels(after), client);
            assertEquals(0, Ladder.diff(after, after, (p, s, o) -> { }));
        }
    }

    private static Ladder randomLadder(final Random random, final boolean bid)
    {
        final Ladder ladder = new Ladder(10, bid);
        long price = 100 + random.nextInt(5) * (bid ? 1 : -1);
        ladder.count = random.nextInt(11);
        for (int i = 0; i < ladder.count; i++)
        {
            ladder.prices[i] = price;
            ladder.sizes[i] = 1 + random.nextInt(2);
            ladder.orders[i] = 1 + random.nextInt(2);
            price += (1 + random.nextInt(3)) * (bid ? -1 : 1);
        }
        return ladder;
    }

    private static TreeMap<Long, String> levels(final Ladder ladder)
    {
        final TreeMap<Long, String> levels = new TreeMap<>();
        for (int i = 0; i < ladder.count; i++)
        {
            levels.put(ladder.prices[i], ladder.sizes[i] + "/" + ladder.orders[i]);
        }
        return levels;
    }

    @Test
    void entitlementsAllowOnlyWhatARuleAllows()
    {
        final Properties p = new Properties();
        p.setProperty("user.a.tokenSha256", Entitlements.sha256("ta"));
        p.setProperty("user.a.allow", "CME:future:l1|trades, BINANCE:*:*");
        p.setProperty("user.b.tokenSha256", Entitlements.sha256("tb"));
        final Entitlements e = Entitlements.parse(p);
        final Instrument future = new Instrument("F@CME", "CME", 1, "future", 10);
        final Instrument option = new Instrument("O@CME", "CME", 2, "option", 10);
        final Instrument coin = new Instrument("C@BINANCE", "BINANCE", 1, "spot", 10);

        assertNull(e.authenticate("nope"));
        assertNull(e.authenticate(""));
        final Entitlements.User a = e.authenticate("ta");
        assertTrue(a.allows(future, DataType.BBO));
        assertTrue(a.allows(future, DataType.TRADES));
        assertFalse(a.allows(future, DataType.BOOK));
        assertFalse(a.allows(option, DataType.BBO));
        assertTrue(a.allows(coin, DataType.BOOK));
        assertFalse(e.authenticate("tb").allows(coin, DataType.BBO), "no rules, nothing allowed");

        p.setProperty("user.a.allow", "CME:future:level2");
        assertThrows(IllegalArgumentException.class, () -> Entitlements.parse(p));
        p.setProperty("user.a.allow", "CME:future");
        assertThrows(IllegalArgumentException.class, () -> Entitlements.parse(p));
    }
}
