package io.mdp.api;

import java.util.Locale;

/** What a client can subscribe to, and be entitled to, per instrument. */
enum DataType
{
    /** L2: snapshot, then updates. */
    BOOK("l2"),
    /** L1: best bid and offer. */
    BBO("l1"),
    TRADES("trades");

    final int bit = 1 << ordinal();
    final String entitlement;

    DataType(final String entitlement)
    {
        this.entitlement = entitlement;
    }

    String wireName()
    {
        return name().toLowerCase(Locale.ROOT);
    }

    static DataType ofWireName(final String name)
    {
        for (final DataType type : values())
        {
            if (type.wireName().equals(name))
            {
                return type;
            }
        }
        return null;
    }

    static DataType ofEntitlement(final String name)
    {
        for (final DataType type : values())
        {
            if (type.entitlement.equals(name))
            {
                return type;
            }
        }
        throw new IllegalArgumentException("unknown data type in entitlement: " + name + " (use l1, l2, trades or *)");
    }
}
