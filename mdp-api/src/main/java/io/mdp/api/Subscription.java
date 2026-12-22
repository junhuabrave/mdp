package io.mdp.api;

/** One client's interest in one instrument, and what it is owed while the client is conflated. Shard thread only. */
final class Subscription
{
    /** {@link #pending} bit for a status change; the other bits are {@link DataType#bit}. */
    static final int STATUS = 1 << 7;

    final Session session;
    final Instrument instrument;
    int types;

    /** State to send again, in full, once the client can take it. */
    int pending;
    long tradesPending;
    byte[] lastTrade;

    Subscription(final Session session, final Instrument instrument)
    {
        this.session = session;
        this.instrument = instrument;
    }

    boolean hasPending()
    {
        return pending != 0 || tradesPending != 0;
    }

    void clear(final int removedTypes)
    {
        pending &= ~removedTypes;
        if ((removedTypes & DataType.TRADES.bit) != 0)
        {
            tradesPending = 0;
            lastTrade = null;
        }
    }
}
