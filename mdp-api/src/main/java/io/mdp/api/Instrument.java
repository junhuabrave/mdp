package io.mdp.api;

import java.util.ArrayList;
import java.util.List;

import io.mdp.client.book.PriceLevelBook;
import io.mdp.sbe.TradingStatus;

/**
 * One instrument a client can subscribe to, with the last book state published for it and its subscribers.
 * Owned by the shard thread, except for the immutable identity fields.
 */
final class Instrument
{
    /** Canonical name, for example {@code BTCUSDT@BINANCE}. */
    final String symbol;
    final String venue;
    final long instrumentId;
    final String productClass;

    /** What clients have been told. Snapshots come from here, never from a book in the middle of an event. */
    final Ladder bids;
    final Ladder asks;
    int priceExponent;
    int sizeExponent;
    long bookSeq;
    long receiveTimeNs;
    boolean live;
    String staleReason = "awaiting_data";
    TradingStatus trading = TradingStatus.UNKNOWN;

    /** False if the published levels are out of order, so the next publication must be a snapshot. */
    boolean comparable = true;

    /** The working book has changed since the last publication. */
    boolean dirty;
    PriceLevelBook book;
    final List<Subscription> subscriptions = new ArrayList<>();

    Instrument(final String symbol, final String venue, final long instrumentId, final String productClass, final int depth)
    {
        this.symbol = symbol;
        this.venue = venue;
        this.instrumentId = instrumentId;
        this.productClass = productClass;
        this.bids = new Ladder(depth, true);
        this.asks = new Ladder(depth, false);
    }
}
