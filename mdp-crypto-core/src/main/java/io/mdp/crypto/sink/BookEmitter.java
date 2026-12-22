package io.mdp.crypto.sink;

import io.mdp.core.sink.NormalizedSink;
import io.mdp.crypto.book.PriceBook;
import io.mdp.sbe.BookType;
import io.mdp.sbe.BookUpdateEncoder;
import io.mdp.sbe.Side;
import io.mdp.sbe.UpdateAction;

/**
 * Writes a {@link PriceBook}'s level changes to the normalized sink as {@code BookUpdate} messages.
 * One venue event (a diff, a snapshot) is bracketed by {@link #begin} and {@link #end}; the last message
 * of the event carries {@code lastInEvent}, as on CME. Holding one message back is what lets the emitter
 * know which one is last. Allocation-free; one per channel, on the channel's thread.
 */
public final class BookEmitter implements PriceBook.LevelListener
{
    private final NormalizedSink sink;
    private final int venueId;
    private final int channelId;

    private long instrumentId;
    private int priceExponent;
    private int sizeExponent;
    private long instrumentSeq;
    private long packetSeq;
    private long exchangeTimeNs;
    private long receiveTimeNs;
    private boolean snapshot;
    private int emitted;

    private boolean pending;
    private boolean pendingClear;
    private Side pendingSide;
    private UpdateAction pendingAction;
    private int pendingLevel;
    private long pendingPrice;
    private long pendingSize;

    public BookEmitter(final NormalizedSink sink, final int venueId, final int channelId)
    {
        this.sink = sink;
        this.venueId = venueId;
        this.channelId = channelId;
    }

    public void begin(
        final long instrumentId,
        final int priceExponent,
        final int sizeExponent,
        final long instrumentSeq,
        final long packetSeq,
        final long exchangeTimeNs,
        final long receiveTimeNs,
        final boolean snapshot)
    {
        this.instrumentId = instrumentId;
        this.priceExponent = priceExponent;
        this.sizeExponent = sizeExponent;
        this.instrumentSeq = instrumentSeq;
        this.packetSeq = packetSeq;
        this.exchangeTimeNs = exchangeTimeNs;
        this.receiveTimeNs = receiveTimeNs;
        this.snapshot = snapshot;
        this.pending = false;
        this.emitted = 0;
    }

    /** Flushes the held message with {@code lastInEvent}. @return messages written for this event */
    public int end()
    {
        if (pending)
        {
            flush(true);
        }
        return emitted;
    }

    public void onClear()
    {
        if (pending)
        {
            flush(false);
        }
        pending = true;
        pendingClear = true;
    }

    public void onLevel(final Side side, final UpdateAction action, final int level, final long price, final long size)
    {
        if (pending)
        {
            flush(false);
        }
        pending = true;
        pendingClear = false;
        pendingSide = side;
        pendingAction = action;
        pendingLevel = level;
        pendingPrice = price;
        pendingSize = size;
    }

    private void flush(final boolean last)
    {
        final BookUpdateEncoder out = sink.bookUpdate()
            .venueId(venueId)
            .bookType(BookType.MBP)
            .side(pendingClear ? Side.BUY : pendingSide)
            .action(pendingClear ? UpdateAction.CLEAR : pendingAction)
            .level((short)(pendingClear ? 0 : pendingLevel))
            .priceExponent((byte)priceExponent)
            .channelId(channelId)
            .instrumentId(instrumentId)
            .priceMantissa(pendingClear ? 0 : pendingPrice)
            .size(pendingClear ? 0 : pendingSize)
            .numOrders(0)
            .orderId(0)
            .instrumentSeq(instrumentSeq)
            .packetSeq(packetSeq)
            .exchangeTimeNs(exchangeTimeNs)
            .receiveTimeNs(receiveTimeNs)
            .sizeExponent((byte)sizeExponent);
        out.flags().clear().lastInEvent(last).snapshot(snapshot);
        sink.commit();
        pending = false;
        emitted++;
    }
}
