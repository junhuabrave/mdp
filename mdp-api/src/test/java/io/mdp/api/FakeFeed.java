package io.mdp.api;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.locks.LockSupport;

import io.aeron.Aeron;
import io.aeron.ExclusivePublication;
import io.mdp.client.book.PriceLevelBook;
import io.mdp.sbe.AggressorSide;
import io.mdp.sbe.BookType;
import io.mdp.sbe.BookUpdateEncoder;
import io.mdp.sbe.FeedEventEncoder;
import io.mdp.sbe.FeedEventType;
import io.mdp.sbe.InstrumentStatusEncoder;
import io.mdp.sbe.MessageHeaderEncoder;
import io.mdp.sbe.Side;
import io.mdp.sbe.SnapshotBeginEncoder;
import io.mdp.sbe.SnapshotEndEncoder;
import io.mdp.sbe.TradeEncoder;
import io.mdp.sbe.TradingStatus;
import io.mdp.sbe.UpdateAction;
import org.agrona.concurrent.UnsafeBuffer;

/** A normalizer reduced to its contract: writes the normalized streams message by message and keeps the true books. */
final class FakeFeed implements AutoCloseable
{
    static final int CHANNEL = 310;

    private final int venueId;
    private final ExclusivePublication incremental;
    private final ExclusivePublication snapshot;
    private final UnsafeBuffer buffer = new UnsafeBuffer(new byte[256]);
    private final MessageHeaderEncoder header = new MessageHeaderEncoder();
    private final Map<Long, PriceLevelBook> books = new HashMap<>();
    private long seq;
    private long snapshotSeq;

    FakeFeed(final Aeron aeron, final int venueId, final int streamId, final int snapshotStreamId)
    {
        this.venueId = venueId;
        incremental = aeron.addExclusivePublication("aeron:ipc?term-length=16m", streamId);
        snapshot = aeron.addExclusivePublication("aeron:ipc?term-length=1m", snapshotStreamId);
        while (!incremental.isConnected() || !snapshot.isConnected())
        {
            LockSupport.parkNanos(100_000);
        }
    }

    PriceLevelBook truth(final long id)
    {
        return books.computeIfAbsent(id, (k) ->
        {
            final PriceLevelBook book = new PriceLevelBook(id, CHANNEL, 10);
            book.priceExponent(-2);
            book.sizeExponent(-3);
            return book;
        });
    }

    void update(final long id, final Side side, final UpdateAction action, final int level, final long price,
        final long size, final boolean lastInEvent)
    {
        truth(id).apply(side, action, level, price, size, 1);
        send(incremental, encodeUpdate(++seq, id, side, action, level, price, size, lastInEvent));
    }

    /** Two levels a side around {@code mid}, as one event, then live. */
    void open(final long id, final long mid)
    {
        for (int level = 1; level <= 2; level++)
        {
            update(id, Side.BUY, UpdateAction.NEW, level, mid - level * 25L, 1000 * level, false);
            update(id, Side.SELL, UpdateAction.NEW, level, mid + level * 25L, 1500 * level, level == 2);
        }
        event(FeedEventType.RECOVERY_COMPLETE, id);
        image(id, false);
    }

    void event(final FeedEventType type, final long id)
    {
        final FeedEventEncoder e = new FeedEventEncoder().wrapAndApplyHeader(buffer, 0, header);
        e.venueId(venueId).eventType(type).lineId((short)0).channelId(CHANNEL).instrumentId(id)
            .fromSeq(0).toSeq(0).timeNs(0).streamSeq(++seq);
        send(incremental, MessageHeaderEncoder.ENCODED_LENGTH + e.encodedLength());
    }

    void trade(final long id, final long price, final long size, final long tradeId)
    {
        final TradeEncoder t = new TradeEncoder().wrapAndApplyHeader(buffer, 0, header);
        t.venueId(venueId).aggressorSide(AggressorSide.BUY).priceExponent((byte)-2).channelId(CHANNEL).instrumentId(id)
            .priceMantissa(price).size(size).numOrders(1).tradeId(tradeId).instrumentSeq(0).packetSeq(0)
            .exchangeTimeNs(5).receiveTimeNs(7).streamSeq(++seq).sizeExponent((byte)-3);
        t.flags().clear();
        send(incremental, MessageHeaderEncoder.ENCODED_LENGTH + t.encodedLength());
    }

    void status(final long id, final TradingStatus status)
    {
        final InstrumentStatusEncoder s = new InstrumentStatusEncoder().wrapAndApplyHeader(buffer, 0, header);
        s.venueId(venueId).status(status).channelId(CHANNEL).instrumentId(id).packetSeq(0).exchangeTimeNs(0)
            .receiveTimeNs(0).streamSeq(++seq);
        s.flags().clear();
        send(incremental, MessageHeaderEncoder.ENCODED_LENGTH + s.encodedLength());
    }

    /** Skips a sequence number, as if this message was lost on the way to the consumer. */
    void lose()
    {
        seq++;
    }

    void image(final long id, final boolean stale)
    {
        final PriceLevelBook book = truth(id);
        final int entries = book.levels(Side.BUY) + book.levels(Side.SELL);
        final SnapshotBeginEncoder begin = new SnapshotBeginEncoder().wrapAndApplyHeader(buffer, 0, header);
        begin.venueId(venueId).bookType(BookType.MBP).priceExponent((byte)-2).sizeExponent((byte)-3)
            .bookStale((short)(stale ? 1 : 0)).channelStale((short)1).entryCount(entries).channelId(CHANNEL)
            .instrumentId(id).incrementalSeq(seq).streamSeq(++snapshotSeq).timeNs(0);
        send(snapshot, MessageHeaderEncoder.ENCODED_LENGTH + begin.encodedLength());
        for (final Side side : new Side[]{ Side.BUY, Side.SELL })
        {
            for (int level = 1; level <= book.levels(side); level++)
            {
                send(snapshot, encodeUpdate(++snapshotSeq, id, side, UpdateAction.NEW, level, book.price(side, level),
                    book.size(side, level), false));
            }
        }
        final SnapshotEndEncoder end = new SnapshotEndEncoder().wrapAndApplyHeader(buffer, 0, header);
        end.venueId(venueId).bookType(BookType.MBP).entryCount(entries).channelId(CHANNEL).instrumentId(id)
            .incrementalSeq(seq).streamSeq(++snapshotSeq).timeNs(0);
        send(snapshot, MessageHeaderEncoder.ENCODED_LENGTH + end.encodedLength());
    }

    private int encodeUpdate(final long streamSeq, final long id, final Side side, final UpdateAction action,
        final int level, final long price, final long size, final boolean lastInEvent)
    {
        final BookUpdateEncoder u = new BookUpdateEncoder().wrapAndApplyHeader(buffer, 0, header);
        u.venueId(venueId).bookType(BookType.MBP).side(side).action(action).level((short)level).priceExponent((byte)-2)
            .channelId(CHANNEL).instrumentId(id).priceMantissa(price).size(size).numOrders(1).orderId(0)
            .instrumentSeq(0).packetSeq(0).exchangeTimeNs(0).receiveTimeNs(9).streamSeq(streamSeq).sizeExponent((byte)-3);
        u.flags().clear().lastInEvent(lastInEvent);
        return MessageHeaderEncoder.ENCODED_LENGTH + u.encodedLength();
    }

    private void send(final ExclusivePublication publication, final int length)
    {
        while (publication.offer(buffer, 0, length) < 0)
        {
            LockSupport.parkNanos(10_000);
        }
    }

    public void close()
    {
        incremental.close();
        snapshot.close();
    }
}
