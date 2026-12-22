package io.mdp.api;

import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import io.aeron.Subscription;
import io.aeron.logbuffer.FragmentHandler;
import io.mdp.client.book.BookListener;
import io.mdp.client.book.PriceLevelBook;
import io.mdp.client.stream.RecoveringBookStream;
import io.mdp.sbe.FeedEventDecoder;
import io.mdp.sbe.FeedEventType;
import io.mdp.sbe.InstrumentStatusDecoder;
import io.mdp.sbe.MessageHeaderDecoder;
import io.mdp.sbe.TradeDecoder;
import org.agrona.DirectBuffer;
import org.agrona.collections.Long2ObjectHashMap;
import org.agrona.concurrent.status.AtomicCounter;

/**
 * One venue's normalized stream: keeps its books (recovering from the snapshot loop as needed) and tells the
 * shard when an instrument has something new for clients. Shard thread only.
 */
final class VenueFeed implements BookListener
{
    private static final System.Logger LOG = System.getLogger("mdp.api");
    private static final int FRAGMENT_LIMIT = 256;
    /** Publish changes even without an end-of-event flag once the stream has been quiet this long. */
    private static final long QUIET_NS = TimeUnit.MILLISECONDS.toNanos(10);

    private static final String FEED_STALE = "feed_stale";

    private final String venue;
    private final int venueId;
    private final Subscription incremental;
    private final Subscription snapshot;
    private final RecoveringBookStream stream;
    private final Shard shard;
    private final Long2ObjectHashMap<Instrument> instruments = new Long2ObjectHashMap<>();
    private final List<Instrument> dirty = new ArrayList<>();
    private final FragmentHandler onIncremental = (buffer, offset, length, header) -> incremental(buffer, offset, length);
    private final FragmentHandler onSnapshot = (buffer, offset, length, header) -> snapshot(buffer, offset, length);
    private final AtomicCounter gaps;
    private final AtomicCounter disconnects;

    private boolean connected;
    private boolean disconnecting;
    private boolean inSnapshot;
    private boolean wrongVenueLogged;
    private long seenGaps;
    private long lastChangeNs;

    VenueFeed(
        final String venue,
        final int venueId,
        final Subscription incremental,
        final Subscription snapshot,
        final InstrumentDirectory directory,
        final Shard shard,
        final ApiMetrics metrics,
        final int depth,
        final int recoveryBufferBytes)
    {
        this.venue = venue;
        this.venueId = venueId;
        this.incremental = incremental;
        this.snapshot = snapshot;
        this.shard = shard;
        this.stream = new RecoveringBookStream(depth, this, recoveryBufferBytes);
        this.gaps = metrics.venueCounter("mdp.api.stream_gaps", venue);
        this.disconnects = metrics.venueCounter("mdp.api.feed_disconnects", venue);
        for (final Instrument i : directory.all())
        {
            if (i.venue.equals(venue))
            {
                instruments.put(i.instrumentId, i);
            }
        }
    }

    int poll()
    {
        int work = incremental.poll(onIncremental, FRAGMENT_LIMIT);
        // Always read the snapshot loop, not only while recovering: it is the only place a quiet instrument
        // shows up after a restart, and an untethered subscriber that stops reading gets evicted by Aeron and
        // then has to wait to rejoin just when it needs an image. Images of synced books are skipped cheaply.
        work += snapshot.poll(onSnapshot, FRAGMENT_LIMIT);

        final boolean nowConnected = incremental.isConnected();
        if (connected != nowConnected)
        {
            connected = nowConnected;
            LOG.log(System.Logger.Level.INFO, venue + " feed " + (connected ? "connected" : "disconnected"));
            if (!connected)
            {
                ApiMetrics.add(disconnects, 1);
                disconnecting = true;
                stream.onDisconnected();
                disconnecting = false;
            }
        }
        if (!dirty.isEmpty() && System.nanoTime() - lastChangeNs > QUIET_NS)
        {
            publishDirty(-1);
        }
        return work;
    }

    private void incremental(final DirectBuffer buffer, final int offset, final int length)
    {
        if (isThisVenue(buffer, offset))
        {
            stream.onIncremental(buffer, offset, length);
            if (stream.gaps() != seenGaps)
            {
                ApiMetrics.add(gaps, stream.gaps() - seenGaps);
                seenGaps = stream.gaps();
            }
        }
    }

    private void snapshot(final DirectBuffer buffer, final int offset, final int length)
    {
        if (isThisVenue(buffer, offset))
        {
            inSnapshot = true;
            stream.onSnapshot(buffer, offset, length);
            inSnapshot = false;
        }
    }

    /**
     * Instrument ids are venue-local, so a stream wired to the wrong venue would show one instrument under
     * another's name. {@code venueId} is the first field of every normalized message.
     */
    private boolean isThisVenue(final DirectBuffer buffer, final int offset)
    {
        final int actual =
            buffer.getShort(offset + MessageHeaderDecoder.ENCODED_LENGTH, ByteOrder.LITTLE_ENDIAN) & 0xFFFF;
        if (actual == venueId)
        {
            return true;
        }
        if (!wrongVenueLogged)
        {
            wrongVenueLogged = true;
            LOG.log(System.Logger.Level.ERROR, "stream configured for " + venue + " (venue id " + venueId +
                ") carries venue id " + actual + "; ignoring those messages");
        }
        return false;
    }

    // ------------------------------------------------------------------ BookListener

    public void onBookChanged(final PriceLevelBook book, final boolean endOfEvent, final long receiveTimeNs)
    {
        final Instrument i = instrument(book);
        if (inSnapshot)
        {
            // A recovered book has been published by onBookStateChanged. One that is stale at the feed is not
            // published, but clients should see that the feed is now the reason, not this process.
            if (null != i && book.isStale() && !FEED_STALE.equals(i.staleReason))
            {
                shard.onStale(i, FEED_STALE);
            }
            return;
        }
        if (null != i)
        {
            markDirty(i, book);
        }
        if (endOfEvent)
        {
            // The flag is on the last change of the event, which may be for another instrument or for one no
            // client can see; every book the event touched is complete now. Channels interleave, so only this one.
            publishDirty(book.channelId());
        }
    }

    public void onBookStateChanged(final PriceLevelBook book, final boolean stale)
    {
        final Instrument i = instrument(book);
        if (null == i)
        {
            return;
        }
        if (stale)
        {
            shard.onStale(i, disconnecting ? "feed_disconnected" : stream.gaps() != seenGaps ? "stream_gap" : FEED_STALE);
        }
        else
        {
            i.book = book;
            i.dirty = false;
            dirty.remove(i);
            shard.onLive(i, book.lastUpdateNs());
        }
    }

    public void onTrade(final TradeDecoder trade)
    {
        final Instrument i = instruments.get(trade.instrumentId());
        if (null != i)
        {
            shard.onTrade(i, trade);
        }
        if (trade.flags().lastInEvent())
        {
            publishDirty((int)trade.channelId());
        }
    }

    public void onInstrumentStatus(final InstrumentStatusDecoder status)
    {
        final Instrument i = instruments.get(status.instrumentId());
        if (null != i && i.trading != status.status())
        {
            i.trading = status.status();
            shard.publishStatus(i);
        }
    }

    public void onFeedEvent(final FeedEventDecoder event)
    {
        if (event.eventType() == FeedEventType.CHANNEL_RESET)
        {
            // the books were cleared without a book change callback
            for (final Instrument i : instruments.values())
            {
                final PriceLevelBook book = stream.books().book(i.instrumentId);
                if (null != book && book.channelId() == event.channelId())
                {
                    markDirty(i, book);
                }
            }
            publishDirty((int)event.channelId());
        }
    }

    /** The API instrument of an outright book; null for implied books and instruments not in the directory. */
    private Instrument instrument(final PriceLevelBook book)
    {
        final Instrument i = instruments.get(book.instrumentId());
        return null != i && stream.books().book(book.instrumentId()) == book ? i : null;
    }

    private void markDirty(final Instrument i, final PriceLevelBook book)
    {
        i.book = book;
        lastChangeNs = System.nanoTime();
        if (!i.dirty)
        {
            i.dirty = true;
            dirty.add(i);
        }
    }

    /** @param channelId channel whose event is complete, or -1 for all */
    private void publishDirty(final int channelId)
    {
        for (int d = dirty.size() - 1; d >= 0; d--)
        {
            final Instrument i = dirty.get(d);
            if (channelId == -1 || i.book.channelId() == channelId)
            {
                dirty.remove(d);
                i.dirty = false;
                shard.onBook(i, i.book.lastUpdateNs());
            }
        }
    }
}
