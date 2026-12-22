package io.mdp.core.api;

import io.mdp.core.channel.ChannelFactory;
import io.mdp.core.channel.ChannelHandler;

/**
 * Base class for sequenced-packet venues (UDP multicast A/B lines with snapshot and definition loops),
 * such as CME MDP 3.0 and Euronext Optiq. The venue supplies a packet header reader and a decoder;
 * the core supplies sources, arbitration and snapshot-line activation.
 */
public abstract class PacketFeedProtocol implements FeedProtocol
{
    public abstract PacketHeaderReader packetHeader();

    public abstract FeedDecoder newDecoder(DecoderContext context);

    public final FeedChannel newChannel(final ChannelContext context)
    {
        return newChannel(context, newDecoder(context.decoderContext()));
    }

    /** Builds a channel around any decoder, for example the gateway's raw packet relay. */
    public final ChannelHandler newChannel(final ChannelContext context, final FeedDecoder decoder)
    {
        return ChannelFactory.packetChannel(context, venueId(), packetHeader(), decoder);
    }
}
