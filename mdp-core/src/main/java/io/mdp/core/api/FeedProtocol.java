package io.mdp.core.api;

import java.util.ArrayList;
import java.util.List;
import java.util.ServiceLoader;

/**
 * A venue protocol plug-in, discovered through {@link ServiceLoader}.
 * <p>
 * The protocol builds its own channel, because venues differ in transport, sequencing and recovery:
 * UDP multicast venues extend {@link PacketFeedProtocol} and get A/B arbitration and snapshot-line
 * handling for free; session-oriented venues (WebSocket plus REST) build their own {@link FeedChannel}.
 * Both write the same normalized schema to the {@link io.mdp.core.sink.NormalizedSink}.
 * <p>
 * To add a venue: implement this interface, list it in
 * {@code META-INF/services/io.mdp.core.api.FeedProtocol}, and select it with {@code mdp.protocol=<name>}.
 */
public interface FeedProtocol
{
    /** Unique name used in configuration, for example {@code cme-mdp3}. */
    String name();

    /** Venue id written to every normalized event. */
    int venueId();

    FeedChannel newChannel(ChannelContext context);

    static FeedProtocol load(final String name)
    {
        final List<String> available = new ArrayList<>();
        for (final FeedProtocol protocol : ServiceLoader.load(FeedProtocol.class))
        {
            if (protocol.name().equals(name))
            {
                return protocol;
            }
            available.add(protocol.name());
        }
        throw new IllegalArgumentException("unknown protocol '" + name + "', available: " + available);
    }
}
