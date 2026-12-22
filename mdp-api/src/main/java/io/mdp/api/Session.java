package io.mdp.api;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import io.netty.channel.Channel;

/**
 * One authenticated client connection. Netty's outbound buffer is the client's bounded queue: it counts bytes
 * from the moment the shard hands a message over, and {@code channel.isWritable()} turns false at the limit.
 */
final class Session
{
    final Channel channel;
    final Entitlements.User user;
    /** Requests handed to the shard and not yet handled; bounds what one client can queue. */
    final AtomicInteger requestsInFlight = new AtomicInteger();

    // shard thread only
    final Map<Instrument, Subscription> subscriptions = new LinkedHashMap<>();
    boolean conflated;
    boolean needsFlush;
    boolean closing;
    long blockedSinceNs;

    Session(final Channel channel, final Entitlements.User user)
    {
        this.channel = channel;
        this.user = user;
    }

    public String toString()
    {
        return user.name() + "@" + channel.id().asShortText();
    }
}
