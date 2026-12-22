package io.mdp.core.api;

import io.aeron.Aeron;
import io.mdp.core.config.MdpConfig;
import io.mdp.core.metrics.MetricsRegistry;
import io.mdp.core.sink.NormalizedSink;
import org.agrona.concurrent.EpochNanoClock;

/**
 * Everything a protocol needs to build one channel.
 *
 * @param channelId channel id from {@code mdp.channels}
 * @param sink      where normalized events are written
 * @param metrics   metrics registry
 * @param config    full configuration, for venue-specific settings
 * @param clock     epoch clock for receive timestamps
 * @param aeron     Aeron client, or null when the role has none (only packet sources on Aeron need it)
 */
public record ChannelContext(
    int channelId, NormalizedSink sink, MetricsRegistry metrics, MdpConfig config, EpochNanoClock clock, Aeron aeron)
{
    public DecoderContext decoderContext()
    {
        return new DecoderContext(channelId, sink, metrics, config);
    }
}
