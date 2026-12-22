package io.mdp.core.api;

/**
 * One venue channel built by a {@link FeedProtocol}: for CME a set of multicast lines, for a crypto
 * venue a WebSocket session. Polled by {@link io.mdp.core.channel.FeedHandlerAgent} on one thread.
 */
public interface FeedChannel extends AutoCloseable
{
    /**
     * @param nowNs monotonic time read once per duty cycle
     * @return amount of work done, 0 when idle
     */
    int doWork(long nowNs);

    int channelId();

    void close();
}
