package io.mdp.api;

import io.aeron.Aeron;
import org.agrona.concurrent.status.AtomicCounter;

/**
 * API counters in the media driver's shared memory, with the same type ids and {@code name{key=value}} labels
 * as the feed's, so the existing observer sidecar exports them without knowing the API. That convention is
 * restated here rather than shared, because the feed's registry lives in {@code mdp-core}.
 * All are written by the shard thread only.
 */
final class ApiMetrics
{
    private static final int COUNTER_TYPE_ID = 9001;
    private static final int GAUGE_TYPE_ID = 9002;

    private final Aeron aeron;
    final AtomicCounter clients;
    final AtomicCounter subscriptions;
    final AtomicCounter messages;
    final AtomicCounter conflations;
    final AtomicCounter tradesDropped;
    final AtomicCounter slowDisconnects;
    final AtomicCounter denied;

    ApiMetrics(final Aeron aeron)
    {
        this.aeron = aeron;
        clients = aeron.addCounter(GAUGE_TYPE_ID, "mdp.api.clients");
        subscriptions = aeron.addCounter(GAUGE_TYPE_ID, "mdp.api.subscriptions");
        messages = aeron.addCounter(COUNTER_TYPE_ID, "mdp.api.messages_sent");
        conflations = aeron.addCounter(COUNTER_TYPE_ID, "mdp.api.conflations");
        tradesDropped = aeron.addCounter(COUNTER_TYPE_ID, "mdp.api.trades_dropped");
        slowDisconnects = aeron.addCounter(COUNTER_TYPE_ID, "mdp.api.slow_disconnects");
        denied = aeron.addCounter(COUNTER_TYPE_ID, "mdp.api.entitlement_denied");
    }

    AtomicCounter venueCounter(final String name, final String venue)
    {
        return aeron.addCounter(COUNTER_TYPE_ID, name + "{venue=" + venue + "}");
    }

    static void add(final AtomicCounter counter, final long delta)
    {
        counter.setRelease(counter.getPlain() + delta);
    }
}
