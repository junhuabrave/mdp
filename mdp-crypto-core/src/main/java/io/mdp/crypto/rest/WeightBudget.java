package io.mdp.crypto.rest;

import java.util.concurrent.TimeUnit;

import io.mdp.core.metrics.MetricsRegistry;
import org.agrona.concurrent.status.AtomicCounter;

/**
 * Request-weight budget for a venue's REST API, which limits per source IP (design §5.5). Shared by
 * every channel of the venue in one process; all of them must run on the same feed thread.
 * <ul>
 *   <li>A request is allowed only if its weight fits in the per-minute budget. The budget counts this
 *       process's own requests and also takes the venue's used-weight header, which covers every client
 *       behind the same IP.</li>
 *   <li>HTTP 429 pauses all requests for {@code Retry-After} (default 60 s).</li>
 *   <li>HTTP 418 means the IP is banned: everything pauses for {@code Retry-After} and the ban is logged
 *       and counted, for alerting. Until requests resume, books waiting for a snapshot stay stale.</li>
 * </ul>
 */
public final class WeightBudget
{
    private static final System.Logger LOG = System.getLogger("mdp.rest");
    private static final long MINUTE_NS = TimeUnit.MINUTES.toNanos(1);

    private final int limitPerMinute;
    private final AtomicCounter rateLimited;
    private final AtomicCounter banned;
    private final AtomicCounter usedWeight;
    private long windowStartNs = Long.MIN_VALUE;
    private int used;
    private long pausedUntilNs = Long.MIN_VALUE;

    public WeightBudget(final String venue, final int limitPerMinute, final MetricsRegistry metrics)
    {
        this.limitPerMinute = limitPerMinute;
        this.rateLimited = metrics.counter("mdp.rest.rate_limited", "venue", venue);
        this.banned = metrics.counter("mdp.rest.banned", "venue", venue);
        this.usedWeight = metrics.gauge("mdp.rest.used_weight", "venue", venue);
    }

    public boolean tryAcquire(final int weight, final long nowNs)
    {
        if (nowNs < pausedUntilNs)
        {
            return false;
        }
        roll(nowNs);
        if (used + weight > limitPerMinute)
        {
            return false;
        }
        used += weight;
        usedWeight.setRelease(used);
        return true;
    }

    /**
     * @param status             HTTP status
     * @param venueUsedWeight    the venue's used-weight header, or -1
     * @param retryAfterSeconds  the {@code Retry-After} header, or 0
     */
    public void onResponse(final int status, final int venueUsedWeight, final int retryAfterSeconds, final long nowNs)
    {
        roll(nowNs);
        if (venueUsedWeight > used)
        {
            used = venueUsedWeight;
            usedWeight.setRelease(used);
        }
        if (status == 429 || status == 418)
        {
            final long pauseNs = TimeUnit.SECONDS.toNanos(retryAfterSeconds > 0 ? retryAfterSeconds : 60);
            pausedUntilNs = Math.max(pausedUntilNs, nowNs + pauseNs);
            if (status == 418)
            {
                banned.increment();
                LOG.log(System.Logger.Level.ERROR, "REST requests banned (HTTP 418); pausing all snapshots for " +
                    TimeUnit.NANOSECONDS.toSeconds(pauseNs) + " s");
            }
            else
            {
                rateLimited.increment();
                LOG.log(System.Logger.Level.WARNING, "REST rate limited (HTTP 429); pausing snapshots for " +
                    TimeUnit.NANOSECONDS.toSeconds(pauseNs) + " s");
            }
        }
    }

    /** Pauses requests until {@code untilNs}, for example after a transport error. */
    public void pauseUntil(final long untilNs)
    {
        pausedUntilNs = Math.max(pausedUntilNs, untilNs);
    }

    public boolean isPaused(final long nowNs)
    {
        return nowNs < pausedUntilNs;
    }

    public int used()
    {
        return used;
    }

    private void roll(final long nowNs)
    {
        if (windowStartNs == Long.MIN_VALUE || nowNs - windowStartNs >= MINUTE_NS)
        {
            windowStartNs = nowNs;
            used = 0;
        }
    }
}
