package io.mdp.crypto.rest;

import org.agrona.collections.IntArrayQueue;

/**
 * Queue of instruments waiting for a REST snapshot, drained within the {@link WeightBudget} and a limit on
 * requests in flight. Oldest request first. An instrument is queued at most once.
 */
public final class ResyncScheduler
{
    /** Issues the snapshot request for one instrument index. */
    public interface Issuer
    {
        void issue(int index);
    }

    private final WeightBudget budget;
    private final int requestWeight;
    private final int maxInFlight;
    private final IntArrayQueue queue;
    private final boolean[] queued;
    private int inFlight;

    public ResyncScheduler(final WeightBudget budget, final int requestWeight, final int maxInFlight, final int instruments)
    {
        this.budget = budget;
        this.requestWeight = requestWeight;
        this.maxInFlight = maxInFlight;
        this.queue = new IntArrayQueue(Math.max(8, instruments), IntArrayQueue.DEFAULT_NULL_VALUE);
        this.queued = new boolean[instruments];
    }

    public void request(final int index)
    {
        if (!queued[index])
        {
            queued[index] = true;
            queue.offerInt(index);
        }
    }

    public boolean isQueued(final int index)
    {
        return queued[index];
    }

    /** Drops every queued request (requests in flight still complete and must be reported). */
    public void cancelAll()
    {
        while (!queue.isEmpty())
        {
            queued[queue.pollInt()] = false;
        }
    }

    public void onComplete()
    {
        if (inFlight > 0)
        {
            inFlight--;
        }
    }

    public int inFlight()
    {
        return inFlight;
    }

    public int pending()
    {
        return queue.size();
    }

    public int poll(final long nowNs, final Issuer issuer)
    {
        int issued = 0;
        while (inFlight < maxInFlight && !queue.isEmpty() && budget.tryAcquire(requestWeight, nowNs))
        {
            final int index = queue.pollInt();
            queued[index] = false;
            inFlight++;
            issued++;
            issuer.issue(index);
        }
        return issued;
    }
}
