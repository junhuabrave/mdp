package io.mdp.binance;

import io.mdp.core.api.ChannelContext;
import io.mdp.core.api.FeedChannel;
import io.mdp.core.api.FeedProtocol;
import io.mdp.crypto.rest.WeightBudget;

/**
 * Binance spot plug-in ({@code mdp.protocol=binance-spot}): depth diffs and trades over WebSocket, book
 * snapshots over REST, synced per symbol into the normalized schema. Each configured channel is one
 * WebSocket connection carrying its symbols. See {@link BinanceChannel} for the settings.
 * <p>
 * The REST weight budget is per IP, so one {@link WeightBudget} is shared by every channel this protocol
 * instance builds. Those channels must run on the same feed thread, which is how the launcher runs them.
 */
public final class BinanceSpotProtocol implements FeedProtocol
{
    public static final String NAME = "binance-spot";
    public static final int VENUE_ID = 3;

    private WeightBudget budget;

    public String name()
    {
        return NAME;
    }

    public int venueId()
    {
        return VENUE_ID;
    }

    public FeedChannel newChannel(final ChannelContext context)
    {
        if (null == budget)
        {
            budget = new WeightBudget("binance",
                context.config().getInt("mdp.binance.rest.weightPerMinute", 3000), context.metrics());
        }
        return new BinanceChannel(context, VENUE_ID, budget);
    }
}
