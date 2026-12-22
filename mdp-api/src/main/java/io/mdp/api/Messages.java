package io.mdp.api;

import io.mdp.sbe.AggressorSide;
import io.mdp.sbe.TradeDecoder;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.PooledByteBufAllocator;

/**
 * Writes outbound market data as JSON straight into pooled buffers. Each message is encoded once per
 * instrument and shared by all its subscribers. Prices, sizes and nanosecond timestamps are strings, because
 * JSON numbers lose precision in common clients. Shard thread only.
 */
final class Messages
{
    private static final String[] TRADING = { "unknown", "pre_open", "open", "halt", "pause", "close", "post_close" };

    private final byte[] digits = new byte[20];
    private ByteBuf out;
    private int priceExponent;
    private int sizeExponent;
    private boolean firstLevel;
    private final Ladder.ChangeHandler levelWriter = this::level;

    ByteBuf snapshot(final Instrument i)
    {
        begin("snapshot", i);
        text(",\"bookSeq\":").number(i.bookSeq);
        state(i);
        time(i.receiveTimeNs);
        side(",\"bids\":[", i.bids);
        side(",\"asks\":[", i.asks);
        return text("}").out;
    }

    /** Changes from the published state of {@code i} to the given ladders; null if there are none. */
    ByteBuf update(final Instrument i, final long bookSeq, final long receiveTimeNs, final Ladder bids, final Ladder asks)
    {
        begin("update", i);
        text(",\"bookSeq\":").number(bookSeq);
        time(receiveTimeNs);
        text(",\"bids\":[");
        firstLevel = true;
        int changes = Ladder.diff(i.bids, bids, levelWriter);
        text("],\"asks\":[");
        firstLevel = true;
        changes += Ladder.diff(i.asks, asks, levelWriter);
        text("]}");
        if (changes == 0)
        {
            out.release();
            return null;
        }
        return out;
    }

    ByteBuf bbo(final Instrument i)
    {
        begin("bbo", i);
        state(i);
        time(i.receiveTimeNs);
        best(",\"bid\":", i.bids);
        best(",\"ask\":", i.asks);
        return text("}").out;
    }

    ByteBuf status(final Instrument i)
    {
        begin("status", i);
        state(i);
        return text("}").out;
    }

    ByteBuf trade(final Instrument i, final TradeDecoder trade)
    {
        begin("trade", i);
        priceExponent = trade.priceExponent();
        sizeExponent = trade.sizeExponent();
        final AggressorSide side = trade.aggressorSide();
        text(",\"price\":\"").decimal(trade.priceMantissa(), priceExponent);
        text("\",\"size\":\"").decimal(trade.size(), sizeExponent);
        text("\",\"side\":").text(side == AggressorSide.BUY ? "\"buy\"" : side == AggressorSide.SELL ? "\"sell\"" : "null");
        text(",\"tradeId\":\"").number(trade.tradeId());
        text("\",\"exchangeTimeNs\":\"").number(trade.exchangeTimeNs()).text("\"");
        time(trade.receiveTimeNs());
        return text("}").out;
    }

    ByteBuf tradesDropped(final Instrument i, final long count)
    {
        begin("trades_dropped", i);
        return text(",\"count\":").number(count).text("}").out;
    }

    private void begin(final String type, final Instrument i)
    {
        out = PooledByteBufAllocator.DEFAULT.directBuffer(512);
        priceExponent = i.priceExponent;
        sizeExponent = i.sizeExponent;
        // symbols are restricted to characters that need no escaping when the directory is loaded
        text("{\"type\":\"").text(type).text("\",\"symbol\":\"").text(i.symbol).text("\"");
    }

    private void state(final Instrument i)
    {
        if (i.live)
        {
            text(",\"state\":\"live\"");
        }
        else
        {
            text(",\"state\":\"stale\",\"reason\":\"").text(i.staleReason).text("\"");
        }
        final int trading = i.trading.value();
        text(",\"trading\":\"").text(trading < TRADING.length ? TRADING[trading] : TRADING[0]).text("\"");
    }

    private void time(final long receiveTimeNs)
    {
        text(",\"receiveTimeNs\":\"").number(receiveTimeNs).text("\"");
    }

    private void side(final String prefix, final Ladder ladder)
    {
        text(prefix);
        firstLevel = true;
        for (int l = 0; l < ladder.count; l++)
        {
            level(ladder.prices[l], ladder.sizes[l], ladder.orders[l]);
        }
        text("]");
    }

    private void best(final String prefix, final Ladder ladder)
    {
        text(prefix);
        if (ladder.count == 0)
        {
            text("null");
            return;
        }
        firstLevel = true;
        level(ladder.prices[0], ladder.sizes[0], ladder.orders[0]);
    }

    private void level(final long price, final long size, final int orders)
    {
        text(firstLevel ? "[\"" : ",[\"").decimal(price, priceExponent);
        text("\",\"").decimal(size, sizeExponent);
        text("\",").number(orders).text("]");
        firstLevel = false;
    }

    private Messages text(final String ascii)
    {
        final int length = ascii.length();
        out.ensureWritable(length);
        for (int i = 0; i < length; i++)
        {
            out.writeByte(ascii.charAt(i));
        }
        return this;
    }

    private Messages number(final long value)
    {
        return decimal(value, 0);
    }

    /** Exact decimal text of {@code mantissa x 10^exponent}, without trailing zeros after the point. */
    private Messages decimal(final long mantissa, final int exponent)
    {
        if (mantissa == 0)
        {
            return text("0");
        }
        if (mantissa < 0)
        {
            out.writeByte('-');
        }
        int start = digits.length;
        for (long rest = mantissa; rest != 0; rest /= 10)
        {
            digits[--start] = (byte)('0' + Math.abs(rest % 10)); // works for Long.MIN_VALUE too
        }
        int end = digits.length;
        final int point = end + exponent; // index of the first digit after the decimal point
        while (end > point && end > start && digits[end - 1] == '0')
        {
            end--;
        }
        if (point <= start)
        {
            text("0.");
            for (int i = point; i < start; i++)
            {
                out.writeByte('0');
            }
            out.writeBytes(digits, start, end - start);
        }
        else if (point >= digits.length)
        {
            out.writeBytes(digits, start, digits.length - start);
            for (int i = 0; i < exponent; i++)
            {
                out.writeByte('0');
            }
        }
        else
        {
            out.writeBytes(digits, start, point - start);
            if (end > point)
            {
                out.writeByte('.');
                out.writeBytes(digits, point, end - point);
            }
        }
        return this;
    }

    /** For tests. */
    static String decimalText(final long mantissa, final int exponent)
    {
        final Messages m = new Messages();
        m.out = PooledByteBufAllocator.DEFAULT.directBuffer(64);
        m.decimal(mantissa, exponent);
        final String s = m.out.toString(java.nio.charset.StandardCharsets.US_ASCII);
        m.out.release();
        return s;
    }
}
