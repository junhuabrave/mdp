package io.mdp.api;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;

/**
 * Canonical symbol to venue-native instrument (design §4.5), from a static file:
 * {@code BTCUSDT@BINANCE=BINANCE,1001,spot} (venue, instrument id at that venue, product class).
 * The feed never learns canonical names. Immutable after loading.
 */
final class InstrumentDirectory
{
    private final Map<String, Instrument> bySymbol = new HashMap<>();

    static InstrumentDirectory load(final Path file, final int depth) throws IOException
    {
        return parse(ApiConfig.readProperties(file), depth);
    }

    static InstrumentDirectory parse(final Properties properties, final int depth)
    {
        final InstrumentDirectory directory = new InstrumentDirectory();
        final Map<String, String> ids = new HashMap<>();
        for (final String symbol : properties.stringPropertyNames())
        {
            if (!symbol.matches("[A-Za-z0-9._/@-]{1,64}"))
            {
                throw new IllegalArgumentException("bad canonical symbol: " + symbol);
            }
            final String[] fields = properties.getProperty(symbol).trim().split("\\s*,\\s*");
            if (fields.length != 3)
            {
                throw new IllegalArgumentException(symbol + " must be venue,instrumentId,productClass");
            }
            final long id = Long.parseLong(fields[1]);
            final String other = ids.put(fields[0] + ":" + id, symbol);
            if (null != other)
            {
                throw new IllegalArgumentException(symbol + " and " + other + " name the same instrument");
            }
            directory.bySymbol.put(symbol, new Instrument(symbol, fields[0], id, fields[2], depth));
        }
        return directory;
    }

    Instrument find(final String symbol)
    {
        return bySymbol.get(symbol);
    }

    Collection<Instrument> all()
    {
        return bySymbol.values();
    }
}
