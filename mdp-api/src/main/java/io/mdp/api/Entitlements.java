package io.mdp.api;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;

/**
 * Who may see what, from a static file read at startup (design §4.4). Checked at subscribe, never per message.
 * <pre>
 *   user.alice.tokenSha256=&lt;hex&gt;                 only the hash of a token is stored
 *   user.alice.allow=CME:future:l1|trades, BINANCE:*:*    venue : product class : data types
 * </pre>
 * Nothing is allowed unless a rule allows it. Immutable, so any thread may read it.
 */
final class Entitlements
{
    record User(String name, List<Rule> rules)
    {
        boolean allows(final Instrument instrument, final DataType type)
        {
            for (final Rule rule : rules)
            {
                if (rule.matches(instrument, type))
                {
                    return true;
                }
            }
            return false;
        }
    }

    private record Rule(String venue, String productClass, int types)
    {
        boolean matches(final Instrument instrument, final DataType type)
        {
            return (types & type.bit) != 0 &&
                ("*".equals(venue) || venue.equals(instrument.venue)) &&
                ("*".equals(productClass) || productClass.equals(instrument.productClass));
        }
    }

    private final Map<String, User> usersByTokenHash;

    private Entitlements(final Map<String, User> usersByTokenHash)
    {
        this.usersByTokenHash = usersByTokenHash;
    }

    static Entitlements load(final Path file) throws IOException
    {
        return parse(ApiConfig.readProperties(file));
    }

    static Entitlements parse(final Properties properties)
    {
        final Map<String, User> users = new HashMap<>();
        for (final String key : properties.stringPropertyNames())
        {
            if (!key.startsWith("user."))
            {
                throw new IllegalArgumentException("unknown entitlement setting: " + key);
            }
            if (key.endsWith(".tokenSha256"))
            {
                final String name = key.substring("user.".length(), key.length() - ".tokenSha256".length());
                final String hash = properties.getProperty(key).trim().toLowerCase(Locale.ROOT);
                if (!hash.matches("[0-9a-f]{64}"))
                {
                    throw new IllegalArgumentException(key + " must be a hex SHA-256 hash");
                }
                final User user = new User(name, rules(properties.getProperty("user." + name + ".allow", "")));
                if (null != users.put(hash, user))
                {
                    throw new IllegalArgumentException("two users share the token of " + name);
                }
            }
            else if (!key.endsWith(".allow"))
            {
                throw new IllegalArgumentException("unknown entitlement setting: " + key);
            }
        }
        return new Entitlements(Map.copyOf(users));
    }

    private static List<Rule> rules(final String text)
    {
        final List<Rule> rules = new ArrayList<>();
        for (final String part : text.split(","))
        {
            if (part.isBlank())
            {
                continue;
            }
            final String[] fields = part.trim().split(":");
            if (fields.length != 3)
            {
                throw new IllegalArgumentException("entitlement must be venue:productClass:types, got " + part.trim());
            }
            int types = 0;
            for (final String type : fields[2].split("\\|"))
            {
                types |= "*".equals(type) ? DataType.BOOK.bit | DataType.BBO.bit | DataType.TRADES.bit :
                    DataType.ofEntitlement(type).bit;
            }
            rules.add(new Rule(fields[0], fields[1], types));
        }
        return List.copyOf(rules);
    }

    /** The user holding this token, or null. The lookup is by hash, so its timing says nothing about tokens. */
    User authenticate(final String token)
    {
        return usersByTokenHash.get(sha256(token));
    }

    static String sha256(final String text)
    {
        try
        {
            return HexFormat.of().formatHex(
                MessageDigest.getInstance("SHA-256").digest(text.getBytes(StandardCharsets.UTF_8)));
        }
        catch (final NoSuchAlgorithmException ex)
        {
            throw new IllegalStateException(ex);
        }
    }
}
