package io.mdp.api;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;

/**
 * Settings from a properties file; system properties with the same key override it. The API has its own
 * small loader because the feed's {@code MdpConfig} lives in {@code mdp-core}, which it must not depend on.
 */
public final class ApiConfig
{
    private final Properties properties;
    private final Path baseDir;

    private ApiConfig(final Properties properties, final Path baseDir)
    {
        this.properties = properties;
        this.baseDir = baseDir;
    }

    public static ApiConfig load(final Path file) throws IOException
    {
        final Path parent = file.toAbsolutePath().getParent();
        return new ApiConfig(readProperties(file), parent);
    }

    public static ApiConfig of(final String... keyValues)
    {
        final Properties properties = new Properties();
        for (int i = 0; i < keyValues.length; i += 2)
        {
            properties.setProperty(keyValues[i], keyValues[i + 1]);
        }
        return new ApiConfig(properties, Path.of("").toAbsolutePath());
    }

    static Properties readProperties(final Path file) throws IOException
    {
        final Properties properties = new Properties();
        try (InputStream in = Files.newInputStream(file))
        {
            properties.load(in);
        }
        return properties;
    }

    public String get(final String key, final String defaultValue)
    {
        final String value = System.getProperty(key, properties.getProperty(key));
        return null == value || value.isBlank() ? defaultValue : value.trim();
    }

    public String require(final String key)
    {
        final String value = get(key, null);
        if (null == value)
        {
            throw new IllegalArgumentException("missing setting: " + key);
        }
        return value;
    }

    public int getInt(final String key, final int defaultValue)
    {
        final String value = get(key, null);
        return null == value ? defaultValue : Integer.parseInt(value);
    }

    public int requireInt(final String key)
    {
        return Integer.parseInt(require(key));
    }

    /** A file named by a setting, resolved against the directory of the config file. */
    public Path requirePath(final String key)
    {
        return baseDir.resolve(require(key));
    }
}
