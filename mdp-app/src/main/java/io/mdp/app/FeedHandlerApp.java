package io.mdp.app;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import io.aeron.Aeron;
import io.aeron.ChannelUri;
import io.aeron.CommonContext;
import io.aeron.ExclusivePublication;
import io.aeron.driver.MediaDriver;
import io.aeron.driver.ThreadingMode;
import io.mdp.client.book.BookListener;
import io.mdp.client.book.BookManager;
import io.mdp.client.consumer.AeronConsumerAgent;
import io.mdp.client.consumer.MarketDataListener;
import io.mdp.client.consumer.NormalizedDispatcher;
import io.mdp.client.consumer.NormalizedMessageHandler;
import io.mdp.client.stream.MdpStreamClient;
import io.mdp.client.stream.RecoveringBookStream;
import io.mdp.core.api.ChannelContext;
import io.mdp.core.api.FeedChannel;
import io.mdp.core.api.FeedDecoder;
import io.mdp.core.api.FeedProtocol;
import io.mdp.core.api.FeedType;
import io.mdp.core.api.PacketFeedProtocol;
import io.mdp.core.channel.FeedHandlerAgent;
import io.mdp.core.config.MdpConfig;
import io.mdp.core.consumer.LatencyProbe;
import io.mdp.core.consumer.RingBufferConsumerAgent;
import io.mdp.core.metrics.AeronCounterFactory;
import io.mdp.core.metrics.LocalCounterFactory;
import io.mdp.core.metrics.MetricsRegistry;
import io.mdp.core.sink.AeronSink;
import io.mdp.core.sink.BackPressurePolicy;
import io.mdp.core.sink.DirectDispatchSink;
import io.mdp.core.sink.NormalizedSink;
import io.mdp.core.sink.RingBufferSink;
import io.mdp.core.snapshot.SnapshotPublisherAgent;
import io.mdp.core.transport.AeronPacketRelay;
import io.mdp.otel.OtelCountersExporter;
import org.agrona.BufferUtil;
import org.agrona.CloseHelper;
import org.agrona.concurrent.AgentRunner;
import org.agrona.concurrent.EpochNanoClock;
import org.agrona.concurrent.OffsetEpochNanoClock;
import org.agrona.concurrent.SystemEpochNanoClock;
import org.agrona.concurrent.UnsafeBuffer;
import org.agrona.concurrent.ringbuffer.OneToOneRingBuffer;
import org.agrona.concurrent.ringbuffer.RingBufferDescriptor;

/**
 * Wires the components for one deployment role (DESIGN §7). The same building blocks are
 * connected differently:
 * <pre>
 * all-in-one : UDP lines -> arbitrate -> decode -> ring buffer (or inline) -> books + listeners
 * gateway    : UDP lines -> arbitrate -> Aeron raw packet streams
 * normalizer : Aeron raw streams -> arbitrate -> decode -> Aeron normalized stream
 * consumer   : Aeron normalized stream -> books + listeners
 * observer   : Aeron CnC counters -> OpenTelemetry (no hot-path code at all)
 * </pre>
 */
public final class FeedHandlerApp implements AutoCloseable
{
    private static final System.Logger LOG = System.getLogger("mdp");
    private static final long UNTETHERED_TIMEOUT_MS = 100;

    private final MdpConfig config;
    private final List<AutoCloseable> closeables = new ArrayList<>();
    private final EpochNanoClock clock;
    private MediaDriver mediaDriver;
    private Aeron aeron;
    private MetricsRegistry metrics;
    private BookManager bookManager;
    private RecoveringBookStream recoveringStream;

    private FeedHandlerApp(final MdpConfig config)
    {
        this.config = config;
        this.clock = clock(config);
    }

    /**
     * {@code mdp.clock=system} reads the host clock directly (comparable across processes, ns resolution
     * on Linux). {@code offset} is nanoTime plus a per-process epoch offset (ns resolution everywhere,
     * but calibrations can differ by microseconds between processes). The default is system on Linux,
     * offset elsewhere, because macOS's realtime clock has only microsecond resolution.
     */
    static EpochNanoClock clock(final MdpConfig config)
    {
        final boolean linux = System.getProperty("os.name", "").toLowerCase().contains("linux");
        final String kind = config.get("mdp.clock", linux ? "system" : "offset");
        return "system".equals(kind) ? new SystemEpochNanoClock() : new OffsetEpochNanoClock();
    }

    public static FeedHandlerApp start(final MdpConfig config, final BookListener listener)
    {
        final FeedHandlerApp app = new FeedHandlerApp(config);
        try
        {
            app.startRole(listener);
            return app;
        }
        catch (final RuntimeException ex)
        {
            app.close();
            throw ex;
        }
    }

    public BookManager bookManager()
    {
        return bookManager;
    }

    /** The recovering stream of a consumer with {@code mdp.input.snapshot.streamId} set, else null. */
    public RecoveringBookStream recoveringStream()
    {
        return recoveringStream;
    }

    public MetricsRegistry metrics()
    {
        return metrics;
    }

    private void startRole(final BookListener listener)
    {
        final String mode = config.mode();
        LOG.log(System.Logger.Level.INFO, "starting role " + mode);
        switch (mode)
        {
            case "all-in-one" -> startAllInOne(listener);
            case "gateway" -> startGateway();
            case "normalizer" -> startNormalizer();
            case "consumer" -> startConsumer(listener);
            case "observer" -> startObserver();
            case "media-driver" -> startMediaDriver(true);
            default -> throw new IllegalArgumentException("unknown mdp.mode: " + mode);
        }
    }

    // ------------------------------------------------------------------ roles

    private void startAllInOne(final BookListener listener)
    {
        if (needsAeron())
        {
            connectAeron();
        }
        initMetrics();
        final FeedProtocol protocol = FeedProtocol.load(config.protocol());
        final NormalizedMessageHandler consumerHandler = consumerHandler(listener);

        final String pipeline = config.get("mdp.pipeline", "ringbuffer");
        final List<FeedChannel> channels = new ArrayList<>();
        if ("inline".equals(pipeline))
        {
            for (final int channelId : config.channels())
            {
                channels.add(buildChannel(protocol, channelId,
                    new DirectDispatchSink(consumerHandler, metrics, "inline-" + channelId)));
            }
        }
        else
        {
            final int capacity = config.getInt("mdp.ringbuffer.capacity", 8 * 1024 * 1024);
            final OneToOneRingBuffer ringBuffer = new OneToOneRingBuffer(new UnsafeBuffer(
                BufferUtil.allocateDirectAligned(capacity + RingBufferDescriptor.TRAILER_LENGTH, 64)));
            final BackPressurePolicy policy = BackPressurePolicy.valueOf(
                config.get("mdp.backpressure", "DROP_AND_MARK_STALE"));
            for (final int channelId : config.channels())
            {
                channels.add(buildChannel(protocol, channelId,
                    new RingBufferSink(ringBuffer, policy, metrics, "ring")));
            }
            startAgent(new RingBufferConsumerAgent(ringBuffer, consumerHandler, 256, metrics, "ring"),
                config.get("mdp.idle.consumer", "busy-spin"));
        }
        startAgent(new FeedHandlerAgent("main", channels.toArray(new FeedChannel[0]), metrics),
            config.get("mdp.idle.receiver", "busy-spin"));
        startExporter();
    }

    private void startGateway()
    {
        connectAeron();
        initMetrics();
        final FeedProtocol loaded = FeedProtocol.load(config.protocol());
        if (!(loaded instanceof final PacketFeedProtocol protocol))
        {
            throw new IllegalArgumentException("the gateway role relays sequenced packets; protocol " + loaded.name() +
                " has no packet lines (run it as all-in-one or normalizer)");
        }
        final List<FeedChannel> channels = new ArrayList<>();
        for (final int channelId : config.channels())
        {
            final String prefix = MdpConfig.channelPrefix(channelId);
            final String relayChannel = config.get(prefix + "relay.channel", config.get("mdp.relay.channel", "aeron:ipc"));
            final ExclusivePublication incremental = aeron.addExclusivePublication(
                relayChannel, config.getInt(prefix + "relay.incremental.streamId", 2000 + channelId));
            final ExclusivePublication snapshot = aeron.addExclusivePublication(
                relayChannel, config.getInt(prefix + "relay.snapshot.streamId", 3000 + channelId));
            closeables.add(incremental);
            closeables.add(snapshot);
            final FeedDecoder relay = new AeronPacketRelay(incremental, snapshot, metrics, channelId);
            channels.add(protocol.newChannel(context(channelId, null), relay));
        }
        startAgent(new FeedHandlerAgent("gateway", channels.toArray(new FeedChannel[0]), metrics),
            config.get("mdp.idle.receiver", "busy-spin"));
        startExporter();
    }

    private void startNormalizer()
    {
        connectAeron();
        initMetrics();
        final FeedProtocol protocol = FeedProtocol.load(config.protocol());
        final String outputChannel = isolated(config.get("mdp.output.aeron.channel", "aeron:ipc"));
        final int outputStreamId = config.getInt("mdp.output.aeron.streamId", 1001);
        final ExclusivePublication output = aeron.addExclusivePublication(outputChannel, outputStreamId);
        closeables.add(output);
        if (config.getBoolean("mdp.output.snapshot.enabled", true))
        {
            startSnapshotPublisher(protocol, outputChannel, outputStreamId);
        }
        final NormalizedSink sink = new AeronSink(output,
            BackPressurePolicy.valueOf(config.get("mdp.backpressure", "DROP_AND_MARK_STALE")), metrics, "normalized");
        final List<FeedChannel> channels = new ArrayList<>();
        for (final int channelId : config.channels())
        {
            channels.add(buildChannel(protocol, channelId, sink));
        }
        startAgent(new FeedHandlerAgent("normalizer", channels.toArray(new FeedChannel[0]), metrics),
            config.get("mdp.idle.receiver", "busy-spin"));
        startExporter();
    }

    /**
     * Makes {@code tether=false} subscribers harmless to this publisher. Aeron gives up on one that is stuck
     * (or was killed) only after a window timeout plus a linger timeout, 5 s each by default, and until then
     * its position holds the publisher back. Once it is three quarters of a window behind, only the last
     * quarter is left to live on, so the default stalls any feed above 1/40 of a window per second (0.8 MB/s
     * with 64 MB terms). With these timeouts, and the driver's timer at the same interval, that becomes about
     * half a window per second. Settings already in the channel are kept.
     */
    static String isolated(final String channel)
    {
        final ChannelUri uri = ChannelUri.parse(channel);
        if (uri.isIpc())
        {
            for (final String timeout : new String[]{
                CommonContext.UNTETHERED_WINDOW_LIMIT_TIMEOUT_PARAM_NAME, CommonContext.UNTETHERED_LINGER_TIMEOUT_PARAM_NAME })
            {
                if (!uri.containsKey(timeout))
                {
                    uri.put(timeout, UNTETHERED_TIMEOUT_MS + "ms");
                }
            }
        }
        return uri.toString();
    }

    /**
     * Normalized snapshot loop (design: docs/DESIGN-API-CRYPTO.md §3): rebuilds books from this
     * normalizer's output on its own thread and publishes full images on a separate stream, so
     * consumers can join late or recover without asking the feed.
     */
    private void startSnapshotPublisher(final FeedProtocol protocol, final String outputChannel, final int outputStreamId)
    {
        // Subscribe before the normalizer publishes anything, so the publisher sees the stream from the start.
        final var input = aeron.addSubscription(outputChannel, outputStreamId);
        closeables.add(input);
        final ExclusivePublication snapshotOut = aeron.addExclusivePublication(
            isolated(config.get("mdp.output.snapshot.channel", outputChannel)),
            config.getInt("mdp.output.snapshot.streamId", outputStreamId + 1));
        closeables.add(snapshotOut);
        final NormalizedSink snapshotSink = new AeronSink(snapshotOut, BackPressurePolicy.DROP_AND_MARK_STALE, metrics,
            "snapshot");
        startAgent(new SnapshotPublisherAgent(input, snapshotSink, protocol.venueId(),
                config.getInt("mdp.book.depth", 10),
                config.getLong("mdp.output.snapshot.intervalMillis", 1000),
                config.getInt("mdp.output.snapshot.imagesPerWork", 8),
                clock, metrics),
            config.get("mdp.idle.snapshot", "backoff"));
    }

    private void startConsumer(final BookListener listener)
    {
        connectAeron();
        initMetrics();
        final int snapshotStreamId = config.getInt("mdp.input.snapshot.streamId", -1);
        if (snapshotStreamId > 0)
        {
            startRecoveringConsumer(listener, snapshotStreamId);
            return;
        }
        final var subscription = aeron.addSubscription(
            config.get("mdp.input.aeron.channel", config.get("mdp.output.aeron.channel", "aeron:ipc")),
            config.getInt("mdp.input.aeron.streamId", config.getInt("mdp.output.aeron.streamId", 1001)));
        closeables.add(subscription);
        startAgent(new AeronConsumerAgent(subscription, consumerHandler(listener), 256),
            config.get("mdp.idle.consumer", "busy-spin"));
        startExporter();
    }

    /** Consumer that can join late: books recover from the normalized snapshot loop. */
    private void startRecoveringConsumer(final BookListener listener, final int snapshotStreamId)
    {
        final String channel = config.get("mdp.input.aeron.channel", config.get("mdp.output.aeron.channel", "aeron:ipc"));
        final var incremental = aeron.addSubscription(channel,
            config.getInt("mdp.input.aeron.streamId", config.getInt("mdp.output.aeron.streamId", 1001)));
        final var snapshot = aeron.addSubscription(config.get("mdp.input.snapshot.channel", channel), snapshotStreamId);
        closeables.add(incremental);
        closeables.add(snapshot);
        final RecoveringBookStream stream = new RecoveringBookStream(config.getInt("mdp.book.depth", 10), listener,
            config.getInt("mdp.input.recoveryBufferBytes", 64 * 1024 * 1024));
        bookManager = stream.books();
        recoveringStream = stream;
        startAgent(new MdpStreamClient(incremental, snapshot, stream, 256), config.get("mdp.idle.consumer", "busy-spin"));
        startExporter();
    }

    private void startObserver()
    {
        connectAeron();
        final OtelCountersExporter exporter = OtelCountersExporter.otlp(
            aeron.countersReader(),
            config.get("mdp.metrics.otlp.endpoint", "http://localhost:4317"),
            Duration.ofMillis(config.getLong("mdp.metrics.intervalMillis", 1000)),
            resourceAttributes(),
            true,
            config.getBoolean("mdp.metrics.jvm", true));
        closeables.add(exporter);
    }

    // ------------------------------------------------------------------ building blocks

    private FeedChannel buildChannel(final FeedProtocol protocol, final int channelId, final NormalizedSink sink)
    {
        return protocol.newChannel(context(channelId, sink));
    }

    private ChannelContext context(final int channelId, final NormalizedSink sink)
    {
        return new ChannelContext(channelId, sink, metrics, config, clock, aeron);
    }

    private NormalizedMessageHandler consumerHandler(final BookListener listener)
    {
        bookManager = new BookManager(config.getInt("mdp.book.depth", 10), listener);
        final LatencyProbe probe = new LatencyProbe(clock,
            metrics.latency("mdp.latency.e2e", "role", config.mode()),
            metrics.latency("mdp.latency.wire", "role", config.mode()));
        return new NormalizedDispatcher(MarketDataListener.composite(bookManager, probe));
    }

    private boolean needsAeron()
    {
        if (config.getBoolean("mdp.aeron.enabled", false))
        {
            return true;
        }
        for (final int channelId : config.channels())
        {
            for (final FeedType feed : FeedType.values())
            {
                for (final String line : config.lines(channelId, feed))
                {
                    if (config.lineUri(channelId, feed, line).startsWith("aeron:"))
                    {
                        return true;
                    }
                }
            }
        }
        return false;
    }

    private void connectAeron()
    {
        if (config.getBoolean("mdp.aeron.embeddedDriver", false))
        {
            startMediaDriver(false);
        }
        final Aeron.Context ctx = new Aeron.Context();
        final String dir = config.get("mdp.aeron.dir");
        if (null != dir)
        {
            ctx.aeronDirectoryName(dir);
        }
        aeron = Aeron.connect(ctx);
        closeables.add(aeron);
    }

    private void startMediaDriver(final boolean standalone)
    {
        final MediaDriver.Context ctx = new MediaDriver.Context()
            .threadingMode(ThreadingMode.valueOf(config.get("mdp.aeron.threadingMode", "SHARED")))
            .dirDeleteOnStart(true)
            .dirDeleteOnShutdown(true)
            .termBufferSparseFile(false)
            .spiesSimulateConnection(true)
            // how often stuck untethered subscribers are looked for: see isolated()
            .timerIntervalNs(TimeUnit.MILLISECONDS.toNanos(UNTETHERED_TIMEOUT_MS));
        final String dir = config.get("mdp.aeron.dir");
        if (null != dir)
        {
            ctx.aeronDirectoryName(dir);
        }
        mediaDriver = MediaDriver.launch(ctx);
        LOG.log(System.Logger.Level.INFO, "media driver started at " + mediaDriver.aeronDirectoryName() +
            (standalone ? " (standalone)" : " (embedded)"));
    }

    private void initMetrics()
    {
        metrics = null != aeron && config.getBoolean("mdp.metrics.aeronCounters", true) ?
            new MetricsRegistry(new AeronCounterFactory(aeron)) :
            new MetricsRegistry(new LocalCounterFactory(8192));
        metrics.startHistogramSnapshots(config.getLong("mdp.metrics.intervalMillis", 1000));
        closeables.add(metrics);
    }

    private void startExporter()
    {
        final String endpoint = config.get("mdp.metrics.otlp.endpoint");
        if (null != endpoint && config.getBoolean("mdp.metrics.inProcessExporter", true))
        {
            closeables.add(OtelCountersExporter.otlp(
                metrics.countersReader(),
                endpoint,
                Duration.ofMillis(config.getLong("mdp.metrics.intervalMillis", 1000)),
                resourceAttributes(),
                false,
                config.getBoolean("mdp.metrics.jvm", true)));
        }
    }

    private Map<String, String> resourceAttributes()
    {
        return Map.of(
            "service.name", "mdp-" + config.mode(),
            "service.instance.id", config.get("mdp.instance", "local"),
            "mdp.protocol", config.get("mdp.protocol", "none"));
    }

    private void startAgent(final org.agrona.concurrent.Agent agent, final String idle)
    {
        final AgentRunner runner = new AgentRunner(Idle.parse(idle),
            (t) -> LOG.log(System.Logger.Level.ERROR, "agent error", t), null, agent);
        AgentRunner.startOnThread(runner);
        closeables.add(runner);
    }

    public void close()
    {
        for (int i = closeables.size() - 1; i >= 0; i--)
        {
            CloseHelper.quietClose(closeables.get(i));
        }
        CloseHelper.quietClose(mediaDriver);
    }
}
