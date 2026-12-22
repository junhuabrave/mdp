package io.mdp.crypto.rest;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import org.agrona.BufferUtil;
import org.agrona.concurrent.MessageHandler;
import org.agrona.concurrent.UnsafeBuffer;
import org.agrona.concurrent.ringbuffer.ManyToOneRingBuffer;
import org.agrona.concurrent.ringbuffer.RingBufferDescriptor;

/**
 * Asynchronous REST GETs for book snapshots. Requests are issued from the feed thread; responses come
 * back through a ring buffer that the feed thread drains with {@link #poll}, so snapshot parsing and book
 * loading stay on the feed thread.
 * <p>
 * Record: message type is the HTTP status ({@link #TRANSPORT_ERROR} if there was none), payload
 * {@code [requestId:8][tag:4][usedWeight:4][retryAfterSeconds:4][pad:4][body]}. {@code usedWeight} is the
 * value of the configured weight header, or -1. Issuing a request allocates (HTTP client objects); it
 * happens only on resync, never in steady state.
 */
public final class SnapshotFetcher implements AutoCloseable
{
    public static final int TRANSPORT_ERROR = 1;
    public static final int REQUEST_ID_OFFSET = 0;
    public static final int TAG_OFFSET = 8;
    public static final int USED_WEIGHT_OFFSET = 12;
    public static final int RETRY_AFTER_OFFSET = 16;
    public static final int BODY_OFFSET = 24;

    private static final System.Logger LOG = System.getLogger("mdp.rest");

    private final ManyToOneRingBuffer ring;
    private final ExecutorService executor;
    private final HttpClient client;
    private final String weightHeader;
    private final Duration timeout;

    /**
     * @param weightHeader response header carrying the venue's used request weight, or null
     */
    public SnapshotFetcher(final String name, final int ringBytes, final String weightHeader, final Duration timeout)
    {
        this.ring = new ManyToOneRingBuffer(new UnsafeBuffer(
            BufferUtil.allocateDirectAligned(ringBytes + RingBufferDescriptor.TRAILER_LENGTH, 64)));
        this.executor = Executors.newSingleThreadExecutor(r ->
        {
            final Thread t = new Thread(r, "mdp-rest-" + name);
            t.setDaemon(true);
            return t;
        });
        this.client = HttpClient.newBuilder().executor(executor).connectTimeout(timeout).build();
        this.weightHeader = weightHeader;
        this.timeout = timeout;
    }

    public int maxBodyBytes()
    {
        return ring.maxMsgLength() - BODY_OFFSET;
    }

    public void get(final long requestId, final int tag, final String url)
    {
        final HttpRequest request = HttpRequest.newBuilder(URI.create(url)).timeout(timeout).GET().build();
        client.sendAsync(request, HttpResponse.BodyHandlers.ofByteArray()).whenComplete((response, error) ->
        {
            if (null != error)
            {
                LOG.log(System.Logger.Level.WARNING, "GET " + url + " failed: " + error);
                publish(TRANSPORT_ERROR, requestId, tag, -1, 0, new byte[0]);
                return;
            }
            final int used = null == weightHeader ? -1 :
                response.headers().firstValue(weightHeader).map(SnapshotFetcher::parseInt).orElse(-1);
            final int retryAfter = response.headers().firstValue("Retry-After").map(SnapshotFetcher::parseInt).orElse(0);
            publish(response.statusCode(), requestId, tag, used, retryAfter, response.body());
        });
    }

    public int poll(final MessageHandler handler, final int limit)
    {
        return ring.read(handler, limit);
    }

    public void close()
    {
        executor.shutdownNow();
        try
        {
            executor.awaitTermination(1, TimeUnit.SECONDS);
        }
        catch (final InterruptedException ex)
        {
            Thread.currentThread().interrupt();
        }
    }

    private void publish(
        final int status, final long requestId, final int tag, final int used, final int retryAfter, final byte[] body)
    {
        int type = status;
        byte[] payload = body;
        if (body.length > maxBodyBytes())
        {
            LOG.log(System.Logger.Level.WARNING, "response of " + body.length + " bytes exceeds the hand-off ring");
            type = TRANSPORT_ERROR;
            payload = new byte[0];
        }
        final int length = BODY_OFFSET + payload.length;
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        int index;
        while ((index = ring.tryClaim(Math.max(type, TRANSPORT_ERROR), length)) <= 0)
        {
            if (System.nanoTime() > deadline)
            {
                LOG.log(System.Logger.Level.ERROR, "snapshot ring full, response lost");
                return;
            }
            Thread.onSpinWait();
        }
        final UnsafeBuffer b = (UnsafeBuffer)ring.buffer();
        b.putLong(index + REQUEST_ID_OFFSET, requestId);
        b.putInt(index + TAG_OFFSET, tag);
        b.putInt(index + USED_WEIGHT_OFFSET, used);
        b.putInt(index + RETRY_AFTER_OFFSET, retryAfter);
        b.putBytes(index + BODY_OFFSET, payload);
        ring.commit(index);
    }

    private static int parseInt(final String s)
    {
        try
        {
            return Integer.parseInt(s.trim());
        }
        catch (final NumberFormatException ex)
        {
            return -1;
        }
    }
}
