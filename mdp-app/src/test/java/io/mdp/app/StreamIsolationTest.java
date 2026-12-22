package io.mdp.app;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.LockSupport;

import io.aeron.Aeron;
import io.aeron.ExclusivePublication;
import io.aeron.Subscription;
import io.aeron.driver.MediaDriver;
import io.aeron.driver.ThreadingMode;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The promise the serving layer rests on (docs/DESIGN-API-CRYPTO.md §3.4): a consumer that stops reading, or is
 * killed, does not hold the feed back. One subscriber reads everything; an untethered one never reads.
 */
class StreamIsolationTest
{
    private static final int TERM = 8 * 1024 * 1024;
    private static final int BYTES_PER_SECOND = 1_000_000;

    @Test
    void aStuckUntetheredConsumerNeverHoldsTheFeedBack(@TempDir final Path tmp) throws Exception
    {
        assertEquals(0, backPressured(tmp, FeedHandlerApp.isolated("aeron:ipc?term-length=" + TERM)));
    }

    @Test
    void withAeronsDefaultTimeoutsItWould(@TempDir final Path tmp) throws Exception
    {
        assertTrue(backPressured(tmp, "aeron:ipc?term-length=" + TERM) > 0,
            "Aeron's defaults have changed: FeedHandlerApp.isolated may no longer be needed");
    }

    private static int backPressured(final Path tmp, final String channel) throws Exception
    {
        final AtomicBoolean running = new AtomicBoolean(true);
        try (MediaDriver driver = MediaDriver.launch(new MediaDriver.Context()
            .aeronDirectoryName(Files.createDirectories(tmp.resolve("aeron")).toString())
            .threadingMode(ThreadingMode.SHARED).dirDeleteOnStart(true).dirDeleteOnShutdown(true)
            .timerIntervalNs(TimeUnit.MILLISECONDS.toNanos(100)));
            Aeron aeron = Aeron.connect(new Aeron.Context().aeronDirectoryName(driver.aeronDirectoryName())))
        {
            final Subscription healthy = aeron.addSubscription("aeron:ipc", 1);
            final Subscription stuck = aeron.addSubscription("aeron:ipc?tether=false", 1);
            final ExclusivePublication feed = aeron.addExclusivePublication(channel, 1);
            while (healthy.imageCount() == 0 || stuck.imageCount() == 0)
            {
                LockSupport.parkNanos(100_000);
            }
            final Thread reader = new Thread(() ->
            {
                while (running.get())
                {
                    if (healthy.poll((buffer, offset, length, header) -> { }, 256) == 0)
                    {
                        LockSupport.parkNanos(100_000);
                    }
                }
            });
            reader.start();

            // more than a full window (half a term), at a steady rate; the stuck consumer must be gone within the
            // last quarter of the window, about a second, which leaves room for a slow CI machine
            final UnsafeBuffer message = new UnsafeBuffer(new byte[992]); // 1,024 bytes with the frame header
            final long start = System.nanoTime();
            int refused = 0;
            for (long sent = 0; sent < TERM * 5L / 8; sent += 1024)
            {
                while (System.nanoTime() - start < sent * 1_000_000_000L / BYTES_PER_SECOND)
                {
                    LockSupport.parkNanos(100_000);
                }
                if (feed.offer(message) == ExclusivePublication.BACK_PRESSURED)
                {
                    refused++;
                }
            }
            running.set(false);
            reader.join();
            return refused;
        }
    }
}
