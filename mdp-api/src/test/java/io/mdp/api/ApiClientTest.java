package io.mdp.api;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Base64;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Timeout(30)
class ApiClientTest
{
    private static final int ROUNDS = 300;
    private static final int MESSAGES = 200;

    /**
     * The server is gone without a close frame while messages are still waiting to be read. The JDK reports this
     * as an IOException, a close or an InternalError, depending on timing; for a client all mean the same.
     */
    @Test
    void aConnectionCutWithMessagesUnreadIsReportedAsClosed() throws Exception
    {
        for (int i = 0; i < ROUNDS; i++) // the InternalError is a race: it takes many tries to meet it
        {
            cutConnectionWithMessagesUnread();
        }
    }

    private static void cutConnectionWithMessagesUnread() throws Exception
    {
        try (ServerSocket server = new ServerSocket(0, 1, InetAddress.getLoopbackAddress()))
        {
            final CountDownLatch connected = new CountDownLatch(1);
            final Thread thread = new Thread(() -> serveAndHangUp(server, connected));
            thread.start();
            final CountDownLatch first = new CountDownLatch(1);
            final AtomicInteger messages = new AtomicInteger();
            final AtomicReference<ApiClient> self = new AtomicReference<>();
            final ApiClient client = new ApiClient(URI.create("ws://127.0.0.1:" + server.getLocalPort() + "/"), (m) ->
            {
                if (messages.incrementAndGet() == 1)
                {
                    self.get().pauseReading();
                    first.countDown();
                }
            });
            self.set(client);
            connected.countDown();
            assertTrue(first.await(5, TimeUnit.SECONDS));
            thread.join();
            Thread.sleep(2);
            client.resumeReading();
            assertEquals(1006, client.closed().get(5, TimeUnit.SECONDS));
            // the last message may be missing: the JDK can lose it in the same race
        }
    }

    private static void serveAndHangUp(final ServerSocket server, final CountDownLatch connected)
    {
        try (Socket socket = server.accept())
        {
            final BufferedReader in = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.US_ASCII));
            String key = "";
            for (String line = in.readLine(); !line.isEmpty(); line = in.readLine())
            {
                if (line.toLowerCase().startsWith("sec-websocket-key:"))
                {
                    key = line.substring(line.indexOf(':') + 1).trim();
                }
            }
            final String accept = Base64.getEncoder().encodeToString(MessageDigest.getInstance("SHA-1")
                .digest((key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").getBytes(StandardCharsets.US_ASCII)));
            final OutputStream out = socket.getOutputStream();
            out.write(("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n" +
                "Sec-WebSocket-Accept: " + accept + "\r\n\r\n").getBytes(StandardCharsets.US_ASCII));
            out.flush();
            connected.await();
            final byte[] text = "{\"type\":\"x\"}".getBytes(StandardCharsets.US_ASCII);
            for (int i = 0; i < MESSAGES; i++)
            {
                out.write(0x81);
                out.write(text.length);
                out.write(text);
            }
            out.flush();
        }
        catch (final Exception ex)
        {
            throw new IllegalStateException(ex);
        }
    }
}
