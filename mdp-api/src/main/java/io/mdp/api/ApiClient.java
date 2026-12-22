package io.mdp.api;

import java.io.IOException;
import java.math.BigDecimal;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * Reference client: how a consumer of the API keeps books. Used by the demo command and by the tests.
 * It knows only the JSON protocol, nothing of the server's classes.
 */
public final class ApiClient implements WebSocket.Listener, AutoCloseable
{
    /** A client-side book: replaced by snapshots, changed by updates that are numbered without holes. */
    public static final class Book
    {
        public final TreeMap<BigDecimal, String> bids = new TreeMap<>(Comparator.reverseOrder());
        public final TreeMap<BigDecimal, String> asks = new TreeMap<>();
        public String state = "none";
        public long bookSeq;
        public int snapshots;
        public int updates;
        /** Updates that did not follow the last message. The server promises there are none. */
        public int sequenceErrors;

        private void onSnapshot(final JsonNode m)
        {
            bids.clear();
            asks.clear();
            apply(m);
            bookSeq = m.get("bookSeq").asLong();
            state = m.get("state").asText();
            snapshots++;
        }

        private void onUpdate(final JsonNode m)
        {
            final long seq = m.get("bookSeq").asLong();
            if (seq != bookSeq + 1)
            {
                sequenceErrors++;
            }
            bookSeq = seq;
            apply(m);
            updates++;
        }

        private void apply(final JsonNode m)
        {
            apply(bids, m.get("bids"));
            apply(asks, m.get("asks"));
        }

        private static void apply(final TreeMap<BigDecimal, String> side, final JsonNode levels)
        {
            for (final JsonNode level : levels)
            {
                final BigDecimal price = new BigDecimal(level.get(0).asText());
                if ("0".equals(level.get(1).asText()))
                {
                    side.remove(price);
                }
                else
                {
                    side.put(price, level.get(1).asText() + "/" + level.get(2).asInt());
                }
            }
        }

        public String toString()
        {
            return "bids=" + bids + " asks=" + asks;
        }
    }

    private static final ObjectMapper JSON = new ObjectMapper();

    private final Map<String, Book> books = new ConcurrentHashMap<>();
    private final StringBuilder partial = new StringBuilder();
    private final CompletableFuture<Integer> closed = new CompletableFuture<>();
    private final Consumer<JsonNode> onMessage;
    private final WebSocket socket;
    private volatile boolean reading = true;

    /** @param onMessage sees every message after the books are updated; called on the connection's thread */
    public ApiClient(final URI uri, final Consumer<JsonNode> onMessage)
    {
        this.onMessage = onMessage;
        this.socket = HttpClient.newHttpClient().newWebSocketBuilder()
            .connectTimeout(java.time.Duration.ofSeconds(5)).buildAsync(uri, this).join();
    }

    public void authenticate(final String token)
    {
        send(Map.of("op", "auth", "token", token));
    }

    public void subscribe(final Collection<String> symbols, final Collection<String> channels)
    {
        send(Map.of("op", "subscribe", "symbols", symbols, "channels", channels));
    }

    public void unsubscribe(final Collection<String> symbols)
    {
        send(Map.of("op", "unsubscribe", "symbols", symbols));
    }

    public void send(final Map<String, ?> request)
    {
        try
        {
            sendText(JSON.writeValueAsString(request));
        }
        catch (final IOException ex)
        {
            throw new IllegalArgumentException(ex);
        }
    }

    public void sendText(final String text)
    {
        socket.sendText(text, true).join();
    }

    /** Access from {@code onMessage}, or once the connection is quiet. */
    public Book book(final String symbol)
    {
        return books.computeIfAbsent(symbol, (s) -> new Book());
    }

    /** Stop taking data off the socket, as a stuck client would. */
    public void pauseReading()
    {
        reading = false;
    }

    public void resumeReading()
    {
        reading = true;
        socket.request(1);
    }

    /** Completes with the close code; 1006 if the connection just went away. */
    public CompletableFuture<Integer> closed()
    {
        return closed;
    }

    public CompletionStage<?> onText(final WebSocket webSocket, final CharSequence data, final boolean last)
    {
        partial.append(data);
        if (last)
        {
            final String text = partial.toString();
            partial.setLength(0);
            try
            {
                onMessage(JSON.readTree(text));
            }
            catch (final IOException ex)
            {
                throw new IllegalStateException("bad message: " + text, ex);
            }
        }
        if (reading)
        {
            webSocket.request(1);
        }
        return null;
    }

    private void onMessage(final JsonNode m)
    {
        switch (m.get("type").asText())
        {
            case "snapshot" -> book(m.get("symbol").asText()).onSnapshot(m);
            case "update" -> book(m.get("symbol").asText()).onUpdate(m);
            case "status" -> book(m.get("symbol").asText()).state = m.get("state").asText();
            default ->
            {
            }
        }
        onMessage.accept(m);
    }

    public CompletionStage<?> onClose(final WebSocket webSocket, final int statusCode, final String reason)
    {
        closed.complete(statusCode);
        return null;
    }

    public void onError(final WebSocket webSocket, final Throwable error)
    {
        // The JDK can report a connection cut while messages are unread as an InternalError. Anything else comes
        // from our own message handler and is a bug to surface.
        if (error instanceof IOException || error instanceof InternalError)
        {
            closed.complete(1006);
        }
        else
        {
            closed.completeExceptionally(error);
        }
    }

    public void close()
    {
        socket.abort();
    }

    /** Demo: prints each symbol's best prices once a second until the server goes away. */
    static void demo(final URI uri, final String token, final List<String> symbols) throws InterruptedException
    {
        final Map<String, String> lines = new ConcurrentHashMap<>();
        final Map<String, Book> view = new ConcurrentHashMap<>();
        final ApiClient client = new ApiClient(uri, (m) ->
        {
            final String type = m.get("type").asText();
            final Book b = m.has("symbol") ? view.get(m.get("symbol").asText()) : null;
            if (null != b)
            {
                lines.put(m.get("symbol").asText(), String.format("%-5s bid %s ask %s | snapshots %d updates %d sequence errors %d",
                    b.state, b.bids.firstEntry(), b.asks.firstEntry(), b.snapshots, b.updates, b.sequenceErrors));
            }
            if (!List.of("trade", "update", "snapshot").contains(type))
            {
                System.out.println(m);
            }
        });
        symbols.forEach((s) -> view.put(s, client.book(s)));
        client.authenticate(token);
        client.subscribe(symbols, List.of("book", "trades"));
        while (!client.closed().isDone())
        {
            TimeUnit.SECONDS.sleep(1);
            symbols.forEach((s) -> System.out.println(s + " " + lines.get(s)));
        }
        System.out.println("connection closed, code " + client.closed().join());
    }
}
