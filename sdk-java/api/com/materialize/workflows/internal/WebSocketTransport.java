package com.materialize.workflows.internal;

import com.google.protobuf.ByteString;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

/**
 * A client connection on the WebSocket of the JDK.
 *
 * <p>The listener asks for data only while {@link #receive} waits. So at most one message is in memory,
 * and a slow callback leaves the rest to the flow control of TCP.
 */
public final class WebSocketTransport implements Transport {
    private static final int MAX_MESSAGE = 8 << 20;
    private static final Duration CONNECT_TIMEOUT = Duration.ofSeconds(10);
    private static final int GOING_AWAY = 1001;

    private sealed interface Event {
        record Message(ByteString bytes) implements Event {}

        record Closed(int code, String reason) implements Event {}

        record Failed(Throwable cause) implements Event {}
    }

    private final HttpClient client;
    private final BlockingQueue<Event> events = new LinkedBlockingQueue<>();
    private final WebSocket socket;

    /** Connects to an address that starts with {@code ws://} or {@code wss://}. */
    public WebSocketTransport(URI address) throws IOException, InterruptedException {
        client = HttpClient.newHttpClient();
        try {
            socket = await(client.newWebSocketBuilder()
                    .connectTimeout(CONNECT_TIMEOUT)
                    .buildAsync(address, new Listener(events)));
        } catch (IOException | InterruptedException | RuntimeException failed) {
            client.shutdownNow();
            throw failed;
        }
    }

    @Override
    public void send(ByteString message) throws IOException, InterruptedException {
        await(socket.sendBinary(message.asReadOnlyByteBuffer(), true));
    }

    @Override
    public ByteString receive() throws IOException, InterruptedException {
        socket.request(1);
        return switch (events.take()) {
            case Event.Message message -> message.bytes();
            case Event.Closed closed when closed.code() == WebSocket.NORMAL_CLOSURE || closed.code() == GOING_AWAY ->
                null;
            case Event.Closed closed ->
                throw new IOException("the connection closed with code " + closed.code() + " " + closed.reason());
            case Event.Failed failed -> throw new IOException("the connection failed", failed.cause());
        };
    }

    @Override
    public void close() {
        socket.sendClose(WebSocket.NORMAL_CLOSURE, "")
                .orTimeout(1, TimeUnit.SECONDS)
                .exceptionally(_ -> null)
                .join();
        socket.abort();
        client.shutdownNow();
    }

    private static <T> T await(CompletableFuture<T> pending) throws IOException, InterruptedException {
        try {
            return pending.get();
        } catch (ExecutionException failed) {
            throw new IOException("the connection failed", failed.getCause());
        }
    }

    /** Turns callbacks into events. Every callback uses up one request, also that of a ping. */
    private static final class Listener implements WebSocket.Listener {
        private final BlockingQueue<Event> events;
        private ByteString partial = ByteString.EMPTY;

        Listener(BlockingQueue<Event> events) {
            this.events = events;
        }

        @Override
        public void onOpen(WebSocket socket) {
            // The default would ask for a message that nobody waits for yet.
        }

        @Override
        public CompletionStage<?> onBinary(WebSocket socket, ByteBuffer data, boolean last) {
            if (data.remaining() > MAX_MESSAGE - partial.size()) {
                events.add(new Event.Failed(new IOException("a message exceeds " + MAX_MESSAGE + " bytes")));
                return null;
            }
            partial = partial.concat(ByteString.copyFrom(data));
            if (last) {
                events.add(new Event.Message(partial));
                partial = ByteString.EMPTY;
            } else {
                socket.request(1);
            }
            return null;
        }

        @Override
        public CompletionStage<?> onText(WebSocket socket, CharSequence data, boolean last) {
            events.add(new Event.Failed(new IOException("expected a binary message")));
            return null;
        }

        @Override
        public CompletionStage<?> onClose(WebSocket socket, int code, String reason) {
            events.add(new Event.Closed(code, reason));
            // The JDK answers when this completes. It never does, because close() sends the answer and waits for it.
            return new CompletableFuture<>();
        }

        @Override
        public void onError(WebSocket socket, Throwable error) {
            events.add(new Event.Failed(error));
        }
    }
}
