package com.materialize.workflows.internal;

import com.google.protobuf.ByteString;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

/**
 * The connection of a worker process, on the WebSocket of the JDK.
 *
 * <p>It always reads on. The runtime sends a worker something only as an answer or when it is free, so what waits
 * here has a limit, and a worker that is slow cannot keep the frames of the others in the socket.
 */
public final class ProcessSocket implements AutoCloseable {
    private static final String SUBPROTOCOL = "mz-workflows.process.1";

    /** The runtime sends no larger message. */
    private static final int MAX_MESSAGE = 65 << 10;

    private static final Duration CONNECT_TIMEOUT = Duration.ofSeconds(10);
    private static final int GOING_AWAY = 1001;

    /** The JDK reports this if there was no closing message. */
    private static final int LOST = 1006;

    /** What happens on the connection. Threads of the client call these, one at a time for each method. */
    public interface Events {
        /** A whole message has arrived. */
        void received(ByteString message);

        /** The last message has left, and the socket takes the next one. */
        void sent();

        /** The connection has ended. This can come more than once, and the first time counts. */
        void closed(IOException why, boolean normally);
    }

    private final HttpClient client;
    private final Events events;
    private final WebSocket socket;

    /** Connects to an address that starts with {@code ws://} or {@code wss://}. */
    public ProcessSocket(URI address, Events events) throws IOException, InterruptedException {
        this.events = events;
        client = HttpClient.newHttpClient();
        try {
            socket = client.newWebSocketBuilder()
                    .connectTimeout(CONNECT_TIMEOUT)
                    .subprotocols(SUBPROTOCOL)
                    .buildAsync(address, new Listener(events))
                    .get();
        } catch (ExecutionException failed) {
            client.shutdownNow();
            throw new IOException("the connection failed", failed.getCause());
        } catch (InterruptedException | RuntimeException failed) {
            client.shutdownNow();
            throw failed;
        }
        if (!socket.getSubprotocol().equals(SUBPROTOCOL)) {
            close();
            throw new IOException("the runtime is older than this worker");
        }
    }

    /** Sends one message. Wait for {@link Events#sent} before the next one. */
    public void send(ByteString message) {
        socket.sendBinary(message.asReadOnlyByteBuffer(), true).whenComplete((_, failed) -> {
            if (failed == null) {
                events.sent();
            } else {
                events.closed(new IOException("the connection failed", failed), false);
            }
        });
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

    /** Every callback uses up one request, also that of a ping. */
    private static final class Listener implements WebSocket.Listener {
        private final Events events;
        private ByteString partial = ByteString.EMPTY;

        Listener(Events events) {
            this.events = events;
        }

        @Override
        public CompletionStage<?> onBinary(WebSocket socket, ByteBuffer data, boolean last) {
            if (data.remaining() > MAX_MESSAGE - partial.size()) {
                events.closed(new IOException("a message exceeds " + MAX_MESSAGE + " bytes"), false);
                return null;
            }
            partial = partial.concat(ByteString.copyFrom(data));
            if (last) {
                events.received(partial);
                partial = ByteString.EMPTY;
            }
            socket.request(1);
            return null;
        }

        @Override
        public CompletionStage<?> onText(WebSocket socket, CharSequence data, boolean last) {
            events.closed(new IOException("expected a binary message"), false);
            return null;
        }

        @Override
        public CompletionStage<?> onClose(WebSocket socket, int code, String reason) {
            String why = code == LOST ? "the connection was lost" : "the connection closed with code " + code;
            events.closed(
                    new IOException(reason.isEmpty() ? why : why + ": " + reason),
                    code == WebSocket.NORMAL_CLOSURE || code == GOING_AWAY);
            // The JDK answers when this completes. It never does, because close() sends the answer and waits for it.
            return new CompletableFuture<>();
        }

        @Override
        public void onError(WebSocket socket, Throwable error) {
            events.closed(new IOException("the connection failed", error), false);
        }
    }
}
