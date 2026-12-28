package com.materialize.workflows;

import static com.materialize.workflows.Tests.equal;
import static com.materialize.workflows.Tests.fails;

import com.google.protobuf.ByteString;
import com.materialize.workflows.internal.ProcessSocket;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Base64;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.FutureTask;
import java.util.concurrent.LinkedBlockingQueue;

/** The connection against a peer that writes raw frames of RFC 6455 on a local socket. */
final class WebSocketTest {
    private static final int CONTINUATION = 0;
    private static final int TEXT = 1;
    static final int BINARY = 2;
    static final int CLOSE = 8;
    private static final int PING = 9;
    private static final int PONG = 10;
    static final int FINAL = 0x80;

    private WebSocketTest() {}

    static void register(Tests tests) {
        tests.test("messages go both ways, whole and in order", WebSocketTest::messages);
        tests.test("a connection says how it ended", WebSocketTest::closes);
        tests.test("a text message and a dead address are errors", WebSocketTest::errors);
        tests.test("a worker does not talk to a runtime without its protocol", WebSocketTest::older);
    }

    /** What happened on the connection, as text. */
    private static final class Seen implements ProcessSocket.Events {
        private final BlockingQueue<String> events = new LinkedBlockingQueue<>();

        @Override
        public void received(ByteString message) {
            events.add(message.toStringUtf8());
        }

        @Override
        public void sent() {
            events.add("sent");
        }

        @Override
        public void closed(IOException why, boolean normally) {
            events.add((normally ? "normal: " : "failed: ") + why.getMessage());
        }

        void next(String event) throws InterruptedException {
            equal(event, events.take());
        }
    }

    private interface Client {
        void run(ProcessSocket socket, Seen seen) throws Exception;
    }

    interface Peer {
        void run(DataInputStream in, OutputStream out) throws Exception;
    }

    private static void messages() throws Exception {
        connected(
                (socket, seen) -> {
                    socket.send(ByteString.copyFromUtf8("first"));
                    seen.next("sent");
                    socket.send(ByteString.copyFromUtf8("second"));
                    seen.next("sent");
                    seen.next("hello");
                    seen.next("next");
                    seen.next("normal: the connection closed with code 1001");
                },
                (in, out) -> {
                    expect(in, BINARY, "first");
                    expect(in, BINARY, "second");
                    frame(out, BINARY, "hel".getBytes(StandardCharsets.UTF_8));
                    frame(out, FINAL | PING, "?".getBytes(StandardCharsets.UTF_8));
                    frame(out, FINAL | CONTINUATION, "lo".getBytes(StandardCharsets.UTF_8));
                    frame(out, FINAL | BINARY, "next".getBytes(StandardCharsets.UTF_8));
                    close(out, 1001);
                    expect(in, PONG, "?");
                    // The client answers the close before it drops the connection.
                    equal(CLOSE, in.readUnsignedByte() & 0xf);
                });
    }

    // Dropping the TCP connection immediately can deliver a transport error before the JDK
    // dispatches the frame. The client closes its socket after checking the expected event.
    private static Peer awaitClose(Peer peer) {
        return (in, out) -> {
            peer.run(in, out);
            equal(CLOSE, in.readUnsignedByte() & 0xf);
        };
    }

    private static void closes() throws Exception {
        connected(
                (_, seen) -> seen.next("normal: the connection closed with code 1000"),
                awaitClose((_, out) -> close(out, 1000)));
        connected(
                (_, seen) -> seen.next("failed: the connection closed with code 1008"),
                awaitClose((_, out) -> close(out, 1008)));
        connected((_, seen) -> seen.next("failed: the connection was lost"), (_, _) -> {});
    }

    private static void errors() throws Exception {
        connected(
                (_, seen) -> seen.next("failed: expected a binary message"),
                awaitClose((_, out) -> frame(out, FINAL | TEXT, "hello".getBytes(StandardCharsets.UTF_8))));
        int port;
        try (var unused = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            port = unused.getLocalPort();
        }
        fails(IOException.class, "the connection failed", () -> new ProcessSocket(address(port), new Seen()).close());
    }

    private static void older() throws Exception {
        served(
                false,
                address -> fails(IOException.class, "older", () -> new ProcessSocket(address, new Seen()).close()),
                (in, _) -> equal(CLOSE, in.readUnsignedByte() & 0xf));
    }

    interface Connecting {
        void run(URI address) throws Exception;
    }

    private static void connected(Client client, Peer peer) throws Exception {
        served(
                true,
                address -> {
                    var seen = new Seen();
                    try (var socket = new ProcessSocket(address, seen)) {
                        client.run(socket, seen);
                    }
                },
                peer);
    }

    /** Runs both sides. The peer drops the connection when it returns. */
    static void served(boolean subprotocol, Connecting client, Peer peer) throws Exception {
        try (var server = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            var served = new FutureTask<Void>(() -> {
                try (Socket socket = server.accept()) {
                    socket.setSoTimeout(10_000);
                    var in = new DataInputStream(socket.getInputStream());
                    accept(in, socket.getOutputStream(), subprotocol);
                    peer.run(in, socket.getOutputStream());
                }
                return null;
            });
            Thread.ofVirtual().start(served);
            client.run(address(server.getLocalPort()));
            served.get();
        }
    }

    private static URI address(int port) {
        return URI.create("ws://" + InetAddress.getLoopbackAddress().getHostAddress() + ":" + port + "/connect");
    }

    private static void accept(DataInputStream in, OutputStream out, boolean subprotocol) throws Exception {
        var request = new ByteArrayOutputStream();
        while (!request.toString(StandardCharsets.US_ASCII).endsWith("\r\n\r\n")) {
            request.write(in.readUnsignedByte());
        }
        String key = request.toString(StandardCharsets.US_ASCII)
                .lines()
                .filter(line -> line.toLowerCase().startsWith("sec-websocket-key:"))
                .map(line -> line.substring(line.indexOf(':') + 1).strip())
                .findFirst()
                .orElseThrow();
        byte[] digest = MessageDigest.getInstance("SHA-1")
                .digest((key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").getBytes(StandardCharsets.US_ASCII));
        out.write(("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
                        + "Sec-WebSocket-Accept: " + Base64.getEncoder().encodeToString(digest) + "\r\n"
                        + (subprotocol ? "Sec-WebSocket-Protocol: mz-workflows.process.1\r\n" : "") + "\r\n")
                .getBytes(StandardCharsets.US_ASCII));
    }

    /** Writes a frame of less than 4 GiB, which a server never masks. */
    static void frame(OutputStream out, int head, byte[] payload) throws IOException {
        var data = new ByteArrayOutputStream();
        data.write(head);
        if (payload.length < 126) {
            data.write(payload.length);
        } else {
            data.write(127);
            data.write(ByteBuffer.allocate(8).putLong(payload.length).array());
        }
        data.write(payload);
        out.write(data.toByteArray());
    }

    static void close(OutputStream out, int code) throws IOException {
        frame(out, FINAL | CLOSE, new byte[] {(byte) (code >> 8), (byte) code});
    }

    /** Reads the rest of a client's frame after its first byte. A client always masks it. */
    static byte[] payload(DataInputStream in) throws IOException {
        int length = in.readUnsignedByte() & 0x7f;
        byte[] masked = new byte[length < 126 ? length : length == 126 ? in.readUnsignedShort() : (int) in.readLong()];
        byte[] mask = in.readNBytes(4);
        in.readFully(masked);
        for (int i = 0; i < masked.length; i++) {
            masked[i] ^= mask[i % 4];
        }
        return masked;
    }

    private static void expect(DataInputStream in, int opcode, String payload) throws IOException {
        equal(FINAL | opcode, in.readUnsignedByte());
        equal(payload, new String(payload(in), StandardCharsets.UTF_8));
    }
}
