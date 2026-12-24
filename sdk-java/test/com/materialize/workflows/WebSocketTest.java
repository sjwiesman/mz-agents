package com.materialize.workflows;

import static com.materialize.workflows.Tests.equal;
import static com.materialize.workflows.Tests.fails;

import com.google.protobuf.ByteString;
import com.materialize.workflows.internal.WebSocketTransport;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Base64;
import java.util.concurrent.FutureTask;

/** The connection against a peer that writes raw frames of RFC 6455 on a local socket. */
final class WebSocketTest {
    private static final int CONTINUATION = 0;
    private static final int TEXT = 1;
    private static final int BINARY = 2;
    private static final int CLOSE = 8;
    private static final int PING = 9;
    private static final int PONG = 10;
    private static final int FINAL = 0x80;

    private WebSocketTest() {}

    static void register(Tests tests) {
        tests.test("messages go both ways, whole and in order", WebSocketTest::messages);
        tests.test("only a normal close ends the messages quietly", WebSocketTest::closes);
        tests.test("a text message and a dead address are errors", WebSocketTest::errors);
        tests.test("a waiting receive can be interrupted", WebSocketTest::interrupted);
    }

    private interface Client {
        void run(WebSocketTransport transport) throws Exception;
    }

    private interface Peer {
        void run(DataInputStream in, OutputStream out) throws Exception;
    }

    private static void messages() throws Exception {
        connected(
                transport -> {
                    transport.send(ByteString.copyFromUtf8("first"));
                    transport.send(ByteString.copyFromUtf8("second"));
                    equal("hello", transport.receive().toStringUtf8());
                    equal("next", transport.receive().toStringUtf8());
                    equal(true, transport.receive() == null);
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

    private static void closes() throws Exception {
        connected(transport -> equal(true, transport.receive() == null), (_, out) -> close(out, 1000));
        connected(
                transport -> fails(IOException.class, "code 1008", transport::receive), (_, out) -> close(out, 1008));
        connected(transport -> fails(IOException.class, "", transport::receive), (_, _) -> {});
    }

    private static void errors() throws Exception {
        connected(
                transport -> fails(IOException.class, "the connection failed", transport::receive),
                (_, out) -> frame(out, FINAL | TEXT, "hello".getBytes(StandardCharsets.UTF_8)));
        int port;
        try (var unused = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            port = unused.getLocalPort();
        }
        fails(IOException.class, "the connection failed", () -> new WebSocketTransport(address(port)).close());
    }

    private static void interrupted() throws Exception {
        connected(
                transport -> {
                    Thread.currentThread().interrupt();
                    fails(InterruptedException.class, "", transport::receive);
                },
                (in, _) -> equal(CLOSE, in.readUnsignedByte() & 0xf));
    }

    /** Runs both sides. The peer drops the connection when it returns. */
    private static void connected(Client client, Peer peer) throws Exception {
        try (var server = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            var served = new FutureTask<Void>(() -> {
                try (Socket socket = server.accept()) {
                    socket.setSoTimeout(10_000);
                    var in = new DataInputStream(socket.getInputStream());
                    accept(in, socket.getOutputStream());
                    peer.run(in, socket.getOutputStream());
                }
                return null;
            });
            Thread.ofVirtual().start(served);
            try (var transport = new WebSocketTransport(address(server.getLocalPort()))) {
                client.run(transport);
            }
            served.get();
        }
    }

    private static URI address(int port) {
        return URI.create("ws://" + InetAddress.getLoopbackAddress().getHostAddress() + ":" + port + "/connect");
    }

    private static void accept(DataInputStream in, OutputStream out) throws Exception {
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
                        + "Sec-WebSocket-Accept: " + Base64.getEncoder().encodeToString(digest) + "\r\n\r\n")
                .getBytes(StandardCharsets.US_ASCII));
    }

    /** Writes a frame of at most 125 bytes, which a server never masks. */
    private static void frame(OutputStream out, int head, byte[] payload) throws IOException {
        out.write(head);
        out.write(payload.length);
        out.write(payload);
    }

    private static void close(OutputStream out, int code) throws IOException {
        frame(out, FINAL | CLOSE, new byte[] {(byte) (code >> 8), (byte) code});
    }

    /** Reads one short frame of a client, which always masks it. */
    private static void expect(DataInputStream in, int opcode, String payload) throws IOException {
        equal(FINAL | opcode, in.readUnsignedByte());
        byte[] masked = new byte[in.readUnsignedByte() & 0x7f];
        byte[] mask = in.readNBytes(4);
        in.readFully(masked);
        for (int i = 0; i < masked.length; i++) {
            masked[i] ^= mask[i % 4];
        }
        equal(payload, new String(masked, StandardCharsets.UTF_8));
    }
}
