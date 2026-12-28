package com.materialize.workflows;

import static com.materialize.workflows.Tests.equal;
import static com.materialize.workflows.Tests.fails;

import com.google.protobuf.ByteString;
import com.google.protobuf.UnknownFieldSet;
import com.materialize.workflows.internal.NativeCore;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.URI;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.function.BiFunction;
import mz_workflows_contracts.protocol.Runtime.AssignmentId;
import mz_workflows_contracts.protocol.Runtime.Frame;
import mz_workflows_contracts.protocol.Runtime.Invoke;
import traces.Traces;

/** Several workers on one connection, against a runtime that a test plays by hand. */
final class WorkerProcessTest {
    /** The fields of {@code mz_workflows_contracts.protocol.Packet}. */
    private static final int WORKER = 1;

    private static final int OPEN = 2;
    private static final int DATA = 3;
    private static final int END = 5;

    private static final int LEFT = 1;
    private static final int REFUSED = 2;
    private static final int FAILED = 4;

    private static final int PIECE = 64 << 10;

    private WorkerProcessTest() {}

    static void register(Tests tests) {
        if (System.getProperty(NativeCore.LIBRARY) == null) {
            return;
        }
        tests.test("the workers of a process run jobs at the same time", WorkerProcessTest::together);
        tests.test("long frames go through whole", WorkerProcessTest::pieces);
        tests.test("another worker replaces one that the runtime ended", WorkerProcessTest::replaced);
        tests.test("a process gives up when its workers keep failing", WorkerProcessTest::hopeless);
        tests.test("a process that is refused lets its jobs end", WorkerProcessTest::refused);
        tests.test("a process that stops lets its jobs end", WorkerProcessTest::stopped);
        tests.test("a job may finish after the connection is lost", WorkerProcessTest::lost);
        tests.test("close gives up on a handler that ignores it", WorkerProcessTest::stuck);
        tests.test("a handler can close its own process", WorkerProcessTest::own);
        tests.test("a start hook that fails ends the process", WorkerProcessTest::hook);
    }

    private static UnknownFieldSet.Field number(long value) {
        return UnknownFieldSet.Field.newBuilder().addVarint(value).build();
    }

    private static UnknownFieldSet.Field bytes(ByteString value) {
        return UnknownFieldSet.Field.newBuilder().addLengthDelimited(value).build();
    }

    /** The runtime's side of the connection. One thread uses it. */
    private static final class Runtime {
        private final DataInputStream in;
        private final OutputStream out;
        private final Map<Integer, ByteString> partial = new HashMap<>();
        private long epoch;

        Runtime(DataInputStream in, OutputStream out) {
            this.in = in;
            this.out = out;
        }

        private record Said(int worker, Frame frame) {}

        /** The next whole frame of any worker. A hello counts as one. Null stands for the end of a worker. */
        private Said next() throws IOException {
            while (true) {
                equal(WebSocketTest.FINAL | WebSocketTest.BINARY, in.readUnsignedByte());
                var packet = UnknownFieldSet.parseFrom(WebSocketTest.payload(in));
                int worker = packet.getField(WORKER).getVarintList().getFirst().intValue();
                if (packet.hasField(OPEN)) {
                    return new Said(worker, Frame.parseFrom(only(packet, OPEN)));
                }
                if (packet.hasField(END)) {
                    return new Said(worker, null);
                }
                var data = UnknownFieldSet.parseFrom(only(packet, DATA));
                var piece = data.hasField(1) ? only(data, 1) : ByteString.EMPTY;
                var frame = partial.getOrDefault(worker, ByteString.EMPTY).concat(piece);
                if (!data.hasField(2)) {
                    partial.remove(worker);
                    return new Said(worker, Frame.parseFrom(frame));
                }
                equal(PIECE, piece.size());
                partial.put(worker, frame);
            }
        }

        private static ByteString only(UnknownFieldSet message, int field) {
            return message.getField(field).getLengthDelimitedList().getFirst();
        }

        void hello(int worker) throws IOException {
            Said said = next();
            equal(worker, said.worker());
            equal(Frame.MessageCase.HELLO, said.frame().getMessageCase());
        }

        /** Reads until each of the workers has sent this message, whatever else they send. */
        Map<Integer, Frame> all(Frame.MessageCase message, Integer... workers) throws IOException {
            var found = new HashMap<Integer, Frame>();
            while (!found.keySet().containsAll(List.of(workers))) {
                Said said = next();
                if (said.frame() != null && said.frame().getMessageCase() == message) {
                    equal(false, found.containsKey(said.worker()));
                    found.put(said.worker(), said.frame());
                }
            }
            return found;
        }

        private void send(int worker, int kind, UnknownFieldSet.Builder message) throws IOException {
            var packet = UnknownFieldSet.newBuilder()
                    .addField(WORKER, number(worker))
                    .addField(kind, bytes(message.build().toByteString()));
            WebSocketTest.frame(
                    out, WebSocketTest.FINAL | WebSocketTest.BINARY, packet.build().toByteArray());
        }

        void invoke(int worker, String zone) throws IOException {
            var frame = Frame.newBuilder()
                    .setAssignment(AssignmentId.newBuilder().setSlot(worker).setEpoch(++epoch))
                    .setInvoke(Invoke.newBuilder()
                            .setOwner("total:" + epoch)
                            .setFn("total")
                            .setArgs("{\"zone\":\"" + zone + "\"}"))
                    .build()
                    .toByteString();
            for (int start = 0; start < frame.size(); start += PIECE) {
                int end = Math.min(start + PIECE, frame.size());
                var data = UnknownFieldSet.newBuilder().addField(1, bytes(frame.substring(start, end)));
                if (end < frame.size()) {
                    data.addField(2, number(1));
                }
                send(worker, DATA, data);
            }
        }

        void end(int worker, int cause, String reason) throws IOException {
            send(
                    worker,
                    END,
                    UnknownFieldSet.newBuilder()
                            .addField(1, number(cause))
                            .addField(2, bytes(ByteString.copyFromUtf8(reason))));
        }

        void close() throws IOException {
            WebSocketTest.close(out, 1000);
            closed();
        }

        /** Waits for the client to close the connection. */
        void closed() throws IOException {
            while (in.readUnsignedByte() != (WebSocketTest.FINAL | WebSocketTest.CLOSE)) {
                WebSocketTest.payload(in);
            }
        }
    }

    private interface Script {
        void run(Runtime runtime) throws Exception;
    }

    private interface Host {
        void run(WorkerProcess process) throws Exception;
    }

    private static void play(
            int workers, BiFunction<WorkflowContext, Traces.Order, Long> total, Host host, Script script)
            throws Exception {
        WebSocketTest.served(
                true,
                address -> {
                    try (var process = process(address, workers, total)) {
                        host.run(process);
                    }
                },
                (in, out) -> script.run(new Runtime(in, out)));
    }

    private static WorkerProcess process(
            URI address, int workers, BiFunction<WorkflowContext, Traces.Order, Long> total) {
        var app = Application.builder(Traces.DEFINITION);
        app.bind(Traces.PRICE).handle((_, _) -> 0L);
        app.bind(Traces.TOTAL).handle(total::apply);
        app.bind(Traces.NEED).handle((_, _) -> 0L);
        return WorkerProcess.create(app.build(), Traces.DEFINITION.buildArtifact(), address, workers);
    }

    private static void quietly(Tests.Body body) {
        try {
            body.run();
        } catch (Exception failed) {
            throw new IllegalStateException(failed);
        }
    }

    private static void together() throws Exception {
        // No handler gets past this before all three are here.
        var barrier = new CyclicBarrier(3);
        Set<Thread> threads = ConcurrentHashMap.newKeySet();
        play(
                3,
                (_, _) -> {
                    quietly(() -> barrier.await(10, TimeUnit.SECONDS));
                    threads.add(Thread.currentThread());
                    return 1L;
                },
                WorkerProcess::run,
                runtime -> {
                    for (int worker = 1; worker <= 3; worker++) {
                        runtime.hello(worker);
                    }
                    for (int round = 0; round < 2; round++) {
                        for (int worker = 1; worker <= 3; worker++) {
                            runtime.invoke(worker, "West");
                        }
                        runtime.all(Frame.MessageCase.FINISH, 1, 2, 3);
                    }
                    runtime.close();
                });
        equal(3, threads.size());
        equal(true, threads.stream().noneMatch(Thread::isVirtual));
    }

    private static void pieces() throws Exception {
        var lengths = new ArrayList<Integer>();
        play(
                1,
                (_, order) -> {
                    lengths.add(order.zone().length());
                    return 1L;
                },
                WorkerProcess::run,
                runtime -> {
                    runtime.hello(1);
                    runtime.invoke(1, "x".repeat(3 * PIECE));
                    runtime.all(Frame.MessageCase.FINISH, 1);
                    runtime.close();
                });
        equal(List.of(3 * PIECE), lengths);
    }

    private static void replaced() throws Exception {
        play(1, (_, _) -> 1L, WorkerProcess::run, runtime -> {
            runtime.hello(1);
            runtime.end(1, FAILED, "for a test");
            runtime.hello(2);
            runtime.invoke(2, "West");
            runtime.all(Frame.MessageCase.FINISH, 2);
            runtime.close();
        });
    }

    private static void hopeless() throws Exception {
        play(
                1,
                (_, _) -> 1L,
                process -> fails(IllegalStateException.class, "3 workers failed one after the other", process::run),
                runtime -> {
                    for (int worker = 1; worker <= 3; worker++) {
                        runtime.hello(worker);
                        runtime.end(worker, FAILED, "for a test");
                    }
                    runtime.closed();
                });
    }

    private static void refused() throws Exception {
        var started = new CountDownLatch(1);
        var refused = new CountDownLatch(1);
        play(
                2,
                (_, _) -> {
                    started.countDown();
                    quietly(refused::await);
                    return 1L;
                },
                process -> fails(IOException.class, "refused the worker: other code", process::run),
                runtime -> {
                    runtime.hello(1);
                    runtime.hello(2);
                    runtime.invoke(1, "West");
                    started.await();
                    runtime.end(2, REFUSED, "other code");
                    // The first one asks for leave during its job.
                    runtime.all(Frame.MessageCase.LEAVE, 1);
                    refused.countDown();
                    runtime.all(Frame.MessageCase.FINISH, 1);
                    runtime.end(1, LEFT, "");
                    runtime.closed();
                });
    }

    private static void stopped() throws Exception {
        var started = new CountDownLatch(1);
        var leaving = new CountDownLatch(1);
        play(
                2,
                (_, _) -> {
                    started.countDown();
                    quietly(leaving::await);
                    return 1L;
                },
                process -> {
                    Thread.ofVirtual().start(() -> {
                        quietly(started::await);
                        process.stop();
                        process.stop();
                    });
                    process.run();
                },
                runtime -> {
                    runtime.hello(1);
                    runtime.hello(2);
                    runtime.invoke(1, "West");
                    runtime.all(Frame.MessageCase.LEAVE, 1, 2);
                    runtime.end(2, LEFT, "");
                    leaving.countDown();
                    runtime.all(Frame.MessageCase.FINISH, 1);
                    runtime.end(1, LEFT, "");
                    runtime.closed();
                });
    }

    private static void lost() throws Exception {
        var started = new CountDownLatch(1);
        var finished = new CountDownLatch(1);
        play(
                1,
                (_, _) -> {
                    started.countDown();
                    quietly(() -> Thread.sleep(300));
                    finished.countDown();
                    return 1L;
                },
                process -> {
                    fails(IOException.class, "the connection was lost", process::run);
                    equal(0L, finished.getCount());
                },
                runtime -> {
                    runtime.hello(1);
                    runtime.invoke(1, "West");
                    started.await();
                });
    }

    private static void stuck() throws Exception {
        var started = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        play(
                1,
                (_, _) -> {
                    started.countDown();
                    while (release.getCount() > 0) {
                        try {
                            release.await();
                        } catch (InterruptedException ignored) {
                            // This is what the test is about.
                        }
                    }
                    return 1L;
                },
                process -> {
                    Thread.ofVirtual().start(() -> {
                        quietly(started::await);
                        process.close();
                    });
                    process.run();
                    release.countDown();
                },
                runtime -> {
                    runtime.hello(1);
                    runtime.invoke(1, "West");
                    runtime.closed();
                });
    }

    private static void own() throws Exception {
        var running = new WorkerProcess[1];
        play(
                1,
                (_, _) -> {
                    running[0].close();
                    return 1L;
                },
                process -> {
                    running[0] = process;
                    process.run();
                },
                runtime -> {
                    runtime.hello(1);
                    runtime.invoke(1, "West");
                    runtime.closed();
                });
    }

    private static void hook() {
        var adapter = new ModelAdapter() {
            @Override
            public String version() {
                return "local-1";
            }

            @Override
            public long maxTokens() {
                return 512;
            }

            @Override
            public void start() {
                throw new IllegalStateException("no credentials");
            }

            @Override
            public Measured<ModelReply> reply(ModelRequest request) {
                throw new AssertionError("nobody asks");
            }
        };
        var model = Model.builder("desk", adapter).build();
        var definition = ApplicationDefinition.of("hook", model, Traces.TOTAL);
        var app = Application.builder(definition);
        app.bind(Traces.PRICE).handle((_, _) -> 0L);
        app.bind(Traces.TOTAL).handle((_, _) -> 0L);
        app.bind(model).adapter(adapter);
        // Nothing listens there, so an attempt to connect would fail in another way.
        var process = WorkerProcess.create(
                app.build(), definition.buildArtifact(), URI.create("ws://127.0.0.1:1/connect"));
        fails(IllegalStateException.class, "could not start model desk", process::run);
    }
}
