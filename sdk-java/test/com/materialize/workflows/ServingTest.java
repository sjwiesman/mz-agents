package com.materialize.workflows;

import static com.materialize.workflows.Tests.equal;
import static com.materialize.workflows.Tests.fails;

import com.google.protobuf.ByteString;
import com.google.protobuf.UnknownFieldSet;
import com.materialize.workflows.internal.Core;
import com.materialize.workflows.internal.NativeCore;
import com.materialize.workflows.internal.Transport;
import com.materialize.workflows.internal.host.AwaitReply;
import com.materialize.workflows.internal.host.Closed;
import com.materialize.workflows.internal.host.Idle;
import com.materialize.workflows.internal.host.Input;
import com.materialize.workflows.internal.host.Output;
import com.materialize.workflows.internal.host.Run;
import com.materialize.workflows.internal.host.Unwind;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import shipping.ShippingApp;
import traces.Traces;

/** The call budget, a worker on a scripted connection, and the commands. */
final class ServingTest {
    private static final byte[] INVALID = {(byte) 0xff};
    private static final Callable<Application> UNUSED = () -> {
        throw new AssertionError("this command binds no code");
    };

    /** The fields of {@code mz_workflows_contracts.protocol.Frame} that these tests use. */
    private static final int HELLO = 3;

    private static final int INVOKE = 4;
    private static final int BATCH = 5;
    private static final int VALUES = 6;
    private static final int FINISH = 7;
    private static final int FOUND = 8;
    private static final int ASSIGNMENT = 14;

    private ServingTest() {}

    static void register(Tests tests) {
        tests.test("a call budget is from 0 to 1024", ServingTest::range);
        tests.test("only an assignment has a call budget", ServingTest::assignments);
        tests.test("other code has another digest", ServingTest::digests);
        tests.test("a command line explains a mistake", ServingTest::usage);
        if (System.getProperty(NativeCore.LIBRARY) != null) {
            tests.test("a worker runs a job on a scripted connection", ServingTest::scripted);
            tests.test("a worker names its code", ServingTest::identified);
            tests.test("a budget of zero leaves a nested call to the runtime", ServingTest::deferred);
            tests.test("closing a worker interrupts and closes its connection", ServingTest::interrupted);
            tests.test("a worker that cannot start leaves its connection alone", ServingTest::unopened);
            tests.test("build writes the artifact and binds no code", ServingTest::build);
            tests.test("serve binds the code of its own definition", ServingTest::serve);
        }
    }

    private static void range() {
        var app = Traces.application();
        var endpoint = URI.create("ws://127.0.0.1:1/connect");
        for (int valid : new int[] {0, 1024}) {
            WorkerProcess.create(app, INVALID, endpoint, 1, valid).close();
        }
        for (int invalid : new int[] {-1, 1025}) {
            fails(
                    IllegalArgumentException.class,
                    "from 0 to 1024",
                    () -> WorkerProcess.create(app, INVALID, endpoint, 1, invalid));
        }
    }

    /** Runs total up to its nested call. The reply to that call must not carry a budget. */
    private static void assignments() throws Exception {
        var inputs = new ArrayList<Input>();
        var idle = Output.newBuilder().setIdle(Idle.getDefaultInstance()).build();
        var run = Run.newBuilder().setToken(1).setFn("total").setArgs("{\"zone\":\"West\"}");
        var outputs = new ArrayDeque<>(List.of(
                Output.newBuilder().setRun(run).build(),
                Output.newBuilder().setAwaitReply(AwaitReply.getDefaultInstance()).build(),
                Output.newBuilder().setUnwind(Unwind.newBuilder().setToken(1)).build(),
                idle,
                Output.newBuilder()
                        .setClosed(Closed.newBuilder().setCode(Closed.Code.CODE_CANCELLED))
                        .build()));
        var core = new Core() {
            @Override
            public Output opened() {
                return idle;
            }

            @Override
            public Output step(Input input) {
                inputs.add(input);
                return outputs.remove();
            }

            @Override
            public void close() {}
        };
        var incoming = new ArrayDeque<>(List.of(ByteString.copyFromUtf8("invoke"), ByteString.copyFromUtf8("reply")));
        var transport = new Transport() {
            @Override
            public void send(ByteString message) {}

            @Override
            public ByteString receive() {
                return incoming.poll();
            }

            @Override
            public void close() {}
        };
        new Session(Traces.application(), core, transport, () -> false, 7).run();
        equal(5, inputs.size());
        equal("invoke", inputs.getFirst().getFrame().toStringUtf8());
        equal(7, inputs.getFirst().getCallBudget());
        equal("reply", inputs.get(2).getFrame().toStringUtf8());
        for (Input later : inputs.subList(1, inputs.size())) {
            equal(false, later.hasCallBudget());
        }
    }

    /** A runtime that has all its messages ready and closes the connection after the last one. */
    private static final class Script implements Connection {
        final List<UnknownFieldSet> sent = new ArrayList<>();
        final Deque<byte[]> incoming;
        int closes;

        Script(byte[]... incoming) {
            this.incoming = new ArrayDeque<>(List.of(incoming));
        }

        @Override
        public void send(byte[] message) throws IOException {
            sent.add(UnknownFieldSet.parseFrom(message));
        }

        @Override
        public byte[] receive() {
            return incoming.poll();
        }

        @Override
        public void close() {
            closes++;
        }

        /** Checks which messages the worker sent, by their field in the frame. */
        void sent(Integer... fields) {
            var actual = sent.stream()
                    .map(frame -> frame.asMap().keySet().stream()
                            .filter(field -> field != ASSIGNMENT)
                            .findFirst()
                            .orElseThrow())
                    .toList();
            equal(List.of(fields), actual);
        }
    }

    private static void digests() {
        String shipping = CodeDigest.of(ShippingApp.application(new BindingTest.Script()).callbacks());
        equal(32, shipping.length());
        // It is about the classes, so another instance is the same.
        equal(shipping, CodeDigest.of(ShippingApp.application(new BindingTest.Script()).callbacks()));
        equal(false, shipping.equals(CodeDigest.of(Traces.application().callbacks())));
    }

    private static void identified() throws Exception {
        String digest = CodeDigest.of(Traces.application().callbacks());
        for (var named : Map.of("", "", "9c2e", "9c2e", "default", digest).entrySet()) {
            var script = new Script();
            var worker = Worker.over(Traces.application(), Traces.DEFINITION.buildArtifact(), script);
            if (!named.getKey().equals("default")) {
                worker.identifiedBy(named.getKey());
            }
            worker.run();
            script.sent(HELLO);
            var hello = UnknownFieldSet.parseFrom(
                    script.sent.getFirst().getField(HELLO).getLengthDelimitedList().getFirst());
            equal("java", hello.getField(3).getLengthDelimitedList().getFirst().toStringUtf8());
            var code = hello.getField(4).getLengthDelimitedList();
            equal(named.getValue(), code.isEmpty() ? "" : code.getFirst().toStringUtf8());
        }
    }

    private static UnknownFieldSet.Field number(long value) {
        return UnknownFieldSet.Field.newBuilder().addVarint(value).build();
    }

    private static UnknownFieldSet.Field text(String value) {
        return UnknownFieldSet.Field.newBuilder()
                .addLengthDelimited(ByteString.copyFromUtf8(value))
                .build();
    }

    private static UnknownFieldSet.Field message(UnknownFieldSet.Builder value) {
        return UnknownFieldSet.Field.newBuilder()
                .addLengthDelimited(value.build().toByteString())
                .build();
    }

    private static byte[] frame(int field, UnknownFieldSet.Builder message) {
        var assignment = UnknownFieldSet.newBuilder().addField(1, number(1)).addField(2, number(10));
        return UnknownFieldSet.newBuilder()
                .addField(field, message(message))
                .addField(ASSIGNMENT, message(assignment))
                .build()
                .toByteArray();
    }

    private static byte[] invoke() {
        return frame(
                INVOKE,
                UnknownFieldSet.newBuilder()
                        .addField(1, text("total:A"))
                        .addField(2, text("total"))
                        .addField(3, text("{\"zone\":\"West\"}")));
    }

    /** The nested call has no stored answer. */
    private static byte[] miss() {
        var reference = UnknownFieldSet.newBuilder().addField(2, text("1"));
        return frame(FOUND, UnknownFieldSet.newBuilder().addField(3, message(reference)));
    }

    private static void scripted() throws Exception {
        var values = UnknownFieldSet.newBuilder().addField(1, number(1)).addField(2, text("{\"price\":4}"));
        var script = new Script(invoke(), miss(), frame(VALUES, values));
        try (var worker = Worker.over(Traces.application(), Traces.DEFINITION.buildArtifact(), script)) {
            worker.run();
        }
        script.sent(HELLO, BATCH, BATCH, BATCH, FINISH);
        equal(1, script.closes);
    }

    private static void deferred() throws Exception {
        var script = new Script(invoke(), miss());
        try (var worker = Worker.over(Traces.application(), Traces.DEFINITION.buildArtifact(), script, 0)) {
            worker.run();
        }
        // The price never runs, so nothing fetches the rate.
        script.sent(HELLO, BATCH, BATCH, FINISH);
    }

    private static void interrupted() throws Exception {
        var waiting = new CountDownLatch(1);
        var closed = new CountDownLatch(1);
        var connection = new Connection() {
            @Override
            public void send(byte[] message) {}

            @Override
            public byte[] receive() throws InterruptedException {
                waiting.countDown();
                new CountDownLatch(1).await();
                return null;
            }

            @Override
            public void close() {
                closed.countDown();
            }
        };
        var worker = Worker.over(Traces.application(), Traces.DEFINITION.buildArtifact(), connection);
        var closer = Thread.ofVirtual().start(() -> {
            try {
                waiting.await();
                worker.close();
            } catch (InterruptedException never) {
                Thread.currentThread().interrupt();
            }
        });
        worker.run();
        closer.join();
        equal(0L, closed.getCount());
    }

    private static void unopened() {
        var script = new Script();
        var worker = Worker.over(Traces.application(), INVALID, script);
        fails(IllegalStateException.class, "CODE_INVALID_ARTIFACT", worker::run);
        script.sent();
        equal(0, script.closes);
    }

    private static void usage() {
        mistake("usage:");
        mistake("usage:", "deploy");
        mistake("build needs --out", "build");
        mistake("--out needs a value", "build", "--out");
        mistake("no option --connect", "build", "--connect", "ws://localhost/");
        mistake("given twice", "build", "--out", "a", "--out", "b");
        mistake("starts with ws://", "serve", "--connect", "http://localhost/");
        mistake("starts with ws://", "serve", "--connect", "not an address");
        mistake("from 0 to 1024", "serve", "--call-budget", "1025");
        mistake("from 0 to 1024", "serve", "--call-budget", "many");
        mistake("from 1 to 1024", "serve", "--workers", "0");
        mistake("from 1 to 1024", "serve", "--workers", "many");
    }

    private static void mistake(String message, String... args) {
        fails(
                CommandLine.UsageException.class,
                message,
                () -> CommandLine.execute(Traces.DEFINITION, UNUSED, System.out, args));
    }

    private static void build() throws Exception {
        Path path = Files.createTempFile("mz-workflows-", ".pb");
        try {
            var out = new ByteArrayOutputStream();
            CommandLine.execute(
                    Traces.DEFINITION,
                    UNUSED,
                    new PrintStream(out, true, StandardCharsets.UTF_8),
                    "build",
                    "--out",
                    path.toString());
            equal(
                    ByteString.copyFrom(Traces.DEFINITION.buildArtifact()),
                    ByteString.copyFrom(Files.readAllBytes(path)));
            equal(Traces.DEFINITION.fingerprint(), out.toString(StandardCharsets.UTF_8).strip());
        } finally {
            Files.deleteIfExists(path);
        }
    }

    private static void serve() {
        String[] args = {"serve", "--connect", "ws://127.0.0.1:1/connect", "--workers", "2", "--call-budget", "0"};
        fails(
                IOException.class,
                "the connection failed",
                () -> CommandLine.execute(Traces.DEFINITION, Traces::application, System.out, args));
        var other = ApplicationDefinition.of("other", Traces.TOTAL);
        fails(
                IllegalArgumentException.class,
                "bound to another definition",
                () -> CommandLine.execute(other, Traces::application, System.out, args));
    }
}
