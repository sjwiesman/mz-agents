package com.materialize.workflows;

import static com.materialize.workflows.Tests.equal;
import static com.materialize.workflows.Tests.fails;
import static traces.Traces.DEFINITION;
import static traces.Traces.PRICE;
import static traces.Traces.RATES;
import static traces.Traces.TOTAL;

import com.google.protobuf.ByteString;
import com.materialize.workflows.internal.Core;
import com.materialize.workflows.internal.Transport;
import com.materialize.workflows.internal.host.Abort;
import com.materialize.workflows.internal.host.AwaitReply;
import com.materialize.workflows.internal.host.Call;
import com.materialize.workflows.internal.host.Closed;
import com.materialize.workflows.internal.host.Complete;
import com.materialize.workflows.internal.host.Idle;
import com.materialize.workflows.internal.host.Input;
import com.materialize.workflows.internal.host.Output;
import com.materialize.workflows.internal.host.Read;
import com.materialize.workflows.internal.host.Rejected;
import com.materialize.workflows.internal.host.Resume;
import com.materialize.workflows.internal.host.Run;
import com.materialize.workflows.internal.host.Unwind;
import com.materialize.workflows.internal.host.Unwound;
import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import traces.Traces;

/**
 * What the host does for each transfer of control. The core and the connection are scripts, so a test
 * lists every input that the core must get and every frame that must leave, in order.
 */
final class SessionTest {
    private static final Output IDLE = Output.newBuilder().setIdle(Idle.getDefaultInstance()).build();
    private static final Output CLOSED = Output.newBuilder()
            .setClosed(Closed.newBuilder().setCode(Closed.Code.CODE_CANCELLED))
            .build();
    private static final Input ASK =
            Input.newBuilder().setCall(Call.newBuilder().setToken(1).setFn("price").setArgs("[\"West\"]")).build();
    private static final Input LOOK = Input.newBuilder()
            .setRead(Read.newBuilder().setToken(2).setSource("app.rates").setKey("West"))
            .build();
    private static final Input CANCEL = abort(Abort.Reason.REASON_CANCELLED);
    private static final Input FAIL = abort(Abort.Reason.REASON_HOST_FAILED);

    private SessionTest() {}

    static void register(Tests tests) {
        tests.test("a nested call and its repeat", SessionTest::nested);
        tests.test("a missing row", SessionTest::missing);
        tests.test("a suspension unwinds every callback, whatever it catches", SessionTest::suspension);
        tests.test("a failure reaches the core before the caller unwinds", SessionTest::failure);
        tests.test("a refused operation can be caught", SessionTest::refused);
        tests.test("a cancellation stops a callback at its next operation", SessionTest::cancelled);
        tests.test("a connection lost during a job is an error", SessionTest::lost);
        tests.test("the last frame of a closed session is sent", SessionTest::closed);
        tests.test("a context checks its thread and its definitions", SessionTest::misuse);
    }

    /** The two scripts, which check themselves against what the session does. */
    private static final class Script implements Core, Transport {
        private record Step(Input input, Output output) {}

        final List<String> sent = new ArrayList<>();
        private final Deque<Step> steps = new ArrayDeque<>();
        private final Deque<Object> incoming = new ArrayDeque<>();
        private final Output opened = SessionTest.send(IDLE, "hello");

        Script on(Input input, Output output) {
            steps.add(new Step(input, output));
            return this;
        }

        /** A frame arrives, and the core gets it. */
        Script receive(String frame, Output output) {
            incoming.add(ByteString.copyFromUtf8(frame));
            return on(Input.newBuilder().setFrame(ByteString.copyFromUtf8(frame)).build(), output);
        }

        Script lose(IOException problem) {
            incoming.add(problem);
            return this;
        }

        void run(Application app) throws IOException {
            new Session(app, this, this, () -> false).run();
            done();
        }

        void done() {
            equal(0, steps.size());
        }

        @Override
        public Output opened() {
            return opened;
        }

        @Override
        public Output step(Input input) {
            if (steps.isEmpty()) {
                throw new AssertionError("no step expected, but got " + input);
            }
            Step next = steps.remove();
            equal(next.input(), input);
            return next.output();
        }

        @Override
        public void send(ByteString message) {
            sent.add(message.toStringUtf8());
        }

        /** The peer closes the connection normally at the end of the script. */
        @Override
        public ByteString receive() throws IOException {
            return switch (incoming.poll()) {
                case null -> null;
                case IOException problem -> throw problem;
                case Object frame -> (ByteString) frame;
            };
        }

        @Override
        public void close() {}
    }

    private static Application app(WorkflowHandler<String, Long> price, WorkflowHandler<Traces.Order, Long> total) {
        var app = Application.builder(DEFINITION);
        app.bind(PRICE).handle(price);
        app.bind(TOTAL).handle(total);
        return app.build();
    }

    /** A job that has reached the first operation of price. */
    private static Script inside() {
        return new Script()
                .receive("invoke", start(1, "total", "{\"zone\": \"West\"}"))
                .on(ASK, send(await(), "lookup"))
                .receive("found", start(2, "price", "[\"West\"]"));
    }

    private static void nested() throws Exception {
        var script = inside()
                .on(LOOK, send(await(), "fetch"))
                .receive("values", resume(2, "{\"price\": 4}"))
                .on(complete(2, "4"), resume(1, "4"))
                .on(ASK, resume(1, "4"))
                .on(complete(1, "8"), send(IDLE, "batch", "finish"))
                .on(CANCEL, CLOSED);
        script.run(Traces.application());
        equal(List.of("hello", "lookup", "fetch", "batch", "finish"), script.sent);
    }

    private static void missing() throws Exception {
        inside().on(LOOK, resume(2, null))
                .on(complete(2, "0"), resume(1, "0"))
                .on(ASK, resume(1, "0"))
                .on(complete(1, "0"), IDLE)
                .on(CANCEL, CLOSED)
                .run(Traces.application());
    }

    private static void suspension() throws Exception {
        var cleaned = new ArrayList<String>();
        var app = app(
                (ctx, zone) -> {
                    try {
                        return ctx.read(RATES, zone).orElseThrow().price();
                    } catch (Throwable any) {
                        // No operation reaches the core any more, and the result does not count.
                        try {
                            ctx.read(RATES, zone);
                        } catch (Error again) {
                            cleaned.add("price");
                        }
                        return -1L;
                    }
                },
                (ctx, order) -> {
                    try {
                        return ctx.call(PRICE, order.zone());
                    } catch (Exception never) {
                        return -1L;
                    } finally {
                        cleaned.add("total");
                    }
                });
        inside().on(LOOK, unwind(2))
                .on(unwound(2), unwind(1))
                .on(unwound(1), IDLE)
                .on(CANCEL, CLOSED)
                .run(app);
        equal(List.of("price", "total"), cleaned);
    }

    private static void failure() {
        var script = inside();
        var app = app(
                (_, _) -> {
                    throw new IllegalArgumentException("secret");
                },
                (ctx, order) -> {
                    try {
                        return ctx.call(PRICE, order.zone());
                    } finally {
                        // The core has had its last input, so this must not reach it.
                        script.done();
                        ctx.call(PRICE, order.zone());
                    }
                });
        script.on(FAIL, send(CLOSED, "failure"));
        try {
            script.run(app);
        } catch (Exception problem) {
            equal("price failed", problem.getMessage());
            equal("secret", problem.getCause().getMessage());
            equal(List.of("hello", "lookup", "failure"), script.sent);
            return;
        }
        throw new AssertionError("the session has to fail");
    }

    private static void refused() throws Exception {
        var rejected = Output.newBuilder()
                .setRejected(Rejected.newBuilder().setToken(2).setCode(Rejected.Code.CODE_NOT_GRANTED))
                .build();
        var app = app(
                (ctx, zone) -> {
                    fails(IllegalStateException.class, "CODE_NOT_GRANTED", () -> ctx.read(RATES, zone));
                    return 7L;
                },
                (ctx, order) -> ctx.call(PRICE, order.zone()));
        inside().on(LOOK, rejected)
                .on(complete(2, "7"), resume(1, "7"))
                .on(complete(1, "7"), IDLE)
                .on(CANCEL, CLOSED)
                .run(app);
    }

    private static void cancelled() throws Exception {
        var cancelled = new boolean[1];
        var app = app(
                (ctx, zone) -> {
                    cancelled[0] = true;
                    return ctx.read(RATES, zone).orElseThrow().price();
                },
                (ctx, order) -> ctx.call(PRICE, order.zone()));
        var script = inside().on(CANCEL, CLOSED);
        new Session(app, script, script, () -> cancelled[0]).run();
        script.done();
        equal(List.of("hello", "lookup"), script.sent);
    }

    private static void lost() {
        var app = Traces.application();
        var broken = inside().on(LOOK, await()).on(CANCEL, CLOSED).lose(new IOException("reset"));
        fails(IOException.class, "reset", () -> broken.run(app));
        broken.done();
        // A normal close is an error too while a job is open.
        var early = inside().on(LOOK, await()).on(CANCEL, CLOSED);
        fails(IOException.class, "during a job", () -> early.run(app));
        early.done();
    }

    private static void closed() {
        var ended = Output.newBuilder()
                .setClosed(Closed.newBuilder().setCode(Closed.Code.CODE_UNSUPPORTED_JOB))
                .build();
        var script = new Script().receive("deliver", send(ended, "failure"));
        fails(IllegalStateException.class, "CODE_UNSUPPORTED_JOB", () -> script.run(Traces.application()));
        script.done();
        equal(List.of("hello", "failure"), script.sent);
    }

    private static void misuse() throws Exception {
        var twin = View.of("app.rates", Traces.Rate.class, "zone");
        var app = app(
                (ctx, zone) -> {
                    fails(IllegalArgumentException.class, "is not part of it", () -> ctx.read(twin, zone));
                    fails(IllegalArgumentException.class, "valid Unicode", () -> ctx.read(RATES, "\ud800"));
                    var found = new AtomicReference<Throwable>();
                    try {
                        Thread.ofVirtual()
                                .start(() -> {
                                    try {
                                        ctx.read(RATES, zone);
                                    } catch (Throwable problem) {
                                        found.set(problem);
                                    }
                                })
                                .join();
                    } catch (InterruptedException interrupted) {
                        throw new AssertionError(interrupted);
                    }
                    equal(IllegalStateException.class, found.get().getClass());
                    return 1L;
                },
                (ctx, order) -> ctx.call(PRICE, order.zone()));
        inside().on(complete(2, "1"), resume(1, "1"))
                .on(complete(1, "1"), IDLE)
                .on(CANCEL, CLOSED)
                .run(app);
    }

    private static Output send(Output output, String... frames) {
        var builder = output.toBuilder();
        for (String frame : frames) {
            builder.addFrames(ByteString.copyFromUtf8(frame));
        }
        return builder.build();
    }

    private static Output await() {
        return Output.newBuilder().setAwaitReply(AwaitReply.getDefaultInstance()).build();
    }

    private static Output start(long token, String fn, String args) {
        return Output.newBuilder().setRun(Run.newBuilder().setToken(token).setFn(fn).setArgs(args)).build();
    }

    /** A null value means that there is no row. */
    private static Output resume(long token, String value) {
        var resume = Resume.newBuilder().setToken(token);
        if (value != null) {
            resume.setValue(value);
        }
        return Output.newBuilder().setResume(resume).build();
    }

    private static Output unwind(long token) {
        return Output.newBuilder().setUnwind(Unwind.newBuilder().setToken(token)).build();
    }

    private static Input unwound(long token) {
        return Input.newBuilder().setUnwound(Unwound.newBuilder().setToken(token)).build();
    }

    private static Input complete(long token, String result) {
        return Input.newBuilder().setComplete(Complete.newBuilder().setToken(token).setResult(result)).build();
    }

    private static Input abort(Abort.Reason reason) {
        return Input.newBuilder().setAbort(Abort.newBuilder().setReason(reason)).build();
    }
}
