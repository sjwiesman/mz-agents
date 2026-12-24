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
import com.materialize.workflows.internal.host.Declare;
import com.materialize.workflows.internal.host.Idle;
import com.materialize.workflows.internal.host.Input;
import com.materialize.workflows.internal.host.Output;
import com.materialize.workflows.internal.host.Pause;
import com.materialize.workflows.internal.host.PolicyResult;
import com.materialize.workflows.internal.host.ProviderResult;
import com.materialize.workflows.internal.host.Read;
import com.materialize.workflows.internal.host.Rejected;
import com.materialize.workflows.internal.host.Resume;
import com.materialize.workflows.internal.host.Run;
import com.materialize.workflows.internal.host.RunPolicy;
import com.materialize.workflows.internal.host.RunProvider;
import com.materialize.workflows.internal.host.Unwind;
import com.materialize.workflows.internal.host.Unwound;
import com.materialize.workflows.internal.host.Wait;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import mz_workflows_contracts.RulesOuterClass;
import shipping.Shipping;
import shipping.Shipping.Order;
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

    private static final String ORDER = "{\"boxes\":3,\"id\":\"A\",\"zone\":\"West\"}";
    private static final Input BOOK = Input.newBuilder()
            .setDeclare(Declare.newBuilder().setToken(1).setAction("book").setTarget(ORDER))
            .build();
    private static final Input RULES = Input.newBuilder()
            .setPolicyResult(PolicyResult.newBuilder()
                    .setToken(2)
                    .setRules(RulesOuterClass.Rules.newBuilder()
                            .addRules(RulesOuterClass.Rule.newBuilder()
                                    .setTake(RulesOuterClass.Take.newBuilder()
                                            .setPool("trucks")
                                            .setKey("all")
                                            .setUnits(RulesOuterClass.Amount.newBuilder().setConstant(3))))
                            .build()
                            .toByteString()))
            .build();
    private static final Input WAIT =
            Input.newBuilder().setWait(Wait.newBuilder().setToken(1).addHandles(7)).build();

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
        tests.test("a commit runs its policy and awaits the receipt", SessionTest::receipt);
        tests.test("a refusal has a fallback and an unknown outcome pauses", SessionTest::failures);
        tests.test("a missing receipt unwinds the workflow", SessionTest::pending);
        tests.test("an invented unknown outcome is a failure", SessionTest::invented);
        tests.test("a policy that fails or is rejected ends the session", SessionTest::policies);
        tests.test("each end of an action handler has its own event", SessionTest::events);
        tests.test("a timeout interrupts the handler", SessionTest::timeout);
        tests.test("a cancellation interrupts the handler and reports nothing", SessionTest::abandoned);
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
        var app = app(
                (ctx, zone) -> {
                    fails(IllegalStateException.class, "CODE_NOT_GRANTED", () -> ctx.read(RATES, zone));
                    return 7L;
                },
                (ctx, order) -> ctx.call(PRICE, order.zone()));
        inside().on(LOOK, rejected(2, Rejected.Code.CODE_NOT_GRANTED))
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

    /** The shipping workflow with another carrier. Its price is 12. */
    private static Application shipping(
            Policy<Order> policy, ActionHandler<Order, String> apply, ActionHandler<Order, String> lookup) {
        var app = Application.builder(Shipping.DEFINITION);
        app.bind(Shipping.QUOTE).handle((_, _) -> 12L);
        app.bind(Shipping.SHIP).handle((ctx, order) -> {
            var booking = ctx.commit(Shipping.BOOK, order);
            try {
                return booking.await();
            } catch (EffectRefusedException refused) {
                return refused.getMessage();
            }
        });
        app.bind(Shipping.BOOK).rules(policy).apply(apply).lookup(lookup);
        return app.build();
    }

    /** An application whose handlers must not run, because only a provider assignment may run them. */
    private static Application unbooked(Policy<Order> policy) {
        ActionHandler<Order, String> never = (_, _) -> {
            throw new AssertionError("a workflow never calls the service");
        };
        return shipping(policy, never, never);
    }

    private static List<Rule> trucks(Order order) {
        return List.of(Shipping.TRUCKS.take("all", order.boxes()));
    }

    /** A job whose workflow has declared the booking, up to its policy. */
    private static Script declared() {
        var policy = RunPolicy.newBuilder().setToken(2).setName("book").setPayload(ORDER);
        return new Script()
                .receive("invoke", start(1, "ship", "{\"id\": \"A\", \"zone\": \"West\", \"boxes\": 3}"))
                .on(BOOK, Output.newBuilder().setPolicy(policy).build());
    }

    /** A job whose workflow waits for the receipt. */
    private static Script waiting() {
        return declared()
                .on(RULES, answer(Resume.newBuilder().setHandle(7)))
                .on(WAIT, send(await(), "batch"));
    }

    private static void receipt() throws Exception {
        var script = waiting()
                .receive("values", answer(Resume.newBuilder().addResults("\"truck-A\"")))
                .on(complete(1, "\"truck-A\""), send(IDLE, "end", "finish"))
                .on(CANCEL, CLOSED);
        script.run(unbooked(SessionTest::trucks));
        equal(List.of("hello", "batch", "end", "finish"), script.sent);
    }

    private static void failures() throws Exception {
        waiting()
                .receive("values", answer(Resume.newBuilder().setRefusal("no room")))
                .on(complete(1, "\"no room\""), IDLE)
                .on(CANCEL, CLOSED)
                .run(unbooked(SessionTest::trucks));
        waiting()
                .receive("values", answer(Resume.newBuilder().setUnknown("timed out")))
                .on(pause(1), IDLE)
                .on(CANCEL, CLOSED)
                .run(unbooked(SessionTest::trucks));
    }

    private static void pending() throws Exception {
        waiting()
                .receive("values", unwind(1))
                .on(unwound(1), IDLE)
                .on(CANCEL, CLOSED)
                .run(unbooked(SessionTest::trucks));
    }

    private static void invented() {
        var app = app(
                (_, _) -> {
                    throw new EffectUnknownException("nothing was asked");
                },
                (ctx, order) -> ctx.call(PRICE, order.zone()));
        var script = inside().on(pause(2), rejected(2, Rejected.Code.CODE_UNEXPECTED_INPUT)).on(FAIL, CLOSED);
        fails(IllegalStateException.class, "price failed", () -> script.run(app));
        script.done();
    }

    private static void policies() {
        var broken = declared().on(FAIL, CLOSED);
        fails(IllegalStateException.class, "the policy of action book failed", () -> broken.run(unbooked(_ -> {
            throw new IllegalArgumentException("secret");
        })));
        broken.done();

        // The core still waits for rules here, so the workflow must not go on.
        var invalid = declared().on(RULES, rejected(2, Rejected.Code.CODE_INVALID_INPUT)).on(FAIL, CLOSED);
        fails(
                IllegalStateException.class,
                "the policy of action book failed",
                () -> invalid.run(unbooked(SessionTest::trucks)));
        invalid.done();
    }

    /** One provider assignment, which must report this event. */
    private static void provides(
            RunProvider.Kind kind,
            long timeoutMillis,
            ActionHandler<Order, String> handler,
            ProviderResult.Builder event)
            throws IOException {
        ActionHandler<Order, String> other = (_, _) -> {
            throw new AssertionError("the wrong handler ran");
        };
        boolean apply = kind == RunProvider.Kind.APPLY;
        var result = Input.newBuilder().setProviderResult(event.setToken(1)).build();
        var script = new Script()
                .receive("act", provider(kind, timeoutMillis))
                .on(result, send(IDLE, "outcome"))
                .on(CANCEL, CLOSED);
        script.run(shipping(SessionTest::trucks, apply ? handler : other, apply ? other : handler));
        // A provider assignment ends with its outcome.
        equal(List.of("hello", "outcome"), script.sent);
    }

    private static void events() throws Exception {
        var session = Thread.currentThread();
        ActionHandler<Order, String> books = (request, order) -> {
            equal(new ActionContext("op-1", "ship:A", "A"), request);
            equal(new Order("A", "West", 3), order);
            // Worker.close uses this so that a handler can close its own worker.
            equal(session, Session.SERVED.get());
            return "truck-A";
        };
        for (var kind : List.of(RunProvider.Kind.APPLY, RunProvider.Kind.LOOKUP)) {
            provides(kind, 10_000, books, ProviderResult.newBuilder().setReturned("\"truck-A\""));
            provides(kind, 10_000, (_, _) -> {
                throw new EffectRefusedException("no room");
            }, ProviderResult.newBuilder().setRefusal("no room"));
            provides(kind, 10_000, (_, _) -> {
                throw new EffectUnknownException("not listed yet");
            }, ProviderResult.newBuilder().setUnknown("not listed yet"));
            provides(kind, 10_000, (_, _) -> {
                throw new IOException("secret");
            }, ProviderResult.newBuilder().setFailed(true));
            provides(kind, 10_000, (_, _) -> null, ProviderResult.newBuilder().setInvalid(true));
        }
    }

    private static void timeout() throws Exception {
        var interrupted = new AtomicBoolean();
        provides(
                RunProvider.Kind.APPLY,
                200,
                (_, _) -> sleep(interrupted),
                ProviderResult.newBuilder().setTimedOut(true));
        // The session waits for the handler before it returns.
        equal(true, interrupted.get());
    }

    private static void abandoned() throws Exception {
        var session = Thread.currentThread();
        var cancelled = new AtomicBoolean();
        var interrupted = new AtomicBoolean();
        var app = shipping(SessionTest::trucks, (_, _) -> {
            // What Worker.close does on another thread.
            cancelled.set(true);
            session.interrupt();
            return sleep(interrupted);
        }, (_, _) -> "");
        var script = new Script().receive("act", provider(RunProvider.Kind.APPLY, 10_000)).on(CANCEL, CLOSED);
        new Session(app, script, script, cancelled::get).run();
        script.done();
        equal(List.of("hello"), script.sent);
        equal(true, interrupted.get());
    }

    /** Waits far longer than any test, and records the interrupt. */
    private static String sleep(AtomicBoolean interrupted) {
        try {
            Thread.sleep(Duration.ofMinutes(1));
        } catch (InterruptedException stop) {
            interrupted.set(true);
        }
        return "too late";
    }

    private static Output provider(RunProvider.Kind kind, long timeoutMillis) {
        return Output.newBuilder()
                .setProvider(RunProvider.newBuilder()
                        .setToken(1)
                        .setKind(kind)
                        .setName("book")
                        .setTimeoutMs(timeoutMillis)
                        .setTarget(ORDER)
                        .setOperation("op-1")
                        .setOwner("ship:A")
                        .setKey("A"))
                .build();
    }

    private static Output answer(Resume.Builder resume) {
        return Output.newBuilder().setResume(resume.setToken(1)).build();
    }

    private static Output rejected(long token, Rejected.Code code) {
        return Output.newBuilder()
                .setRejected(Rejected.newBuilder().setToken(token).setCode(code))
                .build();
    }

    private static Input pause(long token) {
        return Input.newBuilder().setPause(Pause.newBuilder().setToken(token)).build();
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
