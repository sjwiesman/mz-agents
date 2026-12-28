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
import com.materialize.workflows.internal.host.Clock;
import com.materialize.workflows.internal.host.Closed;
import com.materialize.workflows.internal.host.Complete;
import com.materialize.workflows.internal.host.Decide;
import com.materialize.workflows.internal.host.Declare;
import com.materialize.workflows.internal.host.Idle;
import com.materialize.workflows.internal.host.Fail;
import com.materialize.workflows.internal.host.Input;
import com.materialize.workflows.internal.host.Inspect;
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
import com.materialize.workflows.internal.host.Sleep;
import com.materialize.workflows.internal.host.Unwind;
import com.materialize.workflows.internal.host.Unwound;
import com.materialize.workflows.internal.host.Wait;
import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Map;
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
        tests.test("a failure ends its call and the session goes on", SessionTest::failure);
        tests.test("a test gets the error itself, and cleanup cannot ask for more", SessionTest::rethrown);
        tests.test("a refused operation can be caught", SessionTest::refused);
        tests.test("a cancellation stops a callback at its next operation", SessionTest::cancelled);
        tests.test("a connection lost during a job is an error", SessionTest::lost);
        tests.test("the last frame of a closed session is sent", SessionTest::closed);
        tests.test("a context checks its thread and its definitions", SessionTest::misuse);
        tests.test("a commit runs its policy and awaits the receipt", SessionTest::receipt);
        tests.test("a refusal has a fallback and an unknown outcome pauses", SessionTest::failures);
        tests.test("a missing receipt unwinds the workflow", SessionTest::pending);
        tests.test("an invented unknown outcome is a failure", SessionTest::invented);
        tests.test("a policy that fails or is rejected ends its call", SessionTest::policies);
        tests.test("time comes from the assignment, and a later time unwinds", SessionTest::time);
        tests.test("a frozen call says so", SessionTest::freeze);
        tests.test("a grouped wait keeps the order of its list", SessionTest::grouped);
        tests.test("a handle works only in its invocation and on its thread", SessionTest::handles);
        tests.test("a grouped wait is refused or pauses as one", SessionTest::groupedFailures);
        tests.test("a decision ends with its proposal", SessionTest::decided);
        tests.test("a decision runs its policy on the original row", SessionTest::ruled);
        tests.test("a suspended decision proposes nothing", SessionTest::undecided);
        tests.test("a rejected proposal or policy ends the decision", SessionTest::undecidable);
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

        /** Continues with the steps of another script, which has no frames of its own. */
        Script then(Script rest) {
            steps.addAll(rest.steps);
            return this;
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
        app.bind(Traces.NEED).handle((_, _) -> 0L);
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
                        return ctx.read(RATES, zone).orElseWait().price();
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

    private static void failure() throws Exception {
        var app = app(
                (_, _) -> {
                    throw new IllegalArgumentException("secret");
                },
                (ctx, order) -> ctx.call(PRICE, order.zone()));
        // The message stays here.
        inside().on(raised(2, "IllegalArgumentException"), unwind(1))
                .on(unwound(1), IDLE)
                .on(CANCEL, CLOSED)
                .run(app);
    }

    private static Input raised(long token, String reason) {
        return Input.newBuilder()
                .setFail(Fail.newBuilder().setToken(token).setReason(reason))
                .build();
    }

    /** What a test in the same process sees. */
    private static void rethrown() {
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
            new Session(app, script, script, () -> false).rethrowing().run();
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
                    return ctx.read(RATES, zone).toOptional().orElseThrow().price();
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
                    failsElsewhere(() -> ctx.read(RATES, zone));
                    return 1L;
                },
                (ctx, order) -> ctx.call(PRICE, order.zone()));
        inside().on(complete(2, "1"), resume(1, "1"))
                .on(complete(1, "1"), IDLE)
                .on(CANCEL, CLOSED)
                .run(app);
    }

    /** Requires that another thread cannot do this. */
    private static void failsElsewhere(Tests.Body body) {
        var found = new AtomicReference<Throwable>();
        try {
            Thread.ofVirtual()
                    .start(() -> {
                        try {
                            fails(IllegalStateException.class, "only the thread that runs a handler", body);
                        } catch (Throwable problem) {
                            found.set(problem);
                        }
                    })
                    .join();
        } catch (InterruptedException interrupted) {
            throw new AssertionError(interrupted);
        }
        if (found.get() != null) {
            throw new AssertionError("the other thread was not stopped", found.get());
        }
    }

    /** Requires the signal for an invocation that has unwound or a session that is over. */
    private static void failsEnded(Tests.Body body) {
        try {
            body.run();
        } catch (Error ended) {
            equal("the invocation has ended", ended.getMessage());
            return;
        } catch (Exception other) {
            throw new AssertionError(other);
        }
        throw new AssertionError("the operation has to fail");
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

    private static void invented() throws Exception {
        var app = app(
                (_, _) -> {
                    throw new EffectUnknownException("nothing was asked");
                },
                (ctx, order) -> ctx.call(PRICE, order.zone()));
        inside().on(pause(2), rejected(2, Rejected.Code.CODE_UNEXPECTED_INPUT))
                .on(raised(2, "EffectUnknownException"), unwind(1))
                .on(unwound(1), IDLE)
                .on(CANCEL, CLOSED)
                .run(app);
    }

    private static void policies() throws Exception {
        declared().on(raised(2, "IllegalArgumentException"), unwind(1))
                .on(unwound(1), IDLE)
                .on(CANCEL, CLOSED)
                .run(unbooked(_ -> {
                    throw new IllegalArgumentException("secret");
                }));

        // The core still waits for rules here, so the workflow must not go on.
        declared().on(RULES, rejected(2, Rejected.Code.CODE_INVALID_INPUT))
                .on(raised(2, "Misuse"), unwind(1))
                .on(unwound(1), IDLE)
                .on(CANCEL, CLOSED)
                .run(unbooked(SessionTest::trucks));
    }

    /** A job of the total workflow with this code. */
    private static Script total(Script script) {
        return new Script().receive("invoke", start(1, "total", "{\"zone\": \"West\"}")).then(script);
    }

    private static void time() throws Exception {
        var app = app((_, _) -> 1L, (ctx, _) -> {
            var now = ctx.readAt();
            equal(Instant.ofEpochMilli(5_000), now);
            fails(IllegalArgumentException.class, "out of range", () -> ctx.sleepUntil(Instant.MAX));
            ctx.sleepUntil(now);
            // A part of a millisecond rounds up, so the handler never goes on early.
            ctx.sleepUntil(now.plusNanos(1));
            return 7L;
        });
        var clock = Input.newBuilder().setClock(Clock.newBuilder().setToken(1)).build();
        var due = answer(Resume.newBuilder());
        total(new Script()
                        .on(clock, answer(Resume.newBuilder().setReadAtMs(5_000)))
                        .on(sleep(5_000), due)
                        .on(sleep(5_001), due)
                        .on(complete(1, "7"), IDLE)
                        .on(CANCEL, CLOSED))
                .run(app);
        total(new Script()
                        .on(clock, answer(Resume.newBuilder().setReadAtMs(5_000)))
                        .on(sleep(5_000), due)
                        .on(sleep(5_001), unwind(1))
                        .on(unwound(1), IDLE)
                        .on(CANCEL, CLOSED))
                .run(app);
    }

    private static void freeze() throws Exception {
        var frozen = Input.newBuilder().setCall(ASK.getCall().toBuilder().setFreeze(true)).build();
        total(new Script().on(frozen, resume(1, "4")).on(complete(1, "4"), IDLE).on(CANCEL, CLOSED))
                .run(app((_, _) -> 1L, (ctx, order) -> ctx.freeze(PRICE, order.zone())));
    }

    private static final Action<String, String> NOTE =
            Action.builder("note", String.class, String.class).key(Key.self()).build();
    private static final Workflow<Traces.Order, String> NOTIFY =
            Workflow.builder("notify", Traces.ORDERS, String.class).commits(NOTE).build();

    private static Application notes(WorkflowHandler<Traces.Order, String> handler) {
        var app = Application.builder(ApplicationDefinition.of("notes", NOTIFY));
        app.bind(NOTIFY).handle(handler);
        app.bind(NOTE).apply((_, _) -> "");
        return app.build();
    }

    /** A job that has declared notes a and b, with handles 7 and 8. */
    private static Script noted() {
        return new Script()
                .receive("invoke", start(1, "notify", "{\"zone\": \"West\"}"))
                .on(note("a"), answer(Resume.newBuilder().setHandle(7)))
                .on(note("b"), answer(Resume.newBuilder().setHandle(8)));
    }

    private static void grouped() throws Exception {
        var app = notes((ctx, _) -> {
            var a = ctx.commit(NOTE, "a");
            var b = ctx.commit(NOTE, "b");
            try {
                equal(List.of(), ctx.awaitAll(List.<Effect<String>>of()));
                var receipts = ctx.awaitAll(List.of(b, a));
                fails(UnsupportedOperationException.class, "", () -> receipts.add("c"));
                return String.join("+", receipts) + "+" + a.await();
            } catch (EffectRefusedException refused) {
                throw new AssertionError(refused);
            }
        });
        noted().on(waits(8, 7), send(await(), "fetch"))
                .receive("values", answer(Resume.newBuilder().addResults("\"B\"").addResults("\"A\"")))
                .on(waits(7), answer(Resume.newBuilder().addResults("\"A\"")))
                .on(complete(1, "\"B+A+A\""), IDLE)
                .on(CANCEL, CLOSED)
                .run(app);
    }

    /**
     * One session runs three jobs. The first completes, the second suspends and the third misuses the handles
     * of both. All three handles have the same number, so only the invocation tells them apart.
     */
    private static void handles() throws Exception {
        var kept = new ArrayList<Effect<String>>();
        var app = notes((ctx, _) -> {
            var own = ctx.commit(NOTE, "a");
            kept.add(own);
            if (kept.size() == 1) {
                return "first";
            }
            if (kept.size() == 2) {
                try {
                    return own.await();
                } catch (EffectRefusedException refused) {
                    throw new AssertionError(refused);
                }
            }
            var completed = kept.get(0);
            var suspended = kept.get(1);
            for (var old : List.of(completed, suspended)) {
                String message = "belongs to the invocation";
                fails(IllegalArgumentException.class, message, () -> ctx.awaitAll(List.of(own, old)));
                fails(IllegalArgumentException.class, message, () -> ctx.awaitAll(own, old));
            }
            // The core knows that the first invocation is not in control.
            fails(IllegalStateException.class, "CODE_INACTIVE_TOKEN", completed::await);
            fails(IllegalStateException.class, "CODE_INACTIVE_TOKEN", completed::outcome);
            // The second has unwound, so its handle does not reach the core.
            failsEnded(suspended::await);
            failsEnded(suspended::outcome);
            failsElsewhere(own::await);
            failsElsewhere(own::outcome);
            failsElsewhere(() -> ctx.awaitAll(own));
            return "third";
        });
        var inspect = Input.newBuilder()
                .setInspect(Inspect.newBuilder().setToken(1).setHandle(7))
                .build();
        var wait = Input.newBuilder()
                .setWait(Wait.newBuilder().setToken(2).addHandles(7))
                .build();
        String row = "{\"zone\": \"West\"}";
        new Script()
                .receive("one", start(1, "notify", row))
                .on(note(1, "a"), handle(1))
                .on(complete(1, "\"first\""), IDLE)
                .receive("two", start(2, "notify", row))
                .on(note(2, "a"), handle(2))
                .on(wait, unwind(2))
                .on(unwound(2), IDLE)
                .receive("three", start(3, "notify", row))
                .on(note(3, "a"), handle(3))
                .on(waits(7), rejected(1, Rejected.Code.CODE_INACTIVE_TOKEN))
                .on(inspect, rejected(1, Rejected.Code.CODE_INACTIVE_TOKEN))
                .on(complete(3, "\"third\""), IDLE)
                .on(CANCEL, CLOSED)
                .run(app);

        // The session is over, so nothing reaches the core from any handle.
        for (var old : kept) {
            failsEnded(old::await);
            failsEnded(old::outcome);
            failsElsewhere(old::await);
            failsElsewhere(old::outcome);
        }
    }

    /** Gives handle 7 to the callback with this token. */
    private static Output handle(long token) {
        return Output.newBuilder()
                .setResume(Resume.newBuilder().setToken(token).setHandle(7))
                .build();
    }

    private static void groupedFailures() throws Exception {
        var app = notes((ctx, _) -> {
            var both = List.of(ctx.commit(NOTE, "a"), ctx.commit(NOTE, "b"));
            try {
                return String.join("+", ctx.awaitAll(both));
            } catch (EffectRefusedException refused) {
                return refused.getMessage();
            }
        });
        noted().on(waits(7, 8), answer(Resume.newBuilder().setRefusal("no room")))
                .on(complete(1, "\"no room\""), IDLE)
                .on(CANCEL, CLOSED)
                .run(app);
        noted().on(waits(7, 8), answer(Resume.newBuilder().setUnknown("timed out")))
                .on(pause(1), IDLE)
                .on(CANCEL, CLOSED)
                .run(app);
    }

    public record Vote(String outcome) {}

    private static final View<Vote> VOTES = View.of("app.votes", Vote.class, "admission");
    private static final Decision<Order, String> PLAIN =
            Decision.builder("plain", Shipping.ORDERS, String.class).reads(VOTES).build();
    private static final Decision<Order, String> CLAIM = Decision.builder("claim", Shipping.ORDERS, String.class)
            .reads(Shipping.RATES)
            .limitedBy(Shipping.TRUCKS)
            .waitForRoom()
            .build();

    private static Application decision(
            Decision<Order, String> decision, Policy<Order> policy, DecisionHandler<Order, String> handler) {
        var app = Application.builder(ApplicationDefinition.of("decisions", decision));
        var binding = app.bind(decision).handle(handler);
        if (policy != null) {
            binding.rules(policy);
        }
        return app.build();
    }

    private static Script deciding(String name) {
        return new Script().receive("invoke", start(1, name, ORDER));
    }

    private static void decided() throws Exception {
        var app = decision(PLAIN, null, (ctx, order) -> {
            // A cast must not give a decision more than it declares.
            equal(false, ctx instanceof WorkflowContext);
            return Proposal.of(order.zone())
                    .review(Review.of(VOTES, "approved", Map.of("rejected", "no", "expired", "late"))
                            .timeout(Duration.ofHours(1)));
        });
        var review = com.materialize.workflows.internal.host.Review.newBuilder()
                .setSource("app.votes")
                .setAccept("approved")
                .putRelease("rejected", "\"no\"")
                .putRelease("expired", "\"late\"")
                .setTimeoutMs(3_600_000);
        var script = deciding("plain")
                .on(decide(Decide.newBuilder().setResult("\"West\"").setPending(review)), send(IDLE, "end", "finish"))
                .on(CANCEL, CLOSED);
        script.run(app);
        equal(List.of("hello", "end", "finish"), script.sent);
    }

    private static final Input WON =
            decide(Decide.newBuilder().setResult("\"won\"").setOtherwise("\"lost\"").setDeadlineMs(5_001));
    private static final Output JUDGE = Output.newBuilder()
            .setPolicy(RunPolicy.newBuilder().setToken(2).setName("claim").setPayload(ORDER).setDecision(true))
            .build();

    private static Proposal<String> claim(ReadContext ctx, Order order) {
        return Proposal.of("won").otherwise("lost").deadline(Instant.ofEpochMilli(5_000).plusNanos(1));
    }

    private static void ruled() throws Exception {
        var script = deciding("claim")
                .on(WON, JUDGE)
                .on(RULES, send(IDLE, "end", "finish"))
                .on(CANCEL, CLOSED);
        script.run(decision(CLAIM, SessionTest::trucks, SessionTest::claim));
        equal(List.of("hello", "end", "finish"), script.sent);
    }

    private static void undecided() throws Exception {
        var read = Input.newBuilder()
                .setRead(Read.newBuilder().setToken(1).setSource("app.rates").setKey("West"))
                .build();
        deciding("claim")
                .on(read, unwind(1))
                .on(unwound(1), IDLE)
                .on(CANCEL, CLOSED)
                .run(decision(CLAIM, SessionTest::trucks, (ctx, order) -> {
                    try {
                        ctx.read(Shipping.RATES, order.zone());
                    } catch (Throwable any) {
                        // The suspension stands, whatever the handler returns now.
                    }
                    return claim(ctx, order);
                }));
    }

    private static void undecidable() throws Exception {
        var app = decision(CLAIM, SessionTest::trucks, SessionTest::claim);
        deciding("claim")
                .on(WON, rejected(1, Rejected.Code.CODE_INVALID_INPUT))
                .on(raised(1, "Misuse"), IDLE)
                .on(CANCEL, CLOSED)
                .run(app);

        deciding("claim")
                .on(WON, JUDGE)
                .on(RULES, rejected(2, Rejected.Code.CODE_INVALID_INPUT))
                .on(raised(2, "Misuse"), IDLE)
                .on(CANCEL, CLOSED)
                .run(app);

        var votes = View.of("app.votes", Vote.class, "admission");
        deciding("plain").on(raised(1, "IllegalArgumentException"), IDLE).on(CANCEL, CLOSED).run(decision(
                PLAIN, null, (_, _) -> Proposal.of("won").review(Review.of(votes, "approved", Map.of()))));
    }

    private static Input decide(Decide.Builder decide) {
        return Input.newBuilder().setDecide(decide.setToken(1)).build();
    }

    private static Input sleep(long deadline) {
        return Input.newBuilder()
                .setSleep(Sleep.newBuilder().setToken(1).setDeadlineMs(deadline))
                .build();
    }

    private static Input note(String text) {
        return note(1, text);
    }

    private static Input note(long token, String text) {
        return Input.newBuilder()
                .setDeclare(Declare.newBuilder().setToken(token).setAction("note").setTarget("\"" + text + "\""))
                .build();
    }

    private static Input waits(long... handles) {
        var wait = Wait.newBuilder().setToken(1);
        for (long handle : handles) {
            wait.addHandles(handle);
        }
        return Input.newBuilder().setWait(wait).build();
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
