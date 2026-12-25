package com.materialize.workflows;

import static com.materialize.workflows.Tests.equal;
import static com.materialize.workflows.Tests.fails;

import com.google.protobuf.ByteString;
import com.materialize.workflows.internal.Core;
import com.materialize.workflows.internal.NativeCore;
import com.materialize.workflows.internal.Transport;
import com.materialize.workflows.internal.host.Abort;
import com.materialize.workflows.internal.host.Closed;
import com.materialize.workflows.internal.host.Declare;
import com.materialize.workflows.internal.host.Idle;
import com.materialize.workflows.internal.host.Input;
import com.materialize.workflows.internal.host.Output;
import com.materialize.workflows.internal.host.PolicyResult;
import com.materialize.workflows.internal.host.ProviderResult;
import com.materialize.workflows.internal.host.Run;
import com.materialize.workflows.internal.host.RunPolicy;
import com.materialize.workflows.internal.host.RunProvider;
import com.materialize.workflows.internal.host.Unwind;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;

/** What providers and policies get, and the event that each of their ends becomes. The core is a script. */
final class ProviderTest {
    public record Load(String id, String goods) {}

    private static final Pool CALLS = Pool.fixed("calls", 10);
    private static final View<Load> LOADS = View.of("app.loads", Load.class, "id");
    private static final Observable<String, Long> RATE = Observable.builder("rate", String.class, Long.class)
            .limitedBy(CALLS)
            .build();
    private static final Model MODEL =
            Model.builder("desk", "v1").maxTokens(100).limitedBy(CALLS).build();
    private static final Action<Load, Long> BOOK = Action.builder("book", Load.class, Long.class)
            .key(Key.field("id"))
            .updatable()
            .undoable()
            .lookupEvery(Duration.ofSeconds(1))
            .build();
    private static final Action<Load, Load> RESERVE =
            Action.allocation("reserve", Load.class).key(Key.field("id")).limitedBy(CALLS).build();
    private static final Workflow<Load, String> SHIP =
            Workflow.builder("ship", LOADS, String.class).commits(RESERVE).build();
    private static final ApplicationDefinition DEFINITION =
            ApplicationDefinition.of("providers", SHIP, BOOK, RATE, MODEL);

    private static final String LOAD = "{\"goods\":\"tea\",\"id\":\"A\"}";
    private static final ActionContext REQUEST = new ActionContext("op", "ship:A", "A");
    private static final Output IDLE =
            Output.newBuilder().setIdle(Idle.getDefaultInstance()).build();
    private static final Output CLOSED = Output.newBuilder()
            .setClosed(Closed.newBuilder().setCode(Closed.Code.CODE_CANCELLED))
            .build();

    private ProviderTest() {}

    static void register(Tests tests) {
        tests.test("missing code of observables, models and updates is reported", ProviderTest::missing);
        tests.test("an allocation has rules and no handler", ProviderTest::allocation);
        tests.test("an update and a policy need a declaration", ProviderTest::undeclared);
        tests.test("a measured handler takes the place of a plain one", ProviderTest::once);
        tests.test("start hooks run in order and stop at a failure", ProviderTest::starts);
        tests.test("each request reaches its own handler", ProviderTest::requests);
        tests.test("each end of an action becomes one event", ProviderTest::actions);
        tests.test("each end of an observation becomes one event", ProviderTest::observations);
        tests.test("each end of a model turn becomes one event", ProviderTest::turns);
        tests.test("the usage goes to the core unchecked", ProviderTest::usage);
        tests.test("the policy of an observable judges its input", ProviderTest::observedRules);
        tests.test("the policy of an allocation judges its target", ProviderTest::allocatedRules);
        if (System.getProperty(NativeCore.LIBRARY) == null) {
            System.out.println("skip  model rules and reversals, because sdk-core has no release build");
            return;
        }
        tests.test("the policy of a model judges the turn", ProviderTest::modelRules);
        tests.test("a saga reverses with undo unless there is a compensation", ProviderTest::reversals);
    }

    /** Answers each step in order and records what it got. The peer closes the connection after one frame. */
    private static final class Script implements Core, Transport {
        private final List<Input> inputs = new ArrayList<>();
        private final Deque<Output> outputs;
        private ByteString frame = ByteString.copyFromUtf8("job");

        Script(Output... outputs) {
            this.outputs = new ArrayDeque<>(List.of(outputs));
        }

        /** Runs one job and returns the inputs between its frame and the end of the session. */
        List<Input> run(Application app) throws IOException {
            new Session(app, this, this, () -> false).run();
            equal(0, outputs.size());
            equal(true, inputs.getFirst().hasFrame());
            return inputs.subList(1, inputs.size());
        }

        @Override
        public Output opened() {
            return IDLE;
        }

        @Override
        public Output step(Input input) {
            if (input.hasAbort()) {
                equal(Abort.Reason.REASON_CANCELLED, input.getAbort().getReason());
                return CLOSED;
            }
            inputs.add(input);
            return outputs.remove();
        }

        @Override
        public void send(ByteString message) {}

        @Override
        public ByteString receive() {
            ByteString next = frame;
            frame = null;
            return next;
        }

        @Override
        public void close() {}
    }

    /** An application whose code must not run, except for what the test binds first. */
    private static Application app(Consumer<Application.Builder> binds) {
        var app = Application.builder(DEFINITION);
        binds.accept(app);
        fill(() -> app.bind(SHIP).handle((ctx, load) -> {
            ctx.commit(RESERVE, load);
            return "";
        }));
        fill(() -> app.bind(RESERVE).rules(_ -> List.of()));
        fill(() -> app.bind(BOOK).apply((_, _) -> unexpected()));
        fill(() -> app.bind(BOOK).update((_, _, _) -> unexpected()));
        fill(() -> app.bind(BOOK).lookup((_, _) -> unexpected()));
        fill(() -> app.bind(BOOK).undo((_, _) -> unexpected()));
        fill(() -> app.bind(RATE).handle(_ -> unexpected()));
        fill(() -> app.bind(RATE).rules(_ -> List.of()));
        fill(() -> app.bind(MODEL).reply(_ -> {
            throw new AssertionError("the wrong handler ran");
        }));
        fill(() -> app.bind(MODEL).rules(_ -> List.of()));
        return app.build();
    }

    private static void fill(Runnable bind) {
        try {
            bind.run();
        } catch (IllegalStateException bound) {
            // The test has bound its own code.
        }
    }

    private static Long unexpected() {
        throw new AssertionError("the wrong handler ran");
    }

    private static void missing() {
        fails(
                IllegalStateException.class,
                "observable rate needs handle, observable rate needs rules, model desk needs reply, "
                        + "model desk needs rules, action book needs apply, action book needs update, "
                        + "action book needs lookup, action book needs undo, action reserve needs rules",
                () -> Application.builder(DEFINITION).build());
    }

    private static void allocation() {
        var type = IllegalStateException.class;
        var binding = Application.builder(DEFINITION).bind(RESERVE);
        fails(type, "has rules and no apply", () -> binding.apply((_, load) -> load));
        fails(type, "has rules and no update", () -> binding.update((_, _, load) -> load));
        fails(type, "has rules and no lookup", () -> binding.lookup((_, load) -> load));
        fails(type, "has rules and no undo", () -> binding.undo((_, _) -> {}));
        fails(type, "has rules and no compensate", () -> binding.compensate((_, _) -> {}));
    }

    private static void undeclared() {
        var plain = Action.builder("plain", String.class, String.class).key(Key.self()).build();
        var free = Observable.builder("free", String.class, String.class).build();
        var open = Model.of("open", "v1");
        var app = Application.builder(ApplicationDefinition.of("b", SHIP, plain, free, open));
        var type = IllegalStateException.class;
        fails(type, "declare updatable", () -> app.bind(plain).update((_, receipt, _) -> receipt));
        fails(type, "observable free: declare limitedBy", () -> app.bind(free).rules(_ -> List.of()));
        fails(type, "model open: declare limitedBy", () -> app.bind(open).rules(_ -> List.of()));
    }

    private static void once() {
        var app = Application.builder(DEFINITION);
        var type = IllegalStateException.class;
        app.bind(RATE).handle(_ -> 1L).start(() -> {});
        fails(type, "handle is already bound", () -> app.bind(RATE).handleMeasured(_ -> new Measured<>(1L, 1)));
        fails(type, "start is already bound", () -> app.bind(RATE).start(() -> {}));
        app.bind(MODEL).replyMeasured(_ -> Measured.unreported(done()));
        fails(type, "reply is already bound", () -> app.bind(MODEL).reply(_ -> done()));
        app.bind(BOOK).applyMeasured((_, _) -> new Measured<>(1L, 1));
        fails(type, "apply is already bound", () -> app.bind(BOOK).apply((_, _) -> 1L));
        app.bind(BOOK).update((_, receipt, _) -> receipt);
        fails(type, "update is already bound", () -> app.bind(BOOK).updateMeasured((_, _, _) -> new Measured<>(1L, 1)));

        var none = NullPointerException.class;
        var other = Application.builder(DEFINITION);
        fails(none, "observable rate: handle", () -> other.bind(RATE).handle(null));
        fails(none, "model desk: reply", () -> other.bind(MODEL).reply(null));
        fails(none, "action book: update", () -> other.bind(BOOK).update(null));
    }

    private static void starts() {
        var started = new ArrayList<String>();
        var app = app(binds -> {
            binds.bind(MODEL).start(() -> started.add("desk"));
            binds.bind(RATE).start(() -> started.add("rate"));
        });
        equal(List.of(), started);
        app.callbacks().start();
        equal(List.of("rate", "desk"), started);

        var broken = app(binds -> {
            binds.bind(MODEL).start(() -> started.add("never"));
            binds.bind(RATE).start(() -> {
                throw new IllegalStateException("no key");
            });
        });
        fails(IllegalStateException.class, "no key", () -> broken.callbacks().start());
        equal(List.of("rate", "desk"), started);
    }

    private static ModelReply done() {
        return ModelReply.stopped(StopReason.REFUSED, "no");
    }

    private static RunProvider.Builder job(RunProvider.Kind kind, String name) {
        return RunProvider.newBuilder().setToken(1).setKind(kind).setName(name).setTimeoutMs(10_000);
    }

    private static RunProvider.Builder book(RunProvider.Kind kind) {
        var job = job(kind, "book").setOperation("op").setOwner("ship:A").setKey("A");
        if (kind != RunProvider.Kind.UNDO) {
            job.setTarget(LOAD);
        }
        return kind == RunProvider.Kind.UPDATE || kind == RunProvider.Kind.UNDO ? job.setReceipt("7") : job;
    }

    private static RunProvider.Builder rate() {
        return job(RunProvider.Kind.OBSERVE, "rate").setArgs("[\"EUR\"]");
    }

    private static final String TASK = "{\"account\":\"acme\",\"agent\":\"clerk\",\"history\":[],"
            + "\"instructions\":\"Be brief.\",\"output\":{},\"prompt\":\"Gr\u00fc\u00dfe\",\"tools\":[]}";

    private static RunProvider.Builder turn() {
        return job(RunProvider.Kind.OBSERVE, "desk").setArgs("[" + TASK + "]");
    }

    /** Runs one provider job, which must report this event. */
    private static void reports(Application app, RunProvider.Builder job, ProviderResult.Builder event)
            throws IOException {
        var inputs = new Script(Output.newBuilder().setProvider(job).build(), IDLE).run(app);
        equal(List.of(Input.newBuilder().setProviderResult(event.setToken(1)).build()), inputs);
    }

    private static ProviderResult.Builder event() {
        return ProviderResult.newBuilder();
    }

    private static void requests() throws Exception {
        var load = new Load("A", "tea");
        var app = app(binds -> {
            binds.bind(BOOK)
                    .apply((request, target) -> {
                        equal(REQUEST, request);
                        equal(load, target);
                        return 1L;
                    })
                    .update((request, receipt, target) -> {
                        equal(REQUEST, request);
                        equal(load, target);
                        return receipt + 1;
                    })
                    .lookup((request, target) -> {
                        equal(REQUEST, request);
                        equal(load, target);
                        return 3L;
                    })
                    .undo((request, receipt) -> {
                        equal(REQUEST, request);
                        equal(7L, receipt);
                    });
            binds.bind(RATE).handle(currency -> {
                equal("EUR", currency);
                return 120L;
            });
            binds.bind(MODEL).reply(request -> {
                equal("acme", request.account());
                equal("Gr\u00fc\u00dfe", request.prompt());
                return done();
            });
        });
        reports(app, book(RunProvider.Kind.APPLY), event().setReturned("1"));
        reports(app, book(RunProvider.Kind.UPDATE), event().setReturned("8"));
        reports(app, book(RunProvider.Kind.LOOKUP), event().setReturned("3"));
        reports(app, book(RunProvider.Kind.UNDO), event().setReturned("null"));
        reports(app, rate(), event().setReturned("120"));
        reports(app, turn(), event().setReturned(done().write(request -> request)));
    }

    /** A handler that ends with this exception. */
    private interface Ends {
        Application with(Exception problem);
    }

    private static void ends(RunProvider.Builder job, Ends app) throws IOException {
        reports(app.with(new RetryableException("busy")), job, event().setRetryable("busy"));
        reports(app.with(new RetryableException(null)), job, event().setRetryable(""));
        reports(app.with(new EffectUnknownException("not listed")), job, event().setUnknown("not listed"));
        reports(app.with(new TimeoutException("secret")), job, event().setTimedOut(true));
        reports(app.with(new IOException("secret")), job, event().setFailed(true));
        reports(app.with(new IllegalStateException("secret")), job, event().setFailed(true));
    }

    private static void actions() throws Exception {
        Ends app = problem -> app(binds -> binds.bind(BOOK)
                .apply((_, _) -> {
                    throw problem;
                })
                .update((_, _, _) -> {
                    throw problem;
                })
                .lookup((_, _) -> {
                    throw problem;
                })
                .undo((_, _) -> {
                    throw problem;
                }));
        for (var kind : List.of(
                RunProvider.Kind.APPLY, RunProvider.Kind.UPDATE, RunProvider.Kind.LOOKUP, RunProvider.Kind.UNDO)) {
            ends(book(kind), app);
            reports(app.with(new EffectRefusedException("full")), book(kind), event().setRefusal("full"));
            // It says that a question had no answer, and not that the action did nothing.
            reports(app.with(new ObservationFailedException("none")), book(kind), event().setFailed(true));
        }
    }

    private static void observations() throws Exception {
        Ends app = problem -> app(binds -> binds.bind(RATE).handle(_ -> {
            throw problem;
        }));
        ends(rate(), app);
        reports(app.with(new ObservationFailedException("none")), rate(), event().setRefusal("none"));
        reports(app.with(new EffectRefusedException("full")), rate(), event().setFailed(true));

        var slow = app(binds -> binds.bind(RATE).handle(_ -> {
            Thread.sleep(Duration.ofMinutes(1));
            return 1L;
        }));
        reports(slow, rate().setTimeoutMs(50), event().setTimedOut(true));
    }

    private static void turns() throws Exception {
        Ends app = problem -> app(binds -> binds.bind(MODEL).reply(_ -> {
            throw problem;
        }));
        ends(turn(), app);
        reports(app.with(new ObservationFailedException("none")), turn(), event().setRefusal("none"));
        reports(app.with(new EffectRefusedException("no model")), turn(), event().setRefusal("no model"));
    }

    private static void usage() throws Exception {
        for (long units : new long[] {0, 7, -1, Checks.MAX_NUMBER + 1}) {
            var app = app(binds -> {
                binds.bind(BOOK)
                        .applyMeasured((_, _) -> new Measured<>(1L, units))
                        .updateMeasured((_, receipt, _) -> new Measured<>(receipt, units));
                binds.bind(RATE).handleMeasured(_ -> new Measured<>(120L, units));
                binds.bind(MODEL).replyMeasured(_ -> new Measured<>(done(), units));
            });
            reports(app, book(RunProvider.Kind.APPLY), event().setReturned("1").setUsage(units));
            reports(app, book(RunProvider.Kind.UPDATE), event().setReturned("7").setUsage(units));
            reports(app, rate(), event().setReturned("120").setUsage(units));
            String reply = done().write(request -> request);
            reports(app, turn(), event().setReturned(reply).setUsage(units));
        }

        var silent = app(binds -> binds.bind(RATE).handleMeasured(_ -> Measured.unreported(120L)));
        reports(silent, rate(), event().setReturned("120"));
        // An invalid value does not take the usage back.
        var invalid = app(binds -> binds.bind(RATE).handleMeasured(_ -> new Measured<>(null, 3)));
        reports(invalid, rate(), event().setInvalid(true).setUsage(3));
        var nothing = app(binds -> binds.bind(RATE).handleMeasured(_ -> null));
        reports(nothing, rate(), event().setInvalid(true));
    }

    /** Runs a job of the workflow that has to commit a load and then evaluate this policy. */
    private static void judges(Application app, RunPolicy.Builder policy, Rule expected) throws IOException {
        var run = Run.newBuilder().setToken(1).setFn("ship").setArgs(LOAD);
        var inputs = new Script(
                        Output.newBuilder().setRun(run).build(),
                        Output.newBuilder().setPolicy(policy.setToken(2)).build(),
                        Output.newBuilder().setUnwind(Unwind.newBuilder().setToken(1)).build(),
                        IDLE)
                .run(app);
        equal(
                Input.newBuilder()
                        .setDeclare(Declare.newBuilder().setToken(1).setAction("reserve").setTarget(LOAD))
                        .build(),
                inputs.get(0));
        equal(
                Input.newBuilder()
                        .setPolicyResult(PolicyResult.newBuilder()
                                .setToken(2)
                                .setRules(Export.rules(List.of(expected)).toByteString()))
                        .build(),
                inputs.get(1));
        equal(true, inputs.get(2).hasUnwound());
    }

    private static void observedRules() throws Exception {
        var app = app(binds -> binds.bind(RATE).rules(currency -> List.of(CALLS.take(currency, 1))));
        judges(
                app,
                RunPolicy.newBuilder().setName("rate").setPayload("[\"EUR\"]").setObservation(true),
                CALLS.take("EUR", 1));
    }

    private static void allocatedRules() throws Exception {
        var app = app(binds -> binds.bind(RESERVE).rules(load -> List.of(CALLS.take(load.goods(), 2))));
        judges(app, RunPolicy.newBuilder().setName("reserve").setPayload(LOAD), CALLS.take("tea", 2));
    }

    private static void modelRules() throws Exception {
        var turns = new ArrayList<Turn>();
        var app = app(binds -> binds.bind(MODEL).rules(turn -> {
            turns.add(turn);
            return List.of(CALLS.estimate(turn.account(), turn.bound()));
        }));
        // The bytes of the request, the longest reply and what a provider may add.
        long bound = TASK.getBytes(StandardCharsets.UTF_8).length + 100 + 2_000;
        judges(
                app,
                RunPolicy.newBuilder().setName("desk").setPayload("[" + TASK + "]").setObservation(true),
                CALLS.estimate("acme", bound));
        equal(List.of(new Turn("acme", "clerk", bound)), turns);
    }

    private static void reversals() throws Exception {
        var both = Action.builder("both", Load.class, Long.class)
                .key(Key.field("id"))
                .undoable()
                .compensable()
                .build();
        var app = Application.builder(ApplicationDefinition.of("reversals", SHIP, BOOK, both));
        var calls = new ArrayList<String>();
        app.bind(SHIP).handle((_, _) -> "");
        app.bind(RESERVE).rules(_ -> List.of());
        app.bind(BOOK)
                .apply((_, _) -> unexpected())
                .update((_, _, _) -> unexpected())
                .lookup((_, _) -> unexpected())
                .undo((request, receipt) -> calls.add("undo " + request.key() + " " + receipt));
        app.bind(both)
                .apply((_, _) -> unexpected())
                .undo((_, _) -> unexpected())
                .compensate((request, receipt) -> calls.add("compensate " + request.key() + " " + receipt));
        var built = app.build();
        String acquired = Json.object(
                "operation", "\"op\"", "receipt", "\"7\"", "target", Json.quote(LOAD));
        for (String name : List.of("book", "both")) {
            var job = job(RunProvider.Kind.APPLY, name + "$compensate")
                    .setTarget(acquired)
                    .setOperation("op-2")
                    .setOwner("ship:A")
                    .setKey("op");
            reports(built, job, event().setReturned("null"));
        }
        equal(List.of("undo A 7", "compensate A 7"), calls);
    }
}
