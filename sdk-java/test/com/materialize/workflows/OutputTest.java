package com.materialize.workflows;

import static com.materialize.workflows.Tests.equal;
import static com.materialize.workflows.Tests.fails;

import com.google.protobuf.ByteString;
import com.materialize.workflows.internal.Core;
import com.materialize.workflows.internal.NativeCore;
import com.materialize.workflows.internal.Transport;
import com.materialize.workflows.internal.host.Answer;
import com.materialize.workflows.internal.host.Closed;
import com.materialize.workflows.internal.host.Compensate;
import com.materialize.workflows.internal.host.Complete;
import com.materialize.workflows.internal.host.Declare;
import com.materialize.workflows.internal.host.Idle;
import com.materialize.workflows.internal.host.Input;
import com.materialize.workflows.internal.host.Inspect;
import com.materialize.workflows.internal.host.Output;
import com.materialize.workflows.internal.host.Read;
import com.materialize.workflows.internal.host.Resume;
import com.materialize.workflows.internal.host.Run;
import com.materialize.workflows.internal.host.Wait;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.Optional;
import mz_workflows_contracts.ApplicationOuterClass;

/** Typed reads of sagas and of agents over a view, and what a saga can reverse. The core is a script. */
final class OutputTest {
    public record Order(String id) {}

    public record Advice(String text) {}

    private static final View<Order> ORDERS = View.of("app.orders", Order.class, "id");

    private static final Action<Order, String> RESERVE = Action.builder("reserve", Order.class, String.class)
            .key(Key.field("id"))
            .undoable()
            .build();
    private static final Action<Order, Order> SEAT =
            Action.allocation("seat", Order.class).key(Key.field("id")).build();
    private static final Action<Order, String> PLAIN = Action.builder("plain", Order.class, String.class)
            .key(Key.field("id"))
            .build();
    private static final Saga<Order, String> SELL =
            Saga.builder("sell", ORDERS, String.class).commits(RESERVE, SEAT).build();

    private static final Model DESK = Model.of("desk", "scripted-1");
    private static final Agent<Order, Advice> TRIAGE = Agent.over("triage", ORDERS, Advice.class)
            .model(DESK)
            .instructions("Triage.")
            .build();
    private static final Agent<Order, Advice> HELPER = Agent.builder("helper", Order.class, Advice.class)
            .model(DESK)
            .instructions("Help.")
            .build();

    private static final Workflow<Order, String> MAIN = Workflow.builder("main", ORDERS, String.class)
            .reads(SELL, TRIAGE)
            .agents(HELPER)
            .build();
    private static final ApplicationDefinition DEFINITION = ApplicationDefinition.of("outputs", MAIN);

    private static final String ORDER = "{\"id\":\"A\"}";
    private static final Output IDLE = Output.newBuilder().setIdle(Idle.getDefaultInstance()).build();

    private OutputTest() {}

    static void register(Tests tests) {
        tests.test("every caller can read sagas and agents over a view", OutputTest::granted);
        tests.test("only an agent over a view is read, and only one with a case is called", OutputTest::kinds);
        tests.test("a saga refuses what it cannot reverse", OutputTest::irreversible);
        tests.test("a saga result has one type for each outcome", OutputTest::outcomes);
        tests.test("a run of an agent has an answer with proposals or a reason to stop", OutputTest::runs);
        tests.test("the result of a saga is read", OutputTest::sagas);
        tests.test("the run of an agent over a view is read", OutputTest::agents);
        tests.test("an agent of the wrong kind is refused before the core hears of it", OutputTest::refused);
        if (System.getProperty(NativeCore.LIBRARY) != null) {
            tests.test("the core accepts these reads and reversals", OutputTest::accepted);
            tests.test("a saga gives back an undoable action and an allocation", OutputTest::reversed);
        }
    }

    private static void granted() {
        List<Definition> outputs = List.of(SELL, TRIAGE);
        equal(outputs, MAIN.grants().outputs());
        // One list can mix views and results in any order.
        for (Grants grants : List.of(
                Workflow.builder("w", ORDERS, String.class).reads(TRIAGE, ORDERS, SELL).build().grants(),
                Compute.builder("c", Order.class, String.class).reads(TRIAGE, ORDERS, SELL).build().grants(),
                Loop.builder("l", Long.class, Order.class).reads(TRIAGE, ORDERS, SELL).build().grants(),
                Tool.builder("t", "Try.", Order.class, String.class).reads(TRIAGE, ORDERS, SELL).build().grants())) {
            equal(outputs, grants.outputs());
            equal(List.of(ORDERS), grants.views());
        }

        // A read brings the definition into the application.
        equal(true, DEFINITION.contains(SELL));
        equal(true, DEFINITION.contains(TRIAGE));
        equal(List.of("sell", "triage"), function(Export.application(DEFINITION), "main").getOutputsList());
    }

    private static void kinds() {
        var workflow = Workflow.builder("w", ORDERS, String.class);
        fails(IllegalArgumentException.class, "agent helper works on a case", () -> workflow.reads(ORDERS, HELPER));
        fails(IllegalArgumentException.class, "a definition is null", () -> workflow.reads(ORDERS, null));
        fails(IllegalArgumentException.class, "agent triage works on a view", () -> workflow.agents(TRIAGE));
    }

    private static void irreversible() {
        var plain = Saga.builder("s", ORDERS, String.class).commits(PLAIN);
        fails(IllegalArgumentException.class, "declare action plain as compensable or undoable", plain::build);
        var applied = Action.allocation("applied", Order.class).appliedBy(PLAIN).build();
        var used = Saga.builder("s", ORDERS, String.class).commits(applied);
        fails(IllegalArgumentException.class, "action plain uses up what action applied sets aside", used::build);
    }

    private static void outcomes() {
        equal(
                new SagaResult.Succeeded<>(new Advice("go")),
                SagaResults.read("{\"status\":\"succeeded\",\"value\":{\"text\":\"go\"}}", Advice.class));
        equal(
                new SagaResult.Succeeded<Void>(null),
                SagaResults.read("{\"status\":\"succeeded\",\"value\":null}", Void.class));
        equal(
                new SagaResult.Compensated<String>("pay", "declined"),
                SagaResults.read(
                        "{\"failed_action\":\"pay\",\"reason\":\"declined\",\"status\":\"compensated\"}",
                        String.class));
        equal(
                new SagaResult.Blocked<String>("pay", "reserve", "shipped"),
                SagaResults.read(
                        "{\"compensation\":\"reserve\",\"failed_action\":\"pay\",\"reason\":\"shipped\","
                                + "\"status\":\"blocked\"}",
                        String.class));
        fails(
                IllegalArgumentException.class,
                "does not end as lost",
                () -> SagaResults.read("{\"status\":\"lost\"}", String.class));
    }

    private static Application app(WorkflowHandler<Order, String> main) {
        var app = Application.builder(DEFINITION);
        app.bind(MAIN).handle(main);
        app.bind(SELL).handle((saga, order) -> {
            saga.commit(SEAT, order);
            saga.commit(RESERVE, order);
            return saga.commit(RESERVE, new Order("B"));
        });
        app.bind(TRIAGE).prompt(order -> "Triage " + order.id());
        app.bind(DESK).reply(_ -> ModelReply.answer("{\"text\":\"\"}"));
        app.bind(SEAT).rules(_ -> List.of());
        app.bind(RESERVE).apply((_, _) -> "").undo((_, _) -> {});
        return app.build();
    }

    private static Input.Builder reads(String source, String key) {
        return Input.newBuilder()
                .setRead(Read.newBuilder().setToken(1).setSource(source).setKey(key));
    }

    private static void sagas() throws Exception {
        var app = app((ctx, order) -> {
            equal(Optional.empty(), ctx.read(SELL, "gone").toOptional());
            return switch (ctx.read(SELL, order.id()).toOptional().orElseThrow()) {
                case SagaResult.Succeeded<String>(var value) -> value;
                case SagaResult.Compensated<String>(var action, var reason) -> action + ": " + reason;
                case SagaResult.Blocked<String> blocked -> blocked.compensation();
            };
        });
        String compensated = "{\"failed_action\":\"pay\",\"reason\":\"declined\",\"status\":\"compensated\"}";
        new Script("main")
                .on(reads("@sell", "gone"), Resume.newBuilder())
                .on(reads("@sell", "A"), Resume.newBuilder().setValue(compensated))
                .returns("\"pay: declined\"", app);
    }

    private static void agents() throws Exception {
        var app = app((ctx, order) -> {
            equal(Optional.empty(), ctx.read(TRIAGE, "gone").toOptional());
            equal(Optional.of(new AgentRun.Stopped<Advice>(StopReason.LIMIT, "")), ctx.read(TRIAGE, "slow").toOptional());
            return switch (ctx.read(TRIAGE, order.id()).toOptional().orElseThrow()) {
                case AgentRun.Answered<Advice> answered -> answered.output().text();
                case AgentRun.Stopped<Advice>(var reason, var detail) -> reason + detail;
            };
        });
        new Script("main")
                .on(reads("@triage", "gone"), Resume.newBuilder())
                .on(reads("@triage", "slow"), Resume.newBuilder().setValue(run("null", "\"limit\"")))
                .on(reads("@triage", "A"), Resume.newBuilder().setValue(run("{\"text\":\"go\"}", "null")))
                .returns("\"go\"", app);
    }

    private static String run(String output, String stopped) {
        return run(output, stopped, "", "[]");
    }

    private static String run(String output, String stopped, String detail, String proposals) {
        return Json.object(
                "detail", Json.quote(detail), "output", output, "proposals", proposals, "stopped", stopped);
    }

    private static void runs() {
        String proposals = """
                [{"action":"plain","target":{"id":"A"}},{"action":"reserve","target":7},\
                {"action":"plain","target":{"id":"B"}}]""";
        var answered = (AgentRun.Answered<Advice>)
                AgentRuns.read(run("{\"text\":\"go\"}", "null", "", proposals), Advice.class);
        equal(new Advice("go"), answered.output());
        equal(List.of(new Order("A"), new Order("B")), answered.proposed(PLAIN));
        equal(List.of(), answered.proposed(SEAT));
        // A target is read only once its action is asked for.
        fails(IllegalArgumentException.class, "Order", () -> answered.proposed(RESERVE));

        equal(
                new AgentRun.Stopped<Advice>(StopReason.LIMIT, "too many turns"),
                AgentRuns.read(run("null", "\"limit\"", "too many turns", proposals), Advice.class));

        for (String invalid : List.of(run("null", "null"), run("{\"text\":\"go\"}", "\"limit\""))) {
            fails(
                    IllegalArgumentException.class,
                    "either an output or a reason",
                    () -> AgentRuns.read(invalid, Advice.class));
        }
    }

    private static void refused() throws Exception {
        var app = app((ctx, order) -> {
            fails(IllegalArgumentException.class, "read its run", () -> ctx.run(TRIAGE, order, "Go?"));
            fails(IllegalArgumentException.class, "read its run", () -> ctx.freeze(TRIAGE, order, "Go?"));
            fails(IllegalArgumentException.class, "so run it", () -> ctx.read(HELPER, order.id()));
            return "";
        });
        new Script("main").returns("\"\"", app);
    }

    private static void accepted() throws Exception {
        var artifact = ApplicationOuterClass.Application.parseFrom(DEFINITION.buildArtifact());
        equal(List.of("sell", "triage"), function(artifact, "main").getOutputsList());
        equal(
                List.of("reserve", "reserve$compensate", "seat", "seat$compensate"),
                function(artifact, "sell").getCommitList());
    }

    /** The last step is refused, so the core plans the reversal of the others, the latest first. */
    private static void reversed() throws Exception {
        new Script("sell")
                .step("seat", ORDER, 2, Answer.newBuilder().setResult(ORDER).setAcquired(true))
                .step("reserve", ORDER, 3, Answer.newBuilder().setResult("\"r\"").setAcquired(true))
                .step("reserve", "{\"id\":\"B\"}", 4, Answer.newBuilder().setRefusal("full"))
                .reversal(3, 5)
                .reversal(2, 6)
                .returns(
                        "{\"failed_action\":\"reserve\",\"reason\":\"full\",\"status\":\"compensated\"}",
                        app((_, _) -> ""));
    }

    private static ApplicationOuterClass.Function function(ApplicationOuterClass.Application app, String name) {
        return app.getFunctionsList().stream()
                .filter(function -> function.getName().equals(name))
                .findFirst()
                .orElseThrow();
    }

    /** Expects exactly these inputs for one job. The peer closes the connection after its only frame. */
    private static final class Script implements Core, Transport {
        private record Step(Input input, Output output) {}

        private final String function;
        private final Deque<Step> steps = new ArrayDeque<>();
        private boolean assigned;

        Script(String function) {
            this.function = function;
        }

        Script on(Input.Builder input, Resume.Builder answer) {
            var resume = Output.newBuilder().setResume(answer.setToken(1)).build();
            steps.add(new Step(input.build(), resume));
            return this;
        }

        /** A commit of a saga under this handle, and how it ends. */
        Script step(String action, String target, long handle, Answer.Builder answer) {
            var declare = Declare.newBuilder().setToken(1).setAction(action).setTarget(target);
            return settles(Input.newBuilder().setDeclare(declare), handle, answer);
        }

        /** The reversal of a commit, which goes through. */
        Script reversal(long commit, long handle) {
            var compensate = Compensate.newBuilder().setToken(1).setHandle(commit);
            var done = Answer.newBuilder().setResult("null");
            return settles(Input.newBuilder().setCompensate(compensate), handle, done);
        }

        private Script settles(Input.Builder request, long handle, Answer.Builder answer) {
            var wait = Wait.newBuilder().setToken(1).addHandles(handle);
            var inspect = Inspect.newBuilder().setToken(1).setHandle(handle);
            return on(request, Resume.newBuilder().setHandle(handle))
                    .on(Input.newBuilder().setWait(wait), Resume.newBuilder())
                    .on(Input.newBuilder().setInspect(inspect), Resume.newBuilder().setAnswer(answer));
        }

        void returns(String result, Application app) throws Exception {
            var complete = Complete.newBuilder().setToken(1).setResult(result);
            steps.add(new Step(Input.newBuilder().setComplete(complete).build(), IDLE));
            new Session(app, this, this, () -> false).run();
            equal(0, steps.size());
        }

        @Override
        public Output opened() {
            return IDLE;
        }

        @Override
        public Output step(Input input) {
            if (input.hasFrame()) {
                return Output.newBuilder()
                        .setRun(Run.newBuilder().setToken(1).setFn(function).setArgs(ORDER))
                        .build();
            }
            if (input.hasAbort()) {
                return Output.newBuilder()
                        .setClosed(Closed.newBuilder().setCode(Closed.Code.CODE_CANCELLED))
                        .build();
            }
            Step next = steps.remove();
            equal(next.input(), input);
            return next.output();
        }

        @Override
        public void send(ByteString message) {}

        @Override
        public ByteString receive() {
            if (assigned) {
                return null;
            }
            assigned = true;
            return ByteString.copyFromUtf8("job");
        }

        @Override
        public void close() {}
    }
}
