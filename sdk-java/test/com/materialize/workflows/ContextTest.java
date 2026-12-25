package com.materialize.workflows;

import static com.materialize.workflows.Tests.equal;
import static com.materialize.workflows.Tests.fails;

import com.google.protobuf.ByteString;
import com.materialize.workflows.internal.Core;
import com.materialize.workflows.internal.NativeCore;
import com.materialize.workflows.internal.Transport;
import com.materialize.workflows.internal.host.Answer;
import com.materialize.workflows.internal.host.Call;
import com.materialize.workflows.internal.host.Closed;
import com.materialize.workflows.internal.host.Complete;
import com.materialize.workflows.internal.host.Declare;
import com.materialize.workflows.internal.host.EnterTool;
import com.materialize.workflows.internal.host.Idle;
import com.materialize.workflows.internal.host.Input;
import com.materialize.workflows.internal.host.Inspect;
import com.materialize.workflows.internal.host.LeaveTool;
import com.materialize.workflows.internal.host.Left;
import com.materialize.workflows.internal.host.ObserveRequest;
import com.materialize.workflows.internal.host.Output;
import com.materialize.workflows.internal.host.Read;
import com.materialize.workflows.internal.host.Resume;
import com.materialize.workflows.internal.host.Run;
import com.materialize.workflows.internal.host.Wait;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import mz_workflows_contracts.ApplicationOuterClass;

/** What functions can be granted, and what a context asks the core for. The core is a script. */
final class ContextTest {
    public record Order(String id) {}

    public record Batch(String id, List<Order> orders) {}

    public record Advice(String text) {}

    private static final View<Order> ORDERS = View.of("app.orders", Order.class, "id");
    private static final View<Batch> BATCHES = View.of("app.batches", Batch.class, "id");

    private static final Observable<String, Long> RATE =
            Observable.builder("rate", String.class, Long.class).build();
    private static final Action<String, String> SEAT = Action.builder("seat", String.class, String.class)
            .key(Key.self())
            .undoable()
            .build();
    private static final Action<String, Void> PING =
            Action.builder("ping", String.class, Void.class).key(Key.self()).build();

    private static final Workflow<Order, Long> PRICE =
            Workflow.builder("price", ORDERS, Long.class).build();
    private static final Decision<Order, String> CLAIM =
            Decision.builder("claim", ORDERS, String.class).build();
    private static final Decision<Batch, Boolean[]> SCREEN = Decision.builder("screen", BATCHES, Boolean[].class)
            .page(new Page("orders", "id", 8))
            .build();

    private static final Compute<Order, String> HOLDER =
            Compute.builder("holder", Order.class, String.class).maintains(SEAT).build();
    private static final Loop<Long, Order> EACH =
            Loop.builder("each", Long.class, Order.class).build();
    private static final Model DESK = Model.of("desk", "scripted-1");
    private static final Tool<Order, String> COUNT =
            Tool.builder("count", "Count.", Order.class, String.class).loops(EACH).build();
    private static final Agent<Order, Advice> HELPER = agent("helper", COUNT);

    private static final Output IDLE = Output.newBuilder().setIdle(Idle.getDefaultInstance()).build();

    private ContextTest() {}

    static void register(Tests tests) {
        tests.test("a caller lists the holds of everything it calls", ContextTest::holds);
        tests.test("every kind of grant is exported", ContextTest::exported);
        tests.test("an action and an observation are awaited together", ContextTest::mixed);
        tests.test("a failed observation differs from a refused action", ContextTest::failed);
        tests.test("an action without a receipt returns null", ContextTest::nothing);
        tests.test("results of workflows, decisions and pages are read", ContextTest::results);
        tests.test("an agent can be frozen", ContextTest::frozen);
        tests.test("a tool that runs a loop gets its ranges", ContextTest::ranges);
        if (System.getProperty(NativeCore.LIBRARY) != null) {
            tests.test("the core accepts grants of every kind", ContextTest::accepted);
        }
    }

    private static Agent<Order, Advice> agent(String name, Tool<?, ?> tool) {
        return Agent.builder(name, Order.class, Advice.class)
                .model(DESK)
                .instructions("Help.")
                .tools(tool)
                .build();
    }

    private static Workflow.Builder<Order, String> main() {
        return Workflow.builder("main", ORDERS, String.class);
    }

    private static void holds() {
        String missing = "must list action seat in maintains";
        fails(IllegalArgumentException.class, missing, () -> main().calls(HOLDER).build());
        fails(IllegalArgumentException.class, missing, () -> Loop.builder("l", Long.class, Order.class)
                .calls(HOLDER)
                .build());

        // An agent has no list of its own, so its tools count for whatever runs it, through any other agent.
        var inner = agent("inner", Tool.builder("hold", "Hold.", Order.class, String.class)
                .calls(HOLDER)
                .maintains(SEAT)
                .build());
        fails(IllegalArgumentException.class, missing, () -> Tool.builder("ask", "Ask.", Order.class, String.class)
                .agents(inner)
                .build());
        var outer = agent("outer", Tool.builder("ask", "Ask.", Order.class, String.class)
                .agents(inner)
                .maintains(SEAT)
                .build());
        fails(IllegalArgumentException.class, missing, () -> main().agents(outer).build());
        equal(List.of(SEAT), main().agents(outer).maintains(SEAT).build().grants().holds());

        fails(IllegalArgumentException.class, "declare action ping as undoable", () -> main().maintains(PING));
    }

    /** An application whose compute, loop and tool each have every kind of grant that they can have. */
    private static ApplicationDefinition everything() {
        var loop = Loop.builder("steps", Long.class, Order.class)
                .reads(ORDERS)
                .reads(PRICE)
                .reads(CLAIM)
                .calls(HOLDER)
                .observes(RATE)
                .loops(EACH)
                .agents(HELPER)
                .maintains(SEAT)
                .commits(PING)
                .build();
        var tool = Tool.builder("work", "Work.", Order.class, String.class)
                .reads(PRICE)
                .reads(CLAIM)
                .observes(RATE)
                .loops(loop)
                .agents(HELPER)
                .maintains(SEAT)
                .commits(PING)
                .build();
        var compute = Compute.builder("part", Order.class, String.class)
                .reads(PRICE)
                .reads(CLAIM)
                .observes(RATE)
                .loops(loop)
                .agents(agent("worker", tool))
                .maintains(SEAT)
                .commits(PING)
                .build();
        var next = Decision.builder("next", ORDERS, String.class).reads(CLAIM).build();
        return ApplicationDefinition.of(
                "everything",
                main().calls(compute).reads(PRICE).reads(CLAIM).maintains(SEAT).commits(PING).build(),
                next);
    }

    private static void exported() {
        var part = function(Export.application(everything()), "part");
        equal(List.of("claim", "price"), part.getOutputsList());
        equal(List.of("rate"), part.getObservesList());
        equal(List.of("steps", "worker"), part.getCallsList());
        equal(List.of("seat"), part.getMaintainList());
        equal(List.of("ping"), part.getCommitList());
        equal(List.of("claim"), function(Export.application(everything()), "next").getOutputsList());
    }

    private static void accepted() throws Exception {
        var artifact = ApplicationOuterClass.Application.parseFrom(everything().buildArtifact());
        var turn = function(artifact, "worker$turn");
        equal(List.of("claim", "price"), turn.getOutputsList());
        equal(List.of("desk", "rate"), turn.getObservesList());
        equal(List.of("helper", "steps", "steps$range"), turn.getCallsList());
        equal(List.of("seat"), turn.getMaintainList());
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

        private final Deque<Step> steps = new ArrayDeque<>();
        private boolean assigned;

        Script on(Input.Builder input, Resume.Builder answer) {
            var resume = Output.newBuilder().setResume(answer.setToken(1)).build();
            steps.add(new Step(input.build(), resume));
            return this;
        }

        /** Runs the workflow, which has to return this JSON. */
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
                        .setRun(Run.newBuilder().setToken(1).setFn("main").setArgs("{\"id\":\"A\"}"))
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

    private static Input.Builder waits(long... handles) {
        var wait = Wait.newBuilder().setToken(1);
        for (long handle : handles) {
            wait.addHandles(handle);
        }
        return Input.newBuilder().setWait(wait);
    }

    private static Input.Builder inspects(long handle) {
        return Input.newBuilder().setInspect(Inspect.newBuilder().setToken(1).setHandle(handle));
    }

    private static Resume.Builder handle(long handle) {
        return Resume.newBuilder().setHandle(handle);
    }

    /** A job that asks for the rate, with handle 3, and holds the seat, with handle 4. */
    private static Script asked() {
        return new Script()
                .on(
                        Input.newBuilder()
                                .setObserve(ObserveRequest.newBuilder()
                                        .setToken(1)
                                        .setName("rate")
                                        .setArgs("[\"A\"]")),
                        handle(3))
                .on(
                        Input.newBuilder()
                                .setDeclare(Declare.newBuilder()
                                        .setToken(1)
                                        .setAction("seat")
                                        .setTarget("\"A\"")
                                        .setMaintain(true)),
                        handle(4));
    }

    private static Application asking(WorkflowHandler<Order, String> handler) {
        var main = main().observes(RATE).maintains(SEAT).build();
        var app = Application.builder(ApplicationDefinition.of("asking", main));
        app.bind(main).handle(handler);
        app.bind(RATE).handle(_ -> 1L);
        app.bind(SEAT).apply((_, _) -> "").undo((_, _) -> {});
        return app.build();
    }

    private static void mixed() throws Exception {
        var app = asking((ctx, order) -> {
            Effect<Long> rate = ctx.call(RATE, order.id());
            Effect<String> seat = ctx.maintain(SEAT, order.id());
            equal(Optional.empty(), ctx.outcome(rate));
            Effect<String> foreign = () -> "invented";
            fails(IllegalArgumentException.class, "belongs to the invocation", () -> ctx.awaitAll(rate, foreign));
            fails(IllegalArgumentException.class, "belongs to the invocation", () -> ctx.outcome(foreign));
            try {
                ctx.awaitAll(rate, seat);
                long cents = rate.await();
                return seat.await() + "/" + cents;
            } catch (EffectRefusedException refused) {
                throw new AssertionError(refused);
            }
        });
        asked().on(inspects(3), Resume.newBuilder())
                .on(waits(3, 4), Resume.newBuilder().addResults("250").addResults("\"12A\""))
                .on(waits(3), Resume.newBuilder().addResults("250"))
                .on(waits(4), Resume.newBuilder().addResults("\"12A\""))
                .returns("\"12A/250\"", app);
    }

    private static void failed() throws Exception {
        var app = asking((ctx, order) -> {
            Effect<Long> rate = ctx.call(RATE, order.id());
            Effect<String> seat = ctx.maintain(SEAT, order.id());
            try {
                ctx.awaitAll(rate, seat);
                return "";
            } catch (ObservationFailedException missing) {
                equal(Optional.of(new Effect.Refused<Long>("no rate")), ctx.outcome(rate));
                equal(Optional.of(new Effect.Returned<>("12A")), ctx.outcome(seat));
                return "observation: " + missing.getMessage();
            } catch (EffectRefusedException refused) {
                equal(Optional.of(new Effect.Unknown<>("timed out")), ctx.outcome(seat));
                return "action: " + refused.getMessage();
            }
        });
        asked().on(waits(3, 4), Resume.newBuilder().setRefusal("no rate").setObservationFailed(true))
                .on(inspects(3), Resume.newBuilder().setAnswer(Answer.newBuilder().setRefusal("no rate")))
                .on(inspects(4), Resume.newBuilder().setAnswer(Answer.newBuilder().setResult("\"12A\"")))
                .returns("\"observation: no rate\"", app);
        asked().on(waits(3, 4), Resume.newBuilder().setRefusal("full"))
                .on(inspects(4), Resume.newBuilder().setAnswer(Answer.newBuilder().setUnknown("timed out")))
                .returns("\"action: full\"", app);
    }

    private static void nothing() throws Exception {
        var main = main().commits(PING).build();
        var app = Application.builder(ApplicationDefinition.of("nothing", main));
        app.bind(PING).apply((_, _) -> null);
        app.bind(main).handle((ctx, order) -> {
            var ping = ctx.commit(PING, order.id());
            try {
                List<Void> receipts = ctx.awaitAll(List.of(ping));
                return receipts.size() + " " + receipts.getFirst() + " " + ping.await();
            } catch (EffectRefusedException refused) {
                throw new AssertionError(refused);
            }
        });
        var commit = Declare.newBuilder().setToken(1).setAction("ping").setTarget("\"A\"");
        new Script()
                .on(Input.newBuilder().setDeclare(commit), handle(3))
                .on(waits(3), Resume.newBuilder().addResults("null"))
                .on(waits(3), Resume.newBuilder().addResults("null"))
                .returns("\"1 null null\"", app.build());
    }

    private static Input.Builder reads(String source, String key) {
        return Input.newBuilder()
                .setRead(Read.newBuilder().setToken(1).setSource(source).setKey(key));
    }

    private static void results() throws Exception {
        var main = main().reads(PRICE).reads(CLAIM, SCREEN).build();
        var app = Application.builder(ApplicationDefinition.of("results", main));
        app.bind(PRICE).handle((_, _) -> 1L);
        app.bind(CLAIM).handle((_, _) -> Proposal.of(""));
        app.bind(SCREEN).handle((_, _) -> Proposal.of(new Boolean[0]));
        app.bind(main).handle((ctx, order) -> {
            long price = ctx.read(PRICE, order.id()).orElseThrow();
            Optional<String> claim = ctx.read(CLAIM, order.id());
            // Each record of a page has its own result under its own key.
            boolean passed = ctx.readItem(SCREEN, order.id()).orElseThrow();
            fails(IllegalArgumentException.class, "use readItem", () -> ctx.read(SCREEN, order.id()));
            return price + " " + claim.isPresent() + " " + passed;
        });
        new Script()
                .on(reads("@price", "A"), Resume.newBuilder().setValue("7"))
                .on(reads("@claim", "A"), Resume.newBuilder())
                .on(reads("@screen", "A"), Resume.newBuilder().setValue("true"))
                .returns("\"7 false true\"", app.build());
    }

    private static Application helped(WorkflowHandler<Order, String> handler) {
        var main = main().agents(HELPER).build();
        var app = Application.builder(ApplicationDefinition.of("helped", main));
        app.bind(main).handle(handler);
        app.bind(EACH).step((_, _, state, _) -> Iteration.stop(state));
        app.bind(DESK).reply(_ -> ModelReply.answer("{\"text\":\"\"}"));
        app.bind(HELPER).tool(COUNT, (_, _, _) -> "");
        return app.build();
    }

    private static void frozen() throws Exception {
        var app = helped((ctx, order) ->
                ctx.freeze(HELPER, order, "Go?").output().orElseThrow().text());
        var call = Call.newBuilder()
                .setToken(1)
                .setFn("helper")
                .setArgs("[{\"id\":\"A\"},\"Go?\"]")
                .setFreeze(true);
        String run = "{\"detail\":\"\",\"output\":{\"text\":\"go\"},\"proposals\":[],\"stopped\":null}";
        new Script()
                .on(Input.newBuilder().setCall(call), Resume.newBuilder().setValue(run))
                .returns("\"go\"", app);
    }

    private static void ranges() throws Exception {
        var app = helped((ctx, _) -> {
            var host = (Host) ctx;
            host.enter(Export.tool(COUNT), Map.of());
            host.leave();
            return "done";
        });
        var grants = ApplicationOuterClass.Function.newBuilder()
                .setName("count")
                .addCalls("each")
                .addCalls("each$range");
        var enter = EnterTool.newBuilder().setToken(1).setFunction(grants.build().toByteString());
        new Script()
                .on(Input.newBuilder().setEnterTool(enter), Resume.newBuilder())
                .on(
                        Input.newBuilder().setLeaveTool(LeaveTool.newBuilder().setToken(1)),
                        Resume.newBuilder().setLeft(Left.getDefaultInstance()))
                .returns("\"done\"", app);
    }
}
