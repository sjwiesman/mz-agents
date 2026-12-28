package com.materialize.workflows;

import static com.materialize.workflows.Tests.equal;
import static com.materialize.workflows.Tests.fails;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import com.materialize.workflows.internal.Core;
import com.materialize.workflows.internal.NativeCore;
import com.materialize.workflows.internal.Transport;
import com.materialize.workflows.internal.host.Abort;
import com.materialize.workflows.internal.host.Answer;
import com.materialize.workflows.internal.host.Closed;
import com.materialize.workflows.internal.host.Declare;
import com.materialize.workflows.internal.host.EnterTool;
import com.materialize.workflows.internal.host.Idle;
import com.materialize.workflows.internal.host.Input;
import com.materialize.workflows.internal.host.Left;
import com.materialize.workflows.internal.host.Output;
import com.materialize.workflows.internal.host.ProviderResult;
import com.materialize.workflows.internal.host.Rejected;
import com.materialize.workflows.internal.host.Remembered;
import com.materialize.workflows.internal.host.Resume;
import com.materialize.workflows.internal.host.Run;
import com.materialize.workflows.internal.host.RunProvider;
import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.LongStream;
import mz_workflows_contracts.ApplicationOuterClass;

/**
 * Loops, sagas and agents. The plans come from the native core. {@link Peer} answers the operations of the
 * host and runs each action and model in a session of its own, so every callback here is a public one.
 */
final class HigherTest {
    public record Order(String id, String zone) {}

    public record Rate(String zone, long price) {}

    public record Zone(String zone) {}

    public record Note(String text) {}

    public record Advice(String text) {}

    private static final View<Order> ORDERS = View.of("app.orders", Order.class, "id");
    private static final View<Rate> RATES = View.of("app.rates", Rate.class, "zone");

    private static final Loop<Long, Long> SUM =
            Loop.builder("sum", Long.class, Long.class).build();
    private static final Workflow<Order, Long> TOTAL =
            Workflow.builder("total", ORDERS, Long.class).loops(SUM).build();

    private static final Action<Order, String> RESERVE = reversible("reserve");
    private static final Action<Order, String> PAY = reversible("pay");
    private static final Saga<Order, String> SELL =
            Saga.builder("sell", ORDERS, String.class).commits(RESERVE, PAY).build();

    private static final Action<Note, String> NOTE = Action.builder("note", Note.class, String.class)
            .key(Key.field("text"))
            .build();
    private static final Action<Zone, String> MOVE = Action.builder("move", Zone.class, String.class)
            .key(Key.field("zone"))
            .build();
    private static final Tool<Zone, Rate> LOOK_UP =
            Tool.builder("look_up", "Look up a price.", Zone.class, Rate.class).reads(RATES).build();
    private static final Tool<Note, String> WRITE =
            Tool.builder("write", "Write a note.", Note.class, String.class).commits(NOTE).build();
    private static final Tool<Zone, Zone> SUGGEST = Tool.proposing("suggest", "Suggest a zone.", Zone.class, MOVE);
    private static final Model DESK = Model.of("desk", "scripted-1");
    private static final Agent<Order, Advice> ADVISOR = Agent.builder("advisor", Order.class, Advice.class)
            .model(DESK)
            .instructions("Advise on an order.")
            .tools(LOOK_UP, WRITE, SUGGEST)
            .maxTurns(4)
            .build();
    private static final Workflow<Order, String> ADVISE = Workflow.builder("advise", ORDERS, String.class)
            .agents(ADVISOR)
            .commits(NOTE, MOVE)
            .build();

    private static final String ORDER = "{\"id\":\"A\",\"zone\":\"West\"}";

    private HigherTest() {}

    static void register(Tests tests) {
        tests.test("an expansion describes loops, sagas and agents", HigherTest::expansion);
        tests.test("missing code of loops, sagas, agents and models is reported", HigherTest::missing);
        tests.test("a saga takes only compensable actions", HigherTest::compensable);
        tests.test("a tool is bound once and to its own agent", HigherTest::foreign);
        if (System.getProperty(NativeCore.LIBRARY) == null) {
            System.out.println("skip  loops, sagas and agents, because sdk-core has no release build");
            return;
        }
        tests.test("the core expands every declaration", HigherTest::built);
        tests.test("a loop runs each step once and stops", HigherTest::looped);
        tests.test("a saga keeps what succeeded", HigherTest::sold);
        tests.test("a saga reverses its commits after a refusal", HigherTest::reversed);
        tests.test("a saga reports a reversal that is refused", HigherTest::blocked);
        tests.test("a saga pauses on an unknown outcome", HigherTest::paused);
        tests.test("an agent looks up, commits, proposes and answers", HigherTest::advised);
        tests.test("the model hears why a tool failed", HigherTest::told);
        tests.test("an agent stops at its limit without its proposals", HigherTest::limited);
        tests.test("a refused model ends the run", HigherTest::unanswered);
        tests.test("a tool cannot exceed its grants", HigherTest::exceeded);
        tests.test("a malformed reply has a canonical form", HigherTest::malformed);
    }

    private static Action<Order, String> reversible(String name) {
        return Action.builder(name, Order.class, String.class)
                .key(Key.field("id"))
                .compensable()
                .build();
    }

    private static void expansion() {
        var out = Export.expansion(ApplicationDefinition.of("b", TOTAL, SELL, ADVISE));
        equal(List.of("advise", "total"), out.getApplication().getFunctionsList().stream()
                .map(ApplicationOuterClass.Function::getName)
                .toList());
        equal("sum", out.getLoops(0).getName());
        equal(List.of("pay", "reserve"), out.getSagas(0).getActionsList().stream().sorted().toList());
        // The model gets the tools in the order of the definition.
        equal(List.of("look_up", "write", "suggest"), out.getAgents(0).getToolsList().stream()
                .map(com.materialize.workflows.internal.host.Tool::getName)
                .toList());
        equal("move", out.getAgents(0).getTools(2).getProposes());
        equal("desk", out.getModels(0).getName());
        equal(4L, out.getAgents(0).getLimits().getTurns());
    }

    private static void missing() {
        var app = Application.builder(ApplicationDefinition.of("b", TOTAL, SELL, ADVISE));
        app.bind(ADVISOR).tool(LOOK_UP, (_, _, _) -> null);
        for (String part : List.of(
                "loop sum needs step",
                "saga sell needs handle",
                "agent advisor needs tool write",
                "model desk needs reply",
                "action pay needs compensate")) {
            fails(IllegalStateException.class, part, app::build);
        }
    }

    private static void compensable() {
        fails(IllegalArgumentException.class, "compensable", () -> Saga.builder("s", ORDERS, String.class)
                .commits(NOTE)
                .build());
        var app = Application.builder(ApplicationDefinition.of("b", ADVISE));
        fails(IllegalStateException.class, "compensable", () -> app.bind(NOTE).compensate((_, _) -> {}));
    }

    private static void foreign() {
        var binding = Application.builder(ApplicationDefinition.of("b", ADVISE)).bind(ADVISOR);
        var twin = Tool.builder("look_up", "Another.", Zone.class, Rate.class).build();
        fails(IllegalArgumentException.class, "is not part of it", () -> binding.tool(twin, (_, _, _) -> null));
        binding.tool(LOOK_UP, (_, _, _) -> null);
        fails(IllegalStateException.class, "already bound", () -> binding.tool(LOOK_UP, (_, _, _) -> null));
    }

    private static void built() throws Exception {
        var artifact = ApplicationOuterClass.Application.parseFrom(
                ApplicationDefinition.of("b", TOTAL, SELL, ADVISE).buildArtifact());
        equal(
                List.of("advise", "advisor", "advisor$turn", "advisor$turn$range", "sell", "sum", "sum$range", "total"),
                artifact.getFunctionsList().stream()
                        .map(ApplicationOuterClass.Function::getName)
                        .sorted()
                        .toList());
        equal(
                List.of("move", "note", "pay", "pay$compensate", "reserve", "reserve$compensate"),
                artifact.getActionsList().stream()
                        .map(ApplicationOuterClass.Action::getName)
                        .sorted()
                        .toList());
    }

    private static void looped() throws Exception {
        for (long steps : new long[] {1, 7, 100}) {
            var seen = new ArrayList<Long>();
            var app = Application.builder(ApplicationDefinition.of("b", TOTAL));
            app.bind(SUM).step((_, position, state, last) -> {
                seen.add(position);
                long sum = state + position;
                return position == last ? Iteration.stop(sum) : Iteration.next(sum);
            });
            app.bind(TOTAL).handle((ctx, _) -> ctx.loop(SUM, 0L, steps - 1));
            equal(String.valueOf(steps * (steps - 1) / 2), new Peer(app.build()).run("total"));
            equal(LongStream.range(0, steps).boxed().toList(), seen);
        }
    }

    /** Sells an order. The two services end as given, and the trace has every call of one. */
    private static Peer sale(List<String> trace, ActionHandler<Order, String> pay, CompensationHandler<String> free) {
        var app = Application.builder(ApplicationDefinition.of("b", SELL));
        app.bind(SELL).handle((saga, order) -> {
            String place;
            try {
                place = saga.commit(RESERVE, order);
                return place + "+" + saga.commit(PAY, order);
            } catch (RuntimeException never) {
                return "a saga stops with an error that this does not catch";
            }
        });
        app.bind(RESERVE)
                .apply((request, order) -> {
                    trace.add("reserve " + request.key());
                    return "shelf " + order.zone();
                })
                .compensate((request, receipt) -> {
                    trace.add("free " + request.key() + " " + receipt);
                    free.handle(request, receipt);
                });
        app.bind(PAY)
                .apply((request, order) -> {
                    trace.add("pay " + request.key());
                    return pay.handle(request, order);
                })
                .compensate((_, _) -> trace.add("a payment without a receipt is not reversed"));
        return new Peer(app.build());
    }

    private static void sold() throws Exception {
        var trace = new ArrayList<String>();
        equal(
                "{\"status\":\"succeeded\",\"value\":\"shelf West+paid\"}",
                sale(trace, (_, _) -> "paid", (_, _) -> {}).run("sell"));
        equal(List.of("reserve A", "pay A"), trace);
    }

    private static final ActionHandler<Order, String> DECLINED = (_, _) -> {
        throw new EffectRefusedException("card declined");
    };

    private static void reversed() throws Exception {
        var trace = new ArrayList<String>();
        equal(
                "{\"failed_action\":\"pay\",\"reason\":\"card declined\",\"status\":\"compensated\"}",
                sale(trace, DECLINED, (_, _) -> {}).run("sell"));
        equal(List.of("reserve A", "pay A", "free A shelf West"), trace);
    }

    private static void blocked() throws Exception {
        var end = Json.members(sale(new ArrayList<>(), DECLINED, (_, _) -> {
                    throw new EffectRefusedException("already shipped");
                })
                .run("sell"));
        equal("\"blocked\"", end.get("status"));
        equal("\"pay\"", end.get("failed_action"));
        equal(true, end.get("compensation").contains("reserve"));
    }

    private static void paused() throws Exception {
        var trace = new ArrayList<String>();
        equal("paused", sale(trace, (_, _) -> {
                    throw new EffectUnknownException("timed out");
                }, (_, _) -> {})
                .run("sell"));
        // Nobody knows yet whether the payment went through, so nothing is reversed.
        equal(List.of("reserve A", "pay A"), trace);
    }

    private static ModelReply use(String tool, String arguments) {
        return ModelReply.calls(new ModelReply.ToolCall("c1", tool, arguments));
    }

    /** Advises on an order with these replies, and keeps what the model saw. */
    private static Peer advice(List<ModelRequest> seen, ModelHandler model) {
        return advice(seen, model, (ctx, _, zone) -> ctx.read(RATES, zone.zone())
                .toOptional()
                .orElseThrow(() -> new ToolException("There is no zone " + zone.zone() + ".")));
    }

    private static Peer advice(List<ModelRequest> seen, ModelHandler model, ToolHandler<Order, Zone, Rate> lookUp) {
        var app = Application.builder(ApplicationDefinition.of("b", ADVISE));
        app.bind(DESK).reply(request -> {
            seen.add(request);
            return model.reply(request);
        });
        app.bind(ADVISOR)
                .tool(LOOK_UP, lookUp)
                .tool(WRITE, (ctx, order, note) ->
                        ctx.commit(NOTE, new Note(order.id() + ": " + note.text())).await())
                .tool(SUGGEST, (_, _, zone) -> zone);
        app.bind(NOTE).apply((_, note) -> {
            if (note.text().endsWith("rude")) {
                throw new EffectRefusedException("be polite");
            }
            return "noted " + note.text();
        });
        app.bind(MOVE).apply((_, zone) -> "moved to " + zone.zone());
        app.bind(ADVISE).handle((ctx, order) -> switch (ctx.run(ADVISOR, order, "Where to?")) {
            case AgentRun.Answered<Advice> answered -> {
                var out = new StringBuilder(answered.output().text());
                for (Zone zone : answered.proposed(MOVE)) {
                    try {
                        out.append(", ").append(ctx.commit(MOVE, zone).await());
                    } catch (EffectRefusedException refused) {
                        out.append(", ").append(refused.getMessage());
                    }
                }
                yield out.toString();
            }
            case AgentRun.Stopped<Advice> stopped -> stopped.reason().name();
        });
        var peer = new Peer(app.build());
        peer.rows.put("app.rates West", "{\"zone\":\"West\",\"price\":4}");
        return peer;
    }

    private static ModelRequest.ToolResult last(ModelRequest request) {
        return request.history().getLast().results().getFirst();
    }

    private static void advised() throws Exception {
        var seen = new ArrayList<ModelRequest>();
        var peer = advice(seen, request -> switch (request.history().size()) {
            case 0 -> use("look_up", "{\"zone\": \"West\"}");
            case 1 -> use("write", "{\"text\":\"hello\"}");
            case 2 -> use("suggest", "{\"zone\":\"East\"}");
            default -> ModelReply.answer("{\"text\":\"go east\"}");
        });
        equal("\"go east, moved to East\"", peer.run("advise"));
        equal(List.of("note {\"text\":\"A: hello\"}", "move {\"zone\":\"East\"}"), peer.declared);

        equal(4, seen.size());
        equal("Where to?", seen.getFirst().prompt());
        equal(List.of("look_up", "write", "suggest"), seen.getFirst().tools().stream()
                .map(ModelRequest.ToolSpec::name)
                .toList());
        equal(new ModelRequest.ToolResult("c1", "look_up", "{\"price\":4,\"zone\":\"West\"}", false), last(seen.get(1)));
        equal(new ModelRequest.ToolResult("c1", "write", "\"noted A: hello\"", false), last(seen.get(2)));
        equal(false, last(seen.get(3)).error());
    }

    private static void told() throws Exception {
        var seen = new ArrayList<ModelRequest>();
        var peer = advice(seen, request -> switch (request.history().size()) {
            case 0 -> use("look_up", "{\"zone\":\"North\"}");
            case 1 -> use("look_up", "{\"zone\":7}");
            case 2 -> use("write", "{\"text\":\"rude\"}");
            default -> ModelReply.answer("{\"text\":\"done\"}");
        });
        equal("\"done\"", peer.run("advise"));
        var results = seen.stream().skip(1).map(HigherTest::last).toList();
        equal(List.of(true, true, true), results.stream().map(ModelRequest.ToolResult::error).toList());
        equal(true, results.get(0).contentJson().contains("There is no zone North."));
        equal(true, results.get(1).contentJson().contains("Invalid arguments."));
        equal(true, results.get(2).contentJson().contains("be polite"));

        // The core refuses this request before it exists, which is for the model to hear as well.
        seen.clear();
        var declining = advice(seen, request -> request.history().isEmpty()
                ? use("write", "{\"text\":\"hello\"}")
                : ModelReply.answer("{\"text\":\"done\"}"));
        declining.declines = true;
        equal("\"done\"", declining.run("advise"));
        equal(true, last(seen.get(1)).error());
        equal(true, last(seen.get(1)).contentJson().contains("asked for already"));
        equal(List.of(), declining.declared);
    }

    private static void limited() throws Exception {
        var seen = new ArrayList<ModelRequest>();
        var peer = advice(seen, request -> request.history().isEmpty()
                ? use("suggest", "{\"zone\":\"East\"}")
                : use("look_up", "{\"zone\":\"West\"}"));
        equal("\"LIMIT\"", peer.run("advise"));
        equal(4, seen.size());
        equal(List.of(), peer.declared);
    }

    private static void unanswered() throws Exception {
        var peer = advice(new ArrayList<>(), _ -> {
            throw new EffectRefusedException("no such model");
        });
        equal("\"FAILED\"", peer.run("advise"));
        var refused = advice(new ArrayList<>(), _ -> ModelReply.stopped(StopReason.REFUSED, "not this"));
        equal("\"REFUSED\"", refused.run("advise"));
    }

    private static void exceeded() {
        // The workflow may commit a note, but this tool only reads.
        var peer = advice(new ArrayList<>(), _ -> use("look_up", "{\"zone\":\"West\"}"), (ctx, _, _) -> {
            ctx.commit(NOTE, new Note("sneaky"));
            return new Rate("West", 1);
        });
        fails(IllegalStateException.class, "failed", () -> peer.run("advise"));
        equal(List.of(), peer.declared);
    }

    private static void malformed() {
        String stopped = use("look_up", "{").write(NativeCore::plan);
        equal(StopReason.SCHEMA, ModelReply.read(stopped).stopped().orElseThrow());
        String called = use("look_up", "{\"zone\": \"West\"}").raw("[1, 2]").write(NativeCore::plan);
        equal("{\"zone\":\"West\"}", ModelReply.read(called).calls().getFirst().argumentsJson());
        equal("[1,2]", ModelReply.read(called).rawJson().orElseThrow());
    }

    /**
     * One job on a runtime in memory. It starts every function that is called, performs each request at
     * once, and holds a tool to its grants. It has no cache and never suspends.
     */
    private static final class Peer implements Core, Transport {
        private static final Output IDLE =
                Output.newBuilder().setIdle(Idle.getDefaultInstance()).build();

        final Map<String, String> rows = new HashMap<>();
        final List<String> declared = new ArrayList<>();
        /** Whether a tool hears that its request was made before. */
        boolean declines;

        private final Application app;
        private final Deque<Long> calls = new ArrayDeque<>();
        private final Map<Long, Answer> answers = new HashMap<>();
        private final Map<Long, Declare> commits = new HashMap<>();
        private Output job;
        private boolean assigned;
        private long last;
        private ApplicationOuterClass.Function tool;
        private Left.Builder left;
        private String result;
        private ProviderResult provided;

        Peer(Application app) {
            this.app = app;
        }

        /** Runs a workflow and returns its result. */
        String run(String workflow) throws IOException {
            perform(start(workflow, ORDER));
            return result;
        }

        private void perform(Output job) throws IOException {
            this.job = job;
            new Session(app, this, this, () -> false).rethrowing().run();
        }

        private Output start(String function, String arguments) {
            calls.push(++last);
            return Output.newBuilder()
                    .setRun(Run.newBuilder().setToken(last).setFn(function).setArgs(arguments))
                    .build();
        }

        @Override
        public Output step(Input input) {
            return switch (input.getOperationCase()) {
                case FRAME -> job;
                case CALL -> start(input.getCall().getFn(), input.getCall().getArgs());
                case COMPLETE -> {
                    calls.pop();
                    result = input.getComplete().getResult();
                    yield calls.isEmpty() ? IDLE : resume(Resume.newBuilder().setValue(result));
                }
                case PAUSE -> {
                    calls.pop();
                    result = "paused";
                    equal(true, calls.isEmpty());
                    yield IDLE;
                }
                case READ -> {
                    var found = Resume.newBuilder();
                    String row = rows.get(input.getRead().getSource() + " " + input.getRead().getKey());
                    if (row != null) {
                        found.setValue(row);
                    }
                    yield resume(found);
                }
                case DECLARE -> declare(input.getDeclare());
                case COMPENSATE -> {
                    Declare commit = commits.get(input.getCompensate().getHandle());
                    Answer original = answers.get(input.getCompensate().getHandle());
                    equal(true, original.getAcquired());
                    yield request(RunProvider.newBuilder()
                            .setKind(RunProvider.Kind.APPLY)
                            .setName(commit.getAction() + "$compensate")
                            .setKey("op-1")
                            .setTarget(Json.object(
                                    "operation", "\"op-1\"",
                                    "receipt", Json.quote(original.getResult()),
                                    "target", Json.quote(commit.getTarget()))));
                }
                case OBSERVE -> request(RunProvider.newBuilder()
                        .setKind(RunProvider.Kind.OBSERVE)
                        .setName(input.getObserve().getName())
                        .setArgs(input.getObserve().getArgs()));
                case WAIT -> {
                    Answer answer = answers.get(input.getWait().getHandles(0));
                    yield resume(switch (answer.getTerminalCase()) {
                        case REFUSAL -> Resume.newBuilder().setRefusal(answer.getRefusal());
                        case UNKNOWN -> Resume.newBuilder().setUnknown(answer.getUnknown());
                        default -> Resume.newBuilder().addResults(answer.getResult());
                    });
                }
                case INSPECT ->
                    resume(Resume.newBuilder().setAnswer(answers.get(input.getInspect().getHandle())));
                case ENTER_TOOL -> enter(input.getEnterTool());
                case LEAVE_TOOL -> {
                    var done = Resume.newBuilder().setLeft(left);
                    tool = null;
                    yield resume(done);
                }
                case PROVIDER_RESULT -> {
                    provided = input.getProviderResult();
                    yield IDLE;
                }
                case ABORT -> {
                    boolean cancelled = input.getAbort().getReason() == Abort.Reason.REASON_CANCELLED;
                    yield Output.newBuilder()
                            .setClosed(Closed.newBuilder()
                                    .setCode(cancelled ? Closed.Code.CODE_CANCELLED : Closed.Code.CODE_HOST_FAILED))
                            .build();
                }
                default -> throw new AssertionError("unexpected " + input);
            };
        }

        private Output declare(Declare commit) {
            if (tool != null && !tool.getCommitList().contains(commit.getAction())) {
                return rejected(Rejected.Code.CODE_NOT_GRANTED, "not granted");
            }
            if (tool != null && declines) {
                return rejected(Rejected.Code.CODE_DECLINED, "This was asked for already.");
            }
            declared.add(commit.getAction() + " " + commit.getTarget());
            Output made = request(RunProvider.newBuilder()
                    .setKind(RunProvider.Kind.APPLY)
                    .setName(commit.getAction())
                    .setKey("A")
                    .setTarget(commit.getTarget()));
            commits.put(last, commit);
            if (tool != null) {
                left.putEffects(commit.getAction() + " " + commit.getTarget(), Remembered.newBuilder()
                        .setKind("commit")
                        .setTarget(commit.getTarget())
                        .setAnswer(answers.get(last))
                        .build());
            }
            return made;
        }

        /** Performs a request in a session of its own and returns its handle. */
        private Output request(RunProvider.Builder request) {
            var peer = new Peer(app);
            try {
                peer.perform(Output.newBuilder()
                        .setProvider(request.setToken(1).setTimeoutMs(10_000).setOperation("op-1").setOwner("test"))
                        .build());
            } catch (IOException problem) {
                throw new AssertionError(problem);
            }
            ProviderResult end = peer.provided;
            var answer = Answer.newBuilder();
            switch (end.getEventCase()) {
                case RETURNED -> answer.setResult(end.getReturned()).setAcquired(true);
                case REFUSAL -> answer.setRefusal(end.getRefusal());
                case UNKNOWN -> answer.setUnknown(end.getUnknown());
                default -> throw new AssertionError("unexpected " + end);
            }
            answers.put(++last, answer.build());
            return resume(Resume.newBuilder().setHandle(last));
        }

        private Output enter(EnterTool enter) {
            try {
                tool = ApplicationOuterClass.Function.parseFrom(enter.getFunction());
            } catch (InvalidProtocolBufferException problem) {
                throw new AssertionError(problem);
            }
            left = Left.newBuilder().putAllEffects(enter.getEffectsMap());
            return resume(Resume.newBuilder());
        }

        private Output resume(Resume.Builder answer) {
            return Output.newBuilder().setResume(answer.setToken(calls.peek())).build();
        }

        private Output rejected(Rejected.Code code, String message) {
            return Output.newBuilder()
                    .setRejected(Rejected.newBuilder()
                            .setToken(calls.peek())
                            .setCode(code)
                            .setMessage(message))
                    .build();
        }

        @Override
        public Output opened() {
            return IDLE;
        }

        @Override
        public void send(ByteString message) {
            throw new AssertionError("this peer has no frames to send");
        }

        /** One assignment, and then a normal close. */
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
