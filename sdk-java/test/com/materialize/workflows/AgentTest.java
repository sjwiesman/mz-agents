package com.materialize.workflows;

import static com.materialize.workflows.Tests.equal;
import static com.materialize.workflows.Tests.fails;

import com.materialize.workflows.internal.NativeCore;
import com.materialize.workflows.internal.host.Answer;
import com.materialize.workflows.internal.host.Left;
import com.materialize.workflows.internal.host.Remembered;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.Set;
import mz_workflows_contracts.ApplicationOuterClass;

/**
 * Agents over a view, their prompt and account, and what their tools can do. The plans come from the native
 * core. {@link Runtime} stands in for the session and runs the generated callbacks by name.
 */
final class AgentTest {
    /** The array lets a callback change its own copy. */
    public record Load(String id, String[] docks) {}

    public record Dock(String dock) {}

    public record Page(String text) {}

    public record Plan(String dock) {}

    private static final View<Load> LOADS = View.of("app.loads", Load.class, "id");
    private static final Action<Dock, Dock> RESERVE =
            Action.allocation("reserve", Dock.class).key(Key.field("dock")).build();
    private static final Action<Page, Void> NOTIFY =
            Action.builder("notify", Page.class, Void.class).key(Key.field("text")).build();
    private static final Model DESK = Model.of("desk", "scripted-1");

    private static final Tool<Dock, String> HOLD =
            Tool.builder("hold", "Hold a dock.", Dock.class, String.class).maintains(RESERVE).build();
    private static final Tool<Page, Void> TELL =
            Tool.builder("tell", "Page a person.", Page.class, Void.class).commits(NOTIFY).build();
    private static final Tool<Dock, Dock> SUGGEST =
            Tool.proposing("suggest", "Suggest a dock.", Dock.class, RESERVE);

    private static final Agent<Load, Plan> DISPATCHER = Agent.over("dispatcher", LOADS, Plan.class)
            .model(DESK)
            .instructions("Hold one dock.")
            .tools(HOLD, TELL, SUGGEST)
            .maintains(RESERVE)
            .commits(NOTIFY)
            .maxRequestBytes(100_000)
            .build();
    private static final ApplicationDefinition DEFINITION = ApplicationDefinition.of("agents", DISPATCHER);

    /** As from Materialize, with its own spacing and order and with a column that the record leaves out. */
    private static final String ROW = "{\"docks\": [\"A\", \"B\"], \"weight\": 7, \"id\": \"L1\"}";

    private AgentTest() {}

    static void register(Tests tests) {
        tests.test("an agent over a view lists what its tools change", AgentTest::listed);
        tests.test("an agent over a view brings its view and is described", AgentTest::described);
        tests.test("a prompt is bound exactly if an agent is over a view", AgentTest::prompted);
        if (System.getProperty(NativeCore.LIBRARY) == null) {
            System.out.println("skip  agents over a view, because sdk-core has no release build");
            return;
        }
        tests.test("the core makes a workflow of an agent over a view", AgentTest::built);
        tests.test("an agent over a view holds, commits, proposes and answers", AgentTest::followed);
        tests.test("a request above the limit is not sent", AgentTest::oversized);
        tests.test("an agent without tools only answers", AgentTest::toolless);
        tests.test("a tool runs another agent that holds", AgentTest::nested);
        tests.test("a prompt or an account that is null fails", AgentTest::absent);
    }

    private static Agent.Builder<Load, Plan> over(String name) {
        return Agent.over(name, LOADS, Plan.class).model(DESK).instructions("Plan.");
    }

    private static Agent.Builder<Load, Plan> with(String name) {
        return Agent.builder(name, Load.class, Plan.class).model(DESK).instructions("Plan.");
    }

    private static void listed() {
        var type = IllegalArgumentException.class;
        fails(type, "a view is required", () -> Agent.over("a", null, Plan.class));
        fails(type, "must list action reserve in maintains", () -> over("a").tools(HOLD).build());
        fails(type, "must list action notify in commits", () -> over("a").tools(TELL).build());
        // A hold is no commit, so one list does not stand for the other.
        fails(type, "in maintains", () -> over("a").tools(HOLD).commits(RESERVE).build());
        fails(type, "declare action notify as undoable", () -> over("a").maintains(NOTIFY));
        fails(type, "on whatever runs it", () -> with("a").tools(TELL).commits(NOTIFY).build());
        fails(type, "on whatever runs it", () -> with("a").tools(HOLD).maintains(RESERVE).build());
        fails(type, "request_bytes is at least 1", () -> over("a").maxRequestBytes(0));

        // A proposal changes nothing, so nobody has to list its action.
        equal(List.of(), over("a").tools(SUGGEST).build().grants().holds());
        equal(true, with("a").tools(HOLD, TELL).build().over().isEmpty());
    }

    private static void described() {
        var out = Export.expansion(DEFINITION);
        equal("app.loads", out.getApplication().getViews(0).getName());
        equal(0, out.getApplication().getFunctionsCount());
        var agent = out.getAgents(0);
        equal(false, agent.hasCase());
        equal("app.loads", agent.getOver());
        equal(List.of("reserve"), agent.getMaintainList());
        equal(List.of("notify"), agent.getCommitList());
        equal(100_000L, agent.getLimits().getRequestBytes());
        equal(false, agent.getLimits().hasTurns());
        equal(List.of("reserve"), agent.getTools(0).getGrants().getMaintainList());
        equal("reserve", agent.getTools(2).getProposes());
    }

    private static void prompted() {
        var type = IllegalStateException.class;
        fails(type, "agent dispatcher needs prompt", () -> Application.builder(DEFINITION).build());

        var binding = Application.builder(DEFINITION).bind(DISPATCHER);
        binding.prompt(Load::id).account(Load::id);
        fails(type, "prompt is already bound", () -> binding.prompt(Load::id));
        fails(type, "account is already bound", () -> binding.account(Load::id));

        var called = with("called").build();
        var other = Application.builder(ApplicationDefinition.of("b", called)).bind(called);
        fails(type, "only an agent over a view", () -> other.prompt(Load::id));
        other.account(Load::id);
    }

    private static void built() throws Exception {
        var artifact = ApplicationOuterClass.Application.parseFrom(DEFINITION.buildArtifact());
        var functions = artifact.getFunctionsList();
        equal(
                Set.of("dispatcher", "dispatcher$turn", "dispatcher$turn$range"),
                Set.copyOf(functions.stream()
                        .map(ApplicationOuterClass.Function::getName)
                        .toList()));
        for (var function : functions) {
            equal(List.of("reserve"), function.getMaintainList());
            equal(List.of("notify"), function.getCommitList());
            if (function.getName().equals("dispatcher")) {
                equal("app.loads", function.getWorkflow().getOver());
            }
        }
    }

    private static ModelReply use(String tool, String arguments) {
        return ModelReply.calls(new ModelReply.ToolCall("c1", tool, arguments));
    }

    private static ModelRequest.ToolResult last(ModelRequest request) {
        return request.history().getLast().results().getFirst();
    }

    /** Reads a run that has to have an answer. */
    private static AgentRun.Answered<Plan> answered(String json) {
        return (AgentRun.Answered<Plan>) AgentRuns.read(json, Plan.class);
    }

    /** Returns the first dock and overwrites it, which no other callback may notice. */
    private static String take(Load load) {
        String first = load.docks()[0];
        load.docks()[0] = "changed";
        return first;
    }

    private static void followed() throws Exception {
        var seen = new ArrayList<ModelRequest>();
        var app = Application.builder(DEFINITION);
        app.bind(RESERVE).rules(_ -> List.of());
        app.bind(NOTIFY).apply((_, _) -> null);
        app.bind(DISPATCHER)
                .prompt(load -> "Place " + load.id() + " at " + take(load))
                .account(load -> "docks-" + take(load))
                .tool(HOLD, (ctx, load, dock) -> {
                    equal("A", take(load));
                    return ctx.maintain(RESERVE, dock).await().dock();
                })
                .tool(TELL, (ctx, load, page) -> {
                    equal("A", take(load));
                    return ctx.commit(NOTIFY, page).await();
                })
                .tool(SUGGEST, (_, _, dock) -> dock);
        app.bind(DESK).reply(request -> {
            seen.add(request);
            return switch (request.history().size()) {
                case 0 -> use("hold", "{\"dock\":\"A\"}");
                case 1 -> use("tell", "{\"text\":\"held\"}");
                case 2 -> use("suggest", "{\"dock\":\"B\"}");
                default -> ModelReply.answer("{\"dock\":\"A\"}");
            };
        });
        var runtime = new Runtime(app.build());
        var run = answered(runtime.run("dispatcher", ROW));

        equal(new Plan("A"), run.output());
        equal(List.of(new Dock("B")), run.proposed(RESERVE));
        equal(List.of("maintain reserve {\"dock\":\"A\"}", "commit notify {\"text\":\"held\"}"), runtime.asked);
        equal(4, seen.size());
        for (ModelRequest request : seen) {
            equal("Place L1 at A", request.prompt());
            equal("docks-A", request.account());
            equal("dispatcher", request.agent());
        }
        equal("\"A\"", last(seen.get(1)).contentJson());
        // An action without a receipt has no result to show.
        equal("\"Done.\"", last(seen.get(2)).contentJson());
        equal(false, last(seen.get(3)).error());
        // Each tool starts from what the run has asked for so far, which includes holds.
        equal(
                List.of(Set.of(), Set.of("reserve/A"), Set.of("reserve/A", "notify/held")),
                runtime.entered.stream().map(Map::keySet).map(Set::copyOf).toList());
        equal("maintain", runtime.entered.get(1).get("reserve/A").getKind());
    }

    private static void oversized() throws Exception {
        var small = over("small").maxRequestBytes(10).build();
        var app = Application.builder(ApplicationDefinition.of("b", small));
        app.bind(small).prompt(Load::id);
        app.bind(DESK).reply(_ -> {
            throw new AssertionError("the request is too large to send");
        });
        var run = AgentRuns.read(new Runtime(app.build()).run("small", ROW), Plan.class);
        var stopped = (AgentRun.Stopped<Plan>) run;
        equal(StopReason.LIMIT, stopped.reason());
        equal(true, stopped.detail().startsWith("the request reached "));
    }

    private static void toolless() throws Exception {
        var plain = over("plain").tools().build();
        var definition = ApplicationDefinition.of("b", plain);
        equal(true, definition.buildArtifact().length > 0);
        var app = Application.builder(definition);
        app.bind(plain).prompt(Load::id);
        app.bind(DESK).reply(request -> {
            equal(List.of(), request.tools());
            // Without a function for it, the name of the agent is the account.
            equal("plain", request.account());
            return ModelReply.answer("{\"dock\":\"" + request.prompt() + "\"}");
        });
        equal(new Plan("L1"), answered(new Runtime(app.build()).run("plain", ROW)).output());
    }

    private static void nested() throws Exception {
        var inner = with("inner").tools(HOLD).build();
        var ask = Tool.builder("ask", "Ask a helper.", Dock.class, String.class)
                .agents(inner)
                .maintains(RESERVE)
                .build();
        fails(IllegalArgumentException.class, "in maintains", () -> over("outer").tools(ask).build());
        var outer = over("outer").tools(ask).maintains(RESERVE).build();
        var definition = ApplicationDefinition.of("b", outer);
        equal(true, definition.buildArtifact().length > 0);

        var app = Application.builder(definition);
        app.bind(RESERVE).rules(_ -> List.of());
        app.bind(inner)
                .account(load -> "inner-" + load.id())
                .tool(HOLD, (ctx, _, dock) -> ctx.maintain(RESERVE, dock).await().dock());
        app.bind(outer)
                .prompt(Load::id)
                .tool(ask, (ctx, load, dock) -> switch (ctx.run(inner, load, "Hold " + dock.dock())) {
                    case AgentRun.Answered<Plan> answered -> answered.output().dock();
                    case AgentRun.Stopped<Plan> stopped -> throw new AssertionError(stopped);
                });
        var accounts = new ArrayList<String>();
        app.bind(DESK).reply(request -> {
            accounts.add(request.account());
            if (!request.history().isEmpty()) {
                return ModelReply.answer("{\"dock\":" + last(request).contentJson() + "}");
            }
            return use(request.agent().equals("outer") ? "ask" : "hold", "{\"dock\":\"B\"}");
        });
        var runtime = new Runtime(app.build());
        equal(new Plan("B"), answered(runtime.run("outer", ROW)).output());
        equal(List.of("maintain reserve {\"dock\":\"B\"}"), runtime.asked);
        equal(List.of("outer", "inner-L1", "inner-L1", "outer"), accounts);
    }

    private static void absent() {
        var plain = over("plain").build();
        var definition = ApplicationDefinition.of("b", plain);
        var silent = Application.builder(definition);
        silent.bind(plain).prompt(_ -> null);
        silent.bind(DESK).reply(_ -> ModelReply.answer("{\"dock\":\"A\"}"));
        fails(
                IllegalStateException.class,
                "agent plain: the prompt is null",
                () -> new Runtime(silent.build()).run("plain", ROW));

        var free = Application.builder(definition);
        free.bind(plain).prompt(Load::id).account(_ -> null);
        free.bind(DESK).reply(_ -> ModelReply.answer("{\"dock\":\"A\"}"));
        fails(
                IllegalStateException.class,
                "agent plain: the account is null",
                () -> new Runtime(free.build()).run("plain", ROW));
    }

    /**
     * Runs the generated callbacks of an application in memory. Every request goes through at once. A proxy
     * implements only the operations that agents use, and any other one fails the test.
     */
    private static final class Runtime implements InvocationHandler {
        /** Each request for an action, in order. */
        final List<String> asked = new ArrayList<>();
        /** What the run had asked for when each tool started. */
        final List<Map<String, Remembered>> entered = new ArrayList<>();
        /** The receipt of each request. Its index is the handle. */
        private final List<Object> receipts = new ArrayList<>();

        private final Application app;
        private final Host host;
        /** The running tools. One that runs an agent has those of the agent inside it. */
        private final Deque<Left.Builder> tools = new ArrayDeque<>();

        Runtime(Application app) {
            this.app = app;
            this.host = (Host) Proxy.newProxyInstance(Host.class.getClassLoader(), new Class<?>[] {Host.class}, this);
        }

        String run(String function, String arguments) throws EffectUnknownException {
            return app.callbacks().generated().get(function).run(host, arguments);
        }

        @Override
        public Object invoke(Object proxy, Method method, Object[] given) throws Exception {
            return switch (method.getName()) {
                case "plan" ->
                    new com.materialize.workflows.Plan((String) given[0], NativeCore::plan, (String) given[1]);
                case "invoke" -> run((String) given[0], (String) given[1]);
                case "run" -> run((Agent<?, ?>) given[0], given[1], (String) given[2]);
                case "observe" -> answer(app.callbacks().observers().get((String) given[0]), (String) given[1]);
                case "enter" -> {
                    var effects = enter(given[1]);
                    entered.add(effects);
                    tools.push(Left.newBuilder().putAllEffects(effects));
                    yield null;
                }
                case "leave" -> tools.pop().build();
                case "await" -> receipts.get(Math.toIntExact((Long) given[0]));
                case "maintain", "commit" -> request(method.getName(), (Action<?, ?>) given[0], given[1]);
                default -> throw new AssertionError("unexpected " + method);
            };
        }

        @SuppressWarnings("unchecked") // Host.enter takes a map of this type.
        private static Map<String, Remembered> enter(Object effects) {
            return Map.copyOf((Map<String, Remembered>) effects);
        }

        private <O> AgentRun<O> run(Agent<?, O> agent, Object subject, String prompt) throws EffectUnknownException {
            String arguments = Json.array(Json.write(subject, agent.subject()), Json.quote(prompt));
            return AgentRuns.read(run(agent.name(), arguments), agent.output());
        }

        private static <I, R> String answer(Callbacks.Observer<I, ?, R> observer, String arguments) throws Exception {
            return observer.write(observer.answer(observer.question(arguments)).value(), NativeCore::plan);
        }

        /** The receipt of an allocation is its target, and the other action has none. */
        private Effect<?> request(String kind, Action<?, ?> action, Object target) {
            String json = Json.write(target, action.target());
            boolean empty = action.receipt() == Void.class;
            asked.add(kind + " " + action.name() + " " + json);
            String key = action.name() + "/" + Json.text(Json.members(json).values().iterator().next());
            tools.element().putEffects(key, Remembered.newBuilder()
                    .setKind(kind)
                    .setTarget(json)
                    .setAnswer(Answer.newBuilder().setResult(empty ? "null" : json))
                    .build());
            receipts.add(empty ? null : target);
            return new Session.Requested<>(host, action.receipt(), receipts.size() - 1);
        }
    }
}
