package com.materialize.workflows;

import static com.materialize.workflows.Tests.equal;
import static com.materialize.workflows.Tests.fails;

import com.google.protobuf.ByteString;
import com.materialize.workflows.internal.Core;
import com.materialize.workflows.internal.Transport;
import com.materialize.workflows.internal.host.Abort;
import com.materialize.workflows.internal.host.Closed;
import com.materialize.workflows.internal.host.Complete;
import com.materialize.workflows.internal.host.Declare;
import com.materialize.workflows.internal.host.Idle;
import com.materialize.workflows.internal.host.Input;
import com.materialize.workflows.internal.host.Output;
import com.materialize.workflows.internal.host.ProviderResult;
import com.materialize.workflows.internal.host.Resume;
import com.materialize.workflows.internal.host.Run;
import com.materialize.workflows.internal.host.RunProvider;
import com.materialize.workflows.internal.host.Wait;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;

/** What the host sends for a hold, and how it runs an undo. The core is a script. */
final class HoldTest {
    public record Request(String id) {}

    private static final View<Request> REQUESTS = View.of("app.requests", Request.class, "id");
    private static final Action<Request, String> RESERVE = Action.builder("reserve", Request.class, String.class)
            .key(Key.field("id"))
            .undoable()
            .build();
    private static final Workflow<Request, String> HOLD = Workflow.builder("hold", REQUESTS, String.class)
            .maintains(RESERVE)
            .commits(RESERVE)
            .build();
    private static final ApplicationDefinition DEFINITION = ApplicationDefinition.of("holds", HOLD);

    private static final Output IDLE = Output.newBuilder().setIdle(Idle.getDefaultInstance()).build();

    private HoldTest() {}

    static void register(Tests tests) {
        tests.test("a hold and its undo are declared", HoldTest::declared);
        tests.test("an undo is bound exactly if the action is undoable", HoldTest::bound);
        tests.test("a hold says so and awaits its receipt", HoldTest::held);
        tests.test("a hold can become permanent", HoldTest::promoted);
        tests.test("an undo gets the receipt and returns null", HoldTest::undone);
        tests.test("an undo can be refused or fail", HoldTest::failures);
    }

    /** Answers each step in order and records what it got. The peer closes the connection after one frame. */
    private static final class Script implements Core, Transport {
        final List<Input> inputs = new ArrayList<>();
        private final Deque<Output> outputs;
        private ByteString frame = ByteString.copyFromUtf8("job");

        Script(Output... outputs) {
            this.outputs = new ArrayDeque<>(List.of(outputs));
        }

        /** Runs one job and returns the inputs between its frame and the end of the session. */
        List<Input> run(Application app) throws Exception {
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
                return Output.newBuilder()
                        .setClosed(Closed.newBuilder().setCode(Closed.Code.CODE_CANCELLED))
                        .build();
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

    private static Application app(WorkflowHandler<Request, String> hold, UndoHandler<String> undo) {
        var app = Application.builder(DEFINITION);
        app.bind(HOLD).handle(hold);
        app.bind(RESERVE).apply((_, row) -> "seat-" + row.id()).undo(undo);
        return app.build();
    }

    private static void declared() {
        var app = Export.application(DEFINITION);
        equal(List.of("reserve"), app.getFunctions(0).getMaintainList());
        equal(List.of("reserve"), app.getFunctions(0).getCommitList());
        equal(true, app.getActions(0).getProvider().getUndo());

        // A hold alone brings its action into the application and grants no commit.
        var only = Workflow.builder("only", REQUESTS, String.class).maintains(RESERVE).build();
        app = Export.application(ApplicationDefinition.of("only", only));
        equal(1, app.getActionsCount());
        equal(0, app.getFunctions(0).getCommitCount());
    }

    private static void bound() {
        var app = Application.builder(DEFINITION);
        app.bind(HOLD).handle((_, _) -> "");
        app.bind(RESERVE).apply((_, _) -> "");
        fails(IllegalStateException.class, "action reserve needs undo", app::build);

        var plain = Action.builder("plain", String.class, String.class).key(Key.self()).build();
        var binding = Application.builder(ApplicationDefinition.of(
                        "b", Workflow.builder("w", REQUESTS, String.class).commits(plain).build()))
                .bind(plain);
        fails(IllegalStateException.class, "declare undoable", () -> binding.undo((_, _) -> {}));
    }

    private static void held() throws Exception {
        hold(
                (ctx, row) -> await(ctx.maintain(RESERVE, row)),
                Declare.newBuilder().setMaintain(true));
    }

    private static void promoted() throws Exception {
        hold(
                (ctx, row) -> {
                    fails(
                            IllegalArgumentException.class,
                            "whole milliseconds",
                            () -> ctx.maintain(RESERVE, row, Duration.ofNanos(1)));
                    return await(ctx.maintain(RESERVE, row, Duration.ofSeconds(2)));
                },
                Declare.newBuilder().setMaintain(true).setPromoteAfterMs(2_000));
    }

    private static String await(Effect<String> effect) throws EffectUnknownException {
        try {
            return effect.await();
        } catch (EffectRefusedException refused) {
            throw new AssertionError(refused);
        }
    }

    /** Runs a job whose handler has to make this declaration and return the receipt. */
    private static void hold(WorkflowHandler<Request, String> handler, Declare.Builder expected) throws Exception {
        var run = Run.newBuilder().setToken(1).setFn("hold").setArgs("{\"id\": \"A\"}");
        var handle = Resume.newBuilder().setToken(1).setHandle(7);
        var receipt = Resume.newBuilder().setToken(1).addResults("\"seat-A\"");
        var inputs = new Script(
                        Output.newBuilder().setRun(run).build(),
                        Output.newBuilder().setResume(handle).build(),
                        Output.newBuilder().setResume(receipt).build(),
                        IDLE)
                .run(app(handler, (_, _) -> {}));
        expected.setToken(1).setAction("reserve").setTarget("{\"id\":\"A\"}");
        equal(
                List.of(
                        Input.newBuilder().setDeclare(expected).build(),
                        Input.newBuilder()
                                .setWait(Wait.newBuilder().setToken(1).addHandles(7))
                                .build(),
                        Input.newBuilder()
                                .setComplete(Complete.newBuilder().setToken(1).setResult("\"seat-A\""))
                                .build()),
                inputs);
    }

    private static void undone() throws Exception {
        var calls = new ArrayList<String>();
        undo(
                (request, receipt) -> {
                    equal(new ActionContext("op-2", "hold:A", "A"), request);
                    calls.add(receipt);
                },
                ProviderResult.newBuilder().setReturned("null"));
        equal(List.of("seat-A"), calls);
    }

    private static void failures() throws Exception {
        undo(
                (_, _) -> {
                    throw new EffectRefusedException("too late");
                },
                ProviderResult.newBuilder().setRefusal("too late"));
        undo(
                (_, _) -> {
                    throw new IllegalStateException("secret");
                },
                ProviderResult.newBuilder().setFailed(true));
    }

    private static void undo(UndoHandler<String> handler, ProviderResult.Builder expected) throws Exception {
        // As from the core, there is no target.
        var run = RunProvider.newBuilder()
                .setToken(1)
                .setKind(RunProvider.Kind.UNDO)
                .setName("reserve")
                .setTimeoutMs(10_000)
                .setReceipt("\"seat-A\"")
                .setOperation("op-2")
                .setOwner("hold:A")
                .setKey("A");
        var inputs = new Script(Output.newBuilder().setProvider(run).build(), IDLE).run(app((_, _) -> "", handler));
        equal(List.of(Input.newBuilder().setProviderResult(expected.setToken(1)).build()), inputs);
    }
}
