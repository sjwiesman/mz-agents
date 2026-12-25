package com.materialize.workflows;

import static com.materialize.workflows.Tests.equal;

import com.materialize.workflows.internal.NativeCore;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/** Which bound the rules of a model get. Each policy runs on the JSON that the core sends, as in a session. */
final class TokenBoundTest {
    private static final Pool TOKENS = Pool.fixed("tokens", 1_000_000);

    // What the core adds for the provider.
    private static final long OVERHEAD = 2_000;

    // Canonical, with a past turn, so that a request that loses a field has another size.
    private static final String REQUEST =
            """
            {"account":"acme","agent":"clerk","history":[{"note":"Again.","reply":{"calls":[{"arguments":{"n":1},\
            "id":"c1","tool":"look"}],"detail":"","output":null,"raw":[{"signed":"x"}],"stopped":null},\
            "results":[{"content":{"n":2},"error":true,"id":"c1","tool":"look"}]}],"instructions":"Be brief.",\
            "output":{"type":"object"},"prompt":"Grüße","tools":[{"description":"Look.","name":"look",\
            "parameters":{"type":"object"}}]}""";

    private static final String ARGUMENTS = "[" + REQUEST + "]";

    private TokenBoundTest() {}

    static void register(Tests tests) {
        tests.test("rules get the bound of a custom adapter for the real request", TokenBoundTest::custom);
        if (System.getProperty(NativeCore.LIBRARY) == null) {
            System.out.println("skip  the default token bounds, because sdk-core has no release build");
            return;
        }
        tests.test("an adapter has the bound of the core unless it overrides it", TokenBoundTest::inherited);
        tests.test("an adapter can add to the bound of the core", TokenBoundTest::extended);
        tests.test("a plain handler has the bound of the core", TokenBoundTest::plain);
    }

    /** An adapter that can only give a bound. */
    private static class Local implements ModelAdapter {
        @Override
        public String version() {
            return "local-1";
        }

        @Override
        public long maxTokens() {
            return 100;
        }

        @Override
        public void start() {
            throw new AssertionError("a bound needs no client");
        }

        @Override
        public Measured<ModelReply> reply(ModelRequest request) {
            throw new AssertionError("a bound sends no request");
        }
    }

    private interface Binds {
        void to(Application.ModelBinding binding);
    }

    /** Evaluates the policy of a model for one turn and returns the bound that it got. */
    private static long bound(Model model, Binds code) {
        var turns = new ArrayList<Turn>();
        var echo = Compute.builder("echo", String.class, String.class).build();
        var app = Application.builder(ApplicationDefinition.of("bounds", model, echo));
        app.bind(echo).handle((_, input) -> input);
        code.to(app.bind(model).rules(turn -> {
            turns.add(turn);
            return List.of(TOKENS.estimate(turn.account(), turn.bound()));
        }));
        judge(app.build().callbacks().observers().get(model.name()));
        equal(1, turns.size());
        Turn turn = turns.getFirst();
        equal(new Turn("acme", "clerk", turn.bound()), turn);
        return turn.bound();
    }

    private static <T> void judge(Callbacks.Ruled<T> model) {
        equal(1, model.rules(model.subject(ARGUMENTS)).size());
    }

    private static long bound(ModelAdapter adapter) {
        var model = Model.builder("desk", adapter).limitedBy(TOKENS).build();
        return bound(model, binding -> binding.adapter(adapter));
    }

    private static long estimate() {
        return REQUEST.getBytes(StandardCharsets.UTF_8).length + 100 + OVERHEAD;
    }

    private static void custom() {
        var asked = new ArrayList<ModelRequest>();
        equal(42L, bound(new Local() {
            @Override
            public long bound(ModelRequest request) {
                asked.add(request);
                return 42;
            }
        }));

        var call = new ModelReply.ToolCall("c1", "look", "{\"n\":1}");
        var reply = ModelReply.calls(call).raw("[{\"signed\":\"x\"}]");
        var result = new ModelRequest.ToolResult("c1", "look", "{\"n\":2}", true);
        var request = new ModelRequest(
                "clerk",
                "acme",
                "Be brief.",
                "Grüße",
                List.of(new ModelRequest.ToolSpec("look", "Look.", "{\"type\":\"object\"}")),
                "{\"type\":\"object\"}",
                List.of(new ModelRequest.Exchange(reply, List.of(result), "Again.")));
        equal(List.of(request), asked);
    }

    private static void inherited() {
        equal(estimate(), bound(new Local()));
    }

    private static void extended() {
        equal(estimate() + 500, bound(new Local() {
            @Override
            public long bound(ModelRequest request) {
                return super.bound(request) + 500;
            }
        }));
    }

    private static void plain() {
        var model = Model.builder("desk", "v1").maxTokens(100).limitedBy(TOKENS).build();
        equal(estimate(), bound(model, binding -> binding.reply(_ -> {
            throw new AssertionError("a bound sends no request");
        })));
    }
}
