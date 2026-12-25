package com.materialize.workflows;

import static com.materialize.workflows.Tests.equal;
import static com.materialize.workflows.Tests.fails;

import com.materialize.workflows.internal.NativeCore;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;

/** What each provider is sent, and how its answers are read. Nothing leaves this machine, and no test needs a key. */
final class AdaptersTest {
    private static final String SCHEMA =
            """
            {"additionalProperties":false,"properties":{"n":{"minimum":1,"type":"integer"}},"required":["n"],"type":"object"}""";

    // The core sorts the names of an object, so these are written in that order.
    private static final String THINKING = "{\"signature\":\"signed\",\"thinking\":\"\",\"type\":\"thinking\"}";
    private static final String USE = "{\"id\":\"t1\",\"input\":{\"n\":1},\"name\":\"look\",\"type\":\"tool_use\"}";
    private static final String REASONING =
            "{\"encrypted_content\":\"sealed\",\"id\":\"rs1\",\"summary\":[],\"type\":\"reasoning\"}";
    private static final String FUNCTION =
            "{\"arguments\":\"{\\\"n\\\":1}\",\"call_id\":\"c1\",\"id\":\"f1\",\"name\":\"look\",\"type\":\"function_call\"}";
    private static final String TOO_LONG = "123456789012345678901234567890";
    private static final String COUNTED = "{\"input_tokens\":5,\"output_tokens\":7,\"total_tokens\":12}";

    public record Count(long n) {}

    private AdaptersTest() {}

    static void register(Tests tests) {
        tests.test("a model checks its settings and starts only in the worker", AdaptersTest::binding);
        tests.test("a scripted model plays its replies and keeps the requests", AdaptersTest::scripted);
        tests.test("what a tool returned is read with its type", AdaptersTest::contents);
        tests.test("requests go out as JSON with the credentials in headers", AdaptersTest::http);
        tests.test("a bad credential does not get into a message", AdaptersTest::credentials);
        tests.test("an adapter checks its settings", AdaptersTest::settings);
        if (System.getProperty(NativeCore.LIBRARY) == null) {
            System.out.println("skip  the model adapters, because sdk-core has no release build");
            return;
        }
        tests.test("the settings are the version and need no credentials", AdaptersTest::versions);
        tests.test("Claude reads calls and gets its turn back unchanged", AdaptersTest::claudeCalls);
        tests.test("Claude answers with its last text", AdaptersTest::claudeAnswers);
        tests.test("Claude ignores what came before a bad stop", AdaptersTest::claudeStops);
        tests.test("OpenAI reads calls and gets its turn back with the reasoning", AdaptersTest::openaiCalls);
        tests.test("OpenAI sends no setting that nobody made", AdaptersTest::openaiDefaults);
        tests.test("OpenAI says why it stopped", AdaptersTest::openaiStops);
        tests.test("only usage that the provider counted is reported", AdaptersTest::usage);
        tests.test("JSON that cannot be kept ends the run and not the worker", AdaptersTest::unusable);
        tests.test("a response that is not JSON is an error", AdaptersTest::garbage);
        tests.test("a request that cannot work is final", AdaptersTest::refused);
        tests.test("a failure that can pass is tried again", AdaptersTest::retried);
    }

    private static void binding() {
        var adapter = new ModelAdapter() {
            int starts;

            @Override
            public String version() {
                return "local-1";
            }

            @Override
            public long maxTokens() {
                return 512;
            }

            @Override
            public void start() {
                starts++;
            }

            @Override
            public Measured<ModelReply> reply(ModelRequest request) {
                throw new AssertionError("binding never sends a request");
            }
        };
        var model = Model.builder("desk", adapter).build();
        equal(512L, model.maxTokens());
        var echo = Compute.builder("echo", String.class, String.class).build();
        var builder = Application.builder(ApplicationDefinition.of("build", model, echo));
        builder.bind(echo).handle((ctx, input) -> input);
        var binding = builder.bind(model);
        fails(IllegalArgumentException.class, "different provider settings", () -> binding.adapter(Scripted.of()));
        binding.adapter(adapter);
        var app = builder.build();
        equal(0, adapter.starts);
        app.callbacks().start();
        equal(1, adapter.starts);
    }

    /** Answers with these responses in order. An exception stands for a lost connection. */
    private static final class Wire implements ModelTransport {
        private final List<String> sent = new ArrayList<>();
        private final ArrayDeque<Object> answers;

        Wire(Object... answers) {
            this.answers = new ArrayDeque<>(List.of(answers));
        }

        @Override
        public Response send(String body) throws IOException {
            sent.add(body);
            Object answer = answers.remove();
            if (answer instanceof IOException lost) {
                throw lost;
            }
            return (Response) answer;
        }
    }

    private static ModelRequest request(ModelRequest.Exchange... history) {
        return new ModelRequest(
                "support",
                "team-secret",
                "Be brief.",
                "Hello",
                List.of(new ModelRequest.ToolSpec("look", "Look.", SCHEMA)),
                SCHEMA,
                List.of(history));
    }

    private static ModelRequest.Exchange told(ModelReply reply, String id, String contentJson, boolean error) {
        return new ModelRequest.Exchange(
                reply, List.of(new ModelRequest.ToolResult(id, "look", contentJson, error)), "");
    }

    /** Follows names through canonical objects. */
    private static String at(String json, String... names) {
        for (String name : names) {
            json = Json.members(json).get(name);
        }
        return json;
    }

    private static ModelTransport.Response ok(String body) {
        return new ModelTransport.Response(200, body);
    }

    private static ModelTransport.Response status(int status) {
        return new ModelTransport.Response(status, "{\"error\":\"secret\"}", Optional.of(Duration.ofMillis(1)));
    }

    private static String message(String stop, String... content) {
        String reason = stop == null ? "null" : Json.quote(stop);
        // Spaces and an odd order, as a provider can send them.
        return "{ \"type\": \"message\", \"id\": \"m\", \"role\": \"assistant\", \"model\": \"claude-opus-5-6\",\n"
                + " \"content\": " + Json.array(content) + ", \"stop_reason\": " + reason + ", \"stop_sequence\": null,\n"
                + " \"usage\": {\"input_tokens\": 5, \"cache_read_input_tokens\": 100, \"output_tokens\": 7} }\n";
    }

    private static String text(String text) {
        return Json.object("text", Json.quote(text), "type", "\"text\"");
    }

    private static Measured<ModelReply> askClaude(Wire wire, ModelRequest.Exchange... history) throws Exception {
        return Claude.builder("claude-opus-5-6").transport(() -> wire).build().reply(request(history));
    }

    private static Measured<ModelReply> claude(String stop, String... content) throws Exception {
        return askClaude(new Wire(ok(message(stop, content))));
    }

    private static String response(String status, String details, String usage, String... output) {
        return "{\"id\": \"r\", \"object\": \"response\", \"created_at\": 0, \"model\": \"gpt\", \"status\": "
                + Json.quote(status) + ", \"incomplete_details\": " + details + ", \"output\": " + Json.array(output)
                + ", \"usage\": " + usage + "}";
    }

    private static String said(String part) {
        return Json.object(
                "content", Json.array(part),
                "id", "\"m1\"",
                "role", "\"assistant\"",
                "status", "\"completed\"",
                "type", "\"message\"");
    }

    private static String output(String text) {
        return said(Json.object("annotations", "[]", "text", Json.quote(text), "type", "\"output_text\""));
    }

    private static Measured<ModelReply> askOpenai(Wire wire, ModelRequest.Exchange... history) throws Exception {
        return OpenAI.builder("gpt").transport(() -> wire).build().reply(request(history));
    }

    private static Measured<ModelReply> openai(String status, String details, String usage, String... output)
            throws Exception {
        return askOpenai(new Wire(ok(response(status, details, usage, output))));
    }

    private static void versions() {
        // The Python adapters have the same versions, so a worker in either language can take the next turn.
        equal("anthropic-1/claude-opus-5-6/medium/16000", Claude.of("claude-opus-5-6").version());
        equal("openai-1/gpt/None/16000", OpenAI.of("gpt").version());
        var careful = OpenAI.builder("gpt")
                .effort(OpenAI.Effort.XHIGH)
                .maxTokens(10)
                .transport(() -> {
                    throw new AssertionError("only a worker needs the transport");
                })
                .build();
        equal("openai-1/gpt/xhigh/10", careful.version());
        equal(10L, careful.maxTokens());
    }

    private static void settings() {
        var type = IllegalArgumentException.class;
        fails(type, "the model", () -> Claude.of(""));
        fails(type, "the model", () -> OpenAI.of(null));
        fails(type, "at least 1", () -> Claude.builder("m").maxTokens(0).build());
        fails(NullPointerException.class, "transport", () -> OpenAI.builder("m").transport(null).build());
    }

    private static void claudeCalls() throws Exception {
        var wire = new Wire(ok(message("tool_use", THINKING, USE)), ok(message("end_turn", text("{\"n\": 3}"))));
        var turn = askClaude(wire);
        ModelReply reply = turn.value();
        equal(List.of(new ModelReply.ToolCall("t1", "look", "{\"n\":1}")), reply.calls());
        equal(new Measured<>(reply, 112), turn);

        String sent = wire.sent.getFirst();
        equal(false, sent.contains("team-secret") || sent.contains("support") || sent.contains("\"stream\":true"));
        equal("\"claude-opus-5-6\"", at(sent, "model"));
        equal("16000", at(sent, "max_tokens"));
        equal("{\"type\":\"adaptive\"}", at(sent, "thinking"));
        equal("\"medium\"", at(sent, "output_config", "effort"));
        equal(false, Json.members(sent).containsKey("tool_choice"));
        equal(
                List.of(Json.object("description", "\"Look.\"", "input_schema", SCHEMA, "name", "\"look\"")),
                Json.items(at(sent, "tools")));
        // Claude rejects a schema with limits, so they are not keywords of the one it gets.
        String number = at(sent, "output_config", "format", "schema", "properties", "n");
        equal(false, Json.members(number).containsKey("minimum"));

        askClaude(wire, told(reply, "t1", "{\"n\":2}", true));
        var messages = Json.items(at(wire.sent.getLast(), "messages"));
        equal(3, messages.size());
        equal(Json.object("content", Json.array(THINKING, USE), "role", "\"assistant\""), messages.get(1));
        String result = Json.items(at(messages.get(2), "content")).getFirst();
        equal("\"t1\"", at(result, "tool_use_id"));
        equal("true", at(result, "is_error"));
        equal("{\"n\":2}", Json.text(at(result, "content")).replace(" ", ""));
    }

    private static void claudeAnswers() throws Exception {
        equal(Optional.of("{\"n\":3}"), claude("end_turn", text("Hm"), text("{\"n\": 3}")).value().outputJson());
        ModelReply prose = claude("end_turn", text("No idea")).value();
        equal(Optional.of("\"No idea\""), prose.outputJson());

        var wire = new Wire(ok(message("end_turn", text("{\"n\": 3}"))));
        askClaude(wire, new ModelRequest.Exchange(prose, List.of(), "Not valid."));
        equal(
                "{\"content\":\"Not valid.\",\"role\":\"user\"}",
                Json.items(at(wire.sent.getFirst(), "messages")).getLast());
    }

    private static void claudeStops() throws Exception {
        var stops = Map.of(
                "refusal", StopReason.REFUSED,
                "max_tokens", StopReason.TRUNCATED,
                "model_context_window_exceeded", StopReason.TRUNCATED,
                "schema_enforcement_failed", StopReason.SCHEMA);
        for (var stop : stops.entrySet()) {
            // A call that was cut off can look complete.
            ModelReply reply = claude(stop.getKey(), USE).value();
            equal(Optional.of(stop.getValue()), reply.stopped());
            equal(List.of(), reply.calls());
        }
    }

    private static void openaiCalls() throws Exception {
        var wire = new Wire(
                ok(response("completed", "null", COUNTED, REASONING, FUNCTION)),
                ok(response("completed", "null", COUNTED, output("{\"n\":3}"))));
        var model = OpenAI.builder("gpt").effort(OpenAI.Effort.HIGH).transport(() -> wire).build();
        var turn = model.reply(request());
        ModelReply reply = turn.value();
        equal(List.of(new ModelReply.ToolCall("c1", "look", "{\"n\":1}")), reply.calls());
        equal(new Measured<>(reply, 12), turn);
        String sent = wire.sent.getFirst();
        equal("[\"reasoning.encrypted_content\"]", at(sent, "include"));
        equal("{\"effort\":\"high\"}", at(sent, "reasoning"));

        equal(Optional.of("{\"n\":3}"), model.reply(request(told(reply, "c1", "\"ok\"", false))).value().outputJson());
        var input = Json.items(at(wire.sent.getLast(), "input"));
        equal(
                List.of(
                        REASONING,
                        FUNCTION,
                        Json.object("call_id", "\"c1\"", "output", "\"ok\"", "type", "\"function_call_output\"")),
                input.subList(1, input.size()));
    }

    private static void openaiDefaults() throws Exception {
        var wire = new Wire(ok(response("completed", "null", COUNTED, output("{\"n\":3}"))));
        askOpenai(wire);
        String sent = wire.sent.getFirst();
        equal(false, sent.contains("team-secret") || sent.contains("support"));
        equal("false", at(sent, "store"));
        equal("16000", at(sent, "max_output_tokens"));
        equal(SCHEMA, at(sent, "text", "format", "schema"));
        equal(false, Json.members(sent).containsKey("reasoning"));
        equal(false, Json.members(sent).containsKey("include"));

        var bare = new Wire(ok(response("completed", "null", COUNTED, output("{\"n\":3}"))));
        OpenAI.builder("gpt")
                .transport(() -> bare)
                .build()
                .reply(new ModelRequest("a", "b", "Be brief.", "Hello", List.of(), SCHEMA, List.of()));
        equal(false, Json.members(bare.sent.getFirst()).containsKey("tools"));
    }

    private static void openaiStops() throws Exception {
        String refusal = said("{\"refusal\":\"no\",\"type\":\"refusal\"}");
        ModelReply refused = openai("completed", "null", COUNTED, refusal).value();
        equal(ModelReply.stopped(StopReason.REFUSED, "no"), refused);
        ModelReply filtered =
                openai("incomplete", "{\"reason\":\"content_filter\"}", COUNTED, FUNCTION).value();
        equal(Optional.of(StopReason.REFUSED), filtered.stopped());
        ModelReply cut =
                openai("incomplete", "{\"reason\":\"max_output_tokens\"}", COUNTED, FUNCTION).value();
        equal(Optional.of(StopReason.TRUNCATED), cut.stopped());
        equal(List.of(), cut.calls());
        fails(ObservationFailedException.class, "failed", () -> openai("failed", "null", COUNTED));
    }

    private static void usage() throws Exception {
        String nothing = "{\"input_tokens\":0,\"output_tokens\":0,\"total_tokens\":0}";
        var free = openai("completed", "null", nothing, output("{\"n\":3}"));
        equal(new Measured<>(free.value(), 0), free);
        var silent = openai("completed", "null", "null", output("{\"n\":3}"));
        equal(Measured.unreported(silent.value()), silent);
        // A turn that was cut off still cost something.
        var cut = claude("max_tokens", USE);
        equal(new Measured<>(cut.value(), 112), cut);
        // Without a stop reason the counts are provisional.
        var open = claude(null, text("{\"n\": 3}"));
        equal(Measured.unreported(open.value()), open);
    }

    private static void unusable() throws Exception {
        String huge = USE.replace("{\"n\":1}", "{\"n\":" + TOO_LONG + "}");
        String twice = USE.replace("{\"n\":1}", "{\"n\":1,\"n\":2}");
        for (String use : List.of(huge, twice)) {
            var turn = claude("tool_use", use);
            equal(Optional.of(StopReason.SCHEMA), turn.value().stopped());
            equal(List.of(), turn.value().calls());
            equal(new Measured<>(turn.value(), 112), turn);
        }
        // The reason of the provider says more.
        equal(Optional.of(StopReason.TRUNCATED), claude("max_tokens", huge).value().stopped());
    }

    private static void garbage() {
        for (String body : List.of("<html>secret</html>", "", "[]", "{\"content\":[")) {
            try {
                askClaude(new Wire(ok(body)));
            } catch (IOException problem) {
                equal("anthropic sent a response that cannot be read", problem.getMessage());
                equal(false, problem.getCause().getMessage().contains("secret"));
                continue;
            } catch (Exception other) {
                throw new AssertionError("expected an IOException for " + body, other);
            }
            throw new AssertionError("expected an IOException for " + body);
        }
    }

    private static void refused() {
        for (int code : List.of(400, 401, 404)) {
            for (boolean claude : List.of(true, false)) {
                var wire = new Wire(status(code));
                try {
                    var turn = claude ? askClaude(wire) : askOpenai(wire);
                    throw new AssertionError("expected a failure and not " + turn);
                } catch (ObservationFailedException failed) {
                    equal(true, failed.getMessage().contains(Integer.toString(code)));
                    equal(false, failed.getMessage().contains("secret"));
                } catch (Exception other) {
                    throw new AssertionError("expected an ObservationFailedException", other);
                }
                equal(1, wire.sent.size());
            }
        }
    }

    private static void retried() throws Exception {
        String done = message("end_turn", text("{\"n\": 3}"));
        var wire = new Wire(status(429), new IOException("reset"), ok(done));
        equal(Optional.of("{\"n\":3}"), askClaude(wire).value().outputJson());
        equal(3, wire.sent.size());
        equal(1L, wire.sent.stream().distinct().count());

        var busy = new Wire(status(529), status(503), status(529));
        fails(IOException.class, "status 529", () -> askClaude(busy));
        equal(3, busy.sent.size());

        // A turn cannot wait for that long.
        var later = new Wire(new ModelTransport.Response(429, "", Optional.of(Duration.ofHours(1))));
        fails(IOException.class, "status 429", () -> askOpenai(later));
        equal(1, later.sent.size());
    }

    private static void http() throws Exception {
        var seen = new CopyOnWriteArrayList<String>();
        var server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.createContext("/", exchange -> {
            try (exchange) {
                var headers = exchange.getRequestHeaders();
                seen.add(exchange.getRequestMethod() + " " + headers.getFirst("x-api-key") + " "
                        + headers.getFirst("content-type") + " "
                        + new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
                byte[] body = "später".getBytes(StandardCharsets.UTF_8);
                // The first answer has the precise header, the second only the standard one, the third a date.
                switch (seen.size()) {
                    case 1 -> {
                        exchange.getResponseHeaders().add("retry-after-ms", "20");
                        exchange.getResponseHeaders().add("retry-after", "1");
                    }
                    case 2 -> exchange.getResponseHeaders().add("retry-after", "1.5");
                    default -> exchange.getResponseHeaders().add("retry-after", "Thu, 24 Dec 2026 09:30:00 GMT");
                }
                exchange.sendResponseHeaders(429, body.length);
                exchange.getResponseBody().write(body);
            }
        });
        server.start();
        try {
            var address = URI.create("http://127.0.0.1:" + server.getAddress().getPort() + "/");
            var transport = new HttpTransport(address, Map.of("x-api-key", "k"));
            equal(new ModelTransport.Response(429, "später", Optional.of(Duration.ofMillis(20))), transport.send("{}"));
            equal(Optional.of(Duration.ofMillis(1_500)), transport.send("\"ü\"").retryAfter());
            equal(Optional.empty(), transport.send("{}").retryAfter());
        } finally {
            server.stop(0);
        }
        equal(List.of("POST k application/json {}", "POST k application/json \"ü\"", "POST k application/json {}"), seen);
    }

    private static void credentials() {
        fails(
                IllegalStateException.class,
                "MZ_WORKFLOWS_TEST_UNSET is not set",
                () -> HttpTransport.credential("MZ_WORKFLOWS_TEST_UNSET"));
        try {
            new HttpTransport(URI.create("http://127.0.0.1/"), Map.of("x-api-key", "secret\n"));
        } catch (IllegalStateException invalid) {
            equal("the value of the header x-api-key is not valid", invalid.getMessage());
            return;
        }
        throw new AssertionError("expected an IllegalStateException");
    }

    private static void scripted() throws Exception {
        var model = Scripted.of(Scripted.call("look", Map.of("n", 1)), Scripted.answer(Map.of("n", 3)));
        ModelReply first = model.reply(request()).value();
        equal(List.of(new ModelReply.ToolCall("call-0", "look", "{\"n\":1}")), first.calls());
        var past = told(first, "call-0", "\"ok\"", false);
        var second = model.reply(request(past));
        equal(Measured.unreported(ModelReply.answer("{\"n\":3}")), second);
        fails(IllegalStateException.class, "no reply for turn 3", () -> model.reply(request(past, past)));
        equal(List.of(request(), request(past), request(past, past)), model.requests());
        equal("scripted", model.version());

        var measured = Scripted.measured(asked -> new Measured<>(ModelReply.answer(asked.outputSchemaJson()), 7));
        equal(new Measured<>(ModelReply.answer(SCHEMA), 7), measured.reply(request()));
        var echo = Scripted.of(asked -> Scripted.call(asked.tools().getFirst().name(), Map.of()));
        equal("look", echo.reply(request()).value().calls().getFirst().tool());
    }

    private static void contents() {
        var counted = new ModelRequest.ToolResult("c1", "look", "{\"n\": 2}", false);
        equal(new Count(2), counted.content(Count.class));
        equal("{\"n\": 2}", counted.contentJson());
        fails(IllegalArgumentException.class, "java.lang.String", () -> counted.content(String.class));

        var failed = new ModelRequest.ToolResult("c1", "look", "\"no \\\"such\\\" dock\"", true);
        equal("no \"such\" dock", failed.content(String.class));
        fails(IllegalArgumentException.class, "Count", () -> failed.content(Count.class));

        var nothing = new ModelRequest.ToolResult("c1", "look", "null", false);
        equal(true, nothing.content(Void.class) == null);
        fails(IllegalArgumentException.class, "java.lang.String", () -> nothing.content(String.class));

        var broken = new ModelRequest.ToolResult("c1", "look", "{", false);
        fails(IllegalArgumentException.class, "invalid JSON", () -> broken.content(Count.class));
    }
}
