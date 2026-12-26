// What each provider is sent, and how its answers are read. The planner is the real core. Nothing leaves
// this machine, and no test needs a key.
import assert from "node:assert/strict";
import { inspect } from "node:util";
import { test } from "node:test";
import { credential, httpTransport } from "../src/internal/model-client.js";
import { askModel, readRequest, readTurn, writeReply } from "../src/internal/model-wire.js";
import {
  Json,
  type MeasuredReply,
  type ModelAdapter,
  ModelFailed,
  ModelReply,
  type ModelRequest,
  type ModelResponse,
  type ModelTransport,
  ModelUnavailable,
  type ToolResult,
  claude,
  estimateTokens,
  openai,
  scripted,
} from "../src/models.js";
import { t } from "../src/schema.js";

const signal = new AbortController().signal;
const SCHEMA = {
  type: "object",
  properties: { n: { type: "integer", minimum: 1 } },
  required: ["n"],
  additionalProperties: false,
};
const THINKING = { type: "thinking", thinking: "", signature: "signed" };
const USE = { type: "tool_use", id: "t1", name: "look", input: { n: 1 } };
const REASONING = { type: "reasoning", id: "rs1", summary: [], encrypted_content: "sealed" };
const FUNCTION = { type: "function_call", id: "f1", call_id: "c1", name: "look", arguments: '{"n":1}' };
const COUNTED = { input_tokens: 5, output_tokens: 7, total_tokens: 12 };

/** A transport that gives these responses in order. An error stands for a lost connection. */
function wire(...answers: readonly (ModelResponse | Error)[]) {
  const sent: string[] = [];
  const transport: ModelTransport = async (body) => {
    const answer = answers[sent.length];
    sent.push(body);
    if (!answer) throw new Error("the test has no more responses");
    if (answer instanceof Error) throw answer;
    return answer;
  };
  // Follow names and positions into the body of one request.
  const body = (turn: number, ...path: readonly (string | number)[]): unknown => {
    let found: unknown = JSON.parse(sent[turn] ?? "");
    for (const name of path) {
      found = typeof found === "object" && found !== null ? Reflect.get(found, name) : undefined;
    }
    return found;
  };
  return { sent, transport, body };
}

/** The items of a list after the first ones. */
function after(value: unknown, start: number): readonly unknown[] {
  assert.ok(Array.isArray(value));
  return value.slice(start);
}

const ok = (body: object | string): ModelResponse => ({
  status: 200,
  body: typeof body === "string" ? body : JSON.stringify(body),
});
const failing = (status: number): ModelResponse => ({ status, body: "secret", retryAfterMs: 1 });

function request(...history: ModelRequest["history"]): ModelRequest {
  return {
    agent: "support",
    account: "team-secret",
    instructions: "Be brief.",
    prompt: "Hello",
    tools: [{ name: "look", description: "Look.", parameters: Json.of(SCHEMA) }],
    output: Json.of(SCHEMA),
    history,
  };
}

const told = (reply: ModelReply, id: string, content: Json, error = false) => ({
  reply,
  results: [{ id, tool: "look", content, error }],
  note: "",
});

const said = (text: string) => ({ type: "text", text });
const message = (stop: string | null, ...content: readonly object[]) => ({
  type: "message",
  content,
  stop_reason: stop,
  usage: { input_tokens: 5, cache_read_input_tokens: 100, output_tokens: 7 },
});
const response = (status: string, reason: string | null, usage: object | null, ...output: readonly object[]) => ({
  object: "response",
  status,
  incomplete_details: reason === null ? null : { reason },
  output,
  usage,
});
const spoken = (text: string) => ({ type: "message", content: [{ type: "output_text", text }] });

function measured(found: ModelReply | MeasuredReply): MeasuredReply {
  assert.ok("reply" in found, "expected a usage");
  return found;
}

const askClaude = async (body: object | string) =>
  claude("m", { transport: wire(ok(body)).transport }).reply(request(), signal);
const askOpenai = async (body: object | string) =>
  openai("m", { transport: wire(ok(body)).transport }).reply(request(), signal);

test("the settings are the version and need no credentials", () => {
  // The other SDKs have the same versions, so a worker in any language can take the next turn.
  assert.equal(claude("claude-opus-5-6").version, "anthropic-1/claude-opus-5-6/medium/16000");
  assert.equal(openai("gpt").version, "openai-1/gpt/None/16000");
  const careful = openai("gpt", { effort: "xhigh", maxTokens: 10 });
  assert.equal(careful.version, "openai-1/gpt/xhigh/10");
  assert.equal(careful.maxTokens, 10);
  assert.throws(() => claude(" "), /the model needs a name/);
  for (const maxTokens of [0, 1.5, Number.NaN]) assert.throws(() => claude("m", { maxTokens }), RangeError);
  // @ts-expect-error Claude has no such effort.
  claude("m", { effort: "minimal" });
  // @ts-expect-error OpenAI has no such effort.
  openai("m", { effort: "max" });
});

test("Claude reads calls and gets its turn back unchanged", async () => {
  const line = wire(ok(message("tool_use", THINKING, USE)), ok(message("end_turn", said('{"n": 3}'))));
  const model = claude("claude-opus-5-6", { transport: line.transport });
  const { reply, tokens } = measured(await model.reply(request(), signal));
  assert.equal(tokens, 112);
  assert.deepEqual(reply.calls, [{ id: "t1", tool: "look", arguments: Json.fromText('{"n":1}') }]);

  assert.doesNotMatch(line.sent[0] ?? "", /team-secret|support/);
  assert.equal(line.body(0, "model"), "claude-opus-5-6");
  assert.equal(line.body(0, "max_tokens"), 16_000);
  assert.equal(line.body(0, "output_config", "effort"), "medium");
  assert.deepEqual(line.body(0, "tools"), [{ name: "look", description: "Look.", input_schema: SCHEMA }]);
  // Claude rejects a schema with limits, so they are not keywords of the one it gets.
  const number = line.body(0, "output_config", "format", "schema", "properties", "n");
  assert.deepEqual(number, { type: "integer", description: "{minimum: 1}" });

  await model.reply(request(told(reply, "t1", Json.of("no dock"), true)), signal);
  assert.deepEqual(after(line.body(1, "messages"), 1), [
    { role: "assistant", content: [THINKING, USE] },
    { role: "user", content: [{ type: "tool_result", tool_use_id: "t1", content: "no dock", is_error: true }] },
  ]);
});

test("Claude answers with its last text", async () => {
  const answer = measured(await askClaude(message("end_turn", said("Hm"), said('{"n": 3}'))));
  assert.deepEqual(answer.reply.output?.value(), { n: 3 });
  const prose = measured(await askClaude(message("end_turn", said("No idea"))));
  assert.equal(prose.reply.output?.value(), "No idea");

  const line = wire(ok(message("end_turn", said("{}"))));
  const past = { reply: prose.reply, results: [], note: "Not valid." };
  await claude("m", { transport: line.transport }).reply(request(past), signal);
  assert.deepEqual(after(line.body(0, "messages"), 2), [{ role: "user", content: "Not valid." }]);
});

test("Claude ignores what came before a bad stop", async () => {
  const stops = {
    refusal: "refused",
    max_tokens: "truncated",
    model_context_window_exceeded: "truncated",
    schema_enforcement_failed: "schema",
  };
  for (const [stop, stopped] of Object.entries(stops)) {
    // A call that was cut off can look complete.
    const { reply, tokens } = measured(await askClaude(message(stop, USE)));
    assert.deepEqual([reply.stopped, reply.calls, tokens], [stopped, [], 112]);
  }
});

test("OpenAI reads calls and gets its turn back with the reasoning", async () => {
  const line = wire(
    ok(response("completed", null, COUNTED, REASONING, FUNCTION)),
    ok(response("completed", null, COUNTED, spoken('{"n":3}'))),
  );
  const model = openai("gpt", { effort: "high", transport: line.transport });
  const { reply, tokens } = measured(await model.reply(request(), signal));
  assert.equal(tokens, 12);
  assert.deepEqual(reply.calls, [{ id: "c1", tool: "look", arguments: Json.fromText('{"n":1}') }]);
  assert.deepEqual(line.body(0, "reasoning"), { effort: "high" });
  assert.deepEqual(line.body(0, "include"), ["reasoning.encrypted_content"]);

  const next = measured(await model.reply(request(told(reply, "c1", Json.of("ok"))), signal));
  assert.deepEqual(next.reply.output?.value(), { n: 3 });
  assert.deepEqual(after(line.body(1, "input"), 1), [
    REASONING,
    FUNCTION,
    { type: "function_call_output", call_id: "c1", output: "ok" },
  ]);
});

test("OpenAI sends no setting that nobody made", async () => {
  const line = wire(ok(response("completed", null, COUNTED, spoken("{}"))));
  await openai("gpt", { transport: line.transport }).reply({ ...request(), tools: [] }, signal);
  assert.doesNotMatch(line.sent[0] ?? "", /team-secret|support/);
  assert.equal(line.body(0, "store"), false);
  assert.deepEqual(line.body(0, "text", "format", "schema"), SCHEMA);
  for (const name of ["reasoning", "include", "tools"]) assert.equal(line.body(0, name), undefined);
});

test("OpenAI says why it stopped", async () => {
  const refusal = { type: "message", content: [{ type: "refusal", refusal: "no" }] };
  const refused = measured(await askOpenai(response("completed", null, COUNTED, refusal)));
  assert.deepEqual(refused.reply, { ...ModelReply.stopped("refused", "no") });
  const filtered = measured(await askOpenai(response("incomplete", "content_filter", COUNTED, FUNCTION)));
  assert.equal(filtered.reply.stopped, "refused");
  const cut = measured(await askOpenai(response("incomplete", "max_output_tokens", COUNTED, FUNCTION)));
  assert.deepEqual([cut.reply.stopped, cut.reply.calls], ["truncated", []]);
  await assert.rejects(askOpenai(response("failed", null, COUNTED)), ModelFailed);
});

test("only usage that the provider counted is reported", async () => {
  const free = await askOpenai(response("completed", null, { total_tokens: 0 }, spoken("{}")));
  assert.equal(measured(free).tokens, 0);
  assert.equal("tokens" in (await askOpenai(response("completed", null, null, spoken("{}")))), false);
  // Without a stop reason the counts are provisional.
  assert.equal("tokens" in (await askClaude(message(null, said("{}")))), false);
});

test("JSON that cannot be kept ends the run and not the worker", async () => {
  const use = JSON.stringify(message("tool_use", USE));
  for (const input of ['{"n":123456789012345678901234567890}', '{"n":1,"n":2}']) {
    const { reply, tokens } = measured(await askClaude(use.replace('{"n":1}', input)));
    assert.deepEqual([reply.stopped, reply.calls, tokens], ["schema", [], 112]);
  }
});

test("a response that is not JSON is an error without its text", async () => {
  for (const body of ["<html>secret</html>", "", "[]", '{"content":[']) {
    await assert.rejects(askClaude(body), (error) => {
      assert.ok(error instanceof ModelUnavailable);
      assert.match(error.message, /^anthropic sent a response that cannot be read/);
      assert.doesNotMatch(inspect(error), /secret/);
      return true;
    });
  }
});

test("a request that cannot work is final", async () => {
  for (const status of [302, 400, 401, 404]) {
    for (const connect of [claude, openai]) {
      const line = wire(failing(status));
      await assert.rejects(async () => connect("m", { transport: line.transport }).reply(request(), signal), (error) => {
        assert.ok(error instanceof ModelFailed);
        assert.match(error.message, new RegExp(`status ${status}`));
        assert.doesNotMatch(inspect(error), /secret/);
        return true;
      });
      assert.equal(line.sent.length, 1);
    }
  }
});

test("a failure that can pass is tried again", async () => {
  const line = wire(new Error("reset"), failing(429), ok(message("end_turn", said('{"n": 3}'))));
  const { reply } = measured(await claude("m", { transport: line.transport }).reply(request(), signal));
  assert.deepEqual(reply.output?.value(), { n: 3 });
  assert.equal(line.sent.length, 3);
  assert.equal(new Set(line.sent).size, 1);

  const busy = wire(failing(529), failing(503), failing(529));
  const asked = async () => claude("m", { transport: busy.transport }).reply(request(), signal);
  await assert.rejects(asked, { name: "ModelUnavailable", message: "anthropic answered with status 529" });
  assert.equal(busy.sent.length, 3);

  // A turn cannot wait for that long.
  const later = wire({ status: 429, body: "", retryAfterMs: 3_600_000 });
  await assert.rejects(async () => openai("m", { transport: later.transport }).reply(request(), signal), /429/);
  assert.equal(later.sent.length, 1);
});

test("the error of a transport shows its code and not its message", async () => {
  const lost = Object.assign(new Error("x-api-key: secret"), { code: "ECONNRESET", headers: "secret" });
  const asked = async (...answers: readonly (ModelResponse | Error)[]) =>
    claude("m", { transport: wire(...answers).transport }).reply(request(), signal);
  await assert.rejects(asked(failing(429), failing(429), lost), (error) => {
    assert.ok(error instanceof ModelUnavailable);
    assert.equal(error.message, "anthropic gave no response (ECONNRESET)");
    assert.doesNotMatch(inspect(error), /secret/);
    return true;
  });
});

test("an aborted signal ends a turn with its reason", async () => {
  const reason = new Error("timed out");
  const aborted = wire();
  const asked = async (transport: ModelTransport, given: AbortSignal) =>
    claude("m", { transport }).reply(request(), given);
  await assert.rejects(asked(aborted.transport, AbortSignal.abort(reason)), reason);
  assert.equal(aborted.sent.length, 0);

  const sending = new AbortController();
  const hanging: ModelTransport = (_body, given) =>
    new Promise((_resolve, reject) => {
      given.addEventListener("abort", () => reject(new Error("cancelled")));
      sending.abort(reason);
    });
  await assert.rejects(asked(hanging, sending.signal), reason);

  const pausing = new AbortController();
  let sent = 0;
  const slow: ModelTransport = async () => {
    sent++;
    setImmediate(() => pausing.abort(reason));
    return { status: 429, body: "", retryAfterMs: 60_000 };
  };
  await assert.rejects(asked(slow, pausing.signal), reason);
  assert.equal(sent, 1);
});

test("fetch posts JSON with the credentials in headers", async () => {
  const seen: RequestInit[] = [];
  const answers = [
    new Response("später", { status: 200 }),
    new Response("secret", { status: 429, headers: { "retry-after-ms": "20", "retry-after": "1" } }),
    new Response("secret", { status: 429, headers: { "retry-after": "1.5" } }),
    new Response("secret", { status: 503, headers: { "retry-after": "Thu, 24 Dec 2026 09:30:00 GMT" } }),
  ];
  const fake: typeof fetch = async (address, init) => {
    assert.equal(address, "https://model.invalid/");
    seen.push(init ?? {});
    const answer = answers.shift();
    assert.ok(answer);
    return answer;
  };
  const transport = httpTransport("https://model.invalid/", { "x-api-key": "k" }, fake);
  const found = [];
  for (let turn = 0; turn < 4; turn++) found.push(await transport("{}", signal));
  assert.deepEqual(found, [
    { status: 200, body: "später", retryAfterMs: undefined },
    { status: 429, body: "", retryAfterMs: 20 },
    { status: 429, body: "", retryAfterMs: 1_500 },
    { status: 503, body: "", retryAfterMs: undefined },
  ]);
  const [first] = seen;
  assert.ok(first);
  assert.deepEqual([first.method, first.body, first.redirect, first.signal], ["POST", "{}", "manual", signal]);
  const headers = new Headers(first.headers);
  assert.deepEqual([headers.get("x-api-key"), headers.get("content-type")], ["k", "application/json"]);
});

test("a bad credential does not get into a message", () => {
  assert.throws(() => credential("MZ_WORKFLOWS_TEST_UNSET"), /MZ_WORKFLOWS_TEST_UNSET is not set/);
  assert.throws(
    () => httpTransport("https://model.invalid/", { "x-api-key": "sec\nret" }),
    (error) => {
      assert.ok(error instanceof Error);
      assert.equal(error.message, "the value of the header x-api-key is not valid");
      assert.doesNotMatch(inspect(error), /sec\\nret|sec\nret/);
      return true;
    },
  );
});

test("a script plays its replies and keeps the requests", async () => {
  const model = scripted(ModelReply.call("look", { n: 1 }), { reply: ModelReply.answer({ n: 3 }), tokens: 7 });
  const first = await model.reply(request());
  assert.ok("calls" in first);
  assert.deepEqual(first.calls, [{ id: "call-0", tool: "look", arguments: Json.of({ n: 1 }) }]);
  const past = told(first, "call-0", Json.of("ok"));
  assert.deepEqual(await model.reply(request(past)), { reply: ModelReply.answer({ n: 3 }), tokens: 7 });
  await assert.rejects(model.reply(request(past, past)), /no reply for turn 3/);
  assert.equal(model.requests.length, 3);
  assert.equal(model.version, "scripted");

  const echo = scripted(({ tools }) => ModelReply.call(tools[0]?.name ?? "", {}));
  assert.deepEqual(await echo.reply(request()), ModelReply.call("look", {}));
  // @ts-expect-error Only a run stops with a limit.
  ModelReply.stopped("limit");
  // @ts-expect-error The arguments of a tool are an object.
  assert.ok(ModelReply.call("look", "n"));
});

// Canonical, with numbers that JavaScript would change and names that it would sort differently.
const REQUEST =
  '{"account":"acme","agent":"clerk","history":[{"note":"Again.","reply":{"calls":[{"arguments":' +
  '{"10":1.0,"9":9007199254740993},"id":"c1","tool":"look"}],"detail":"","output":null,' +
  '"raw":[{"signed":"x"}],"stopped":null},"results":[{"content":{"n":2},"error":true,"id":"c1",' +
  '"tool":"look"}]}],"instructions":"Be brief.","output":{"type":"object"},"prompt":"Grüße",' +
  '"tools":[{"description":"Look.","name":"look","parameters":{"type":"object"}}]}';
const SIZE = new TextEncoder().encode(REQUEST).length;

test("a request keeps every field and every number", () => {
  const read = readRequest(`[${REQUEST}]`);
  const [past] = read.history;
  assert.ok(past);
  assert.deepEqual([read.agent, read.account, read.prompt, past.note], ["clerk", "acme", "Grüße", "Again."]);
  assert.deepEqual(past.results, [{ id: "c1", tool: "look", content: Json.fromText('{"n":2}'), error: true }]);
  // A custom adapter can write any part of a request with JSON.stringify.
  assert.match(JSON.stringify(read), /"10":1\.0/);
  assert.match(JSON.stringify(read), /9007199254740993/);
  assert.match(writeReply(past.reply), /^\{"calls":\[\{"arguments":\{"10":1\.0,"9":9007199254740993\}/);
});

test("rules get the bound of the core unless the adapter has its own", () => {
  const args = `[${REQUEST}]`;
  // The core adds 2,000 for the provider.
  const usual = SIZE + 100 + 2_000;
  assert.deepEqual(readTurn({ maxTokens: 100 }, args), { account: "acme", agent: "clerk", bound: usual });
  assert.equal(readTurn({}, args).bound, usual - 100);
  const twice: ModelAdapter = {
    version: "local-1",
    maxTokens: 100,
    bound(asked) {
      return estimateTokens(asked, this.maxTokens) + 500;
    },
    reply: () => assert.fail("a bound sends no request"),
  };
  assert.equal(readTurn(twice, args).bound, usual + 500);
});

test("a custom adapter answers a question of the core", async () => {
  const answering = (reply: ModelReply | MeasuredReply): ModelAdapter => ({ version: "local-1", reply: () => reply });
  const ask = (reply: ModelReply | MeasuredReply) => askModel(answering(reply), `[${REQUEST}]`, signal);
  const written = '{"calls":[],"detail":"","output":{"a":1.0,"b":2},"raw":["x"],"stopped":null}';
  const answer = ModelReply.answer(Json.fromText('{"b": 2, "a": 1.0}'), { raw: ["x"] });
  assert.deepEqual(await ask(answer), { reply: written });
  assert.deepEqual(await ask({ reply: answer, tokens: 0 }), { reply: written, tokens: 0 });
  const stopped = '{"calls":[],"detail":"cut","output":null,"raw":null,"stopped":"truncated"}';
  assert.deepEqual(await ask(ModelReply.stopped("truncated", "cut")), { reply: stopped });

  const invalid = '{"calls":[],"detail":"the reply has invalid JSON","output":null,"raw":null,"stopped":"schema"}';
  const long = "[".repeat(150) + "]".repeat(150);
  for (const text of ["{oops", '{"n":1,"n":2}', "9223372036854775808", '1,"stopped":"limit"', long]) {
    const broken = Json.fromText(text);
    assert.deepEqual(await ask(ModelReply.answer(broken)), { reply: invalid }, text);
    assert.deepEqual(await ask(ModelReply.call("look", broken)), { reply: invalid }, text);
  }

  const failing: ModelAdapter = {
    version: "local-1",
    reply: () => {
      throw new ModelFailed("no such model");
    },
  };
  await assert.rejects(askModel(failing, `[${REQUEST}]`, signal), ModelFailed);
});

test("a JSON value is read with its type and keeps its numbers", () => {
  const Count = t.record({ n: t.integer });
  const result: ToolResult = { id: "c1", tool: "look", content: Json.fromText('{"n": 2}'), error: false };
  const count: { readonly n: number } = result.content.read(Count);
  assert.deepEqual(count, { n: 2 });
  assert.throws(() => result.content.read(t.text));
  assert.equal(JSON.stringify({ at: Json.fromText("[1.0, 9007199254740993]") }), '{"at":[1.0,9007199254740993]}');
  assert.equal(Json.fromText("1.5").value(), 1.5);
  assert.throws(() => Json.fromText("9007199254740993").value(), RangeError);
  for (const number of [Number.NaN, 2 ** 53]) assert.throws(() => Json.of({ number }), RangeError);
  assert.throws(() => Json.of(() => 1), TypeError);
});
