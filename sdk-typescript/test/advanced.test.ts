// Tests of loops, sagas, models, tools and agents.
//
// The Wasm core builds the artifact and plans every step. Runtime stands in for the worker: it answers the
// requests of the generated functions in memory. The compiled file has to be in sdk-typescript/build/test.
import assert from "node:assert/strict";
import { type TestContext, test } from "node:test";
import {
  type AdvancedDefinition,
  type AdvancedImplementation,
  type AdvancedOutput,
  type AgentRun,
  type SagaContext,
  type SagaResult,
  ToolError,
  agent,
  loop,
  model,
  saga,
  tool,
} from "../src/advanced.js";
import { createContext } from "../src/context.js";
import { action, compute, pool, view } from "../src/definitions.js";
import { Unknown } from "../src/effects.js";
import { readAgentRun, runAgent } from "../src/internal/advanced-agents.js";
import { type AdvancedBinding, type ResolvedAdvanced, checkAdvanced, resolveAdvanced } from "../src/internal/advanced-bindings.js";
import { Misuse } from "../src/internal/advanced-errors.js";
import { ArtifactReader, advancedDependencies, declareAdvanced } from "../src/internal/advanced-expansion.js";
import { runLoop } from "../src/internal/advanced-loops.js";
import { readSagaResult } from "../src/internal/advanced-sagas.js";
import { Core } from "../src/internal/core.js";
import { declareApplication } from "../src/internal/declare.js";
import type { Host } from "../src/internal/host.js";
import { type Answer, Application, Function, type Left, type Remembered, type Resume, unpack } from "../src/internal/wire.js";
import { ModelFailed, ModelReply, type ModelRequest, scripted } from "../src/models.js";
import type { Rule } from "../src/rules.js";
import { type Infer, t } from "../src/schema.js";

const core = new Core();

// Definitions

const Order = t.record({ id: t.text });
type Order = Infer<typeof Order>;
const Dock = t.record({ dock: t.annotate(t.text, { default: "north" }) });
const Plan = t.record({ dock: t.text });

const orders = view("app.orders", { key: "id", row: Order });
const tokens = pool("tokens", { limit: 1_000 });
const other = pool("other", { limit: 1 });

const step = { target: Order, receipt: t.text, key: "id", timeoutMs: 1_000, undoable: true } as const;
const pick = action("pick", step);
const pay = action("pay", step);
const send = action("send", step);
const reserve = action("reserve", { ...step, target: Plan, key: "dock" });
const notify = action("notify", { target: t.text, receipt: t.null, key: "self", timeoutMs: 1_000 });
const actions = [pick, pay, send, reserve, notify];
const quote = compute("quote", { input: Order, output: t.integer });

const items = loop("items", { state: t.integer, input: t.integer, commits: [notify] });
const pack = saga("pack", { over: orders, output: t.text, commits: [pick, pay, send] });
const desk = model("desk", { version: "scripted", limitedBy: [tokens], reserveAfterMs: 0 });

const hold = tool("hold", { description: "Hold a dock.", args: Dock, output: t.text, maintains: [reserve] });
const tell = tool("tell", { description: "Tell a person.", args: t.record({ text: t.text }), output: t.null, commits: [notify] });
const suggest = tool("suggest", { description: "Suggest a dock.", args: Dock, proposes: reserve });

const dispatcher = agent("dispatcher", {
  over: orders,
  model: desk,
  output: Plan,
  instructions: "Hold one dock.",
  tools: [hold, tell, suggest],
  limits: { turns: 6 },
  maintains: [reserve],
  commits: [notify],
});
const advisor = agent("advisor", {
  subject: Order,
  model: desk,
  output: Plan,
  instructions: "Advise.",
  tools: [suggest],
});

const definitions: readonly AdvancedDefinition[] = [items, pack, desk, dispatcher, advisor];

function build(advanced: readonly AdvancedDefinition[] = definitions): Uint8Array {
  const application = declareApplication("advanced-1", [orders, tokens, ...actions]);
  return core.expand({ application, ...declareAdvanced(advanced) }).artifact;
}

function bound<D extends AdvancedDefinition>(definition: D, code: AdvancedImplementation<D>): AdvancedBinding {
  return checkAdvanced(definition, code);
}

/** Calls the tools one after the other, one in each turn, and answers with what the last one said. */
function calling(...calls: readonly (readonly [tool: string, args: object])[]) {
  return scripted(({ history }: ModelRequest) => {
    const next = calls[history.length];
    if (next) return ModelReply.call(...next);
    const heard = history.at(-1)?.results[0]?.content.value();
    return ModelReply.answer({ dock: typeof heard === "string" ? heard : "none" });
  });
}

const deskWith = (adapter: ReturnType<typeof scripted>) =>
  bound(desk, { adapter, rules: (turn) => [tokens.estimate(turn.account, turn.bound)] });

// The runtime

/** Answers requests in memory. Every action goes through unless `outcomes` says otherwise. */
class Runtime {
  /** The requests for actions, in order. */
  readonly asked: string[] = [];
  /** The keys that a run had asked for when each tool started. */
  readonly entered: string[][] = [];
  readonly outcomes = new Map<string, Answer>();
  readonly #resolved: ResolvedAdvanced;
  readonly #answers = new Map<string, Answer>();
  readonly #tools: Record<string, Remembered>[] = [];
  #handles = 0;

  constructor(bindings: readonly AdvancedBinding[]) {
    const context = (host: Host) => createContext(host, () => undefined);
    this.#resolved = resolveAdvanced(bindings, new ArtifactReader(build()), context);
  }

  async run(name: string, args: string): Promise<string> {
    const generated = this.#resolved.functions.get(name);
    assert.ok(generated, name);
    return generated(this.host(), args);
  }

  /** A host for one function. Like the worker it allows one request at a time. */
  host(): Host {
    let pending: string | undefined;
    return {
      core,
      ask: async (input) => ({ token: "1", results: [], ...(await this.#ask(input)) }),
      async request(what, run) {
        assert.equal(pending, undefined, `${what} during another request`);
        pending = what;
        try {
          return await run();
        } finally {
          pending = undefined;
        }
      },
    };
  }

  async #ask(input: object): Promise<Partial<Resume>> {
    // Each request has one operation. The assertions of the tests cover the shape of its fields.
    type Fields = {
      fn?: string;
      args?: string;
      name?: string;
      action?: string;
      target?: string;
      maintain?: boolean;
      handle?: string;
      handles?: string[];
      function?: Uint8Array;
      effects?: Record<string, { kind: string; target: string; answer: Record<string, string | null> }>;
    };
    const [[operation, fields] = ["", {}]] = Object.entries(input) as [string, Fields][];
    switch (operation) {
      case "call":
        return { value: await this.run(fields["fn"] ?? "", fields["args"] ?? "") };
      case "observe": {
        const resolved = this.#resolved.models.get(fields["name"] ?? "");
        assert.ok(resolved);
        assert.equal(resolved.rules(fields["args"] ?? "").rules.length, 1);
        const event = await resolved.answer(fields["args"] ?? "", new AbortController().signal);
        return this.#hand(
          "returned" in event
            ? { terminal: "result", result: event.returned }
            : { terminal: "refusal", refusal: event.refusal },
        );
      }
      case "declare": {
        const { action: name = "", target = "", maintain = false } = fields;
        const kind = maintain ? "maintain" : "commit";
        this.asked.push(`${kind} ${name} ${target}`);
        const isReceiptless = name === "notify";
        const answer = this.outcomes.get(name) ?? {
          terminal: "result",
          result: isReceiptless ? "null" : `"${name}"`,
          acquired: true,
        };
        const tools = this.#tools.at(-1);
        if (tools) tools[name] = { kind, target, answer };
        return this.#hand(answer);
      }
      case "compensate": {
        this.asked.push(`reverse ${fields["handle"]}`);
        return this.#hand(this.outcomes.get("reverse") ?? { terminal: "result", result: "null" });
      }
      case "wait": {
        const [handle = ""]: readonly string[] = fields["handles"] ?? [];
        const answer = this.#answer(handle);
        return answer.terminal === "result"
          ? { results: [answer.result] }
          : answer.terminal === "refusal"
            ? { refusal: answer.refusal }
            : { unknown: answer.unknown };
      }
      case "inspect":
        return { answer: this.#answer(fields["handle"] ?? "") };
      case "enterTool": {
        const entered = unpack(Function, fields["function"] ?? new Uint8Array());
        assert.ok(entered.name);
        const effects: Record<string, Remembered> = {};
        for (const [key, effect] of Object.entries<{ kind: string; target: string; answer: Record<string, string | null> }>(
          fields["effects"] ?? {},
        )) {
          const { result, refusal, unknown } = effect.answer;
          const answer: Answer =
            typeof result === "string"
              ? { terminal: "result", result }
              : typeof refusal === "string"
                ? { terminal: "refusal", refusal }
                : { terminal: "unknown", unknown: unknown ?? "" };
          effects[key] = { kind: effect.kind, target: effect.target, answer };
        }
        this.entered.push(Object.keys(effects));
        this.#tools.push(effects);
        return {};
      }
      case "leaveTool": {
        const left: Left = { effects: this.#tools.pop() ?? {} };
        return { left };
      }
      default:
        throw new Error(`unexpected ${operation}`);
    }
  }

  #hand(answer: Answer): Partial<Resume> {
    const handle = String(++this.#handles);
    this.#answers.set(handle, answer);
    return { handle };
  }

  #answer(handle: string): Answer {
    const answer = this.#answers.get(handle);
    assert.ok(answer);
    return answer;
  }
}

const ROW = '{"weight": 7, "id": "A"}';

/** Keep the expected errors of handlers out of the output. */
function silence(context: TestContext) {
  return context.mock.method(console, "error", () => undefined).mock;
}

// Declarations

test("the core writes the functions of each definition", () => {
  const app = unpack(Application, build());
  const functions = new Map(app.functions.map((item) => [item.name, item]));
  assert.deepEqual(
    [...functions.keys()],
    [
      "advisor",
      "advisor$turn",
      "advisor$turn$range",
      "dispatcher",
      "dispatcher$turn",
      "dispatcher$turn$range",
      "items",
      "items$range",
      "pack",
    ],
  );
  assert.deepEqual(functions.get("dispatcher")?.maintain, ["reserve"]);
  assert.deepEqual(functions.get("items")?.commit, ["notify"]);
  const [observable] = app.observables;
  assert.equal(observable?.timeoutMs, "120000");
  assert.equal(observable?.rules?.reserveAfterMs, "0");
});

test("the artifact has the settings that the host passes on", () => {
  const reader = new ArtifactReader(build());
  assert.deepEqual(reader.agent("dispatcher").limits, { turns: 6, calls: 24, proposals: 4, request_bytes: 262_144 });
  assert.match(JSON.stringify(reader.agent("advisor").tools), /This proposes a change for review/);
  assert.deepEqual(reader.identity("reserve"), ["dock"]);
  assert.throws(() => reader.agent("nobody"), /no agent nobody/);
});

test("a reversal names the original action, its key and its receipt", () => {
  const reader = new ArtifactReader(build());
  const commit = JSON.stringify({ operation: "op", receipt: '"r1"', target: '{"id":"a/b"}' });
  assert.deepEqual(reader.reversal(core, "pick$compensate", commit), { action: "pick", key: "a/b", receipt: '"r1"' });
  assert.equal(reader.reversal(core, "pick", '{"id":"a"}'), undefined);
});

test("a definition brings along what it uses", () => {
  assert.deepEqual(advancedDependencies(desk), [tokens]);
  assert.deepEqual(advancedDependencies(pack), [orders, pick, pay, send]);
  const used = new Set(advancedDependencies(dispatcher));
  assert.deepEqual(used, new Set([desk, orders, notify, reserve]));
  assert.ok(new Set(advancedDependencies(advisor)).has(reserve));
});

test("the core refuses an agent whose tools do more than it lists", () => {
  const greedy = agent("greedy", { over: orders, model: desk, output: Plan, instructions: "Hold.", tools: [hold] });
  assert.throws(() => build([desk, greedy]), /invalid declarations/);
});

test("options that belong together are checked", () => {
  assert.throws(() => model("m", { version: "1", reserveAfterMs: 0 }), /need limitedBy/);
  const none = [] as unknown as readonly [typeof pick];
  assert.throws(() => saga("s", { over: orders, output: t.text, commits: none }), /at least one action/);
  assert.ok(Object.isFrozen(items) && Object.isFrozen(items.grants) && Object.isFrozen(dispatcher.tools));
});

// Bindings

test("code has to fit its definition", () => {
  const adapter = scripted(ModelReply.answer({ dock: "A" }));
  assert.throws(() => checkAdvanced(items, {}), /loop items needs a function/);
  assert.throws(() => checkAdvanced(desk, { adapter }), /model desk needs the function rules/);
  assert.throws(() => checkAdvanced(desk, { adapter: { ...adapter, reply: () => undefined, version: "2" } }), /version/);
  assert.throws(() => checkAdvanced(advisor, { tools: {} }), /needs the function tools.suggest/);
  const tools = { suggest: () => undefined };
  assert.throws(() => checkAdvanced(advisor, { tools, prompt: () => "" }), /does not declare prompt/);
  assert.throws(() => checkAdvanced(advisor, { tools: { ...tools, more: () => undefined } }), /does not list the tool more/);
});

// Loops

test("a loop runs its steps in order through ranges", async () => {
  const positions: number[] = [];
  const runtime = new Runtime([
    bound(items, (_ctx, position, state, limit) => {
      positions.push(position);
      return { stop: position + 1 === limit, state: state + 1 };
    }),
  ]);
  assert.equal(await runLoop(runtime.host(), items, 10, 7), 17);
  assert.deepEqual(positions, [0, 1, 2, 3, 4, 5, 6]);
});

test("a step returns whether to stop and a valid state", async () => {
  const wrong = (code: unknown) => runLoop(new Runtime([checkAdvanced(items, code)]).host(), items, 0, 1);
  await assert.rejects(wrong(() => 1), /a step returns/);
  await assert.rejects(wrong(() => ({ stop: true, state: "1" })), /expected integer/);
});

// Sagas

const sell = async (ctx: SagaContext<typeof pack.commits>, order: Order) => {
  await ctx.commit(pick, order);
  await ctx.commit(pay, order);
  return ctx.commit(send, order);
};

async function sold(runtime: Runtime): Promise<SagaResult<unknown>> {
  return readSagaResult(core, pack, await runtime.run("pack", ROW));
}

test("a saga returns its value if every step goes through", async () => {
  assert.deepEqual(await sold(new Runtime([bound(pack, sell)])), { status: "succeeded", value: "send" });
});

test("a refusal reverses the earlier steps, the latest first", async () => {
  const runtime = new Runtime([bound(pack, sell)]);
  runtime.outcomes.set("send", { terminal: "refusal", refusal: "closed" });
  assert.deepEqual(await sold(runtime), { status: "compensated", failedAction: "send", reason: "closed" });
  assert.deepEqual(runtime.asked.slice(3), ["reverse 2", "reverse 1"]);
});

test("a step that another workflow owns is not reversed", async () => {
  const runtime = new Runtime([bound(pack, sell)]);
  runtime.outcomes.set("pay", { terminal: "result", result: '"theirs"' });
  runtime.outcomes.set("send", { terminal: "refusal", refusal: "closed" });
  await sold(runtime);
  assert.deepEqual(runtime.asked.slice(3), ["reverse 1"]);
});

test("a refused reversal blocks the saga", async () => {
  const runtime = new Runtime([bound(pack, sell)]);
  runtime.outcomes.set("send", { terminal: "refusal", refusal: "closed" });
  runtime.outcomes.set("reverse", { terminal: "refusal", refusal: "too late" });
  const blocked = { status: "blocked", failedAction: "send", compensation: "pay", reason: "too late" };
  assert.deepEqual(await sold(runtime), blocked);
});

test("an unknown step pauses the saga and reverses nothing", async () => {
  const runtime = new Runtime([bound(pack, sell)]);
  runtime.outcomes.set("pay", { terminal: "unknown", unknown: "timed out" });
  await assert.rejects(sold(runtime), (error) => error instanceof Unknown && error.message === "timed out");
  assert.equal(runtime.asked.length, 2);
});

test("a body that catches the end of a saga cannot go on", async (context) => {
  const log = silence(context);
  const stubborn = (last: () => string) =>
    bound(pack, async (ctx, order) => {
      await ctx.commit(pick, order);
      try {
        await ctx.commit(pay, order);
      } catch {
        await assert.rejects(ctx.commit(send, order), /cannot go on/);
      }
      return last();
    });
  const throwing = () => {
    throw new Error("cleanup");
  };
  for (const last of [() => "sold anyway", throwing]) {
    const runtime = new Runtime([stubborn(last)]);
    runtime.outcomes.set("pay", { terminal: "refusal", refusal: "no funds" });
    assert.deepEqual(await sold(runtime), { status: "compensated", failedAction: "pay", reason: "no funds" });
    assert.deepEqual(runtime.asked.slice(2), ["reverse 1"]);
  }
  assert.equal(log.callCount(), 1);
});

test("an error of the body before any refusal is a failure", async () => {
  const failing = bound(pack, () => {
    throw new RangeError("bug");
  });
  await assert.rejects(sold(new Runtime([failing])), /bug/);
  const foreign = checkAdvanced(pack, (ctx: SagaContext) => ctx.commit(reserve, { dock: "A" }));
  await assert.rejects(sold(new Runtime([foreign])), /does not list the action reserve/);
});

// Agents

const dispatching: AdvancedImplementation<typeof dispatcher> = {
  prompt: (order) => `Place ${order.id}`,
  account: (order) => `account-${order.id}`,
  tools: {
    hold: async (ctx, order, { dock }) => `${order.id} holds ${await ctx.maintain(reserve, { dock })}`,
    tell: (ctx, _order, { text }) => ctx.commit(notify, text),
    suggest: (_ctx, _order, { dock }) => ({ dock }),
  },
};

async function dispatched(runtime: Runtime): Promise<AgentRun<unknown>> {
  return readAgentRun(core, dispatcher, await runtime.run("dispatcher", ROW));
}

/** What the model heard from its first call. */
async function heard(
  tools: Partial<AdvancedImplementation<typeof dispatcher>["tools"]>,
  call: readonly [string, object],
  outcomes: Readonly<Record<string, Answer>> = {},
) {
  const script = calling(call);
  const code = { ...dispatching, tools: { ...dispatching.tools, ...tools } };
  const runtime = new Runtime([deskWith(script), bound(dispatcher, code)]);
  for (const [name, answer] of Object.entries(outcomes)) runtime.outcomes.set(name, answer);
  await dispatched(runtime);
  const result = script.requests[1]?.history[0]?.results[0];
  assert.ok(result);
  return { content: result.content.value(), error: result.error };
}

test("an agent over a view holds, commits, proposes and answers", async () => {
  const script = calling(["hold", {}], ["tell", { text: "held" }], ["suggest", { dock: "B" }]);
  const runtime = new Runtime([deskWith(script), bound(dispatcher, dispatching)]);
  const run = await dispatched(runtime);
  assert.ok(run.kind === "answered");
  assert.deepEqual(run.output, { dock: "Proposed. Not carried out." });
  assert.deepEqual(run.proposed(reserve), [{ dock: "B" }]);
  assert.deepEqual(run.proposed(pick), []);
  // The tool got the default for the argument that the model left out.
  assert.deepEqual(runtime.asked, ['maintain reserve {"dock":"north"}', 'commit notify "held"']);
  assert.deepEqual(runtime.entered, [[], ["reserve"], ["notify", "reserve"]]);
  assert.equal(script.requests.length, 4);
  for (const { prompt, account, agent: name, tools } of script.requests) {
    assert.deepEqual([prompt, account, name, tools.length], ["Place A", "account-A", "dispatcher", 3]);
  }
  const results = script.requests[3]?.history.map(({ results: [result] }) => result?.content.value());
  assert.deepEqual(results, ["A holds reserve", "Done.", "Proposed. Not carried out."]);
});

test("a function runs an agent on a subject", async () => {
  const script = calling(["suggest", { dock: "C" }]);
  const runtime = new Runtime([deskWith(script), bound(advisor, { tools: { suggest: (_ctx, _order, args) => args } })]);
  const run = await runAgent(runtime.host(), advisor, { id: "A" }, "Where?");
  assert.ok(run.kind === "answered");
  assert.deepEqual(run.proposed(reserve), [{ dock: "C" }]);
  assert.equal(script.requests[0]?.account, "advisor");
  assert.equal(script.requests[0]?.prompt, "Where?");
  await assert.rejects(runAgent(runtime.host(), dispatcher, { id: "A" }, ""), /runs over a view/);
});

test("the model hears how a tool ended", async (context) => {
  const log = silence(context);
  const failing = (error: unknown) => ({
    hold: () => {
      throw error;
    },
  });
  const call = ["hold", { dock: "A" }] as const;
  assert.deepEqual(await heard(failing(new ToolError("No dock.")), call), { content: "No dock.", error: true });
  assert.deepEqual(await heard({}, call, { reserve: { terminal: "refusal", refusal: "taken" } }), {
    content: "taken",
    error: true,
  });
  assert.equal(log.callCount(), 0);

  const secret = await heard(failing(new RangeError("secret")), call);
  assert.deepEqual(secret, { content: "The tool failed with RangeError.", error: true });
  assert.equal(log.callCount(), 1);

  const doubt = await heard({}, call, { reserve: { terminal: "unknown", unknown: "timed out" } });
  assert.match(String(doubt.content), /Nobody knows yet whether this happened.*\(timed out\)/);

  for (const args of [{ dock: 1 }, { dock: "A", more: 1 }]) {
    assert.match(String((await heard({}, ["hold", args])).content), /^Invalid arguments\. /);
  }
  assert.deepEqual(await heard({}, ["fly", {}]), { content: "There is no tool fly.", error: true });
});

test("a mistake of the application in a tool ends the run", async () => {
  const mistaken = {
    ...dispatching.tools,
    hold: () => {
      throw new Misuse("CODE_NOT_GRANTED");
    },
  };
  const bindings = [deskWith(calling(["hold", {}])), bound(dispatcher, { ...dispatching, tools: mistaken })];
  await assert.rejects(dispatched(new Runtime(bindings)), Misuse);
});

test("a run stops without an answer", async () => {
  const stopped = async (script: ReturnType<typeof scripted>) =>
    dispatched(new Runtime([deskWith(script), bound(dispatcher, dispatching)]));
  assert.deepEqual(await stopped(scripted(ModelReply.stopped("truncated", "too long"))), {
    kind: "stopped",
    reason: "truncated",
    detail: "too long",
  });
  const failed = scripted(() => {
    throw new ModelFailed("bad key");
  });
  assert.deepEqual(await stopped(failed), { kind: "stopped", reason: "failed", detail: "bad key" });
  const endless = await stopped(scripted(() => ModelReply.call("suggest", {})));
  assert.deepEqual(endless, { kind: "stopped", reason: "limit", detail: "no answer in 6 turns" });
  const invalid = await stopped(scripted(() => ModelReply.answer({ dock: 1 })));
  assert.ok(invalid.kind === "stopped" && invalid.reason === "schema");
});

test("each callback gets its own subject", async () => {
  const change = (order: Order) => {
    const { id } = order;
    Object.assign(order, { id: "changed" });
    return id;
  };
  const script = calling(["hold", {}]);
  const code = { ...dispatching.tools, hold: (_ctx: unknown, order: Order) => change(order) };
  const runtime = new Runtime([deskWith(script), bound(dispatcher, { prompt: change, account: change, tools: code })]);
  const run = await dispatched(runtime);
  assert.ok(run.kind === "answered");
  assert.deepEqual(run.output, { dock: "A" });
  assert.equal(script.requests[1]?.account, "A");
});

test("a prompt is text", async () => {
  const silent = checkAdvanced(dispatcher, { ...dispatching, prompt: () => undefined });
  await assert.rejects(dispatched(new Runtime([deskWith(calling()), silent])), /the prompt is not text/);
});

test("the rules of a model use only what it lists", () => {
  const rules = (list: readonly Rule[]) => {
    const binding = bound(desk, { adapter: calling(), rules: () => list });
    const { models } = resolveAdvanced([binding], new ArtifactReader(build()), () => ({}));
    const request = { agent: "a", account: "b", instructions: "", prompt: "", tools: [], output: {}, history: [] };
    return models.get("desk")?.rules(JSON.stringify([request]));
  };
  assert.equal(rules([tokens.take("b", 1)])?.rules.length, 1);
  assert.throws(() => rules([other.take("b", 1)]), /limitedBy does not list pool other/);
});

// Types. Compiling these functions is the test, and nothing runs them.

type Equal<A, B> = (<T>() => T extends A ? 1 : 2) extends <T>() => T extends B ? 1 : 2 ? true : false;

function same<T extends true>(value: T): T {
  return value;
}

export function declarations(): void {
  // @ts-expect-error a misspelled grant
  loop("l", { state: t.text, input: t.text, commit: [notify] });
  // @ts-expect-error a tool has either an output or a proposal
  tool("t", { description: "", args: Dock, output: t.text, proposes: reserve });
  // @ts-expect-error a proposal cannot do anything else
  tool("t", { description: "", args: Dock, proposes: reserve, commits: [notify] });
  // @ts-expect-error the arguments are a record
  tool("t", { description: "", args: t.text, output: t.text });
  // @ts-expect-error an action that cannot be undone
  tool("t", { description: "", args: Dock, output: t.text, maintains: [notify] });
  // @ts-expect-error a caller lists the actions of an agent with a subject
  agent("a", { subject: Order, model: desk, output: Plan, instructions: "", tools: [], commits: [notify] });
  // @ts-expect-error an agent has a view or a subject
  agent("a", { over: orders, subject: Order, model: desk, output: Plan, instructions: "", tools: [] });
  // @ts-expect-error the answer is a record
  agent("a", { subject: Order, model: desk, output: t.text, instructions: "", tools: [] });
  // @ts-expect-error a saga has at least one action
  saga("s", { over: orders, output: t.text, commits: [] });
  // @ts-expect-error a view with an action in it
  loop("l", { state: t.text, input: t.text, reads: [notify] });
}

export function implementations(): void {
  bound(items, async (ctx, position, state, input) => {
    same<Equal<typeof position, number>>(true);
    same<Equal<typeof state, number>>(true);
    same<Equal<typeof input, number>>(true);
    const receipt = await ctx.commit(notify, "a");
    same<Equal<typeof receipt, null>>(true);
    // @ts-expect-error the loop does not list this action
    await ctx.commit(pick, { id: "a" });
    // @ts-expect-error the loop does not list this compute
    await ctx.call(quote, { id: "a" });
    return { stop: true, state };
  });
  // @ts-expect-error the state is an integer
  bound(items, () => ({ stop: true, state: "1" }));

  bound(pack, async (ctx, order) => {
    same<Equal<typeof order, Order>>(true);
    // @ts-expect-error the saga does not list this action
    await ctx.commit(reserve, { dock: "a" });
    // @ts-expect-error the target is an order
    await ctx.commit(pick, "a");
    return ctx.commit(pick, order);
  });

  const adapter = scripted();
  // @ts-expect-error the model has rules
  bound(desk, { adapter });
  const free = model("free", { version: "1" });
  bound(free, { adapter });
  // @ts-expect-error the model has no rules
  bound(free, { adapter, rules: () => [] });

  // @ts-expect-error an agent over a view needs a prompt
  bound(dispatcher, { tools: dispatching.tools });
  // @ts-expect-error the caller passes the prompt
  bound(advisor, { prompt: () => "", tools: { suggest: (_ctx, _order, args) => args } });
  // @ts-expect-error the tool has no code
  bound(advisor, { tools: {} });
  bound(advisor, {
    tools: {
      suggest: async (ctx, order, args) => {
        same<Equal<typeof order, Order>>(true);
        same<Equal<typeof args, { readonly dock: string }>>(true);
        // @ts-expect-error a proposal can use nothing
        await ctx.commit(notify, "a");
        return args;
      },
    },
  });
}

export function results(
  run: AdvancedOutput<typeof dispatcher>,
  ended: AdvancedOutput<typeof pack>,
  none: AdvancedOutput<typeof advisor>,
): string {
  same<Equal<typeof none, never>>(true);
  if (run.kind === "answered") {
    same<Equal<typeof run.output, { readonly dock: string }>>(true);
    const targets = run.proposed(reserve);
    same<Equal<typeof targets, readonly { readonly dock: string }[]>>(true);
  }
  // @ts-expect-error a stopped run has no output
  run.output;
  switch (ended.status) {
    case "succeeded":
      return ended.value;
    case "compensated":
      return ended.failedAction;
    case "blocked":
      return ended.compensation;
  }
}
