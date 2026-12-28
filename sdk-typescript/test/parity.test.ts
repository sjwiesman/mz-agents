// Agents and results that no test shares between two languages. docs/sdk-parity.md lists these gaps.
//
// The worker and the core are the real ones. Responders stand in for the model, the provider and the
// results that other functions published.
import assert from "node:assert/strict";
import { test } from "node:test";
import {
  type AgentLimits,
  type AgentRun,
  type AnsweredRun,
  type Context,
  type Infer,
  ModelReply,
  type SagaResult,
  type Scripted,
  action,
  agent,
  application,
  model,
  saga,
  scripted,
  t,
  tool,
  view,
  workflow,
} from "../src/index.js";
import { Reply, WorkerTestKit, on } from "../src/testing.js";

const Order = t.record({ id: t.text, zone: t.text });
type Order = Infer<typeof Order>;
const Discount = t.record({ order: t.text, percent: t.integer });
type Discount = Infer<typeof Discount>;
const Advice = t.record({ text: t.text, urgent: t.annotate(t.boolean, { default: false }) });
type Advice = Infer<typeof Advice>;
const Parcel = t.record({
  zone: t.annotate(t.text, { default: "west" }),
  boxes: t.annotate(t.integerOf({ min: 1 }), { default: 1 }),
});
type Parcel = Infer<typeof Parcel>;

const ORDER: Order = { id: "A", zone: "west" };

const orders = view("app.orders", { key: "id", row: Order });
const discount = action("discount", { target: Discount, receipt: t.text, key: "order", timeoutMs: 1_000 });
const charge = action("charge", {
  target: Order,
  receipt: t.text,
  key: "id",
  timeoutMs: 1_000,
  compensable: true,
});
const sell = saga("sell", { over: orders, output: t.text, commits: [charge] });

const desk = model("desk", { version: "scripted" });
const lookUp = tool("look_up", { description: "Look up a parcel.", args: Parcel, output: t.text });
const suggest = tool("suggest", { description: "Suggest a discount.", args: Discount, proposes: discount });

const advisor = agent("advisor", {
  subject: Order,
  model: desk,
  output: Advice,
  instructions: "Advise.",
  tools: [suggest],
});

/** An agent over a view, with the limits of one test. */
function declareTriage(limits: AgentLimits) {
  return agent("triage", {
    over: orders,
    model: desk,
    output: Advice,
    instructions: "Triage.",
    tools: [lookUp, suggest],
    limits,
  });
}

const triage = declareTriage({});
const advise = workflow("advise", { over: orders, output: t.text, agents: [advisor], commits: [discount] });
const report = workflow("report", { over: orders, output: t.text, reads: [triage, sell] });

const triageCode = {
  prompt: (order: Order) => `Triage ${order.id}`,
  tools: {
    look_up: (_ctx: unknown, _order: Order, { zone, boxes }: Parcel) => `${zone}/${boxes}`,
    suggest: (_ctx: unknown, _order: Order, target: Discount) => target,
  },
};

// The kit never runs the handlers of an action or a model.
const unused = (): never => {
  throw new Error("a responder answers for this handler");
};
const deskCode = { adapter: { version: desk.version, reply: unused } };

/** A kit for the workflows that use agents, and how often `advise` started. */
function workflowKit() {
  let starts = 0;
  const app = application("parity-1", advise, report)
    .bindings()
    .bind(discount, { apply: unused })
    .bind(charge, { apply: unused, compensate: unused })
    .bind(desk, deskCode)
    .bind(triage, triageCode)
    .bind(sell, (ctx, order) => ctx.commit(charge, order))
    .bind(advisor, {
      account: (order) => order.zone,
      tools: { suggest: (_ctx, _order, target) => target },
    })
    .bind(advise, async (ctx, order) => {
      starts += 1;
      const run = await ctx.freeze(advisor, order, `Advise on ${order.id}`);
      if (run.kind === "stopped") return `${run.reason}: ${run.detail}`;
      const receipts: string[] = [];
      for (const target of run.proposed(discount)) receipts.push(await ctx.commit(discount, target));
      return `${run.output.text} ${receipts.join()}`;
    })
    .bind(report, async (ctx, order) => {
      const run = await ctx.rows(triage).get(order.id);
      const sale = await ctx.rows(sell).get(order.id);
      return `${describeRun(run)}, ${describeSale(sale)}`;
    });
  return { kit: WorkerTestKit.of(app), starts: () => starts };
}

function describeRun(run: AgentRun<Advice> | undefined): string {
  switch (run?.kind) {
    case undefined:
      return "no run";
    case "answered":
      return [run.output.text, ...run.proposed(discount).map(({ order, percent }) => `${order}-${percent}`)].join(" ");
    case "stopped":
      return `${run.reason}: ${run.detail}`;
  }
}

function describeSale(sale: SagaResult<string> | undefined): string {
  switch (sale?.status) {
    case undefined:
      return "no sale";
    case "succeeded":
      return sale.value;
    case "compensated":
      return `${sale.failedAction} failed: ${sale.reason}`;
    case "blocked":
      return `${sale.compensation} stuck after ${sale.failedAction}: ${sale.reason}`;
  }
}

/** Run the agent over the view once, with these limits and this model. */
async function runTriage(limits: AgentLimits, answers: Scripted) {
  const limited = declareTriage(limits);
  const app = application("limits-1", limited)
    .bindings()
    .bind(limited, triageCode)
    .bind(discount, { apply: unused })
    .bind(desk, deskCode);
  return (await WorkerTestKit.of(app).answering(on.model(desk, answers)).run(limited, ORDER)).result();
}

function answered<Output>(run: AgentRun<Output>): AnsweredRun<Output> {
  if (run.kind === "stopped") assert.fail(`the run stopped with ${run.reason}: ${run.detail}`);
  return run;
}

/** What the last request of a model says about its previous calls: the content, and whether it is an error. */
function heard(answers: Scripted): readonly (readonly [unknown, boolean])[] {
  const results = answers.requests.at(-1)?.history.at(-1)?.results ?? [];
  return results.map(({ content, error }) => [content.value(), error] as const);
}

const suggestion = (order: string, percent: number) => ({ tool: "suggest", arguments: { order, percent } });

// Frozen agents

test("a frozen run of an agent gives its proposals to the workflow", async () => {
  const { kit, starts } = workflowKit();
  const answers = scripted(
    ModelReply.calls([suggestion("A", 5), suggestion("B", 7)]),
    ModelReply.answer({ text: "go" }),
  );
  const run = await kit
    .answering(
      on.model(desk, answers),
      on.commit(discount, ({ order, percent }) => `${order}-${percent}`),
    )
    .run(advise, ORDER);

  assert.equal(run.result(), "go A-5,B-7");
  // The workflow starts again after the freeze, and the agent does not ask its model again.
  assert.ok(starts() > 1);
  assert.deepEqual(
    run.requests.map(({ kind }) => kind),
    ["model", "model", "commit", "commit"],
  );
  const [first] = answers.requests;
  assert.deepEqual([first?.agent, first?.account, first?.prompt], ["advisor", "west", "Advise on A"]);
});

test("a workflow learns why its agent has no answer", async () => {
  const { kit } = workflowKit();
  const failed = await kit.answering(on.model(desk, () => Reply.refused("overloaded"))).run(advise, ORDER);
  assert.equal(failed.result(), "failed: overloaded");
  const declined = await kit
    .answering(on.model(desk, scripted(ModelReply.stopped("refused", "policy"))))
    .run(advise, ORDER);
  assert.equal(declined.result(), "refused: policy");
  // Without a reply the workflow waits, and the run has no outcome yet.
  assert.deepEqual((await kit.run(advise, ORDER)).end, { kind: "waiting" });
});

// Results of agents and sagas

test("another function reads each outcome of an agent and a saga", async () => {
  const proposals = [
    { action: "discount", target: { order: "A", percent: 5 } },
    { action: "charge", target: { id: "A", zone: "west" } },
    { action: "discount", target: { order: "B", percent: 7 } },
  ];
  const runs = new Map<string, object>([
    ["A", { detail: "", output: { text: "go", urgent: true }, proposals, stopped: null }],
    ["B", { detail: "no answer in 12 turns", output: null, proposals, stopped: "limit" }],
    ["C", { detail: "", output: { text: "wait", urgent: false }, proposals: [], stopped: null }],
  ]);
  const sales = new Map<string, object>([
    ["A", { status: "succeeded", value: "paid" }],
    ["B", { status: "compensated", failed_action: "charge", reason: "declined" }],
    ["C", { status: "blocked", failed_action: "charge", compensation: "reserve", reason: "shipped" }],
  ]);
  const published = (results: ReadonlyMap<string, object>) => (key: string) => {
    const result = results.get(key);
    return result && Reply.json(JSON.stringify(result));
  };
  const kit = workflowKit().kit.answering(on.read(triage, published(runs)), on.read(sell, published(sales)));

  for (const [id, expected] of [
    ["A", "go A-5 B-7, paid"],
    ["B", "limit: no answer in 12 turns, charge failed: declined"],
    ["C", "wait, reserve stuck after charge: shipped"],
    ["D", "no run, no sale"],
  ] as const) {
    const run = await kit.run(report, { id, zone: "west" });
    assert.equal(run.result(), expected);
    assert.deepEqual(run.requests, [
      { kind: "read", source: triage, key: id },
      { kind: "read", source: sell, key: id },
    ]);
  }
});

// Limits

test("a run stops at the limit on turns", async () => {
  const answers = scripted(() => ModelReply.call("look_up", {}));
  const run = await runTriage({ turns: 2 }, answers);
  assert.deepEqual(run, { kind: "stopped", reason: "limit", detail: "no answer in 2 turns" });
  assert.equal(answers.requests.length, 2);
});

test("a request over the size limit never reaches the model", async () => {
  const answers = scripted(ModelReply.answer({ text: "go" }));
  const run = await runTriage({ requestBytes: 1 }, answers);
  if (run.kind !== "stopped") assert.fail("the run has an answer");
  assert.equal(run.reason, "limit");
  assert.match(run.detail, /^the request reached \d+ bytes$/);
  assert.equal(answers.requests.length, 0);
});

test("after the limit on calls the model has to answer", async () => {
  const look = { tool: "look_up", arguments: {} };
  const answers = scripted(ModelReply.calls([look, look]), ModelReply.answer({ text: "go" }));
  const run = answered(await runTriage({ calls: 1 }, answers));
  assert.equal(run.output.text, "go");
  assert.deepEqual(heard(answers), [
    ["west/1", false],
    ["The limit on tool calls is reached. Give the final answer.", true],
  ]);
});

test("the limit on proposals counts keys, and a later proposal replaces an earlier one", async () => {
  const answers = scripted(
    ModelReply.calls([suggestion("A", 5), suggestion("B", 7), suggestion("A", 9)]),
    ModelReply.answer({ text: "go" }),
  );
  const run = answered(await runTriage({ proposals: 1 }, answers));
  assert.deepEqual(run.proposed(discount), [{ order: "A", percent: 9 }]);
  assert.deepEqual(run.proposed(charge), []);
  const results = heard(answers);
  assert.deepEqual(
    results.map(([, error]) => error),
    [false, true, false],
  );
  assert.equal(results[1]?.[0], "A run can make 1 proposals.");
});

// What a model writes

test("a tool gets the defaults, and invalid arguments never reach it", async () => {
  const answers = scripted(
    ModelReply.calls([
      { tool: "look_up", arguments: { boxes: 3 } },
      { tool: "look_up", arguments: { boxes: 0 } },
      { tool: "look_up", arguments: { zone: "east", color: "red" } },
    ]),
    ModelReply.answer({ text: "go" }),
  );
  const run = answered(await runTriage({}, answers));
  assert.deepEqual(run.output, { text: "go", urgent: false });
  // An agent without an account pays for itself.
  assert.equal(answers.requests[0]?.account, "triage");

  const [complete, tooSmall, unknownField] = heard(answers);
  assert.deepEqual(complete, ["west/3", false]);
  for (const result of [tooSmall, unknownField]) {
    assert.match(String(result?.[0]), /^Invalid arguments\. /);
    assert.equal(result?.[1], true);
  }
});

test("the model can correct an invalid answer until its turns run out", async () => {
  const wrong = ModelReply.answer({ text: 7 });
  const corrected = scripted(wrong, ModelReply.answer({ text: "go", urgent: true }));
  const run = answered(await runTriage({ turns: 2 }, corrected));
  assert.deepEqual(run.output, { text: "go", urgent: true });
  assert.match(corrected.requests[1]?.history[0]?.note ?? "", /^That is not a valid answer\. /);

  const stopped = await runTriage({ turns: 1 }, scripted(wrong));
  if (stopped.kind !== "stopped") assert.fail("the run has an answer");
  assert.equal(stopped.reason, "schema");
  assert.match(stopped.detail, /^That is not a valid answer\. /);
});

// Only the compiler reads this function.
export async function refusedByTheCompiler(
  advising: Context<typeof advise.grants>,
  reporting: Context<typeof report.grants>,
): Promise<void> {
  // @ts-expect-error A function runs an agent with a subject and does not read it.
  await reporting.read(advisor, "A");
  // @ts-expect-error An agent over a view already runs for each row.
  await advising.run(triage, ORDER, "Go?");
  // @ts-expect-error The subject of the agent is an order.
  await advising.freeze(advisor, { id: 1 }, "Go?");
  const run = await advising.run(advisor, ORDER, "Go?");
  // @ts-expect-error A run that stopped has no output, so check its kind first.
  run.output;
  // @ts-expect-error A run that stopped has no proposals either.
  run.proposed(discount);
}
