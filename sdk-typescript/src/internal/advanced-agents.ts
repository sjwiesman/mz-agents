// Runs the functions that the core writes for an agent.
//
// The function `buyer` runs the loop `buyer$turn`. Each step of that loop asks the model once or runs one
// tool. The core decides which, what a tool can use and what the model hears.
import type { AgentRun, AnyAgent, AnyTool, StopReason } from "../advanced.js";
import type { AnyAction } from "../definitions.js";
import { Refused, Unknown } from "../effects.js";
import { applyDefaults } from "../model-schema.js";
import { type Infer, type Type, schemaOf } from "../schema.js";
import { Misuse, ToolError } from "./advanced-errors.js";
import type { AgentSettings, ArtifactReader } from "./advanced-expansion.js";
import { type GeneratedFunction, invoke, itemsOf, present, toJson } from "./advanced-host.js";
import { loopFunctions, reached, walkLoop } from "./advanced-loops.js";
import { ANY_JSON, canonicalJson, read, write } from "./codec.js";
import type { Core } from "./core.js";
import type { Host } from "./host.js";
import { text } from "./model-wire.js";
import { Plan, PlanRefused, asObject, parse } from "./plan.js";
import { Function, type Left, type Remembered, pack } from "./wire.js";

type AnyToolHandler = (ctx: never, subject: never, args: never) => unknown;

/** AgentHandlers without their static types. */
export interface AnyAgentHandlers {
  readonly prompt?: ((row: never) => unknown) | undefined;
  readonly account?: ((subject: never) => unknown) | undefined;
  readonly tools?: Readonly<Record<string, AnyToolHandler>> | undefined;
}

/** What one step needs besides its arguments. */
interface Bound {
  readonly agent: AnyAgent;
  readonly handlers: AnyAgentHandlers;
  readonly settings: AgentSettings;
  readonly artifact: ArtifactReader;
  readonly context: (host: Host) => object;
}

/** The functions of an agent, by name. */
export function agentFunctions(
  agent: AnyAgent,
  handlers: AnyAgentHandlers,
  artifact: ArtifactReader,
  context: (host: Host) => object,
): readonly [string, GeneratedFunction][] {
  const bound: Bound = { agent, handlers, settings: artifact.agent(agent.name), artifact, context };
  return [[agent.name, startOf(bound)], ...loopFunctions(turnOf(agent), stepOf(bound))];
}

const turnOf = (agent: AnyAgent) => `${agent.name}$turn`;

/** The function that a row starts or that a caller runs with a subject and a prompt. */
function startOf({ agent, handlers }: Bound): GeneratedFunction {
  return async (host, args) => {
    const { core } = host;
    let subject: string;
    let prompt: string;
    if (agent.over) {
      // Equal subjects have equal text, so a column that the record leaves out does not repeat the turns.
      const schema = schemaOf(agent.subject);
      subject = write(core, read(core, args, schema), schema);
      prompt = derive(core, agent, "prompt", () => handlers.prompt?.(subjectOf(core, agent, subject)));
    } else {
      const [given, asked] = itemsOf(args);
      subject = toJson(core, given);
      prompt = text(asked);
    }
    const start = {
      state: stateOf(core, new Plan(core, "agent", {})),
      inputs: toJson(core, { case: subject, prompt }),
    };
    const last = await host.request(`run of ${agent.name}`, () => walkLoop(host, turnOf(agent), start));
    const { detail, output, proposals, stopped } = asObject(parse(last), "the state of an agent");
    return toJson(core, {
      detail,
      output: stopped === null ? output : null,
      proposals: Object.values(asObject(proposals, "the proposals of a run")),
      stopped,
    });
  };
}

/** One step of the loop of turns. */
function stepOf(bound: Bound): GeneratedFunction {
  return async (host, args) => {
    const { core } = host;
    const { agent, settings } = bound;
    const [position, before, inputs] = itemsOf(args);
    const state = asObject(parse(text(before)), "the state of an agent");
    const input = asObject(parse(text(inputs)), "the input of an agent");
    const subject = text(input.case);
    const plan = new Plan(core, "agent", { limits: settings.limits, state });
    plan.send("next", { tools: agent.tools.map(({ name }) => name) });
    if (plan.kind === "use") {
      await useTool(host, bound, plan, subject, asObject(state.effects ?? {}, "the effects of a run"));
    } else if (plan.kind === "prepare") {
      await askModel(host, bound, plan, subject, input.prompt);
    }
    // Otherwise the core has answered a call that cannot run, or the run is over.
    const stop = plan.fields.stop === true;
    return reached(core, position, stop, stateOf(core, plan));
  };
}

/** What the next step of the run starts from. */
function stateOf(core: Core, plan: Plan): string {
  return toJson(core, asObject(plan.send("state", {}), "the state of a plan").state);
}

/** A fresh subject for one callback. The read has checked it against the type of the agent. */
const subjectOf = (core: Core, agent: AnyAgent, json: string) => read(core, json, schemaOf(agent.subject)) as never;

/** Ask the application for a text about a subject. It runs again on other workers, so it is synchronous. */
function derive(core: Core, agent: AnyAgent, what: string, from: () => unknown): string {
  const value = from();
  if (typeof value !== "string") throw new TypeError(`agent ${agent.name}: the ${what} is not text`);
  // Text without a canonical form, such as half of a surrogate pair, fails here with a clear cause.
  toJson(core, value);
  return value;
}

async function askModel(host: Host, bound: Bound, plan: Plan, subject: string, prompt: unknown): Promise<void> {
  const { core } = host;
  const { agent, handlers, settings } = bound;
  const { account } = handlers;
  const task = {
    account: account ? derive(core, agent, "account", () => account(subjectOf(core, agent, subject))) : agent.name,
    agent: agent.name,
    instructions: agent.instructions,
    output: settings.output,
    prompt,
    tools: settings.tools,
  };
  plan.send("request", { task });
  const { kind, fields } = plan;
  if (kind !== "ask") return;
  const request = text(fields.request);
  const answer = await host.request(`question to ${agent.model.name}`, async () => {
    const { handle } = await host.ask({ observe: { name: agent.model.name, args: `[${request}]` } });
    return host.ask({ wait: { handles: [present(handle, "handle")] } });
  });
  if (answer.unknown !== undefined) throw new Unknown(answer.unknown);
  if (answer.refusal !== undefined) {
    plan.send("unanswered", { reason: answer.refusal || "The model gave no reason." });
    return;
  }
  plan.send("replied", { reply: parse(present(answer.results[0], "reply")) });
  if (plan.kind !== "check") return;
  let output: unknown;
  try {
    output = parse(written(core, agent.output, plan.fields.output).json);
  } catch (error) {
    plan.send("rejected", { reason: messageOf(error) });
    return;
  }
  plan.send("accepted", { output });
}

/** A value that a model wrote, with its defaults. An error here is for the model to read. */
function written(core: Core, type: Type<unknown>, value: unknown): { readonly json: string; readonly value: unknown } {
  const given = read(core, toJson(core, value), ANY_JSON);
  const json = canonicalJson(applyDefaults(type, given));
  const schema = schemaOf(type);
  const decoded = read(core, json, schema);
  // Reading ignores other fields, as a row needs, and the check does not.
  return { json: core.validate(json, schema), value: decoded };
}

/** How a call ended, in one field of the event `used`. The core words it for the model. */
type Told =
  | { readonly content: unknown }
  | { readonly failure: string }
  | { readonly invalid: string }
  | { readonly unknown: string }
  | { readonly unexpected: string };

async function useTool(
  host: Host,
  bound: Bound,
  plan: Plan,
  subject: string,
  effects: Readonly<Record<string, unknown>>,
): Promise<void> {
  const { agent, handlers } = bound;
  const call = asObject(plan.fields.call, "a tool call");
  const name = text(call.tool);
  const tool = agent.tools.find((item) => item.name === name);
  const handler = handlers.tools?.[name];
  if (!tool || !handler) throw new Error(`agent ${agent.name} has no code for the tool ${name}`);

  // The artifact lists the grants of a tool, so its name is enough.
  const entered = { function: pack(Function, { name }), effects: remember(effects) };
  await host.request(`start of tool ${name}`, () => host.ask({ enterTool: entered }));
  let told: Told;
  let failure: { readonly error: unknown } | undefined;
  try {
    told = await runTool(host, bound, plan, tool, handler, subject, call.arguments);
  } catch (error) {
    if (error instanceof Misuse) throw error;
    told = explain(error);
    if ("unexpected" in told) failure = { error };
  }
  // This also waits for what the tool did not. It rejects if the function has to unwind, even if the tool
  // caught that error.
  const { left } = await host.request(`end of tool ${name}`, () => host.ask({ leaveTool: {} }));
  // The message can hold anything, so only the log gets it.
  if (failure) console.error(`tool ${name} of agent ${agent.name} failed`, failure.error);
  const { commits, maintains } = tool.grants;
  plan.send("used", {
    ...told,
    acts: commits.length + maintains.length > 0,
    left: recall(present(left, "end of the tool")),
  });
}

async function runTool(
  host: Host,
  { agent, artifact, context }: Bound,
  plan: Plan,
  tool: AnyTool,
  handler: AnyToolHandler,
  subject: string,
  args: unknown,
): Promise<Told> {
  const { core } = host;
  let given: unknown;
  try {
    given = written(core, tool.args, args).value;
  } catch (error) {
    return { invalid: messageOf(error) };
  }
  const value = await handler(context(host) as never, subjectOf(core, agent, subject), given as never);
  const result = write(core, value, schemaOf(tool.output));
  if (!tool.proposes) return { content: parse(result) };
  const { name } = tool.proposes;
  return { content: plan.send("propose", { action: name, by: { fields: artifact.identity(name) }, payload: result }) };
}

function explain(error: unknown): Told {
  if (error instanceof Unknown) return { unknown: messageOf(error) };
  if (error instanceof ToolError || error instanceof Refused || error instanceof PlanRefused) {
    return { failure: messageOf(error) };
  }
  return { unexpected: error instanceof Error ? error.constructor.name : typeof error };
}

function messageOf(error: unknown): string {
  if (!(error instanceof Error)) return String(error);
  return error.message || error.name;
}

/** The effects in the state of a run, as the core takes them back for the next tool. */
function remember(effects: Readonly<Record<string, unknown>>): Readonly<Record<string, object>> {
  return Object.fromEntries(
    Object.entries(effects).map(([key, value]) => {
      const { kind, target, promote_after_ms: promoteAfterMs, result, refusal, unknown } = asObject(value, "an effect");
      // A null is an absent field in a message.
      return [key, { kind, target, promoteAfterMs, answer: { result, refusal, unknown } }];
    }),
  );
}

/** What a tool left behind, as the state of a run keeps it. */
function recall({ effects, refusal, unknown }: Left): object {
  const entries = Object.entries(effects).map(([key, effect]) => [key, recallEffect(effect)]);
  return { effects: Object.fromEntries(entries), refusal: refusal ?? null, unknown: unknown ?? null };
}

function recallEffect({ kind, target, promoteAfterMs, answer }: Remembered): object {
  return {
    kind,
    target,
    promote_after_ms: promoteAfterMs === undefined ? null : BigInt(promoteAfterMs),
    result: answer?.terminal === "result" ? answer.result : null,
    refusal: answer?.terminal === "refusal" ? answer.refusal : null,
    unknown: answer?.terminal === "unknown" ? answer.unknown : null,
  };
}

/** `ctx.run`, and `ctx.freeze` for an agent. */
export async function runAgent(
  host: Host,
  agent: AnyAgent,
  subject: unknown,
  prompt: string,
  freeze = false,
): Promise<AgentRun<unknown>> {
  const { core } = host;
  if (agent.over) throw new TypeError(`agent ${agent.name} runs over a view, so read its run`);
  return host.request(`run of ${agent.name}`, async () => {
    const args = toJson(core, [parse(write(core, subject, schemaOf(agent.subject))), prompt]);
    return readAgentRun(core, agent, await invoke(host, agent.name, args, freeze));
  });
}

const STOP_REASONS: readonly StopReason[] = ["limit", "failed", "refused", "truncated", "schema"];

/** Read the result that the function of an agent returns. */
export function readAgentRun(core: Core, agent: AnyAgent, json: string): AgentRun<unknown> {
  const { detail, output, proposals, stopped } = asObject(parse(json), "the run of an agent");
  if (stopped !== null) {
    const reason = STOP_REASONS.find((item) => item === stopped);
    if (!reason) throw new TypeError("the run of an agent stopped for an unknown reason");
    const run: AgentRun<unknown> = { kind: "stopped", reason, detail: text(detail) };
    return Object.freeze(run);
  }
  if (!Array.isArray(proposals)) throw new TypeError("the run of an agent has no list of proposals");
  const proposed = proposals.map((item: unknown) => asObject(item, "a proposal"));
  const run: AgentRun<unknown> = {
    kind: "answered",
    output: read(core, toJson(core, output), schemaOf(agent.output)),
    // Each target gets the type of its action, against which the read checks it.
    proposed: <A extends AnyAction>({ name, target }: A) =>
      proposed
        .filter(({ action }) => action === name)
        .map((proposal) => read(core, toJson(core, proposal.target), schemaOf(target)) as Infer<A["target"]>),
  };
  return Object.freeze(run);
}
