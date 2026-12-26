// Moves the requests and replies of a model between the core and the adapters.
//
// The worker uses `askModel` for a turn and `readTurn` for the rules of a model. Both take the arguments of
// the question as the core sends them, which is a JSON array with one request.
import type { ModelAdapter, ModelReply, ModelRequest, ModelStop } from "../models.js";
import { sharedCore } from "./codec.js";
import { Json } from "./model-json.js";
import { Plan, PlanRefused, asObject, parse, stringify } from "./plan.js";

/** The request in the arguments of a question. */
export function readRequest(argumentsJson: string): ModelRequest {
  const request = question(argumentsJson);
  return {
    agent: text(request.agent),
    account: text(request.account),
    instructions: text(request.instructions),
    prompt: text(request.prompt),
    tools: list(request.tools).map((item) => {
      const tool = asObject(item, "a tool");
      return {
        name: text(tool.name),
        description: text(tool.description),
        parameters: json(tool.parameters),
      };
    }),
    output: json(request.output),
    history: list(request.history).map((item) => {
      const exchange = asObject(item, "a past turn");
      return {
        reply: readReply(exchange.reply),
        results: list(exchange.results).map((entry) => {
          const result = asObject(entry, "a tool result");
          return {
            id: text(result.id),
            tool: text(result.tool),
            content: json(result.content),
            error: result.error === true,
          };
        }),
        note: text(exchange.note),
      };
    }),
  };
}

/** Read a reply that `parse` or a plan returned. */
export function readReply(value: unknown): ModelReply {
  const reply = asObject(value, "a reply");
  return {
    calls: list(reply.calls).map((item) => {
      const call = asObject(item, "a tool call");
      return { id: text(call.id), tool: text(call.tool), arguments: json(call.arguments) };
    }),
    output: optional(reply.output),
    // The core writes only the reasons of the contract.
    stopped: reply.stopped === null ? null : (text(reply.stopped) as ModelStop),
    detail: text(reply.detail),
    raw: optional(reply.raw),
  };
}

/**
 * The canonical JSON of a reply, for the runtime to keep. The model wrote part of it, so JSON that has no
 * canonical form stops the run with `schema` and not the worker.
 */
export function writeReply({ calls, output, stopped, detail, raw }: ModelReply): string {
  // The run ends here, so nobody gets the provider's form again.
  if (stopped !== null) return stop(stopped, detail);
  try {
    const reply = {
      calls: calls.map((call) => ({ id: call.id, tool: call.tool, arguments: portable(call.arguments) })),
      output: portable(output),
      detail,
      raw: portable(raw),
    };
    const plan = new Plan(sharedCore(), "agent", {});
    plan.send("replied", { reply });
    plan.send("state", {});
    const [exchange] = list(plan.fields.history);
    // An object of JavaScript puts names that look like integers first, so the core sorts them again.
    return canonical(stringify(asObject(exchange, "a past turn").reply));
  } catch (error) {
    if (!(error instanceof PlanRefused)) throw error;
    return stop("schema", "the reply has invalid JSON");
  }
}

/** The most tokens that a request and its reply can use, as the core estimates it. */
export function estimate(request: object, maxTokens: number): number {
  return count(new Plan(sharedCore(), "model", { request, max_tokens: maxTokens }, "bound").fields.units);
}

/** What the rules of a model judge. */
export interface ModelTurn {
  readonly account: string;
  readonly agent: string;
  readonly bound: number;
}

/** The subject of the policy of a model. It needs no client, so `start` need not have run. */
export function readTurn(adapter: Pick<ModelAdapter, "maxTokens" | "bound">, argumentsJson: string): ModelTurn {
  const request = question(argumentsJson);
  return {
    account: text(request.account),
    agent: text(request.agent),
    bound: adapter.bound
      ? adapter.bound(readRequest(argumentsJson))
      : estimate(request, adapter.maxTokens ?? 0),
  };
}

/** The answer to a question. Without `tokens` the provider counted none, and the whole estimate stays spent. */
export interface ModelAnswer {
  /** Canonical JSON. */
  readonly reply: string;
  readonly tokens?: number;
}

/**
 * Ask an adapter for one turn. It rejects with ModelFailed if asking again cannot help, which is an answer
 * for the run. Any other error means that there is no reply.
 */
export async function askModel(
  adapter: Pick<ModelAdapter, "reply">,
  argumentsJson: string,
  signal: AbortSignal,
): Promise<ModelAnswer> {
  const found = await adapter.reply(readRequest(argumentsJson), signal);
  return "reply" in found
    ? { reply: writeReply(found.reply), tokens: found.tokens }
    : { reply: writeReply(found) };
}

function stop(stopped: ModelStop, detail: string): string {
  // Half of a surrogate pair has no canonical JSON.
  const reply = { calls: [], output: null, stopped, detail: detail.toWellFormed(), raw: null };
  return canonical(stringify(reply));
}

// The core gets the original text first, because only that shows a repeated name.
function portable(value: Json | null): unknown {
  return value === null ? null : parse(canonical(value.text));
}

// A core that is broken throws again when `stop` uses it, so this error does not hide that.
function canonical(value: string): string {
  try {
    return sharedCore().canonicalize(value);
  } catch {
    throw new PlanRefused("the value has no canonical JSON");
  }
}

// The functions below read what the core wrote, so a wrong type is a defect and not bad input.

function question(argumentsJson: string): Readonly<Record<string, unknown>> {
  return asObject(list(parse(argumentsJson))[0], "the request of a model");
}

function list(value: unknown): readonly unknown[] {
  if (!Array.isArray(value)) throw new TypeError("the core did not send a list");
  return value;
}

export function text(value: unknown): string {
  if (typeof value !== "string") throw new TypeError("the core did not send text");
  return value;
}

/** A number of tokens. */
export function count(value: unknown): number {
  if (typeof value !== "number") throw new TypeError("the core did not send a safe integer");
  return value;
}

function json(value: unknown): Json {
  return Json.fromText(stringify(value));
}

function optional(value: unknown): Json | null {
  return value === null ? null : json(value);
}
