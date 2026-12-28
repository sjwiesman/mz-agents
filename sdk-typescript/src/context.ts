// Makes the contexts that functions get. Each method turns typed values into JSON for the core and back.
//
// The interfaces in handlers.ts have the static types. Here every value is `unknown`, because JavaScript can
// pass anything. The codec checks each one against the type of its definition.
import type { AnyAgent, AnyLoop } from "./advanced.js";
import type { AnyAction, AnyCompute, AnyDecision, AnyObservable, Readable } from "./definitions.js";
import { type Effect, ObservationFailed, type Outcome, Refused, Unknown } from "./effects.js";
import type { Rows } from "./handlers.js";
import { readAgentRun, runAgent } from "./internal/advanced-agents.js";
import { invoke, present } from "./internal/advanced-host.js";
import { runLoop } from "./internal/advanced-loops.js";
import { readSagaResult } from "./internal/advanced-sagas.js";
import { read, write } from "./internal/codec.js";
import type { Core } from "./internal/core.js";
import type { Host } from "./internal/host.js";
import type { Int64 } from "./internal/wire.js";
import { whole } from "./rules.js";
import { type Type, argumentsSchema, detailsOf, schemaOf, toArguments } from "./schema.js";

/** Throws unless this exact definition, and not only its name, is part of the application. */
export type RequireKnown = (definition: { readonly kind: string; readonly name: string }) => void;

/** The ReadContext of a decision. It has no other methods, so JavaScript cannot use them either. */
export function createReadContext(host: Host, requireKnown: RequireKnown): object {
  return Object.freeze(readsOf(host, requireKnown));
}

/** The Context of a compute, a workflow, a loop step or a tool. The core checks the grants. */
export function createContext(host: Host, requireKnown: RequireKnown): object {
  const { core } = host;

  const call = async (compute: AnyCompute, input: unknown, freeze: boolean): Promise<unknown> =>
    host.request(`call of ${compute.name}`, async () => {
      requireKnown(compute);
      const args = write(core, toArguments(compute.input, input), argumentsSchema(compute.input));
      return read(core, await invoke(host, compute.name, args, freeze), schemaOf(compute.output));
    });

  // runAgent and runLoop make the request themselves, and a function has only one at a time.
  const run = async (agent: AnyAgent, subject: unknown, prompt: unknown, freeze: boolean): Promise<unknown> => {
    requireKnown(agent);
    if (typeof prompt !== "string") throw new TypeError(`agent ${agent.name}: a prompt is text`);
    return runAgent(host, agent, subject, prompt, freeze);
  };

  // Each of these runs inside a request.
  const declare = async (action: AnyAction, target: unknown, fields: object): Promise<Requested> => {
    requireKnown(action);
    const json = write(core, target, schemaOf(action.target));
    const { handle } = await host.ask({ declare: { action: action.name, target: json, ...fields } });
    return new Requested(host, action.name, present(handle, "handle"), action.receipt);
  };
  const requests = {
    commit: (action: AnyAction, target: unknown) => declare(action, target, {}),
    maintain: (action: AnyAction, target: unknown, promoteAfterMs?: number) =>
      declare(action, target, {
        maintain: true,
        ...(promoteAfterMs !== undefined && { promoteAfterMs: whole("promoteAfterMs", promoteAfterMs, 1) }),
      }),
    async observe(observable: AnyObservable, input: unknown): Promise<Requested> {
      requireKnown(observable);
      const args = write(core, toArguments(observable.input, input), argumentsSchema(observable.input));
      const { handle } = await host.ask({ observe: { name: observable.name, args } });
      return new Requested(host, observable.name, present(handle, "handle"), observable.output);
    },
  };

  /** Make a request and wait for it, as one request of the function. */
  const settled = async (what: string, request: () => Promise<Requested>): Promise<unknown> =>
    host.request(what, async () => {
      const [result] = await settle(host, [await request()]);
      return result;
    });

  return Object.freeze({
    ...readsOf(host, requireKnown),
    call: async (compute: AnyCompute, input: unknown) => call(compute, input, false),
    freeze: async (definition: AnyCompute | AnyAgent, input: unknown, prompt?: unknown) =>
      definition.kind === "agent" ? run(definition, input, prompt, true) : call(definition, input, true),
    loop: async (loop: AnyLoop, state: unknown, input: unknown) => {
      requireKnown(loop);
      return runLoop(host, loop, state, input);
    },
    run: async (agent: AnyAgent, subject: unknown, prompt: unknown) => run(agent, subject, prompt, false),
    commit: async (action: AnyAction, target: unknown) =>
      settled(`commit of ${action.name}`, () => requests.commit(action, target)),
    maintain: async (action: AnyAction, target: unknown, promoteAfterMs?: number) =>
      settled(`maintain of ${action.name}`, () => requests.maintain(action, target, promoteAfterMs)),
    observe: async (observable: AnyObservable, input: unknown) =>
      settled(`question to ${observable.name}`, () => requests.observe(observable, input)),
    declare: Object.freeze({
      commit: async (action: AnyAction, target: unknown) =>
        host.request(`commit of ${action.name}`, () => requests.commit(action, target)),
      maintain: async (action: AnyAction, target: unknown, promoteAfterMs?: number) =>
        host.request(`maintain of ${action.name}`, () => requests.maintain(action, target, promoteAfterMs)),
      observe: async (observable: AnyObservable, input: unknown) =>
        host.request(`question to ${observable.name}`, () => requests.observe(observable, input)),
    }),
    all: async (...effects: readonly unknown[]) => {
      const own = effects.map((effect) => {
        if (effect instanceof Requested && effect.host === host) return effect;
        throw new TypeError("all takes the requests that this run of the function declared. Await each declare");
      });
      return host.request("wait for several requests", () => settle(host, own));
    },
    readAt: async () =>
      host.request("read of the time", async () => {
        const { readAtMs } = await host.ask({ clock: {} });
        return new Date(Number(present(readAtMs, "time")));
      }),
    sleepUntil: async (time: Date) =>
      host.request("sleep", async () => {
        await host.ask({ sleep: { deadlineMs: epochMs("sleepUntil", time) } });
      }),
  });
}

/** Turns the JSON of a row or a result into its value. */
type Decode = (json: string) => unknown;

function readsOf(host: Host, requireKnown: RequireKnown) {
  const { core } = host;
  // This rejects a source that has no rows before the core records a read.
  const rowsOf = (source: Readable, decode: Decode): Rows<unknown> => {
    const fetch = async (key: string, required: boolean): Promise<unknown> =>
      host.request(`read of ${source.name}`, async () => {
        // The messages of the core would replace half of a surrogate pair and read another key.
        if (typeof key !== "string" || !key.isWellFormed()) {
          throw new TypeError(`${source.kind} ${source.name}: a key is valid Unicode text`);
        }
        const { value } = await host.ask({ read: { source: sourceName(source), key, required } });
        return value === undefined ? undefined : decode(value);
      });
    return Object.freeze({
      get: async (key: string) => fetch(key, false),
      getOrWait: async (key: string) => fetch(key, true),
    });
  };
  return {
    rows: (source: Readable) => {
      requireKnown(source);
      return rowsOf(source, decoderOf(core, source));
    },
    items: (decision: AnyDecision) => {
      requireKnown(decision);
      return rowsOf(decision, plain(core, itemOf(decision)));
    },
  };
}

function plain(core: Core, type: Type<unknown>): Decode {
  return (json) => read(core, json, schemaOf(type));
}

/** The core tells the result of a function from a view by the prefix. */
function sourceName({ kind, name }: Readable): string {
  return kind === "view" ? name : `@${name}`;
}

function decoderOf(core: Core, source: Readable): Decode {
  const { kind, name } = source;
  switch (source.kind) {
    case "view":
      return plain(core, source.row);
    case "workflow":
      return plain(core, source.output);
    case "decision":
      if (source.page) throw new TypeError(`decision ${name} has a page, so use items`);
      return plain(core, source.output);
    case "saga":
      return (json) => readSagaResult(core, source, json);
    case "agent":
      // JavaScript can pass an agent without a view, which has no run of its own.
      if (!source.over) throw new TypeError(`agent ${name} has no view, so use run`);
      return (json) => readAgentRun(core, source, json);
    default:
      throw new TypeError(`${kind} ${name} has no result to read`);
  }
}

/** The type of one item of a decision with a page. */
export function itemOf({ name, output, page }: AnyDecision): Type<unknown> {
  if (!page) throw new TypeError(`decision ${name} has no page, so use rows`);
  // A recursive list has its parts in its body.
  const { parts } = detailsOf(detailsOf(output).recursive?.body ?? output);
  return present(parts[0], `type of an item of ${name}`);
}

/** A request under the handle that the core gave it. The core keeps its outcome, so a wait can repeat. */
class Requested implements Effect<unknown> {
  readonly host: Host;
  readonly handle: Int64;
  readonly type: Type<unknown>;
  readonly #name: string;

  constructor(host: Host, name: string, handle: Int64, type: Type<unknown>) {
    this.host = host;
    this.handle = handle;
    this.type = type;
    this.#name = name;
    Object.freeze(this);
  }

  async wait(): Promise<unknown> {
    const { host } = this;
    const [result] = await host.request(`wait for ${this.#name}`, () => settle(host, [this]));
    return result;
  }

  async outcome(): Promise<Outcome<unknown> | undefined> {
    const { host, handle, type } = this;
    return host.request(`outcome of ${this.#name}`, async () => {
      const { answer } = await host.ask({ inspect: { handle } });
      switch (answer?.terminal) {
        case "result":
          return { kind: "returned", result: read(host.core, answer.result, schemaOf(type)) };
        case "refusal":
          return { kind: "refused", reason: answer.refusal };
        case "unknown":
          return { kind: "unknown", reason: answer.unknown };
        default:
          return undefined;
      }
    });
  }
}

/** Wait for requests together and return their results in order. It runs inside a request. */
async function settle(host: Host, effects: readonly Requested[]): Promise<unknown[]> {
  if (effects.length === 0) return [];
  const answer = await host.ask({ wait: { handles: effects.map(({ handle }) => handle) } });
  if (answer.refusal !== undefined) {
    throw answer.observationFailed ? new ObservationFailed(answer.refusal) : new Refused(answer.refusal);
  }
  if (answer.unknown !== undefined) throw new Unknown(answer.unknown);
  return effects.map(({ type }, i) => read(host.core, present(answer.results[i], "result"), schemaOf(type)));
}

/** The milliseconds of a date, which can be invalid. */
export function epochMs(what: string, time: unknown): number {
  const milliseconds = time instanceof Date ? time.getTime() : NaN;
  if (Number.isNaN(milliseconds)) throw new TypeError(`${what} needs a valid Date`);
  return milliseconds;
}
