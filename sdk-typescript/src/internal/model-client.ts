// What the adapters of all providers share.
//
// The core writes each request, reads each response and says which status is final. This sends the request
// and waits before it tries again.
import { setTimeout as sleep } from "node:timers/promises";
import {
  type MeasuredReply,
  type ModelAdapter,
  ModelFailed,
  type ModelReply,
  type ModelRequest,
  type ModelResponse,
  type ModelTransport,
  ModelUnavailable,
} from "../models.js";
import { sharedCore } from "./codec.js";
import { count, readReply, text } from "./model-wire.js";
import { Plan, PlanRefused, stringify } from "./plan.js";

// The clients that the providers publish use the same numbers.
const RETRIES = 2;
const FIRST_PAUSE_MS = 500;
const LONGEST_PAUSE_MS = 120_000;

/** The settings of an adapter. Null leaves the effort to the core or the provider. */
export interface ProviderSettings {
  readonly provider: "anthropic" | "openai";
  readonly model: string;
  readonly effort: string | null;
  readonly maxTokens: number;
}

export class ProviderClient implements ModelAdapter {
  readonly version: string;
  readonly maxTokens: number;
  readonly #provider: string;
  readonly #settings: object;
  readonly #connect: () => ModelTransport;
  #transport: ModelTransport | undefined;

  /** `connect` builds the transport once a worker needs it, so only a worker needs credentials. */
  constructor({ provider, model, effort, maxTokens }: ProviderSettings, connect: () => ModelTransport) {
    if (typeof model !== "string" || model.trim() === "") {
      throw new TypeError(`${provider}: the model needs a name`);
    }
    if (!Number.isSafeInteger(maxTokens) || maxTokens < 1) {
      throw new RangeError(`${provider}: maxTokens has to be an integer of at least 1, not ${maxTokens}`);
    }
    this.maxTokens = maxTokens;
    this.#provider = provider;
    this.#settings = { provider, model, effort, max_tokens: maxTokens };
    this.#connect = connect;
    this.version = text(this.#plan().fields.version);
  }

  start(): void {
    this.#transport ??= this.#connect();
  }

  async reply(request: ModelRequest, signal: AbortSignal): Promise<ModelReply | MeasuredReply> {
    const plan = this.#plan();
    plan.send("request", { request });
    return this.#read(plan, await this.#exchange(plan, stringify(plan.fields.body), signal));
  }

  /** A plan holds the last answer of the core, so turns that overlap cannot share one. */
  #plan(): Plan {
    return new Plan(sharedCore(), "model", this.#settings);
  }

  /** The body of the first successful response. */
  async #exchange(plan: Plan, body: string, signal: AbortSignal): Promise<string> {
    const transport = (this.#transport ??= this.#connect());
    for (let retries = 0; ; retries++) {
      signal.throwIfAborted();
      const response = await attempt(transport, body, signal);
      signal.throwIfAborted();
      // Up to a quarter less, so that callers that failed together do not return together.
      let pause = FIRST_PAUSE_MS * 2 ** retries * (0.75 + Math.random() / 4);
      let problem: string;
      if ("lost" in response) {
        problem = `${this.#provider} gave no response (${response.lost})`;
      } else {
        const { status, retryAfterMs } = response;
        if (status >= 200 && status < 300) return response.body;
        plan.send("status", { code: status });
        refuse(plan);
        // The body can repeat the request, so it stays out of the message.
        problem = `${this.#provider} answered with status ${status}`;
        pause = retryAfterMs ?? pause;
      }
      if (retries === RETRIES || pause > LONGEST_PAUSE_MS) throw new ModelUnavailable(problem);
      await wait(pause, signal);
    }
  }

  // The core gets the original text, because the model can write JSON that a value cannot hold, such as an
  // integer that is too long. That ends the run and keeps the usage.
  #read(plan: Plan, body: string): ModelReply | MeasuredReply {
    try {
      plan.send("response", { body });
    } catch (error) {
      if (!(error instanceof PlanRefused)) throw error;
      throw new ModelUnavailable(`${this.#provider} sent a response that cannot be read: ${error.message}`);
    }
    refuse(plan);
    const reply = readReply(plan.fields.reply);
    const { usage } = plan.fields;
    return usage === null ? reply : { reply, tokens: count(usage) };
  }
}

/** Throw if the core says that asking again cannot help. */
function refuse(plan: Plan): void {
  if (plan.kind === "failure") throw new ModelFailed(text(plan.fields.message));
}

async function attempt(
  transport: ModelTransport,
  body: string,
  signal: AbortSignal,
): Promise<ModelResponse | { readonly lost: string }> {
  try {
    return await transport(body, signal);
  } catch (error) {
    return { lost: describe(error) };
  }
}

// The error of an HTTP client can hold the request with its credentials, so only its code or name is shown.
function describe(error: unknown): string {
  if (!(error instanceof Error)) return "unknown error";
  const codes = [error, error.cause].map((at) => (at instanceof Error && "code" in at ? at.code : undefined));
  for (const name of [...codes, error.name]) {
    if (typeof name === "string" && /^\w{1,64}$/.test(name)) return name;
  }
  return "unknown error";
}

async function wait(pause: number, signal: AbortSignal): Promise<void> {
  try {
    await sleep(pause, undefined, { signal });
  } catch (error) {
    // The timer rejects with an error of its own, and the caller wants the reason of the signal.
    signal.throwIfAborted();
    throw error;
  }
}

/** Read a credential from the environment. */
export function credential(variable: string): string {
  const value = process.env[variable];
  if (value === undefined || value.trim() === "") {
    throw new Error(`the environment variable ${variable} is not set`);
  }
  return value;
}

/**
 * Post JSON with fetch. It follows no redirect, so the credentials go only to the given address. Aborting
 * the signal cancels the request.
 */
export function httpTransport(
  address: string,
  headers: Readonly<Record<string, string>>,
  send: typeof fetch = fetch,
): ModelTransport {
  const sent = new Headers({ "content-type": "application/json" });
  for (const [name, value] of Object.entries(headers)) {
    try {
      sent.set(name, value);
    } catch {
      // The original message repeats the value, which can be a credential.
      throw new Error(`the value of the header ${name} is not valid`);
    }
  }
  return async (body, signal) => {
    const response = await send(address, { method: "POST", headers: sent, body, signal, redirect: "manual" });
    const { status } = response;
    const retryAfterMs = retryAfter(response.headers);
    if (response.ok) return { status, body: await response.text(), retryAfterMs };
    // Nobody reads this body. Cancelling it frees the connection, and the status stands if that fails.
    await response.body?.cancel().catch(() => undefined);
    return { status, body: "", retryAfterMs };
  };
}

/** The precise header that both providers know, or else the standard one. A date counts as absent. */
function retryAfter(headers: Headers): number | undefined {
  return milliseconds(headers.get("retry-after-ms"), 1) ?? milliseconds(headers.get("retry-after"), 1_000);
}

function milliseconds(value: string | null, unit: number): number | undefined {
  const found = Number(value ?? Number.NaN) * unit;
  return found > 0 ? found : undefined;
}
