// What an agent asks a model, and what connects a model provider.
import { ProviderClient, credential, httpTransport } from "./internal/model-client.js";
import { Json, type JsonInput } from "./internal/model-json.js";
import { estimate } from "./internal/model-wire.js";

export { Json, type JsonInput };

/** Describes a tool to the model. */
export interface ToolSpec {
  /** The name that a call uses. */
  readonly name: string;
  /** When to use it. */
  readonly description: string;
  /** The JSON Schema of its arguments. */
  readonly parameters: Json;
}

/** One tool that the model wants to use. */
export interface ToolCall {
  /** The ID that the result repeats. */
  readonly id: string;
  readonly tool: string;
  /** A JSON object. Nothing has checked it yet. */
  readonly arguments: Json;
}

/** What the model is told about one of its calls. */
export interface ToolResult {
  readonly id: string;
  readonly tool: string;
  /** What the tool returned, or text that says what went wrong. */
  readonly content: Json;
  /** Whether the call failed. */
  readonly error: boolean;
}

/** One past turn. */
export interface Exchange {
  readonly reply: ModelReply;
  /** One result for each call, in order. */
  readonly results: readonly ToolResult[];
  /** What was wrong with an answer, or empty. Send it to the model as the next message. */
  readonly note: string;
}

/**
 * Everything a model gets to see in one turn. A changed field asks again.
 *
 * The rules of a model use `agent` and `account`. A provider does not need them.
 */
export interface ModelRequest {
  readonly agent: string;
  /** Who pays. */
  readonly account: string;
  readonly instructions: string;
  /** What this run is about. */
  readonly prompt: string;
  readonly tools: readonly ToolSpec[];
  /** The JSON Schema of the final answer. */
  readonly output: Json;
  /** The turns so far, the oldest first. */
  readonly history: readonly Exchange[];
}

/**
 * Why a model gave no answer: the provider declined, the answer was cut off, or it does not have the
 * declared type.
 */
export type ModelStop = "refused" | "truncated" | "schema";

/** One turn of a model. It calls tools, answers or stops. The functions of `ModelReply` make these. */
export interface ModelReply {
  /** The tools to run, in order. */
  readonly calls: readonly ToolCall[];
  /** The final answer, if there are no calls. */
  readonly output: Json | null;
  /** Why there is neither. */
  readonly stopped: ModelStop | null;
  /** More about that, for people. */
  readonly detail: string;
  /** The provider's own form of the turn. The next request has it again, unchanged. */
  readonly raw: Json | null;
}

/** A tool call to write into a reply. Without an ID it gets one from its position, such as `call-0`. */
export interface ToolCallInput {
  readonly id?: string | undefined;
  readonly tool: string;
  /** An object with the arguments, or a Json with what a model wrote. */
  readonly arguments: object;
}

/** What a reply can have besides its content. */
export interface ReplyOptions {
  /** The provider's own form of the turn, if the next request needs it. */
  readonly raw?: JsonInput | undefined;
}

function reply(fields: Partial<ModelReply>, { raw = null }: ReplyOptions = {}): ModelReply {
  return Object.freeze({
    calls: [],
    output: null,
    stopped: null,
    detail: "",
    raw: raw === null ? null : Json.of(raw),
    ...fields,
  });
}

function calls(requested: readonly ToolCallInput[], options?: ReplyOptions): ModelReply {
  const made = requested.map((call, position) => ({
    id: call.id ?? `call-${position}`,
    tool: call.tool,
    arguments: Json.of(call.arguments),
  }));
  return reply({ calls: made }, options);
}

/**
 * Makes the turns of a model, for a custom adapter or a script.
 *
 *     ModelReply.call("hold_dock", { dock: "A" })
 *     ModelReply.calls([{ id: "c1", tool: "look_up", arguments: Json.fromText(written) }], { raw })
 *     ModelReply.answer({ dock: "A" })
 *     ModelReply.stopped("truncated", "max_tokens")
 */
export const ModelReply = Object.freeze({
  /** Call one tool. */
  call: (tool: string, args: object, options?: ReplyOptions): ModelReply =>
    calls([{ tool, arguments: args }], options),
  /** Call several tools, in order. */
  calls,
  /** Give the final answer, which is an object with the output type of the agent. */
  answer: (output: JsonInput, options?: ReplyOptions): ModelReply => reply({ output: Json.of(output) }, options),
  /** Stop without an answer. */
  stopped: (reason: ModelStop, detail = ""): ModelReply => reply({ stopped: reason, detail }),
});

/** A reply and the tokens that the provider counted for the turn. Zero gives the whole estimate back. */
export interface MeasuredReply {
  readonly reply: ModelReply;
  readonly tokens: number;
}

/** Asking the model again cannot help. The run stops with `failed`. Do not put secrets in the message. */
export class ModelFailed extends Error {
  override readonly name: string = "ModelFailed";
}

/** There is no reply, even after the retries of the adapter. */
export class ModelUnavailable extends Error {
  override readonly name: string = "ModelUnavailable";
}

/**
 * Connects a model provider. `claude` and `openai` are ready to use, and `scripted` is for tests.
 *
 *     const local: ModelAdapter = {
 *       version: "local-1",
 *       async reply(request, signal) {
 *         const { text, tokens } = await ask(request.prompt, signal);
 *         return { reply: ModelReply.answer(Json.fromText(text)), tokens };
 *       },
 *     };
 *
 * An adapter holds settings and never a conversation, because any worker can take the next turn. Turns can
 * overlap.
 */
export interface ModelAdapter {
  /**
   * Names every setting that changes answers. A new version asks every question again. It has no
   * credentials, and reading it needs none.
   */
  readonly version: string;

  /** How many tokens one reply can have, for rules that estimate what a turn uses. Absent means zero. */
  readonly maxTokens?: number | undefined;

  /**
   * The most tokens that one turn can use, which rules see as the bound. Without this method it is
   * `estimateTokens(request, maxTokens)`.
   *
   * The rules can run again on any worker, so the result must depend only on the request and on settings
   * that `version` names. Do no I/O, and do not use what `start` builds.
   */
  bound?(request: ModelRequest): number;

  /**
   * Builds the client. Only a worker calls this, before it connects, so building an artifact needs no
   * credentials. It throws if the adapter cannot be used.
   */
  start?(): void | Promise<void>;

  /**
   * Asks the provider for one turn. Return a MeasuredReply if the provider counted the tokens. After a
   * plain reply the whole estimate stays spent.
   *
   * Throw ModelFailed if asking again cannot help. After any other error there is no reply, so retry a
   * failure that can pass before throwing it. The signal aborts when nobody waits for the reply any more.
   */
  reply(
    request: ModelRequest,
    signal: AbortSignal,
  ): ModelReply | MeasuredReply | Promise<ModelReply | MeasuredReply>;
}

/**
 * The usual bound of a turn: the size of the request in bytes, plus the longest reply, plus room for what a
 * provider adds. Use it in a `bound` that adds something of its own.
 */
export function estimateTokens(request: ModelRequest, maxTokens = 0): number {
  return estimate(request, maxTokens);
}

/** What the provider answered. */
export interface ModelResponse {
  /** The HTTP status. */
  readonly status: number;
  /** The text of the response. The adapter reads it only if the status is a success. */
  readonly body: string;
  /** How long the provider asks to wait before another request, if it says so. */
  readonly retryAfterMs?: number | undefined;
}

/**
 * Sends the JSON of one request once and waits for the whole response, whatever its status. It owns the
 * address and the credentials.
 *
 * Supply one to go through a gateway, or to answer in a test. The adapter tries again if it throws. The
 * final error has only the code or the name of what it threw, because that can hold credentials.
 */
export type ModelTransport = (body: string, signal: AbortSignal) => Promise<ModelResponse>;

/** The settings that every provider has. */
export interface ProviderOptions<Effort extends string> {
  /** How much work the model puts into an answer. */
  readonly effort?: Effort | undefined;
  /** The limit of one turn, including its thinking. The default is 16,000. A longer turn is `truncated`. */
  readonly maxTokens?: number | undefined;
  /** Sends requests another way. The version stays the same. */
  readonly transport?: ModelTransport | undefined;
}

export type ClaudeEffort = "low" | "medium" | "high" | "xhigh" | "max";
export type OpenAIEffort = "none" | "minimal" | "low" | "medium" | "high" | "xhigh";
export type ClaudeOptions = ProviderOptions<ClaudeEffort>;
export type OpenAIOptions = ProviderOptions<OpenAIEffort>;

const MAX_TOKENS = 16_000;

/**
 * A Claude model with adaptive thinking, through the Messages API. The default effort is medium.
 *
 *     const careful = claude("claude-opus-5-6", { effort: "high", maxTokens: 32_000 });
 *
 * A worker reads the key from the environment variable ANTHROPIC_API_KEY when it starts. The response
 * arrives as a whole, so give the model a timeout that a long answer fits in. The fetch of Node gives up
 * after five minutes without a response. Supply a transport for longer turns.
 */
export function claude(model: string, options: ClaudeOptions = {}): ModelAdapter {
  const { effort = null, maxTokens = MAX_TOKENS, transport } = options;
  const connect = () =>
    transport ??
    httpTransport("https://api.anthropic.com/v1/messages", {
      "anthropic-version": "2023-06-01",
      "x-api-key": credential("ANTHROPIC_API_KEY"),
    });
  return new ProviderClient({ provider: "anthropic", model, effort, maxTokens }, connect);
}

/**
 * An OpenAI model, through the Responses API. The provider stores nothing. The request is the whole
 * context, with the encrypted reasoning of past turns.
 *
 *     const careful = openai("gpt-5.2", { effort: "high", maxTokens: 32_000 });
 *
 * Without an effort the provider chooses, and models without reasoning reject one. A worker reads the key
 * from the environment variable OPENAI_API_KEY when it starts. The time limits are those of `claude`.
 */
export function openai(model: string, options: OpenAIOptions = {}): ModelAdapter {
  const { effort = null, maxTokens = MAX_TOKENS, transport } = options;
  const connect = () =>
    transport ??
    httpTransport("https://api.openai.com/v1/responses", {
      authorization: `Bearer ${credential("OPENAI_API_KEY")}`,
    });
  return new ProviderClient({ provider: "openai", model, effort, maxTokens }, connect);
}

/** Returns the reply to a request, for turns that depend on the row or on what a tool said. */
export type Script = (
  request: ModelRequest,
) => ModelReply | MeasuredReply | Promise<ModelReply | MeasuredReply>;

/** A model that plays fixed answers. `scripted` makes these. */
export class Scripted implements ModelAdapter {
  /** A script has no settings, so every script has the same version. */
  readonly version = "scripted";
  readonly #script: Script;
  readonly #requests: ModelRequest[] = [];

  constructor(script: Script) {
    this.#script = script;
  }

  /** What the model was asked so far, the oldest first. */
  get requests(): readonly ModelRequest[] {
    return [...this.#requests];
  }

  async reply(request: ModelRequest): Promise<ModelReply | MeasuredReply> {
    this.#requests.push(request);
    return this.#script(request);
  }
}

/**
 * Test an agent without a provider. Give one reply for each turn, which every run gets, or a function.
 *
 *     const model = scripted(
 *       ModelReply.call("hold_dock", { dock: "A" }),
 *       ModelReply.answer({ dock: "A" }),
 *     );
 *
 * Only the answers of the model are fixed. The agent, its tools and its rules are real.
 */
export function scripted(script: Script): Scripted;
export function scripted(...replies: readonly (ModelReply | MeasuredReply)[]): Scripted;
export function scripted(...given: readonly (Script | ModelReply | MeasuredReply)[]): Scripted {
  const [first] = given;
  if (typeof first === "function") return new Scripted(first);
  const replies = given.filter((item) => typeof item !== "function");
  return new Scripted(({ history }) => {
    const next = replies[history.length];
    if (!next) throw new Error(`the script has no reply for turn ${history.length + 1}`);
    return next;
  });
}
