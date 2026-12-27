// The protobuf messages that the host exchanges with the Rust core, as plain typed objects.
//
// A decoded message follows these conventions:
//   - An int64 is a decimal string, because a JavaScript number cannot hold every value.
//   - An enum is the name of its value.
//   - A repeated field is always an array and a map is always an object.
//   - Any other field is absent if the message does not set it. A scalar without presence is also
//     absent if it is zero, false or empty.
//   - A oneof adds a property that names the field that is set, which makes it a discriminated union.
import { readFileSync } from "node:fs";
import type { INamespace, Type } from "protobufjs";
import protobuf from "protobufjs/light.js";

/** A 64-bit integer in decimal. */
export type Int64 = string;

const MIN_INT64 = -(2n ** 63n);
const MAX_INT64 = 2n ** 63n - 1n;

/** A protobuf message whose decoded form is `T`. */
export class MessageType<T extends object> {
  readonly #type: Type;

  constructor(type: Type) {
    this.#type = type;
  }

  encode(fields: object): Uint8Array {
    const message = this.#type.fromObject(checkFields(fields));
    omitDefaults(this.#type, message);
    return this.#type.encode(message).finish();
  }

  decode(bytes: Uint8Array): T {
    const message: unknown = this.#type.toObject(this.#type.decode(bytes), {
      longs: String,
      enums: String,
      oneofs: true,
      arrays: true,
      objects: true,
    });
    // The descriptor and the interfaces below describe the same .proto files.
    return message as T;
  }
}

/**
 * Serialize the fields of a message. A 64-bit integer can be a decimal string, a bigint or a safe
 * integer. A number that JavaScript has already rounded is an error.
 */
export function pack<T extends object>(type: MessageType<T>, fields: object): Uint8Array {
  return type.encode(fields);
}

export function unpack<T extends object>(type: MessageType<T>, bytes: Uint8Array): T {
  return type.decode(bytes);
}

function checkFields(fields: object): Record<string, unknown> {
  return Object.fromEntries(Object.entries(fields).map(([name, value]) => [name, checkValue(value)]));
}

// protobufjs truncates integers that do not fit instead of refusing them. No message has a float.
function checkValue(value: unknown): unknown {
  if (typeof value === "number" && !Number.isSafeInteger(value)) {
    throw new RangeError("a message field needs a safe integer, a bigint or a decimal string");
  }
  if (typeof value === "bigint") {
    if (value < MIN_INT64 || value > MAX_INT64) throw new RangeError("the integer does not fit in 64 bits");
    return value.toString();
  }
  if (Array.isArray(value)) return value.map(checkValue);
  if (typeof value === "object" && value !== null && !(value instanceof Uint8Array)) return checkFields(value);
  return value;
}

// The core accepts only the canonical encoding, which leaves out a zero, false or empty scalar unless
// the field has presence. protobufjs writes every field that is set.
function omitDefaults(type: Type, message: object): void {
  const values = message as Record<string, unknown>;
  for (const field of type.fieldsArray) {
    if (!Object.hasOwn(values, field.name)) continue;
    const value = values[field.name];
    const { resolvedType } = field.resolve();
    if (resolvedType instanceof protobuf.Type) {
      const items: unknown[] = field.repeated || field.map ? Object.values(value as object) : [value];
      for (const item of items) omitDefaults(resolvedType, item as object);
    } else if (!field.repeated && !field.map && !field.partOf && isDefault(value)) {
      delete values[field.name];
    }
  }
}

function isDefault(value: unknown): boolean {
  if (value instanceof Uint8Array) return value.length === 0;
  // A 64-bit integer is an object of the library long.
  return typeof value === "object" ? String(value) === "0" : !value;
}

const descriptor: INamespace = JSON.parse(readFileSync(new URL("./wire.json", import.meta.url), "utf8"));
const root = protobuf.Root.fromJSON(descriptor);

const contract = <T extends object>(name: string) =>
  new MessageType<T>(root.lookupType(`mz_workflows_contracts.${name}`));
const host = <T extends object>(name: string) =>
  new MessageType<T>(root.lookupType(`mz_workflows.host.${name}`));

// The artifact

/** The structure of a JSON value. The host passes types back to the core and does not read them. */
export interface Schema {
  readonly root: object;
  readonly definitions: readonly { readonly name: string; readonly type: object }[];
}

export interface RuleSettings {
  readonly wait?: boolean;
  readonly deferMs?: Int64;
  readonly reserveAfterMs?: Int64;
}

export interface View {
  readonly name: string;
  readonly keyColumn: string;
  readonly row: Schema;
  readonly liveFields: readonly string[];
  readonly readiness?: string;
}

export interface Page {
  readonly items: string;
  readonly key: string;
  readonly limit: number;
}

export type FunctionKind =
  | { readonly kind: "compute"; readonly compute: { readonly args: Schema } }
  | { readonly kind: "workflow"; readonly workflow: { readonly over: string } }
  | {
      readonly kind: "decision";
      readonly decision: { readonly over: string; readonly page?: Page; readonly rules?: RuleSettings };
    };

export type FunctionDeclaration = FunctionKind & {
  readonly name: string;
  readonly result: Schema;
  readonly views: readonly string[];
  readonly outputs: readonly string[];
  readonly calls: readonly string[];
  readonly observes: readonly string[];
  readonly maintain: readonly string[];
  readonly commit: readonly string[];
  readonly settings?: string;
};

/** The flags say which handlers the action has besides `apply`. */
export interface Provider {
  readonly receipt: Schema;
  readonly timeoutMs: Int64;
  readonly update?: boolean;
  readonly undo?: boolean;
  readonly compensate?: boolean;
  /** Present exactly if the action has a lookup handler. */
  readonly lookupMs?: Int64;
  /** The service recognizes an operation that it has seen. */
  readonly idempotent?: boolean;
  readonly rules?: RuleSettings;
}

export type ActionKind =
  | { readonly kind: "provider"; readonly provider: Provider }
  | {
      readonly kind: "allocation";
      readonly allocation: { readonly appliedBy?: string; readonly rules?: RuleSettings };
    }
  | { readonly kind: "inverse"; readonly inverse: { readonly action: string } };

export type ActionDeclaration = ActionKind & {
  readonly name: string;
  readonly target: Schema;
  readonly identity: { readonly fields: readonly string[] };
};

export interface ObservableDeclaration {
  readonly name: string;
  readonly version?: string;
  readonly args: Schema;
  readonly result: Schema;
  readonly timeoutMs: Int64;
  readonly ttlMs?: Int64;
  readonly rules?: RuleSettings;
}

/** Everything that an artifact declares. The host never interprets pools or counters. */
export interface Application {
  readonly version: number;
  readonly build: string;
  readonly views: readonly View[];
  readonly functions: readonly FunctionDeclaration[];
  readonly actions: readonly ActionDeclaration[];
  readonly observables: readonly ObservableDeclaration[];
  readonly pools: readonly object[];
  readonly counters: readonly object[];
}

/** The rules of one request. The host writes them and the core checks them. */
export interface Rules {
  readonly rules: readonly object[];
}

export const Application = contract<Application>("Application");
export const Rules = contract<Rules>("Rules");
export const Schema = contract<Schema>("Schema");
export const Identity = contract<ActionDeclaration["identity"]>("Identity");
/** The input `enterTool` takes one of these in serialized form, with the name and grants of a tool. */
export const Function = contract<FunctionDeclaration>("Function");

// Calls outside a session

export interface BuildResult {
  readonly artifact?: Uint8Array;
  readonly fingerprint?: string;
  readonly error?: string;
}

export type ValueResult =
  | { readonly result: "value"; readonly value: string }
  | { readonly result: "error"; readonly error: string };

export type RuleResult =
  | { readonly result: "rules"; readonly rules: Uint8Array }
  | { readonly result: "error"; readonly error: string };

export const BuildResult = host<BuildResult>("BuildResult");
/** An application with models, loops, sagas and agents, as expansion.proto describes them. */
export const Expansion = host<object>("Expansion");
export const RuleRequest = host<object>("RuleRequest");
export const RuleResult = host<RuleResult>("RuleResult");
export const ValueRequest = host<object>("ValueRequest");
export const ValueResult = host<ValueResult>("ValueResult");

// A session

/** Start a callback. `args` is an array for a compute and a row for a workflow or decision. */
export interface Run {
  readonly token: Int64;
  readonly fn: string;
  readonly args: string;
}

export type Answer = { readonly acquired?: boolean } & (
  | { readonly terminal: "result"; readonly result: string }
  | { readonly terminal: "refusal"; readonly refusal: string }
  | { readonly terminal: "unknown"; readonly unknown: string }
);

export interface Remembered {
  readonly kind: string;
  readonly target: string;
  readonly promoteAfterMs?: Int64;
  readonly answer?: Answer;
}

/** What a tool asked for, including the requests that it did not await. */
export interface Left {
  readonly effects: Readonly<Record<string, Remembered>>;
  readonly refusal?: string;
  readonly unknown?: string;
}

/** Return control to a callback. The operation that it asked for decides which fields are set. */
export interface Resume {
  readonly token: Int64;
  /** JSON. After a read, an absent value is a missing row and the text `null` is a value. */
  readonly value?: string;
  readonly handle?: Int64;
  readonly results: readonly string[];
  readonly refusal?: string;
  readonly unknown?: string;
  readonly observationFailed?: boolean;
  readonly readAtMs?: Int64;
  readonly answer?: Answer;
  readonly left?: Left;
}

export interface Unwind {
  readonly token: Int64;
}

export type RejectedCode =
  | "CODE_INVALID_INPUT"
  | "CODE_UNEXPECTED_INPUT"
  | "CODE_INACTIVE_TOKEN"
  | "CODE_STOPPED"
  | "CODE_NOT_GRANTED"
  | "CODE_DECLINED";

/** The core refused the input and nothing changed. */
export interface Rejected {
  /** Absent if the input has no token. */
  readonly token?: Int64;
  readonly code: RejectedCode;
  readonly message: string;
}

export type ClosedCode =
  | "CODE_CANCELLED"
  | "CODE_HOST_FAILED"
  | "CODE_INVALID_ARTIFACT"
  | "CODE_PROTOCOL_ERROR"
  | "CODE_UNSUPPORTED_JOB"
  | "CODE_RECURSIVE_CALL"
  | "CODE_LIMIT_EXCEEDED"
  | "CODE_INTERNAL";

export interface Closed {
  readonly code: ClosedCode;
  readonly message: string;
}

/** Evaluate a policy against a fresh decoding of the payload. */
export interface RunPolicy {
  readonly token: Int64;
  readonly name: string;
  readonly payload: string;
  readonly observation?: boolean;
  readonly decision?: boolean;
}

interface ProviderJob {
  readonly token: Int64;
  readonly name: string;
  readonly timeoutMs: Int64;
}

interface ActionJob extends ProviderJob {
  readonly operation: string;
  readonly owner: string;
  readonly key: string;
}

/** Run one handler. Targets, receipts and arguments are JSON. */
export type RunProvider =
  | (ActionJob & { readonly kind: "APPLY" | "LOOKUP"; readonly target: string })
  | (ActionJob & { readonly kind: "UPDATE"; readonly receipt: string; readonly target: string })
  | (ActionJob & { readonly kind: "UNDO"; readonly receipt: string })
  | (ProviderJob & { readonly kind: "OBSERVE"; readonly args: string });

export type Transfer =
  | { readonly transfer: "idle"; readonly idle: object }
  | { readonly transfer: "awaitReply"; readonly awaitReply: object }
  | { readonly transfer: "run"; readonly run: Run }
  | { readonly transfer: "resume"; readonly resume: Resume }
  | { readonly transfer: "unwind"; readonly unwind: Unwind }
  | { readonly transfer: "rejected"; readonly rejected: Rejected }
  | { readonly transfer: "closed"; readonly closed: Closed }
  | { readonly transfer: "policy"; readonly policy: RunPolicy }
  | { readonly transfer: "provider"; readonly provider: RunProvider };

/** Send every frame in order, and then do what the transfer says. */
export type Output = { readonly frames: readonly Uint8Array[] } & Transfer;

export const Input = host<object>("Input");
export const Output = host<Output>("Output");

// The connection that the workers of a process share

export interface Over {
  readonly worker: number;
  /** Absent if the runtime gives none. */
  readonly cause?: "CAUSE_LEFT" | "CAUSE_REFUSED" | "CAUSE_FULL" | "CAUSE_FAILED" | "CAUSE_EXPIRED";
  readonly reason?: string;
}

export type LinkOutput =
  | { readonly output: "quiet"; readonly quiet: object }
  | { readonly output: "opened"; readonly opened: number }
  | { readonly output: "message"; readonly message: { readonly data: Uint8Array; readonly sent?: number } }
  | { readonly output: "frame"; readonly frame: { readonly worker: number; readonly frame?: Uint8Array } }
  | { readonly output: "over"; readonly over: Over }
  | { readonly output: "failed"; readonly failed: number }
  | { readonly output: "broken"; readonly broken: string };

export const LinkInput = host<object>("LinkInput");
export const LinkOutput = host<LinkOutput>("LinkOutput");
