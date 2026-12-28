// The network frames that the test kit exchanges with a worker, in the conventions of wire.ts.
//
// Only the core reads these in a real worker. The kit plays the runtime, so it has to read them too.
import { readFileSync } from "node:fs";
import type { INamespace } from "protobufjs";
import protobuf from "protobufjs/light.js";
import { type Int64, MessageType } from "./wire.js";

export interface Declaration {
  readonly action: string;
  /** The target as canonical JSON. */
  readonly payload: string;
  readonly kind: "commit" | "maintain";
  readonly promoteAfterMs?: Int64;
}

export interface Query {
  readonly name: string;
  readonly args: string;
}

/** Reads one row if it has a source, and otherwise waits for declarations and questions. */
export interface Fetch {
  readonly source?: string;
  readonly key?: string;
  /** The ordinals of the declarations. */
  readonly effects: readonly number[];
  readonly observations: readonly Query[];
}

export interface Lookup {
  readonly fn: string;
  readonly args: string;
  /** Whether the caller freezes the answer. */
  readonly step?: boolean;
}

/** What a decision proposes. The values are JSON. */
export interface Final {
  readonly result: string;
  readonly otherwise?: string;
  readonly deadlineMs?: Int64;
  readonly pending?: {
    readonly source: string;
    readonly accept: string;
    readonly release: Readonly<Record<string, string>>;
    readonly timeoutMs?: Int64;
  };
}

export type End =
  | { readonly outcome: "result"; readonly result: string }
  | { readonly outcome: "final"; readonly final: Final }
  | { readonly outcome: "deadlineMs"; readonly deadlineMs: Int64 }
  | { readonly outcome: "failure"; readonly failure: string }
  | { readonly outcome: "suspended" | "missing" | "paused" | "step" | "gap" };

export type Fact =
  | { readonly site: "declare"; readonly declare: Declaration }
  | { readonly site: "compensate"; readonly compensate: number }
  | { readonly site: "fetch"; readonly fetch: Fetch }
  | { readonly site: "lookup"; readonly lookup: Lookup }
  | { readonly site: "end"; readonly end: End }
  // Both repeat something that the core has the answer to. A read has the ID that the runtime gave it.
  | { readonly site: "reread"; readonly reread: number }
  | { readonly site: "repeat" };

export interface Batch {
  /** The ordinal of the first fact. The first one of a job is 1. */
  readonly first: Int64;
  readonly facts: readonly Fact[];
}

export type Outcome = { readonly usage?: Int64 } & (
  | { readonly status: "result"; readonly result: string }
  | { readonly status: "refusal"; readonly refusal: string }
  | { readonly status: "retryable"; readonly retryable: string }
  | { readonly status: "unknown"; readonly unknown: string }
);

/** What a worker sends. */
export type Frame =
  | { readonly message: "batch"; readonly batch: Batch }
  | { readonly message: "outcome"; readonly outcome: Outcome }
  | { readonly message: "hello" | "finish" | "failure" };

const descriptor: INamespace = JSON.parse(readFileSync(new URL("./wire.json", import.meta.url), "utf8"));

export const Frame = new MessageType<Frame>(
  protobuf.Root.fromJSON(descriptor).lookupType("mz_workflows_contracts.protocol.Frame"),
);
