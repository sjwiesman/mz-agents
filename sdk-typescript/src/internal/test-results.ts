// Reads what a handler or a function returned, for the test kit.
import type { Type } from "../schema.js";
import { Json } from "./model-json.js";
import type { ReadSource } from "./test-definitions.js";
import type { Final } from "./test-wire.js";

/** What a decision wants to publish, in the form that its handler returns. */
export interface Proposal<Output> {
  readonly result: Output;
  /** What to publish if a rule refuses the result. */
  readonly otherwise?: Output;
  readonly deadline?: Date;
  readonly review?: {
    readonly view: ReadSource;
    readonly accept: string;
    readonly release: Readonly<Record<string, Output>>;
    readonly timeoutMs?: number;
  };
}

/** Read JSON that the core has accepted. */
export function readValue<T>(json: string, type: Type<T>): T {
  return Json.fromText(json).read(type);
}

/** Read a proposal. `source` finds the view of its review. */
export function readProposal<Output>(
  { result, otherwise, deadlineMs, pending }: Final,
  output: Type<Output>,
  source: (name: string) => ReadSource,
): Proposal<Output> {
  return {
    result: readValue(result, output),
    ...(otherwise !== undefined && { otherwise: readValue(otherwise, output) }),
    ...(deadlineMs !== undefined && { deadline: new Date(Number(deadlineMs)) }),
    ...(pending && {
      review: {
        view: source(pending.source),
        accept: pending.accept,
        release: Object.fromEntries(
          Object.entries(pending.release).map(([outcome, json]) => [outcome, readValue(json, output)]),
        ),
        ...(pending.timeoutMs !== undefined && { timeoutMs: Number(pending.timeoutMs) }),
      },
    }),
  };
}
