// Drives the state machines of the core that decide what a loop, a saga, an agent or a model does next.
//
//     const plan = new Plan(core, "saga", {});
//     plan.kind                                             "proceed"
//     plan.send("committed", { action: "charge", handle: 2, answer: { refusal: "closed" } });
//     plan.kind                                             "compensated"
//     plan.fields                                           { failed_action: "charge", reason: "closed" }
//
// sdk-core/proto/README.md names the events and the answers. This module does not interpret them.
//
// Both can contain any JSON value, such as the arguments that a model wrote. The core keeps 1 and 1.0
// apart and has integers of 64 bits, so `parse` picks a form that `stringify` writes back as the same
// value:
//
//     JSON                 JavaScript
//     3                    3
//     9007199254740993     9007199254740993n
//     0.5                  0.5
//     1.0                  a RawNumber, which holds the text
import type { Core } from "./core.js";

/** A number that would change as a JavaScript number, such as 1.0. `JSON.stringify` writes its text. */
export interface RawNumber {
  readonly rawJSON: string;
}

// Node has these functions, and the library ES2024 of TypeScript does not declare them.
const json = JSON as typeof JSON & {
  rawJSON(text: string): RawNumber;
  isRawJSON(value: unknown): value is RawNumber;
};

export function isRawNumber(value: unknown): value is RawNumber {
  return json.isRawJSON(value);
}

/**
 * Parse JSON without changing a number. Pass text that does not come from the core through
 * `Core.canonicalize` first, because only the core refuses a repeated key.
 */
export function parse(text: string): unknown {
  return JSON.parse(text, (_key, value: unknown, context?: { source?: string }) => {
    if (typeof value !== "number") return value;
    const source = context?.source;
    if (source === undefined) throw new Error("JSON.parse does not report the text of a number");
    if (/[.eE]/.test(source)) return isFraction(value) ? value : json.rawJSON(source);
    return isExactInteger(value) ? value : BigInt(source);
  });
}

/**
 * Write JSON that `parse` reads as the same value. A bigint is an integer, and a RawNumber keeps its
 * text. A number that JavaScript could have rounded is a RangeError. An undefined field is absent.
 */
export function stringify(value: unknown): string {
  // The declared type of stringify leaves out that undefined, a function or a symbol has no JSON.
  const text: string | undefined = JSON.stringify(value, (_key, item: unknown) => {
    if (typeof item === "bigint") return json.rawJSON(item.toString());
    if (typeof item === "number" && !isExactInteger(item) && !isFraction(item)) {
      throw new RangeError("a number has to be a safe integer, a bigint, a fraction or a RawNumber");
    }
    return item;
  });
  if (text === undefined) throw new TypeError(`a ${typeof value} has no JSON`);
  return text;
}

function isExactInteger(value: number): boolean {
  return Number.isSafeInteger(value) && !Object.is(value, -0);
}

// JavaScript writes such a number with a point or an exponent, so it stays a binary64 number.
function isFraction(value: number): boolean {
  return Number.isFinite(value) && !Number.isInteger(value);
}

/** Narrow a parsed value to an object. `what` names the value in the error. */
export function asObject(value: unknown, what: string): Readonly<Record<string, unknown>> {
  if (typeof value !== "object" || value === null || Array.isArray(value) || isRawNumber(value)) {
    throw new TypeError(`${what} is not an object`);
  }
  return value as Readonly<Record<string, unknown>>;
}

/** The core refused an event, and the plan did not change. */
export class PlanRefused extends Error {
  override readonly name = "PlanRefused";
}

/** One machine of the core. Its state between two events is opaque to the host. */
export class Plan {
  readonly #core: Core;
  readonly #machine: string;
  #state: unknown = null;
  #next: unknown = null;

  /** Send the first event. */
  constructor(core: Core, machine: string, body: unknown, event = "start") {
    this.#core = core;
    this.#machine = machine;
    this.send(event, body);
  }

  /** Send one event and return the new `next`. After an error the plan is as it was before. */
  send(event: string, body: unknown): unknown {
    const request = stringify({ machine: this.#machine, state: this.#state, event: { [event]: body } });
    const answer = asObject(parse(this.#core.plan(request)), "the answer of a plan");
    if ("error" in answer) throw new PlanRefused(String(answer.error));
    this.#state = answer.state;
    this.#next = answer.next;
    return this.#next;
  }

  /**
   * The answer to the last event that the core took. It is usually an action. It is null after the
   * `start` of an agent and text for the model after its `propose`, and then `kind` and `fields` throw.
   */
  get next(): unknown {
    return this.#next;
  }

  /** The name of the action in `next`, such as `step`. */
  get kind(): string {
    return this.#action()[0];
  }

  /** The fields of the action in `next`. */
  get fields(): Readonly<Record<string, unknown>> {
    const [kind, fields] = this.#action();
    return asObject(fields, `the action ${kind}`);
  }

  #action(): [kind: string, fields: unknown] {
    const [action, ...others] = Object.entries(asObject(this.#next, "the next action of the plan"));
    if (!action || others.length > 0) throw new TypeError("an action has exactly one name");
    return action;
  }
}
