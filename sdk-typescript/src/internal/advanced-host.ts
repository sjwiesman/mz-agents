// Requests that loops, sagas and agents share.
//
// Host.request marks a function as busy while its requests are open, and Host.ask makes one of them. The
// functions here only ask, so each caller puts them into a request of its own.
import type { Core } from "./core.js";
import type { Host } from "./host.js";
import { parse, stringify } from "./plan.js";
import type { Answer, Int64 } from "./wire.js";

/** Runs a function that the core wrote. It takes and returns canonical JSON, as in Run and Complete. */
export type GeneratedFunction = (host: Host, args: string) => Promise<string>;

/** The canonical text of a value from `parse`. */
export function toJson(core: Core, value: unknown): string {
  return core.canonicalize(stringify(value));
}

/** The elements of a JSON array that the core wrote. */
export function itemsOf(json: string): readonly unknown[] {
  const value = parse(json);
  if (!Array.isArray(value)) throw new TypeError("the core did not send a list");
  return value;
}

/** Call a function by name and return the JSON of its result. */
export async function invoke(host: Host, fn: string, args: string, freeze = false): Promise<string> {
  const { value } = await host.ask({ call: { fn, args, freeze } });
  return present(value, "result");
}

/** Wait for a request and return its outcome, whatever it is. */
export async function settle(host: Host, handle: Int64 | undefined): Promise<Answer> {
  const asked = present(handle, "handle");
  await host.ask({ wait: { handles: [asked] } });
  const { answer } = await host.ask({ inspect: { handle: asked } });
  return present(answer, "answer");
}

export function present<T>(value: T | undefined, what: string): T {
  if (value === undefined) throw new Error(`the core returned no ${what}`);
  return value;
}
