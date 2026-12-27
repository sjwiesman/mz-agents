// Tells two versions of the code apart that claim to be the same build.
//
// The runtime trusts that workers of one build compute the same answers. Somebody who changes a handler and
// forgets to change the build breaks that. So each worker says which code it has, and the runtime refuses one
// that differs from the first.
import { createHash } from "node:crypto";

/**
 * A hash of the source of every handler. A handler can call other functions, and those are not part of this. It
 * is a safeguard against a common mistake and not proof that two workers are the same.
 */
export function digest(code: Iterable<readonly [name: string, implementation: unknown]>): string {
  const sources: string[] = [];
  for (const [name, implementation] of code) collect(name, implementation, sources, new Set());
  return createHash("sha256").update(sources.sort().join("\0")).digest("hex").slice(0, 32);
}

/** Add the functions of an implementation, which can be an object with handlers, an instance or a list. */
function collect(path: string, value: unknown, sources: string[], seen: Set<object>): void {
  if (typeof value === "function") {
    sources.push(`${path} ${Function.prototype.toString.call(value)}`);
    return;
  }
  if (typeof value !== "object" || value === null || seen.has(value)) return;
  seen.add(value);
  for (let owner: object | null = value; owner && owner !== Object.prototype; owner = Object.getPrototypeOf(owner)) {
    for (const [name, property] of Object.entries(Object.getOwnPropertyDescriptors(owner))) {
      // A getter can have effects, so this reads its source and not its value.
      if (name !== "constructor") collect(`${path}.${name}`, property.value ?? property.get, sources, seen);
    }
  }
}
