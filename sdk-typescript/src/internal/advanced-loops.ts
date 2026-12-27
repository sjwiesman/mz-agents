// Runs the two functions that the core writes for a loop.
//
//     items        [position, state, input]         runs one step
//     items$range  [first, width, state, input]     calls items and items$range
//
// Both return [stopped, position, state]. State and input travel as text that only the steps read.
import type { AnyLoop } from "../advanced.js";
import { schemaOf } from "../schema.js";
import { type GeneratedFunction, invoke, itemsOf, toJson } from "./advanced-host.js";
import { read, write } from "./codec.js";
import type { Core } from "./core.js";
import type { Host } from "./host.js";
import { count, text } from "./model-wire.js";
import { Plan } from "./plan.js";

/** A LoopHandler without its static types. */
export type AnyLoopHandler = (ctx: never, position: number, state: never, input: never) => unknown;

/** `ctx.loop`. The state is unchecked, because the caller is JavaScript. */
export async function runLoop(host: Host, loop: AnyLoop, state: unknown, input: unknown): Promise<unknown> {
  const { core } = host;
  return host.request(`loop ${loop.name}`, async () => {
    const start = {
      state: write(core, state, schemaOf(loop.state)),
      inputs: write(core, input, schemaOf(loop.input)),
    };
    return read(core, await walkLoop(host, loop.name, start), schemaOf(loop.state));
  });
}

/** Run a whole loop by name and return its last state. The caller holds a request. */
export async function walkLoop(
  host: Host,
  name: string,
  start: { readonly state: string; readonly inputs: string },
): Promise<string> {
  const [, , state] = itemsOf(await walk(host, name, start));
  return text(state);
}

/** The function of a step. */
export function stepFunction(loop: AnyLoop, handler: AnyLoopHandler, context: (host: Host) => object): GeneratedFunction {
  return async (host, args) => {
    const { core } = host;
    const [position, state, input] = itemsOf(args);
    // The core sent values of these types, and the read has checked them.
    const end = await handler(
      context(host) as never,
      count(position),
      read(core, text(state), schemaOf(loop.state)) as never,
      read(core, text(input), schemaOf(loop.input)) as never,
    );
    if (typeof end !== "object" || end === null || !("stop" in end && "state" in end) || typeof end.stop !== "boolean") {
      throw new TypeError(`loop ${loop.name}: a step returns { stop, state }`);
    }
    return reached(core, position, end.stop, write(core, end.state, schemaOf(loop.state)));
  };
}

/** What the step at a position returns. */
export function reached(core: Core, position: unknown, stopped: boolean, state: string): string {
  const { fields } = new Plan(core, "loop", { position, stopped, state }, "after");
  return toJson(core, [fields.stopped, fields.position, fields.state]);
}

/** The functions of a loop with a given step, by name. */
export function loopFunctions(name: string, step: GeneratedFunction): readonly [string, GeneratedFunction][] {
  const range: GeneratedFunction = (host, args) => {
    const [first, width, state, inputs] = itemsOf(args);
    return host.request(`range of ${name}`, () => walk(host, name, { first, width, state, inputs }));
  };
  return [
    [name, step],
    [rangeOf(name), range],
  ];
}

const rangeOf = (name: string) => `${name}$range`;

async function walk(host: Host, name: string, start: object): Promise<string> {
  const { core } = host;
  const plan = new Plan(core, "loop", start);
  for (;;) {
    const { kind, fields } = plan;
    let found: string;
    switch (kind) {
      case "step":
        found = await invoke(host, name, toJson(core, [fields.position, fields.state, fields.inputs]));
        break;
      case "range":
        found = await invoke(host, rangeOf(name), toJson(core, [fields.first, fields.width, fields.state, fields.inputs]));
        break;
      case "reached":
        return toJson(core, [fields.stopped, fields.position, fields.state]);
      default:
        throw new Error(`the core planned an unknown step of a loop: ${kind}`);
    }
    const [stopped, position, state] = itemsOf(found);
    plan.send("resume", { reached: { stopped, position, state } });
  }
}
