import { createRequire } from "node:module";
import { dumps, loads } from "./values.js";

export interface CoreError { type: string; message: string; data?: Record<string, unknown> }
export type Outcome =
  | { status: "ready"; value: unknown }
  | { status: "needs" | "waiting"; keys: string[] }
  | { status: "failed"; error: CoreError }
  | { status: "execute"; token: number }
  | { status: "next"; index: number };
interface NativeInvocation { dispatch(command: string): string }
const require = createRequire(import.meta.url);
const native = require("../../core.node") as { Invocation: new(request: string, manifest: string) => NativeInvocation; protocol(command: string): string };

export class Core {
  private readonly invocation: NativeInvocation;
  constructor(request: string, manifest: string) {
    try { this.invocation = new native.Invocation(request, manifest); }
    catch (error) {
      const core = loads((error as Error).message) as CoreError;
      throw new MzAgentsError(core.type, core.message, core.data);
    }
  }
  send(op: string, fields: Record<string, unknown> = {}): Outcome {
    return loads(this.invocation.dispatch(dumps({ op, ...fields }))) as Outcome;
  }
}

export class MzAgentsError extends Error {
  constructor(readonly kind: string, message: string, readonly data: Record<string, unknown> = {}) {
    super(message); this.name = kind;
  }
}
export class EffectError extends MzAgentsError {}
export class RoundStop extends Error {
  constructor(readonly outcome: Outcome) { super(outcome.status); }
}
export function failed(error: unknown): Outcome {
  return { status: "failed", error: { type: error instanceof Error ? error.name : "Error", message: String(error) } };
}

export function protocol(op: string, fields: Record<string, unknown>): unknown {
  const result = loads(native.protocol(dumps({ op, ...fields }))) as Outcome;
  if (result.status === "failed") throw new MzAgentsError(result.error.type, result.error.message, result.error.data);
  if (result.status !== "ready") throw new TypeError("Invalid protocol result");
  return result.value;
}
