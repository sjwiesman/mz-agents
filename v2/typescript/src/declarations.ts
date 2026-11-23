import type { Ctx } from "./ctx.js";
import { normalize, raw, type Codec, type Document } from "./values.js";

export interface View<T> { relation: string; key: string | null; columns: string[]; row: Codec<T> }
export function view<T>(relation: string, options: { key: string | null; columns: string[]; row: Codec<T> }): View<T> {
  return { relation, ...options };
}
export interface Retry { max_attempts: number; backoff_ms: number }
export type Idempotency = { kind: "idempotent"; ttl_ms: number } | { kind: "not_idempotent" };
export interface ActionOptions<A, R> {
  key: string[];
  args: Codec<A>;
  output?: Codec<R>;
  idempotency: Idempotency;
  settleMs?: number;
  retry?: Retry;
  budget?: Document;
  value?: (args: A) => number;
  undo?: { name: string; prepareEffect(args: unknown): { args: unknown; value: number | null }; output: Codec<unknown> };
  undoArgs?: (args: A, result: R) => unknown;
  onConflict?: "hold" | "first";
}
export class Action<A, R> {
  readonly output: Codec<R>;
  private check?: (ctx: Ctx, args: A) => boolean | PromiseLike<boolean>;
  get hasCheck(): boolean { return this.check !== undefined; }
  constructor(readonly name: string, readonly options: ActionOptions<A, R>, readonly body: (args: A, key: string) => R | Promise<R>) {
    this.output = options.output ?? raw as Codec<R>;
  }
  holdWhile(fn: (ctx: Ctx, args: A) => boolean | PromiseLike<boolean>): void { this.check = fn; }
  async runCheck(ctx: Ctx, input: unknown): Promise<boolean> {
    const value = await this.check!(ctx, this.options.args.parse(input));
    if (typeof value !== "boolean") throw new TypeError("holdWhile must return boolean");
    return value;
  }
  prepareEffect(input: unknown): { args: unknown; value: number | null } {
    const args = this.options.args.parse(input);
    return { args: normalize(args, true), value: this.options.value?.(args) ?? null };
  }
  async runUndo(ctx: Ctx, input: Record<string, unknown>): Promise<void> {
    const original = this.options.args.parse(input.args);
    const result = this.output.parse(input.result);
    const target = this.options.undo!;
    const args = this.options.undoArgs ? this.options.undoArgs(original, result) : original;
    const prepared = target.prepareEffect(args);
    await ctx.compensate(target.name, prepared, target.output, input.effect_id as string);
  }
  prepare(args: unknown, key: string): () => unknown {
    const decoded = this.options.args.parse(args);
    return () => this.body(decoded, key);
  }
  decl(): Document {
    return { name: this.name, key: this.options.key, args_schema: this.options.args.schema,
      idempotency: this.options.idempotency, settle_ms: this.options.settleMs ?? 0,
      retry: { ...(this.options.retry ?? { max_attempts: 1, backoff_ms: 0 }) }, budget: this.options.budget ?? null,
      undo: this.options.undo?.name ?? null, on_conflict: this.options.onConflict ?? "hold" };
  }
}
export function action<A, R>(name: string, options: ActionOptions<A, R>, body: (args: A, key: string) => R | Promise<R>): Action<A, R> {
  return new Action(name, options, body);
}
export class Tool<A extends unknown[], R> {
  constructor(readonly name: string, readonly version: string, readonly body: (...args: A) => R | Promise<R>,
    readonly output: Codec<R> = raw as Codec<R>, readonly input: Codec<A> = raw as Codec<A>) {}
  prepare(args: unknown, _key: string): () => unknown {
    const decoded = this.input.parse(args);
    if (!Array.isArray(decoded)) throw new TypeError("Tool args must be an array");
    return () => this.body(...decoded);
  }
  decl(): Document {
    return { name: this.name, version: this.version, args_schema: this.input.schema, result_schema: this.output.schema,
      retry: { max_attempts: 1, backoff_ms: 0 } };
  }
}
export function tool<A extends unknown[], R>(name: string, version: string, body: (...args: A) => R | Promise<R>,
  output?: Codec<R>, input?: Codec<A>): Tool<A, R> {
  return new Tool(name, version, body, output, input);
}
export interface Step<A extends unknown[], R> { workflow: Workflow; name: string; body: (ctx: Ctx, ...args: A) => R | PromiseLike<R>; output: Codec<R> }
export class Workflow {
  body?: (ctx: Ctx, input: unknown) => unknown;
  revisitBody?: (ctx: Ctx, input: unknown) => unknown;
  revisit(fn: (ctx: Ctx, input: unknown) => unknown): void {
    if (this.revisitBody) throw new TypeError("Workflow already has a revisit handler");
    this.revisitBody = fn;
  }
  readonly steps = new Set<string>();
  constructor(readonly name: string, readonly options: { cases?: View<unknown>; input?: Codec<unknown>; children?: (string | Workflow)[] } = {}) {}
  run(fn: (ctx: Ctx, input: unknown) => unknown): void {
    if (this.body) throw new TypeError("Workflow already has a body");
    this.body = fn;
  }
  step<A extends unknown[], R>(name: string, fn: (ctx: Ctx, ...args: A) => R | PromiseLike<R>, output: Codec<R> = raw as Codec<R>): Step<A, R> {
    if (this.steps.has(name)) throw new TypeError("Duplicate step name");
    const step = { workflow: this, name, body: fn, output };
    this.steps.add(name);
    return step;
  }
}
