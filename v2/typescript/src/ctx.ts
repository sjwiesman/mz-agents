import { Core, EffectError, MzAgentsError, RoundStop, failed, type Outcome } from "./core.js";
import { Action, Tool, Workflow, type Step, type View } from "./declarations.js";
import { normalize, raw, type Codec } from "./values.js";

/** Lazy thenable. Constructing a wait does not start it. */
export class Pending<T> implements PromiseLike<T> {
  awaited = false;
  constructor(readonly ctx: Ctx, readonly evaluate: () => Promise<Outcome>, readonly output: Codec<T> = raw as Codec<T>, readonly required = true) {
    ctx.pending.push(this as Pending<unknown>);
  }
  then<TResult1 = T, TResult2 = never>(
    resolve?: ((value: T) => TResult1 | PromiseLike<TResult1>) | null,
    reject?: ((reason: unknown) => TResult2 | PromiseLike<TResult2>) | null,
  ): PromiseLike<TResult1 | TResult2> {
    this.awaited = true;
    return this.evaluate().then(outcome => this.output.parse(this.ctx.unwrap(outcome))).then(resolve, reject);
  }
}
export class EffectHandle<R> extends Pending<R> {
  readonly effectId: string;
  readonly issue: number;
  constructor(ctx: Ctx, readonly descriptor: Record<string, unknown>, output: Codec<R>, timeoutMs?: number) {
    super(ctx, async () => ctx.core.send("await_effect", { ...descriptor, timeout_ms: timeoutMs ?? null }), output, false);
    this.effectId = descriptor.effect_id as string; this.issue = descriptor.issue as number;
  }
}
export class Iteration<T, S> {
  stopped = false;
  constructor(readonly item: T, readonly index: number, public state: S) {}
  stop(): void { this.stopped = true; }
}
export class Iterations<T, S> implements AsyncIterable<Iteration<T, S>> {
  state: S;
  private token?: number;
  private current?: Iteration<T, S>;
  constructor(private readonly ctx: Ctx, private readonly command: Record<string, unknown>, init: S) { this.state = init; }
  [Symbol.asyncIterator](): AsyncIterator<Iteration<T, S>> {
    return { next: async () => {
      if (this.token === undefined) {
        const started = this.ctx.unwrap(this.ctx.core.send(this.command.op as string, this.command)) as { token: number };
        this.token = started.token;
      }
      if (this.current) {
        this.ctx.unwrap(this.ctx.core.send("close_iteration", { token: this.token, state: this.current.state, stop: this.current.stopped }));
        this.current = undefined;
      }
      const next = this.ctx.unwrap(this.ctx.core.send("next_iteration", { token: this.token })) as { done: boolean; item: T; index: number; state: S };
      this.state = next.state;
      if (next.done) return { done: true, value: undefined };
      this.current = new Iteration(next.item, next.index, next.state);
      return { done: false, value: this.current };
    } };
  }
}
export class Events {
  constructor(readonly ctx: Ctx, readonly name: string) {}
  values(): unknown[] { return this.ctx.unwrap(this.ctx.core.send("events", { name: this.name })) as unknown[]; }
}
export class Ctx {
  readonly pending: Pending<unknown>[] = [];
  private control?: Outcome;
  undoAction?: (ctx: Ctx, entry: Record<string, unknown>) => unknown;
  constructor(readonly core: Core, readonly workflow: Workflow, readonly key: string, readonly now: Date, readonly reason: string) {}
  unwrap(outcome: Outcome): unknown {
    switch (outcome.status) {
      case "ready": return outcome.value;
      case "failed": {
        const ErrorType = outcome.error.type.startsWith("Effect") ? EffectError : MzAgentsError;
        throw new ErrorType(outcome.error.type, outcome.error.message, outcome.error.data);
      }
      case "needs": case "waiting": this.control ??= outcome; throw new RoundStop(outcome);
      default: throw new TypeError("Unfinished host operation");
    }
  }
  async capture(fn: () => unknown): Promise<Outcome> {
    const parent = this.control; this.control = undefined;
    try {
      let result: Outcome;
      try { result = { status: "ready", value: normalize((await fn()) ?? null) }; }
      catch (error) { result = error instanceof RoundStop ? error.outcome : failed(error); }
      return this.control ?? result;
    } finally { this.control = parent; }
  }
  private wait<T>(op: string, fields: Record<string, unknown>, output: Codec<T> = raw as Codec<T>): Pending<T> {
    return new Pending(this, async () => this.core.send(op, fields), output);
  }
  read<T>(view: View<T>, key: unknown = null, fields?: string[]): T | null {
    const value = this.unwrap(this.core.send("read", { relation: view.relation, key, fields: fields ?? null }));
    return value === null ? null : view.row.parse(value);
  }
  get<T>(view: View<T>, key: unknown = null): T {
    const row = this.read(view, key);
    if (row === null) this.unwrap(this.core.send("until", { relation: view.relation, key, name: "get" }));
    return row as T;
  }
  model<T = unknown>(prompt: string | unknown[], options: { output?: Codec<T>; model?: string; key?: string; timeoutMs?: number; params?: unknown; salt?: string } = {}): Pending<T> {
    const output = options.output ?? raw as Codec<T>;
    return this.wait("model", { messages: normalize(typeof prompt === "string" ? [{ role: "user", content: prompt }] : prompt, true),
      output_schema: Object.keys(output.schema).length ? output.schema : null, model: options.model ?? "default", key: options.key ?? null,
      timeout_ms: options.timeoutMs ?? null, params: normalize(options.params ?? {}, true), salt: options.salt ?? null }, output);
  }
  tool<A extends unknown[], R>(tool: Tool<A, R>, args: A, options: { timeoutMs?: number; freshForMs?: number } = {}): Pending<R> {
    return this.wait("tool", { name: tool.name, args: normalize(args, true), timeout_ms: options.timeoutMs ?? null, fresh_for_ms: options.freshForMs ?? null }, tool.output);
  }
  approval(name: string, options: { show: unknown; material?: string[]; queue?: string; timeoutMs?: number }): Pending<unknown> {
    return this.wait("approval", { name, show: normalize(options.show, true), material: options.material ?? null, queue: options.queue ?? "default", timeout_ms: options.timeoutMs ?? null });
  }
  act<A, R>(action: Action<A, R>, args: A, options: { timeoutMs?: number; reissue?: EffectError; compensates?: string } = {}): EffectHandle<R> {
    const prepared = action.prepareEffect(args);
    const descriptor = this.unwrap(this.core.send("declare_effect", { action: action.name, args: prepared.args,
      value: prepared.value, reissue: options.reissue?.data ?? null, compensates: options.compensates ?? null })) as Record<string, unknown>;
    return new EffectHandle(this, descriptor, action.output, options.timeoutMs);
  }
  undo(): Pending<unknown> {
    return new Pending(this, async () => {
      const plan = this.core.send("undo_plan");
      if (plan.status !== "ready") return plan;
      const items = (plan.value as Record<string, unknown>[]).map(entry => new Pending(this, () => this.capture(() => this.undoAction!(this, entry))));
      const group = this.group("sequence", items, null); group.awaited = true;
      return group.evaluate();
    });
  }
  compensate(action: string, prepared: { args: unknown; value: number | null }, output: Codec<unknown>, compensates: string): EffectHandle<unknown> {
    const descriptor = this.unwrap(this.core.send("declare_effect", { action, ...prepared, compensates })) as Record<string, unknown>;
    return new EffectHandle(this, descriptor, output);
  }
  child<T = unknown>(workflow: string | Workflow, caseId: string, input: unknown = null,
    options: { output?: Codec<T>; timeoutMs?: number; retainMs?: number } = {}): Pending<T> {
    return this.wait("child", { workflow: typeof workflow === "string" ? workflow : workflow.name, case_id: caseId, input: normalize(input), timeout_ms: options.timeoutMs ?? null, retain_ms: options.retainMs ?? null }, options.output);
  }
  step<A extends unknown[], R>(step: Step<A, R>, args: A, options: { key?: unknown; timeoutMs?: number } = {}): Pending<R> {
    return new Pending(this, async () => {
      if (step.workflow !== this.workflow) return failed(new TypeError("Step belongs to another workflow"));
      const started = this.core.send("begin_step", { name: step.name, args: normalize(args, true), key: options.key ?? null, timeout_ms: options.timeoutMs ?? null });
      if (started.status !== "execute") return started;
      const outcome = await this.capture(() => step.body(this, ...args));
      return this.core.send("complete_step", { token: started.token, outcome });
    }, step.output);
  }
  private group(kind: string, items: Pending<unknown>[], name: string | null): Pending<unknown> {
    for (const item of items) item.awaited = true;
    return new Pending(this, async () => {
      const started = this.core.send("begin_group", { kind, count: items.length, name });
      if (started.status !== "execute") return started;
      let index = 0;
      while (true) {
        let outcome: Outcome;
        try { outcome = await items[index].evaluate(); } catch (error) { outcome = failed(error); }
        const result = this.core.send("advance_group", { token: started.token, outcome });
        if (result.status !== "next") return result;
        index = result.index;
      }
    });
  }
  all<T extends unknown[]>(...items: { [K in keyof T]: Pending<T[K]> }): Pending<T> {
    const group = this.group("all", items, null);
    group.awaited = true;
    return new Pending(this, group.evaluate, { schema: {}, parse: value => (value as unknown[]).map((v, i) => items[i].output.parse(v)) as T });
  }
  first(...items: Pending<unknown>[]): { named: (name: string) => Pending<[number, unknown]> } {
    return { named: name => {
      const group = this.group("first", items, name);
      group.awaited = true;
      return new Pending(this, group.evaluate, { schema: {}, parse: value => {
        const [index, result] = value as [number, unknown]; return [index, items[index].output.parse(result)];
      } });
    } };
  }
  sleep(durationMs: number, name: string): Pending<null> { return this.wait("sleep", { name, duration_ms: durationMs }); }
  sleepUntil(until: Date, name: string): Pending<null> { return this.wait("sleep", { name, until_ms: until.getTime() }); }
  signal(name: string, timeoutMs?: number): Pending<unknown> { return this.wait("signal", { name, timeout_ms: timeoutMs ?? null }); }
  until<T>(view: View<T>, key: unknown, predicate: (row: T) => boolean, options: { name?: string; timeoutMs?: number } = {}): Pending<T | null> {
    return new Pending(this, async () => {
      const read = this.core.send("read", { relation: view.relation, key });
      if (read.status !== "ready") return read;
      if (read.value !== null && predicate(view.row.parse(read.value))) return read;
      return this.core.send("until", { relation: view.relation, key, name: options.name ?? "until", timeout_ms: options.timeoutMs ?? null });
    }, { schema: {}, parse: value => value === null ? null : view.row.parse(value) });
  }
  keepOpen(durationMs: number): void { this.unwrap(this.core.send("keep_open", { duration_ms: durationMs })); }
  events(name: string): Events { return new Events(this, name); }
  each<T, S>(name: string, items: T[] | Events, init: S): Iterations<T, S> {
    return new Iterations(this, { op: "begin_each", name, items: items instanceof Events ? null : normalize(items), events: items instanceof Events ? items.name : null, init: normalize(init) }, init);
  }
  loop<S>(name: string, init: S): Iterations<null, S> { return new Iterations(this, { op: "begin_loop", name, init: normalize(init) }, init); }
  log(msg: string, fields: Record<string, unknown> = {}, level = "info"): void { this.unwrap(this.core.send("log", { msg, fields, level })); }
}
