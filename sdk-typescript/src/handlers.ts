// The code that an application binds to its definitions, and what that code can ask for.
import type { Action, Capabilities, Compute, Grants, Rule, Workflow } from "./definitions.js";
import type { Infer } from "./schema.js";

/**
 * What a compute or a workflow can ask for. It accepts only what the definition of the function lists.
 *
 * A later run starts the function from the top, so keep outside effects in action handlers. Await one
 * request before the next.
 */
export interface Context<G extends Grants = Grants> {
  /** The row with this key, or undefined. */
  read<V extends G["reads"][number]>(view: V, key: string): Promise<Infer<V["row"]> | undefined>;
  /** The result of a compute. */
  call<C extends G["calls"][number]>(compute: C, input: Infer<C["input"]>): Promise<Infer<C["output"]>>;
  /** The receipt of an action that stays once it has happened. */
  commit<A extends G["commits"][number]>(action: A, target: Infer<A["target"]>): Promise<Infer<A["receipt"]>>;
  /** The receipt of an action that the runtime reverses when the function no longer asks for it. */
  maintain<A extends G["maintains"][number]>(
    action: A,
    target: Infer<A["target"]>,
  ): Promise<Infer<A["receipt"]>>;
}

/** The request that an action handler carries out. */
export interface ProviderContext {
  /** Identifies this change. Send it to the service as the idempotency key. */
  readonly operation: string;
  readonly owner: string;
  readonly key: string;
  /** Aborts when nobody waits for the handler any more. */
  readonly signal: AbortSignal;
}

type Handler<Input, Output> = (ctx: ProviderContext, input: Input) => Output | Promise<Output>;

type Declared<Has extends boolean, Name extends string, Code> = Has extends true
  ? { readonly [K in Name]: Code }
  : { readonly [K in Name]?: never };

/**
 * The code of an action. Besides `apply` it has exactly the handlers that the definition declares.
 *
 * - `lookup` returns the receipt if an unknown request did happen.
 * - `update` changes what the receipt names to the new target and returns the new receipt.
 * - `undo` reverses what the receipt names. The SDK awaits it and ignores what it returns.
 * - `rules` returns what the target takes from the pools in `limitedBy`. It is synchronous.
 */
export type ActionHandlers<Target, Receipt, Has extends Capabilities> = {
  // Functions inherit Function.prototype.apply. A bare callback is not a provider.
  readonly call?: never;
  readonly apply: Handler<Target, Receipt>;
} & Declared<Has["lookup"], "lookup", Handler<Target, Receipt>> &
  Declared<
    Has["update"],
    "update",
    (ctx: ProviderContext, receipt: Receipt, target: Target) => Receipt | Promise<Receipt>
  > &
  Declared<Has["undo"], "undo", (ctx: ProviderContext, receipt: Receipt) => unknown> &
  Declared<Has["rules"], "rules", (target: Target) => readonly Rule[]>;

/** The code that a definition needs. */
export type Implementation<D> =
  D extends Action<infer Target, infer Receipt, string, infer Has extends Capabilities>
    ? ActionHandlers<Target, Receipt, Has>
    : D extends Compute<infer Input, infer Output, string, infer G extends Grants>
      ? (ctx: Context<G>, input: Input) => Output | Promise<Output>
      : D extends Workflow<infer Row, infer Output, string, infer G extends Grants>
        ? (ctx: Context<G>, row: Row) => Output | Promise<Output>
        : never;
