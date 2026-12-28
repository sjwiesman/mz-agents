// The code that an application binds to its definitions, and what that code can ask for.
import type { AdvancedImplementation, AdvancedOutput, AgentRun } from "./advanced.js";
import type {
  AnyAction,
  AnyAllocation,
  AnyCompute,
  AnyDecision,
  AnyObservable,
  AnyPageDecision,
  AnyView,
  AnyWorkflow,
  Capabilities,
  Grants,
} from "./definitions.js";
import type { Effect, Measured } from "./effects.js";
import type { Rule } from "./rules.js";
import type { Infer, RecordType } from "./schema.js";

type Awaitable<T> = T | Promise<T>;

// What a function can ask for

/** A row of a view, or the result of another function. */
export type ReadResult<Source> = Source extends AnyView
  ? Infer<Source["row"]>
  : Source extends AnyWorkflow | AnyDecision
    ? Infer<Source["output"]>
    : AdvancedOutput<Source>;

/** The result that a decision with a page has for one item. */
export type ReadItem<Source extends AnyPageDecision> =
  Infer<Source["output"]> extends readonly (infer Item)[] ? Item : never;

/**
 * The rows of a view, or the results of a function, by key. The function runs again when a row that it looked
 * up changes, and also when a missing one appears. All rows of one run are from the same time.
 */
export interface Rows<T> {
  /** The row with this key, or undefined if there is none. */
  get(key: string): Promise<T | undefined>;
  /**
   * The row with this key. Without one the function stops here, and runs again once there is one.
   *
   * Waiting is no decision. What the workflow holds stays as it is, nothing is published or frozen, and
   * `mw.missing_rows` lists the key. To let go of something when a row is missing, use `get` and return.
   *
   * A result that is null exists, so this returns it.
   */
  getOrWait(key: string): Promise<T>;
}

/** What a decision can ask for. It accepts only what the definition lists in `reads`. */
export interface ReadContext<G extends Grants = Grants> {
  /**
   * The rows of a view, or the results that another function has for its rows.
   *
   *     const terms = await ctx.rows(customers).getOrWait(order.customer);
   *     const discount = await ctx.rows(discounts).get(order.customer); // undefined if there is none
   */
  rows<S extends Exclude<G["reads"][number], AnyPageDecision>>(source: S): Rows<ReadResult<S>>;
  /** The results of a decision with a page, by the key of the item. */
  items<S extends Extract<G["reads"][number], AnyPageDecision>>(decision: S): Rows<ReadItem<S>>;
}

/** An action that a function lists in both `commits` and `maintains`. */
type Promotable<G extends Grants> = Extract<G["maintains"][number], G["commits"][number]>;

/**
 * Makes requests without waiting for them, so that several can be under way together.
 *
 *     const truck = await ctx.declare.commit(book, order);
 *     const mail = await ctx.declare.commit(notify, order.id);
 *     const [number, sent] = await ctx.all(truck, mail);
 *
 * Each promise has a handle and not the result.
 */
export interface Declare<G extends Grants = Grants> {
  commit<A extends G["commits"][number]>(
    action: A,
    target: Infer<A["target"]>,
  ): Promise<Effect<Infer<A["receipt"]>>>;
  maintain<A extends G["maintains"][number]>(
    action: A,
    target: Infer<A["target"]>,
  ): Promise<Effect<Infer<A["receipt"]>>>;
  maintain<A extends Promotable<G>>(
    action: A,
    target: Infer<A["target"]>,
    promoteAfterMs: number,
  ): Promise<Effect<Infer<A["receipt"]>>>;
  observe<O extends G["observes"][number]>(
    observable: O,
    input: Infer<O["input"]>,
  ): Promise<Effect<Infer<O["output"]>>>;
}

type Results<Effects extends readonly Effect<unknown>[]> = {
  -readonly [Index in keyof Effects]: Effects[Index] extends Effect<infer R> ? R : never;
};

/**
 * What a compute, a workflow, a loop step or a tool can ask for. It accepts only what its definition lists.
 *
 * A later run starts the function from the top, so keep outside effects in action handlers. Await one
 * request before the next, and use `declare` for several actions at once.
 */
export interface Context<G extends Grants = Grants> extends ReadContext<G> {
  /** The result of a compute. */
  call<C extends G["calls"][number]>(compute: C, input: Infer<C["input"]>): Promise<Infer<C["output"]>>;
  /**
   * The result of a compute, which this run of the function then keeps. A later change to what the compute
   * read does not run it again.
   */
  freeze<C extends G["calls"][number]>(compute: C, input: Infer<C["input"]>): Promise<Infer<C["output"]>>;
  /** How a run of an agent ended, which this run of the function then keeps in the same way. */
  freeze<A extends G["agents"][number]>(
    agent: A,
    subject: Infer<A["subject"]>,
    prompt: string,
  ): Promise<AgentRun<Infer<A["output"]>>>;
  /** The state that the last step of a loop returns. The first step gets `state`, and every step gets `input`. */
  loop<L extends G["loops"][number]>(
    loop: L,
    state: Infer<L["state"]>,
    input: Infer<L["input"]>,
  ): Promise<Infer<L["state"]>>;
  /** How a run of an agent on a subject ended. The prompt says what the run is about. */
  run<A extends G["agents"][number]>(
    agent: A,
    subject: Infer<A["subject"]>,
    prompt: string,
  ): Promise<AgentRun<Infer<A["output"]>>>;
  /** The answer of an observable. It rejects with ObservationFailed if there is none. */
  observe<O extends G["observes"][number]>(
    observable: O,
    input: Infer<O["input"]>,
  ): Promise<Infer<O["output"]>>;
  /** The receipt of an action that stays once it has happened. It rejects with Refused or Unknown. */
  commit<A extends G["commits"][number]>(action: A, target: Infer<A["target"]>): Promise<Infer<A["receipt"]>>;
  /**
   * The receipt of an action that the runtime reverses when the function no longer asks for it. It rejects
   * with Refused or Unknown.
   */
  maintain<A extends G["maintains"][number]>(
    action: A,
    target: Infer<A["target"]>,
  ): Promise<Infer<A["receipt"]>>;
  /** With `promoteAfterMs` the action stays for good after that time, as a commit does. */
  maintain<A extends Promotable<G>>(
    action: A,
    target: Infer<A["target"]>,
    promoteAfterMs: number,
  ): Promise<Infer<A["receipt"]>>;
  /** Requests to wait for later. */
  readonly declare: Declare<G>;
  /** Wait for several requests and return their results in order. It rejects if one has no result. */
  all<const Effects extends readonly Effect<unknown>[]>(...effects: Effects): Promise<Results<Effects>>;
  /** The time of this run. Every worker that repeats the run gets the same one. */
  readAt(): Promise<Date>;
  /** End the run here, and run the function again at that time. After it this returns at once. */
  sleepUntil(time: Date): Promise<void>;
}

// Actions

/** The request that an action handler carries out. */
export interface ProviderContext {
  /** Identifies this change. Send it to the service as the idempotency key. */
  readonly operation: string;
  readonly owner: string;
  readonly key: string;
  /** Aborts when nobody waits for the handler any more. */
  readonly signal: AbortSignal;
}

type Declared<Is extends boolean, Name extends string, Code> = Is extends true
  ? { readonly [K in Name]: Code }
  : { readonly [K in Name]?: never };

/**
 * The code of an action. Besides `apply` it has exactly the handlers that the definition declares.
 *
 * - `lookup` returns the receipt if an unknown request did happen.
 * - `update` changes what the receipt names to the new target and returns the new receipt.
 * - `undo` reverses what the receipt names. The SDK awaits it and ignores what it returns.
 * - `compensate` reverses a commit of a saga, as `undo` does for a hold. Without it `undo` does both.
 * - `rules` returns the rules of a target, which use only what `limitedBy` lists. It is synchronous.
 *
 * `apply` and `update` can return `measured(receipt, usage)`.
 */
export type ActionHandlers<Target, Receipt, Can extends Capabilities> = {
  // Functions inherit Function.prototype.apply. A bare callback is not a provider.
  readonly call?: never;
  readonly apply: (ctx: ProviderContext, target: Target) => Awaitable<Receipt | Measured<Receipt>>;
} & Declared<Can["lookup"], "lookup", (ctx: ProviderContext, target: Target) => Awaitable<Receipt>> &
  Declared<
    Can["update"],
    "update",
    (ctx: ProviderContext, receipt: Receipt, target: Target) => Awaitable<Receipt | Measured<Receipt>>
  > &
  Declared<Can["undo"], "undo", (ctx: ProviderContext, receipt: Receipt) => unknown> &
  Declared<Can["compensate"], "compensate", (ctx: ProviderContext, receipt: Receipt) => unknown> &
  Declared<Can["rules"], "rules", Policy<Target>>;

/** Returns the rules of one request. It runs again on other workers, so it uses only its argument. */
export type Policy<Input> = (input: Input) => readonly Rule[];

/** The code of an allocation, which the runtime carries out itself. */
export interface AllocationHandlers<Target> {
  readonly rules: Policy<Target>;
}

type HasLimits<D extends { readonly limits: unknown }> = D["limits"] extends undefined ? false : true;

// Observables

/** The code of an observable. It has rules exactly if the definition has `limitedBy`. */
export type ObservableHandlers<D extends AnyObservable> = {
  /** Answer a question. Throw ObservationFailed if there is no answer. The signal aborts after the timeout. */
  readonly handle: (
    input: Infer<D["input"]>,
    signal: AbortSignal,
  ) => Awaitable<Infer<D["output"]> | Measured<Infer<D["output"]>>>;
  /** Runs once before the worker connects, for example to open a client. */
  readonly start?: () => unknown;
} & Declared<HasLimits<D>, "rules", Policy<Infer<D["input"]>>>;

// Decisions

/** A view that a decision reads and whose rows have the text `outcome`. */
type ReviewView<D extends AnyDecision> = Extract<
  D["grants"]["reads"][number],
  AnyView & { readonly row: RecordType<{ readonly outcome: string }> }
>;

type Releases<Output> = Readonly<Record<string, Output>>;

/**
 * Waits for a row that approves or rejects a proposal. What the rules took stays taken meanwhile.
 *
 * `mw.pending_decisions` lists what waits, with an `admission_id`. The view has that ID as its key and a
 * text column `outcome`. The first row whose outcome is a known label decides for good.
 */
export type Review<D extends AnyDecision = AnyDecision> = {
  /** Where the answers appear. The decision lists it in `reads`. */
  readonly view: ReviewView<D>;
  /** The outcome that publishes the proposed result. */
  readonly accept: string;
} & (
  | {
      /** Each other outcome with the result to publish. It gives back what the rules took. */
      readonly release: Releases<Infer<D["output"]>>;
      readonly timeoutMs?: undefined;
    }
  | {
      readonly release: Releases<Infer<D["output"]>> & { readonly expired: Infer<D["output"]> };
      /** How long to wait before publishing the result for `expired`. */
      readonly timeoutMs: number;
    }
);

/** What a decision wants to publish. */
export type Proposal<D extends AnyDecision = AnyDecision> = {
  /** The result if the rules pass and the reviewer accepts. */
  readonly result: Infer<D["output"]>;
} & (D["limits"] extends undefined
  ? { readonly otherwise?: never; readonly deadline?: never }
  : {
      /** The result if a rule refuses the other one. */
      readonly otherwise: Infer<D["output"]>;
      /** When to publish `otherwise` if the rules still wait. Without it a decision can wait forever. */
      readonly deadline?: Date | undefined;
    }) &
  (D["page"] extends undefined ? { readonly review?: Review<D> | undefined } : { readonly review?: never });

/** The code of a decision. It has rules exactly if the definition has `limitedBy`. */
export type DecisionHandlers<D extends AnyDecision> = {
  readonly handle: (ctx: ReadContext<D["grants"]>, row: Infer<D["over"]["row"]>) => Awaitable<Proposal<D>>;
} & Declared<HasLimits<D>, "rules", Policy<Infer<D["over"]["row"]>>>;

/** The code that a definition needs. */
export type Implementation<D> = D extends AnyAllocation
  ? AllocationHandlers<Infer<D["target"]>>
  : D extends AnyAction
    ? ActionHandlers<Infer<D["target"]>, Infer<D["receipt"]>, D["capabilities"]>
    : D extends AnyObservable
      ? ObservableHandlers<D>
      : D extends AnyDecision
        ? DecisionHandlers<D>
        : D extends AnyCompute
          ? (ctx: Context<D["grants"]>, input: Infer<D["input"]>) => Awaitable<Infer<D["output"]>>
          : D extends AnyWorkflow
            ? (ctx: Context<D["grants"]>, row: Infer<D["over"]["row"]>) => Awaitable<Infer<D["output"]>>
            : AdvancedImplementation<D>;
