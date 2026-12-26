// Rules, and the views, pools and counters that they use.
//
// A policy describes rules and never sees a live value. The runtime fills those in when it decides. The
// declare functions write contract fields as the application wrote them, and the Rust core normalizes and
// checks them. This module only refuses what the contract cannot express, because the core would not see it.
import { type RecordType, type Type, schemaOf } from "./schema.js";

/** A definition whose live amounts rules can use. */
export type RuleSource = AnyView | Pool | Counter;

type LiveValue =
  | { readonly kind: "live"; readonly source: AnyView; readonly key: string; readonly field: string }
  | { readonly kind: "used" | "left"; readonly source: Pool; readonly key: string }
  | { readonly kind: "count"; readonly source: Counter; readonly key: string };

interface Term {
  readonly times: number;
  readonly value: LiveValue;
}

let amountOf: (value: LiveValue) => Amount;

/**
 * A whole number that can depend on live values, such as what is left in a pool.
 *
 *     Rule.require(stock.left(sku).minus(order.units).atLeast(10))
 *
 * An amount is a constant plus whole multiples of live values. Compute anything else, such as the product
 * of two columns, in the view. Arithmetic that leaves the safe integers throws a RangeError.
 */
export class Amount {
  readonly constant: number;
  /** As written. The core adds up the multiples of the same value. */
  readonly terms: readonly Term[];

  static {
    amountOf = (value) => new Amount(0, [Object.freeze({ times: 1, value: Object.freeze(value) })]);
  }

  private constructor(constant: number, terms: readonly Term[]) {
    this.constant = exact(constant);
    this.terms = Object.freeze([...terms]);
    Object.freeze(this);
  }

  /** The amount itself, or a number as an amount without live values. */
  static of(value: number | Amount): Amount {
    return typeof value === "number" ? new Amount(value, []) : value;
  }

  plus(other: number | Amount): Amount {
    const { constant, terms } = Amount.of(other);
    return new Amount(this.constant + constant, [...this.terms, ...terms]);
  }

  minus(other: number | Amount): Amount {
    return this.plus(Amount.of(other).times(-1));
  }

  times(factor: number): Amount {
    const by = exact(factor);
    const terms = this.terms.map(({ times, value }) => Object.freeze({ times: exact(times * by), value }));
    return new Amount(this.constant * by, terms);
  }

  atMost(other: number | Amount): Condition {
    return new Condition(this.minus(other));
  }

  atLeast(other: number | Amount): Condition {
    return Amount.of(other).atMost(this);
  }

  lessThan(other: number | Amount): Condition {
    // Amounts are whole, so a smaller one differs by at least one.
    return new Condition(this.minus(other).plus(1));
  }

  moreThan(other: number | Amount): Condition {
    return Amount.of(other).lessThan(this);
  }

  /** Always throws. TypeScript allows `a < b` for two amounts, which would otherwise be false. */
  [Symbol.toPrimitive](): never {
    throw new TypeError("only the runtime knows an amount. Compare with a method such as atMost");
  }
}

/**
 * A comparison of amounts, as from `Amount.atMost`. The runtime evaluates it, so a policy cannot branch on
 * it. Pass it to `Rule.require` or `Rule.waitFor`.
 */
export class Condition {
  /** The condition holds while this is at most zero. */
  readonly excess: Amount;

  constructor(excess: Amount) {
    this.excess = excess;
    Object.freeze(this);
  }
}

/** Puts units into a pool. */
export interface Add {
  readonly kind: "add";
  readonly pool: Pool;
  readonly key: string;
  readonly units: Amount;
}

/** Adds to a counter once the request goes ahead. */
export interface Count {
  readonly kind: "count";
  readonly counter: Counter;
  readonly key: string;
  readonly units: Amount;
  readonly outcome: undefined;
  /**
   * Count only if the request ends in this way. A provider call ends as `done` or `failed`. A decision with
   * a review ends as one of the labels of the review.
   */
  when(outcome: string): OutcomeCount;
}

/** Adds to a counter if the request has one outcome. */
export interface OutcomeCount {
  readonly kind: "count";
  readonly counter: Counter;
  readonly key: string;
  readonly units: Amount;
  readonly outcome: string;
}

/** What can follow a refusal. The refusal is the outcome, so a count with `when` is not a change. */
export type Change = Add | Count;

/** Waits until the condition holds, from `Rule.waitFor`. */
export interface Wait {
  readonly kind: "waitFor";
  readonly condition: Condition;
}

/** Refuses the request unless the condition holds, from `Rule.require`. */
export interface Requirement {
  readonly kind: "require";
  readonly condition: Condition;
  readonly changes: readonly Change[];
  /**
   * Add changes that happen if this rule is the one that refuses. The other changes of the request do not
   * happen then. Only a decision can use it.
   */
  otherwise(...changes: readonly Change[]): Requirement;
}

/** Takes units from a pool, from `Pool.take` or `Pool.estimate`. */
export interface Take {
  readonly kind: "take";
  readonly pool: Pool;
  readonly key: string;
  readonly units: Amount;
  /** Whether the usage that the provider reports replaces the units. */
  readonly estimate: boolean;
  readonly changes: readonly Change[];
  /**
   * Add changes that happen if this take is the one that does not fit. The other changes of the request do
   * not happen then. Only a decision that does not wait can use it.
   */
  otherwise(...changes: readonly Change[]): Take;
}

/**
 * A condition or change of one request. All conditions and takes of a request pass together, and then all
 * its changes happen together.
 *
 *     rules: (order) => [
 *       Rule.require(strikes.count(order.buyer).atMost(2)).otherwise(blocked.add(order.buyer)),
 *       stock.take(order.sku, order.units),
 *     ]
 */
export type Rule = Wait | Requirement | Take | Add | Count | OutcomeCount;

export const Rule = Object.freeze({
  /**
   * Refuse the request if the condition does not hold. A commit is refused for good. A hold is tried again
   * when the numbers change. An observable or a model cannot use it.
   */
  require(condition: Condition): Requirement {
    return requirement(condition, []);
  },
  /** Keep the request waiting until the condition holds. */
  waitFor(condition: Condition): Wait {
    const rule: Wait = { kind: "waitFor", condition };
    return Object.freeze(rule);
  },
});

function requirement(condition: Condition, changes: readonly Change[]): Requirement {
  const rule: Requirement = {
    kind: "require",
    condition,
    changes: Object.freeze([...changes]),
    otherwise: (...more) => requirement(condition, [...changes, ...more]),
  };
  return Object.freeze(rule);
}

function take(pool: Pool, key: string, units: Amount, estimate: boolean, changes: readonly Change[]): Take {
  const rule: Take = {
    kind: "take",
    pool,
    key,
    units,
    estimate,
    changes: Object.freeze([...changes]),
    otherwise: (...more) => take(pool, key, units, estimate, [...changes, ...more]),
  };
  return Object.freeze(rule);
}

/** A relation whose rows the application can read by key. `Live` names the columns that rules can use. */
export interface View<Row, Name extends string = string, Live extends string = string> {
  readonly kind: "view";
  readonly name: Name;
  readonly key: string;
  readonly row: RecordType<Row>;
  readonly liveFields: readonly Live[];
  /** The relation that says whether the data is complete. */
  readonly readiness: string | undefined;
  /**
   * The value of a column when the runtime decides, which can differ from what the function read. While the
   * row is missing, the request waits.
   */
  live(key: string, field: Live): Amount;
}

export type AnyView = View<unknown>;

/** The columns of a row that can be live, which are its integers. */
export type LiveFieldOf<Row> = {
  [Name in keyof Row]-?: [Row[Name]] extends [number] ? Name : never;
}[keyof Row] &
  string;

export interface ViewOptions<Row, Live extends string = never> {
  /** The column that identifies a row. The row type can leave it out. */
  readonly key: string;
  /** The columns to read. A change to one of them runs a workflow over the view again. */
  readonly row: RecordType<Row>;
  /** The integer columns that rules can use. */
  readonly live?: readonly Live[];
  /**
   * A `schema.relation` with a single row, whose column `ready` says whether the data is complete. Use it if
   * missing rows could mean a backfill.
   */
  readonly readyWhen?: string;
}

/**
 * Declare a view by its `schema.relation` name.
 *
 *     const halls = view("app.halls", { key: "hall", row: Hall, live: ["seats"], readyWhen: "app.halls_ready" });
 */
export function view<Row, Name extends string, Live extends LiveFieldOf<Row> = never>(
  name: Name,
  options: ViewOptions<Row, Live>,
): View<Row, Name, Live>;
export function view(name: string, options: ViewOptions<unknown, string>): AnyView {
  const { key, row, live = [], readyWhen } = options;
  const definition: AnyView = {
    kind: "view",
    name,
    key,
    row,
    liveFields: Object.freeze([...live]),
    readiness: readyWhen === undefined ? undefined : nonempty(`view ${name}: readyWhen`, readyWhen),
    live: (key, field) => amountOf({ kind: "live", source: definition, key, field }),
  };
  return Object.freeze(definition);
}

/** An observable that answers how much of a key is left. It needs a time to live and cannot have rules. */
export interface Sampler {
  readonly kind: "observable";
  readonly name: string;
  readonly input: Type<string>;
  readonly output: Type<number>;
}

/** Where the limit of each key comes from. A text limit or price is the name of a live field of `over`. */
export type Supply =
  | { readonly kind: "fixed"; readonly limit: number }
  | {
      readonly kind: "live";
      readonly over: AnyView;
      readonly limit: number | string;
      readonly price: string | undefined;
    }
  | { readonly kind: "sampled"; readonly sampledBy: Sampler };

/**
 * Something that can run out, such as trucks, seats or tokens. Each key has a balance of its own. The
 * runtime subtracts what requests took, so a view with the limits must not.
 */
export interface Pool {
  readonly kind: "pool";
  readonly name: string;
  readonly supply: Supply;
  readonly windowMs: number | undefined;
  readonly reusable: boolean;
  /**
   * Take units of one key. If they do not fit, a provider call waits. A decision is refused, or waits if its
   * definition says so. Units can be a live field, but not in a pool with a price, and cannot depend on a
   * pool or a counter.
   */
  take(key: string, units: number | Amount): Take;
  /**
   * Hold units for a provider call that reports its usage when it ends. The report replaces them. Without a
   * report all of them count.
   */
  estimate(key: string, units: number): Take;
  /** Put units into a balance, to return or to fill it. A pool with a window refuses this. */
  add(key: string, units: number | Amount): Add;
  /** What requests have taken, less what they added. It does not count what this request takes. */
  used(key: string): Amount;
  /** What a key still has before this request. A take already tests that its units fit. */
  left(key: string): Amount;
}

type Returns =
  | {
      /** What was taken comes back this long after the decision is made or the call ends. */
      readonly windowMs?: number;
      readonly reusable?: never;
    }
  | {
      /** What was taken comes back as soon as the call or review ends. */
      readonly reusable?: true;
      readonly windowMs?: never;
    };

type FixedSupply = {
  /** The whole supply of each key. Without it a pool starts empty, and rules fill it with `add`. */
  readonly limit?: number;
  readonly over?: never;
  readonly price?: never;
  readonly sampledBy?: never;
};

type LiveSupply<Field extends string> = {
  /** The view with the limit or the price of each key. While a key has no row, its requests wait. */
  readonly over: View<unknown, string, Field>;
  readonly sampledBy?: never;
} & (
  | {
      /** A live field with the limit of each key, or the same limit for every key. */
      readonly limit: NoInfer<Field>;
      /** A live field with the value of one unit. The limit then counts value at the current price. */
      readonly price?: NoInfer<Field>;
    }
  | { readonly limit?: number; readonly price: NoInfer<Field> }
);

type SampledSupply = {
  /** The observable that says what is left. Only an allocation that a provider applies can use the pool. */
  readonly sampledBy: Sampler;
  readonly limit?: never;
  readonly over?: never;
  readonly price?: never;
  readonly windowMs?: never;
  readonly reusable?: never;
};

export type PoolOptions<Field extends string = never> =
  | (FixedSupply & Returns)
  | (LiveSupply<Field> & Returns)
  | SampledSupply;

/**
 * Declare a pool.
 *
 *     const trucks = pool("trucks", { limit: 5 });
 *     const seats = pool("seats", { over: halls, limit: "seats" });
 *     const slots = pool("slots", { limit: 2, reusable: true });
 *     const tokens = pool("tokens", { limit: 100_000, windowMs: 60_000 });
 */
export function pool<Field extends string = never>(name: string, options?: PoolOptions<Field>): Pool;
export function pool(name: string, options: PoolOptions<string> = {}): Pool {
  const what = `pool ${name}`;
  const { windowMs, reusable } = options;
  const definition: Pool = {
    kind: "pool",
    name,
    supply: Object.freeze(supplyOf(what, options)),
    windowMs: windowMs === undefined ? undefined : whole(`${what}: windowMs`, windowMs, 1),
    reusable: reusable === true,
    take: (key, units) => take(definition, key, unitsOf(what, units), false, []),
    estimate: (key, units) => take(definition, key, unitsOf(what, units), true, []),
    add(key, units) {
      const rule: Add = { kind: "add", pool: definition, key, units: unitsOf(what, units) };
      return Object.freeze(rule);
    },
    used: (key) => amountOf({ kind: "used", source: definition, key }),
    left: (key) => amountOf({ kind: "left", source: definition, key }),
  };
  return Object.freeze(definition);
}

// The contract has one place for the supply, so it cannot carry a contradiction to the core.
function supplyOf(what: string, { over, limit, price, sampledBy }: PoolOptions<string>): Supply {
  if (sampledBy !== undefined) {
    if (over !== undefined || limit !== undefined || price !== undefined) {
      throw new TypeError(`${what}: sampledBy replaces over, limit and price`);
    }
    return { kind: "sampled", sampledBy };
  }
  const units = typeof limit === "string" ? limit : whole(`${what}: limit`, limit ?? 0, 0);
  if (over !== undefined) {
    return {
      kind: "live",
      over,
      limit: units,
      price: price === undefined ? undefined : nonempty(`${what}: price`, price),
    };
  }
  if (typeof units === "string" || price !== undefined) {
    throw new TypeError(`${what}: a limit or price field needs a view in over`);
  }
  return { kind: "fixed", limit: units };
}

// Only the runtime can tell whether a live amount is negative.
function unitsOf(what: string, units: number | Amount): Amount {
  const amount = Amount.of(units);
  if (amount.terms.length === 0) whole(`${what}: units`, amount.constant, 0);
  return amount;
}

/** Something to count, such as failures or bookings. Each key has a count, which starts at zero. */
export interface Counter {
  readonly kind: "counter";
  readonly name: string;
  readonly windowMs: number | undefined;
  /** The count of a key before this request adds anything. */
  count(key: string): Amount;
  /** Add to a count, by default one. A negative number corrects an earlier count. */
  add(key: string, n?: number): Count;
}

export interface CounterOptions {
  /** How long an addition counts. Without it, a counter never forgets. */
  readonly windowMs?: number;
}

/**
 * Declare a counter. It cannot share its name with a pool.
 *
 *     const failures = counter("failures", { windowMs: 10_000 });
 *
 *     rules: () => [Rule.waitFor(failures.count("carrier").atMost(1)), failures.add("carrier").when("failed")]
 */
export function counter(name: string, { windowMs }: CounterOptions = {}): Counter {
  const what = `counter ${name}`;
  const definition: Counter = {
    kind: "counter",
    name,
    windowMs: windowMs === undefined ? undefined : whole(`${what}: windowMs`, windowMs, 1),
    count: (key) => amountOf({ kind: "count", source: definition, key }),
    add(key, n = 1) {
      const counted = { kind: "count", counter: definition, key, units: Amount.of(n) } as const;
      const rule: Count = {
        ...counted,
        outcome: undefined,
        when: (outcome) => Object.freeze({ ...counted, outcome: nonempty(`${what}: outcome`, outcome) }),
      };
      return Object.freeze(rule);
    },
  };
  return Object.freeze(definition);
}

/** Where a waiting request stands in line. */
export interface Placement {
  /** Stand in line as if the request had arrived this much later, so that urgent ones go first. */
  readonly deferMs?: number | undefined;
  /**
   * How long later requests that fit can pass before the request keeps the room it needs. Zero keeps it at
   * once. Without it the request never does, and can wait forever.
   */
  readonly reserveAfterMs?: number | undefined;
}

export interface RuleSettings extends Placement {
  /**
   * Wait in line if a pool is short, instead of being refused. Only a decision or an allocation can set
   * it. A provider call always waits.
   */
  readonly wait?: true | undefined;
}

/** The fields of `mz_workflows_contracts.RuleSettings`. `what` names the definition in errors. */
export function ruleSettings(what: string, { wait, deferMs, reserveAfterMs }: RuleSettings = {}): object {
  return {
    ...(wait && { wait }),
    ...(deferMs !== undefined && { deferMs: whole(`${what}: deferMs`, deferMs, 0) }),
    ...(reserveAfterMs !== undefined && {
      reserveAfterMs: whole(`${what}: reserveAfterMs`, reserveAfterMs, 0),
    }),
  };
}

/** The fields of `mz_workflows_contracts.View`. */
export function declareView({ name, key, row, liveFields, readiness }: AnyView): object {
  return {
    name,
    keyColumn: key,
    row: schemaOf(row),
    ...(liveFields.length > 0 && { liveFields }),
    ...(readiness !== undefined && { readiness }),
  };
}

/** The fields of `mz_workflows_contracts.Pool`. */
export function declarePool({ name, supply, windowMs, reusable }: Pool): object {
  return {
    name,
    ...declareSupply(supply),
    ...(windowMs !== undefined && { windowMs }),
    ...(reusable && { reusable }),
  };
}

function declareSupply(supply: Supply): object {
  switch (supply.kind) {
    case "fixed":
      return { fixed: supply.limit };
    case "live": {
      const { over, limit, price } = supply;
      return {
        live: {
          view: over.name,
          ...(typeof limit === "string" ? { field: limit } : { fixed: limit }),
          ...(price !== undefined && { priceField: price }),
        },
      };
    }
    case "sampled":
      return { sampledBy: supply.sampledBy.name };
  }
}

/** What an application with this pool has to declare too. */
export function poolDependencies({ supply }: Pool): readonly (AnyView | Sampler)[] {
  switch (supply.kind) {
    case "fixed":
      return [];
    case "live":
      return [supply.over];
    case "sampled":
      return [supply.sampledBy];
  }
}

/** The fields of `mz_workflows_contracts.Counter`. */
export function declareCounter({ name, windowMs }: Counter): object {
  return { name, ...(windowMs !== undefined && { windowMs }) };
}

type NameOf = (source: RuleSource) => string;

/**
 * The fields of `mz_workflows_contracts.Rule`. The rule can name only the exact definitions in `allowed`,
 * even in a term that cancels out. Another definition with the same name is an error.
 */
export function declareRule(rule: Rule, allowed: readonly RuleSource[]): object {
  const nameOf: NameOf = (source) => {
    if (!allowed.includes(source)) {
      throw new TypeError(`limitedBy does not list ${source.kind} ${source.name}`);
    }
    return source.name;
  };
  switch (rule.kind) {
    case "waitFor":
      return { check: { amount: declareAmount(rule.condition.excess, nameOf), onFailure: "WAIT" } };
    case "require":
      return {
        check: {
          amount: declareAmount(rule.condition.excess, nameOf),
          onFailure: "REFUSE",
          ...declareOtherwise(rule.changes, nameOf),
        },
      };
    case "take":
      return {
        take: {
          pool: nameOf(rule.pool),
          key: rule.key,
          units: declareAmount(rule.units, nameOf),
          ...(rule.estimate && { estimate: true }),
          ...declareOtherwise(rule.changes, nameOf),
        },
      };
    case "add":
    case "count":
      return { add: declareChange(rule, nameOf) };
  }
}

function declareOtherwise(changes: readonly Change[], nameOf: NameOf): object {
  return changes.length > 0 ? { otherwise: changes.map((change) => declareChange(change, nameOf)) } : {};
}

function declareChange(change: Change | OutcomeCount, nameOf: NameOf): object {
  const { key } = change;
  const units = declareAmount(change.units, nameOf);
  if (change.kind === "add") return { pool: nameOf(change.pool), key, units };
  const { counter, outcome } = change;
  return { counter: nameOf(counter), key, units, ...(outcome !== undefined && { when: outcome }) };
}

function declareAmount({ constant, terms }: Amount, nameOf: NameOf): object {
  if (terms.length === 0) return { constant };
  return { constant, terms: terms.map(({ times, value }) => ({ times, ...declareValue(value, nameOf) })) };
}

function declareValue(value: LiveValue, nameOf: NameOf): object {
  const { key } = value;
  const name = nameOf(value.source);
  if (value.kind === "live") return { live: { view: name, key, field: value.field } };
  return { [value.kind]: { name, key } };
}

/** Check an option that has to be a whole number. */
export function whole(what: string, value: number, minimum: number): number {
  if (!Number.isSafeInteger(value) || value < minimum) {
    throw new RangeError(`${what} needs a whole number of at least ${minimum}`);
  }
  return value;
}

function exact(value: number): number {
  if (!Number.isSafeInteger(value)) throw new RangeError(`an amount needs safe integers, not ${value}`);
  // A product can be -0, which this turns into 0.
  return value + 0;
}

// The contract reads an empty name as an absent one, so the core could not report it.
function nonempty(what: string, value: string): string {
  if (!value) throw new TypeError(`${what} cannot be empty`);
  return value;
}
