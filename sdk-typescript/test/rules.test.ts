// Tests of rules and their sources. They need the Wasm module, and no database or network.
import assert from "node:assert/strict";
import { test } from "node:test";
import { Core } from "../src/internal/core.js";
import { Rules, pack, unpack } from "../src/internal/wire.js";
import {
  Amount,
  type AnyView,
  type Condition,
  type Counter,
  type Pool,
  Rule,
  type RuleSource,
  type Sampler,
  type View,
  counter,
  declareCounter,
  declarePool,
  declareRule,
  declareView,
  pool,
  poolDependencies,
  ruleSettings,
  view,
} from "../src/rules.js";
import { schemaOf, t, tupleSchema } from "../src/schema.js";

const Stock = t.record({ sku: t.text, units: t.integer, unit_price: t.integer, shelf: t.integer });

const stock = view("app.stock", {
  key: "sku",
  row: Stock,
  live: ["units", "unit_price"],
  readyWhen: "app.loaded",
});
const units = pool("units", { over: stock, limit: "units" });
const credit = pool("credit", { limit: 100 });
const strikes = counter("strikes");
const failures = counter("failures", { windowMs: 10_000 });
const seatsLeft: Sampler = { kind: "observable", name: "seats_left", input: t.text, output: t.integer };

const sources: readonly RuleSource[] = [stock, units, credit, strikes, failures];

interface Declared {
  readonly views?: readonly AnyView[];
  readonly pools?: readonly Pool[];
  readonly counters?: readonly Counter[];
}

/** Build an application with these sources, the view `stock` and the observable `seats_left`. */
function build({ views = [stock], pools = [], counters = [] }: Declared): Uint8Array {
  return new Core().build({
    version: 1,
    build: "rules-1",
    views: views.map(declareView),
    pools: pools.map(declarePool),
    counters: counters.map(declareCounter),
    functions: [
      { name: "c", compute: { args: tupleSchema([t.text]) }, result: schemaOf(t.text) },
    ],
    observables: [
      {
        name: seatsLeft.name,
        version: "1",
        args: tupleSchema([seatsLeft.input]),
        result: schemaOf(seatsLeft.output),
        timeoutMs: 1_000,
        ttlMs: 5_000,
      },
    ],
  }).artifact;
}

function declares(rule: Rule, expected: object): void {
  assert.deepEqual(declareRule(rule, sources), expected);
}

test("a view declares its live fields and readiness", () => {
  assert.deepEqual(declareView(stock), {
    name: "app.stock",
    keyColumn: "sku",
    row: schemaOf(Stock),
    liveFields: ["units", "unit_price"],
    readiness: "app.loaded",
  });
  const plain = view("app.stock", { key: "sku", row: Stock });
  assert.deepEqual(declareView(plain), { name: "app.stock", keyColumn: "sku", row: schemaOf(Stock) });
  assert.throws(() => view("app.stock", { key: "sku", row: Stock, readyWhen: "" }), /readyWhen cannot be empty/);
});

test("a pool has a fixed, live or sampled supply", () => {
  const cases: readonly (readonly [Pool, object])[] = [
    [credit, { name: "credit", fixed: 100 }],
    [units, { name: "units", live: { view: "app.stock", field: "units" } }],
    [pool("empty"), { name: "empty", fixed: 0 }],
    [pool("tokens", { limit: 9, windowMs: 60_000 }), { name: "tokens", fixed: 9, windowMs: 60_000 }],
    [pool("slots", { limit: 2, reusable: true }), { name: "slots", fixed: 2, reusable: true }],
    [
      pool("value", { over: stock, limit: 50, price: "unit_price", reusable: true }),
      { name: "value", live: { view: "app.stock", fixed: 50, priceField: "unit_price" }, reusable: true },
    ],
    // Zero is a limit, and not an absent one.
    [
      pool("filled", { over: stock, price: "unit_price" }),
      { name: "filled", live: { view: "app.stock", fixed: 0, priceField: "unit_price" } },
    ],
    [
      pool("worth", { over: stock, limit: "units", price: "unit_price" }),
      { name: "worth", live: { view: "app.stock", field: "units", priceField: "unit_price" } },
    ],
    [pool("seats", { sampledBy: seatsLeft }), { name: "seats", sampledBy: "seats_left" }],
  ];
  for (const [declared, expected] of cases) assert.deepEqual(declarePool(declared), expected);
  build({ pools: cases.map(([declared]) => declared) });
});

test("a pool depends on the exact definition that supplies it", () => {
  assert.deepEqual(poolDependencies(credit), []);
  assert.equal(poolDependencies(units)[0], stock);
  assert.equal(poolDependencies(pool("seats", { sampledBy: seatsLeft }))[0], seatsLeft);
});

test("a pool refuses options that the contract cannot express", () => {
  // @ts-expect-error a limit field needs a view
  assert.throws(() => pool("p", { limit: "units" }), /pool p: a limit or price field needs a view/);
  // @ts-expect-error a price field needs a view
  assert.throws(() => pool("p", { price: "units" }), /pool p: a limit or price field needs a view/);
  // @ts-expect-error an observable replaces the limit
  assert.throws(() => pool("p", { sampledBy: seatsLeft, limit: 1 }), /sampledBy replaces/);
  assert.throws(() => pool("p", { limit: -1 }), RangeError);
  assert.throws(() => pool("p", { windowMs: 0 }), RangeError);
});

test("the core checks the sources", () => {
  // @ts-expect-error a pool is reusable or has a window
  const both = pool("p", { limit: 1, windowMs: 1, reusable: true });
  assert.throws(() => build({ pools: [both] }), /reusable or has a window/);
  // @ts-expect-error the view has to supply something
  const idle = pool("p", { over: stock, limit: 1 });
  assert.throws(() => build({ pools: [idle] }), /needs a limit or price field/);
  // @ts-expect-error the field is not live
  const shelf = pool("p", { over: stock, limit: "shelf" });
  assert.throws(() => build({ pools: [shelf] }), /live fields/);
  assert.throws(
    () => build({ pools: [pool("same", { limit: 1 })], counters: [counter("same")] }),
    /both a pool and a counter/,
  );
  // @ts-expect-error a live field is an integer
  const text = view("app.text", { key: "sku", row: Stock, live: ["sku"] });
  assert.throws(() => build({ views: [stock, text] }), /integer/);
});

test("a counter counts forever or for a while", () => {
  assert.deepEqual(declareCounter(strikes), { name: "strikes" });
  assert.deepEqual(declareCounter(failures), { name: "failures", windowMs: 10_000 });
  assert.throws(() => counter("c", { windowMs: 0 }), /counter c: windowMs/);
});

test("an amount goes out as it was written", () => {
  const amount = stock.live("a", "units").times(2).plus(credit.used("b")).minus(credit.left("b")).minus(7);
  declares(credit.take("k", amount), {
    take: {
      pool: "credit",
      key: "k",
      units: {
        constant: -7,
        terms: [
          { times: 2, live: { view: "app.stock", key: "a", field: "units" } },
          { times: 1, used: { name: "credit", key: "b" } },
          { times: -1, left: { name: "credit", key: "b" } },
        ],
      },
    },
  });
  // Arithmetic returns new amounts, and a zero has no sign.
  assert.equal(amount.plus(1).constant, -6);
  assert.equal(amount.constant, -7);
  assert.ok(Object.is(Amount.of(0).times(-1).constant, 0));
});

test("amounts are exact and have no value", () => {
  assert.throws(() => Amount.of(Number.MAX_SAFE_INTEGER).plus(1), RangeError);
  assert.throws(() => stock.live("a", "units").times(Number.MAX_SAFE_INTEGER).times(2), RangeError);
  assert.throws(() => Amount.of(0.5), RangeError);
  assert.throws(() => credit.left("a") < credit.used("a"), /only the runtime knows/);
});

test("a condition holds while its excess is at most zero", () => {
  const count = strikes.count("a");
  const excess = ({ excess }: Condition) => [excess.constant, ...excess.terms.map(({ times }) => times)];
  assert.deepEqual(excess(count.atMost(2)), [-2, 1]);
  assert.deepEqual(excess(count.lessThan(2)), [-1, 1]);
  assert.deepEqual(excess(count.atLeast(2)), [2, -1]);
  assert.deepEqual(excess(count.moreThan(2)), [3, -1]);
  assert.deepEqual(excess(count.atMost(credit.left("a"))), [0, 1, -1]);
});

test("a check waits, or refuses with other changes", () => {
  const condition = strikes.count("a").atMost(2);
  const amount = { constant: -2, terms: [{ times: 1, count: { name: "strikes", key: "a" } }] };
  declares(Rule.waitFor(condition), { check: { amount, onFailure: "WAIT" } });

  const required = Rule.require(condition);
  declares(required.otherwise(failures.add("b")).otherwise(credit.add("c", 5)), {
    check: {
      amount,
      onFailure: "REFUSE",
      otherwise: [
        { counter: "failures", key: "b", units: { constant: 1 } },
        { pool: "credit", key: "c", units: { constant: 5 } },
      ],
    },
  });
  // The original rule does not change.
  declares(required, { check: { amount, onFailure: "REFUSE" } });
});

test("rules take, estimate, add and count", () => {
  const three = { pool: "credit", key: "a", units: { constant: 3 } };
  declares(credit.take("a", 3), { take: three });
  declares(credit.estimate("a", 3), { take: { ...three, estimate: true } });
  declares(credit.take("a", 3).otherwise(strikes.add("a")), {
    take: { ...three, otherwise: [{ counter: "strikes", key: "a", units: { constant: 1 } }] },
  });
  declares(credit.add("a", 3), { add: three });
  declares(strikes.add("a", -1), { add: { counter: "strikes", key: "a", units: { constant: -1 } } });
  declares(failures.add("a").when("failed"), {
    add: { counter: "failures", key: "a", units: { constant: 1 }, when: "failed" },
  });

  assert.throws(() => credit.take("a", -1), /pool credit: units/);
  assert.throws(() => credit.take("a", 1.5), RangeError);
  assert.throws(() => credit.add("a", Amount.of(-1)), /pool credit: units/);
  assert.throws(() => strikes.add("a").when(""), /counter strikes: outcome cannot be empty/);
});

test("a rule names only the exact definitions that it can use", () => {
  const twin = counter("strikes");
  const rule = Rule.waitFor(strikes.count("a").minus(twin.count("a")).times(0).atMost(0));
  assert.throws(() => declareRule(rule, sources), /does not list counter strikes/);
  declareRule(rule, [strikes, twin]);

  const penalized = credit.take("a", stock.live("a", "units")).otherwise(failures.add("a"));
  declareRule(penalized, [credit, stock, failures]);
  assert.throws(() => declareRule(penalized, [stock, failures]), /does not list pool credit/);
  assert.throws(() => declareRule(penalized, [credit, failures]), /does not list view app\.stock/);
  assert.throws(() => declareRule(penalized, [credit, stock]), /does not list counter failures/);
});

test("the core normalizes and checks the rules", () => {
  const core = new Core();
  const artifact = build({ pools: [units, credit], counters: [strikes, failures] });
  const normalize = (...rules: readonly Rule[]) =>
    unpack(Rules, core.rules(artifact, { rules: rules.map((rule) => declareRule(rule, sources)) }));

  const count = strikes.count("a");
  assert.deepEqual(
    normalize(
      Rule.require(count.plus(count).minus(units.left("a")).atMost(2)).otherwise(strikes.add("a")),
      credit.take("a", stock.live("a", "units")),
      failures.add("carrier").when("failed"),
    ),
    // Decoding gives both sides the same representation of integers and enums.
    unpack(Rules, pack(Rules, {
      rules: [
        {
          check: {
            amount: {
              constant: -2,
              terms: [
                { times: 2, count: { name: "strikes", key: "a" } },
                { times: -1, left: { name: "units", key: "a" } },
              ],
            },
            onFailure: "REFUSE",
            otherwise: [{ counter: "strikes", key: "a", units: { constant: 1 } }],
          },
        },
        {
          take: {
            pool: "credit",
            key: "a",
            units: { terms: [{ times: 1, live: { view: "app.stock", key: "a", field: "units" } }] },
          },
        },
        { add: { counter: "failures", key: "carrier", units: { constant: 1 }, when: "failed" } },
      ],
    })),
  );
  normalize(credit.take("a", 0), credit.estimate("a", 3), credit.add("a", 1), Rule.waitFor(count.lessThan(1)));

  assert.throws(() => normalize(credit.take("", 1)), /key cannot be empty/);
  assert.throws(() => normalize(credit.take("a", count)), /cannot depend on a balance/);
  assert.throws(() => normalize(strikes.add("a").when("held")), /outcome such as failed/);
  // @ts-expect-error the field is not live
  assert.throws(() => normalize(credit.take("a", stock.live("a", "shelf"))), /unknown live field/);
  // @ts-expect-error the refusal is already the outcome
  const late = credit.take("a", 1).otherwise(strikes.add("a").when("failed"));
  assert.throws(() => normalize(late), /already names the outcome/);
});

test("settings contain only what is set", () => {
  assert.deepEqual(ruleSettings("action book"), {});
  // Zero keeps room at once, and an absent value never does.
  assert.deepEqual(ruleSettings("action book", { reserveAfterMs: 0 }), { reserveAfterMs: 0 });
  const settings = { wait: true, deferMs: 5, reserveAfterMs: 7 } as const;
  assert.deepEqual(ruleSettings("decision sell", settings), settings);
  assert.throws(() => ruleSettings("action book", { deferMs: -1 }), /action book: deferMs/);
});

test("definitions and rules are immutable", () => {
  const live: ("units" | "shelf")[] = ["units"];
  const copied = view("app.stock", { key: "sku", row: Stock, live });
  live.push("shelf");
  assert.deepEqual(copied.liveFields, ["units"]);

  const taken = credit.take("a", 1).otherwise(strikes.add("a"));
  const condition = strikes.count("a").atMost(1);
  const frozen = [
    stock,
    stock.liveFields,
    credit,
    credit.supply,
    strikes,
    taken,
    taken.units,
    taken.changes,
    condition,
    condition.excess.terms,
    Rule.require(condition),
    Rule.waitFor(condition),
    credit.add("a", 1),
    strikes.add("a"),
    strikes.add("a").when("done"),
  ];
  for (const value of frozen) assert.ok(Object.isFrozen(value));
});

type Equal<A, B> =
  (<T>() => T extends A ? 1 : 2) extends <T>() => T extends B ? 1 : 2 ? true : false;

/** Accepts only true, so `same<Equal<A, B>>(true)` compiles only if the types are equal. */
function same<T extends true>(value: T): T {
  return value;
}

/** What the compiler accepts and refuses. Compiling this is the test, and nothing runs it. */
export function types(): void {
  type Stock = { readonly sku: string; readonly units: number; readonly unit_price: number; readonly shelf: number };
  same<Equal<typeof stock, View<Stock, "app.stock", "units" | "unit_price">>>(true);
  const plain = view("app.plain", { key: "sku", row: Stock });
  same<Equal<typeof plain, View<Stock, "app.plain", never>>>(true);
  const mixed: readonly AnyView[] = [stock, plain];
  const rows: View<Stock> = stock;

  // @ts-expect-error the view has no live fields
  plain.live("a", "units");
  // @ts-expect-error the view has no live fields
  pool("p", { over: plain, limit: "units" });
  // @ts-expect-error a price is a live field
  pool("p", { over: stock, price: "shelf" });
  // @ts-expect-error a sampled pool has no window
  pool("p", { sampledBy: seatsLeft, windowMs: 1 });
  // @ts-expect-error the observable has to answer with an integer
  pool("p", { sampledBy: { ...seatsLeft, output: t.text } });

  // @ts-expect-error a check that waits never fails
  Rule.waitFor(strikes.count("a").atMost(1)).otherwise(strikes.add("a"));
  // @ts-expect-error a rule needs a condition and not an amount
  Rule.require(strikes.count("a"));
  // @ts-expect-error an estimate is a plain number
  credit.estimate("a", stock.live("a", "units"));
  // @ts-expect-error a counter adds a plain number
  strikes.add("a", stock.live("a", "units"));
  // @ts-expect-error a take cannot follow a refusal
  credit.take("a", 1).otherwise(credit.take("b", 1));
  // @ts-expect-error a count has one outcome
  strikes.add("a").when("done").when("failed");
  // @ts-expect-error only the runtime can compare an amount with a number
  void (strikes.count("a") > 1);

  // A policy can mix rules, or map keys to one kind of rule.
  const each: (keys: readonly string[]) => readonly Rule[] = (keys) => keys.map((key) => credit.take(key, 1));
  void [mixed, rows, each];
}
