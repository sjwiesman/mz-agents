// Tests of plans, expansion, rules and keys against the vectors that every host shares.
//
// They need the Wasm module, and no database or network. The compiled file has to be in
// sdk-typescript/build/test.
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { join, resolve } from "node:path";
import { test } from "node:test";
import { Core } from "../src/internal/core.js";
import { Plan, PlanRefused, asObject, isRawNumber, parse, stringify } from "../src/internal/plan.js";
import { Application, Function, Rules, pack, unpack } from "../src/internal/wire.js";

const REPOSITORY = resolve(import.meta.dirname, "../../..");
const core = new Core();

function fixture(path: string): Readonly<Record<string, unknown>> {
  return asObject(parse(readFileSync(join(REPOSITORY, path), "utf8")), path);
}

function list(value: unknown): readonly unknown[] {
  assert.ok(Array.isArray(value));
  return value;
}

function text(value: unknown): string {
  assert.ok(typeof value === "string");
  return value;
}

// Apply a function to each entry of every object. The result undefined drops the entry.
function mapEntries(value: unknown, entry: (name: string, item: unknown) => [string, unknown] | undefined): unknown {
  if (Array.isArray(value)) return value.map((item) => mapEntries(item, entry));
  if (typeof value !== "object" || value === null || isRawNumber(value)) return value;
  const entries = Object.entries(value).map(([name, item]) => entry(name, mapEntries(item, entry)));
  return Object.fromEntries(entries.filter((found) => found !== undefined));
}

// The fixtures leave out the empty fields of a record.
function plain(value: unknown): unknown {
  return mapEntries(value, (name, item) => (item === null ? undefined : [name, item]));
}

// The fixtures have the field names of the .proto files.
function camelCase(value: unknown): object {
  const renamed = mapEntries(value, (name, item) => [
    name.replace(/_([a-z])/g, (_match, letter: string) => letter.toUpperCase()),
    item,
  ]);
  return asObject(renamed, "a message");
}

function assertSame(actual: unknown, expected: unknown): void {
  assert.equal(core.canonicalize(stringify(actual)), core.canonicalize(stringify(expected)));
}

for (const [machine, name] of [["loop", "loops"], ["saga", "saga"], ["agent", "agent"]] as const) {
  for (const [title, steps] of Object.entries(fixture(`tests/conformance/${name}.json`))) {
    test(`${machine}: ${title}`, () => {
      let plan: Plan | undefined;
      for (const step of list(steps)) {
        const { gives = null, error, ...event } = asObject(step, "a step");
        const [entry, ...others] = Object.entries(event);
        assert.ok(entry && others.length === 0);
        const [kind, body] = entry;
        const advance = (current: Plan | undefined): Plan => {
          if (!current) return new Plan(core, machine, body, kind);
          current.send(kind, body);
          return current;
        };
        if (error !== undefined) {
          const [reason] = Object.values(asObject(error, "an error"));
          const current = plan;
          const before = current?.next;
          assert.throws(
            () => advance(current),
            (thrown) => thrown instanceof PlanRefused && thrown.message === reason,
          );
          assert.equal(current?.next, before);
          continue;
        }
        plan = advance(plan);
        assertSame(plain(plan.next), gives);
        // The agent's proposal acknowledgement is plain text, already checked above.
        if (gives !== null && typeof gives === "object") {
          assert.deepEqual([plan.kind], Object.keys(asObject(gives, "an action")));
          assertSame(plain(plan.fields), asObject(gives, "an action")[plan.kind]);
        }
      }
    });
  }
}

const REQUEST = {
  agent: "a",
  account: "t",
  instructions: "Be brief.",
  prompt: "Hello é",
  history: [],
  tools: [],
  output: { type: "number", maximum: parse("1.0") },
};

test("a model plan writes a request and reads the response", () => {
  const settings = { provider: "openai", model: "m-1", effort: null, max_tokens: 100 };
  const plan = new Plan(core, "model", settings);
  assert.deepEqual(plan.next, { ready: { version: "openai-1/m-1/None/100" } });

  plan.send("request", { request: REQUEST });
  assert.equal(plan.kind, "send");
  const body = asObject(plan.fields.body, "the body");
  assert.deepEqual(body.input, [{ role: "user", content: "Hello é" }]);
  assert.match(stringify(body), /"maximum":1\.0[,}]/);

  const answer = '{"whole":1.0,"long":9007199254740993,"half":0.5}';
  const output = [{ type: "message", content: [{ type: "output_text", text: answer }] }];
  const response = { status: "completed", incomplete_details: null, output, usage: { total_tokens: 12 } };
  for (const given of [response, JSON.stringify(response)]) {
    plan.send("response", { body: given });
    assert.equal(plan.kind, "reply");
    assert.equal(plan.fields.usage, 12);
    const reply = asObject(plan.fields.reply, "the reply");
    assertSame(reply.output, parse(answer));
    assert.deepEqual(asObject(reply.output, "the output").long, 9007199254740993n);
  }

  assert.deepEqual(plan.send("status", { code: 429 }), { retry: {} });
  assert.throws(() => plan.send("status", { code: 200 }), PlanRefused);
  assert.deepEqual(plan.next, { retry: {} });
  assert.throws(() => new Plan(core, "model", { ...settings, max_tokens: 0 }), PlanRefused);
  assert.throws(() => new Plan(core, "other", {}), PlanRefused);
});

test("a plan can start with another event", () => {
  const plan = new Plan(core, "model", { request: REQUEST, max_tokens: 10 }, "bound");
  assert.equal(plan.kind, "bound");
  assert.equal(typeof plan.fields.units, "number");
});

test("an event that asks for nothing has no kind", () => {
  const plan = new Plan(core, "agent", {});
  assert.equal(plan.next, null);
  assert.throws(() => plan.kind, TypeError);
  assert.throws(() => plan.fields, TypeError);
});

test("JSON keeps every number", () => {
  for (const same of [
    "3", "-3", "0", "9007199254740991", "9007199254740993", "-9223372036854775808",
    "0.5", "1e-7", "1.0", "-0.0", "1e0", "1e20", "1.00000000000000001",
    '{"a":[1,1.0,null,true,"1.0"],"__proto__":{"b":2.0}}',
  ]) {
    assert.equal(stringify(parse(same)), same);
  }
  assert.equal(parse("3"), 3);
  assert.equal(parse("0.5"), 0.5);
  assert.equal(parse("9007199254740993"), 9007199254740993n);
  const whole = parse("1.0");
  assert.ok(isRawNumber(whole));
  assert.equal(whole.rawJSON, "1.0");
  assert.throws(() => asObject(whole, "the number"), /the number is not an object/);

  assert.equal(stringify({ absent: undefined, present: null }), '{"present":null}');
  for (const number of [2 ** 53, 1e21, -0, NaN, Infinity]) {
    assert.throws(() => stringify({ nested: [number] }), RangeError);
  }
  assert.throws(() => stringify(undefined), TypeError);
});

test("canonicalize sorts keys and keeps the kind of a number", () => {
  assert.equal(core.canonicalize('{"b": 1e0, "a": 9007199254740993}'), '{"a":9007199254740993,"b":1.0}');
  assert.throws(() => core.canonicalize('{"a":1,"a":2}'), /invalid value/);
});

test("rules get the encoding of the other hosts", () => {
  const vectors = fixture("tests/contracts/vectors.json");
  const hex = asObject(vectors.rules, "the encoded rules");
  const artifact = Buffer.from(text(asObject(vectors.application, "the application").bytes), "hex");
  const { valid, invalid } = fixture("tests/contracts/rules.json");
  for (const [name, rules] of Object.entries(asObject(valid, "valid rules"))) {
    assert.equal(Buffer.from(core.rules(artifact, camelCase(rules))).toString("hex"), hex[name], name);
  }

  // The core repairs a value that is mentioned twice or multiplied by zero. It refuses the others.
  const repaired = new Set<unknown>();
  for (const item of list(invalid)) {
    const { error, rule } = asObject(item, "a case");
    try {
      core.rules(artifact, camelCase({ rules: [rule] }));
      repaired.add(error);
    } catch (thrown) {
      assert.match(String(thrown), /invalid rules: /);
    }
  }
  assert.deepEqual([...repaired], ["too often or not at all", "each value once"]);

  const used = { name: "stock", key: "a" };
  const check = (constant: number, ...times: number[]) => ({
    rules: [{ check: { onFailure: "WAIT", amount: { constant, terms: times.map((n) => ({ times: n, used })) } } }],
  });
  assert.deepEqual(
    unpack(Rules, core.rules(artifact, check(0, 1, 2, 0))),
    unpack(Rules, pack(Rules, check(0, 3))),
  );
});

test("identify derives the keys of the other hosts", () => {
  const { schemas, valid, empty, invalid } = fixture("tests/contracts/identities.json");
  const identify = (item: unknown, target?: string) => {
    const { schema, fields, target: given } = asObject(item, "a case");
    const structure = camelCase(asObject(schemas, "the schemas")[text(schema)]);
    return core.identify(target ?? text(given), structure, { fields: list(fields) });
  };
  for (const item of list(valid)) assert.equal(identify(item), asObject(item, "a case").key);
  for (const item of list(empty)) assert.throws(() => identify(item), /invalid value/);
  for (const item of list(invalid)) assert.throws(() => identify(item, "null"), /invalid value/);
});

const TEXT = { root: { text: {} } };
const INTEGER = { root: { integer: {} } };
const ORDER = { root: { record: { fields: [{ name: "id", type: { text: {} } }] } } };
const NOTE = { root: { record: { fields: [{ name: "note", type: { text: {} } }] } } };
const NO_ARGUMENTS = '{"type":"object","properties":{},"additionalProperties":false}';
const GRANTS = { views: ["app.orders"], maintain: ["reserve"] };
const DECLARATIONS = {
  version: 1,
  build: "generated",
  views: [{ name: "app.orders", keyColumn: "id", row: ORDER }],
  actions: [
    { name: "charge", target: TEXT, identity: {}, provider: { receipt: TEXT, timeoutMs: 10_000, compensate: true } },
    { name: "reserve", target: TEXT, identity: {}, allocation: { rules: { reserveAfterMs: 0 } } },
  ],
};
// The application of tests/conformance/test_registration.py.
const EXPANSION = {
  application: DECLARATIONS,
  models: [{ name: "model", version: "scripted" }],
  loops: [{ name: "climb", state: INTEGER, inputs: TEXT, grants: GRANTS }],
  sagas: [{ name: "sell", over: "app.orders", value: TEXT, actions: ["charge", "reserve"] }],
  agents: [
    {
      name: "buyer",
      over: "app.orders",
      model: "model",
      instructions: "Hold the order, then suggest a charge.",
      output: NOTE,
      outputJsonSchema: '{"type":"object","properties":{"note":{"type":"string"}},"required":["note"]}',
      tools: [
        // An empty name is the default, and the core refuses it unless the encoding leaves it out.
        { name: "hold", description: "Hold.", parametersJsonSchema: NO_ARGUMENTS, grants: GRANTS, proposes: "" },
        { name: "suggest", description: "Suggest.", parametersJsonSchema: NO_ARGUMENTS, proposes: "charge" },
      ],
      maintain: ["reserve"],
    },
  ],
};

test("expand writes the functions, actions and observables of the other hosts", () => {
  const { artifact, fingerprint } = core.expand(EXPANSION);
  assert.match(fingerprint, /^[0-9a-f]{64}$/);
  const found = unpack(Application, artifact);
  const expected = fixture("tests/conformance/generated.json");

  const lists = ["views", "outputs", "calls", "observes", "maintain", "commit"] as const;
  const functions = list(expected.functions).map((item) => {
    const wanted = asObject(item, "a function");
    return [wanted.name, ...lists.map((name) => wanted[name] ?? [])];
  });
  assert.deepEqual(
    found.functions.map((declared) => [declared.name, ...lists.map((name) => declared[name])]),
    functions,
  );
  const names = (items: unknown) => list(items).map((item) => asObject(item, "a declaration").name);
  assert.deepEqual(names(found.actions), names(expected.actions));
  assert.deepEqual(
    found.observables.map(({ name, version, timeoutMs }) => ({ name, version, timeout_ms: timeoutMs })),
    expected.observables,
  );

  // A worker can open the result like any other artifact.
  const session = core.open(artifact);
  assert.equal(session.first.transfer, "idle");
  session.close();
});

test("expand reports mistakes and leaves other declarations alone", () => {
  const twice = { ...EXPANSION, loops: [...EXPANSION.loops, ...EXPANSION.loops] };
  assert.throws(() => core.expand(twice), /invalid declarations: duplicate functions: climb/);
  assert.deepEqual(core.expand({ application: DECLARATIONS }), core.build(DECLARATIONS));
});

test("a tool function has the grants that the host names", () => {
  const tool = unpack(Function, pack(Function, { name: "hold", settings: "", ...GRANTS }));
  assert.equal(tool.name, "hold");
  assert.deepEqual(tool.views, ["app.orders"]);
  assert.deepEqual(tool.maintain, ["reserve"]);
  assert.deepEqual(tool.commit, []);
});
