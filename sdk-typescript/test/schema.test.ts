// Tests of the portable types, their JSON and what a model reads about them. They need the Wasm module.
//
// The model schemas are those that ModelSchemaTest.java expects, because hosts have to agree on them.
import assert from "node:assert/strict";
import { test } from "node:test";
import { ANY_JSON, read, write } from "../src/internal/codec.js";
import { Core } from "../src/internal/core.js";
import { applyDefaults, modelSchema } from "../src/model-schema.js";
import {
  Float,
  type Infer,
  type JsonValue,
  type Type,
  argumentsSchema,
  fromArguments,
  schemaOf,
  t,
  toArguments,
  tupleSchema,
} from "../src/schema.js";

const core = new Core();
const encode = <T>(type: Type<T>, value: NoInfer<T>) => write(core, value, schemaOf(type));
const decode = (type: Type<unknown>, json: string) => read(core, json, schemaOf(type));

/** Check one value in both directions. */
function both<T>(type: Type<T>, value: NoInfer<T>, json: string): void {
  assert.equal(encode(type, value), json);
  assert.deepEqual(decode(type, json), value);
}

type Equal<A, B> = (<X>() => X extends A ? 1 : 2) extends <X>() => X extends B ? 1 : 2 ? true : false;
const typed = <_Check extends true>() => {};

interface Tree {
  readonly name: string;
  readonly children: readonly Tree[];
}
const Tree = t.recursive<Tree>("Tree", (self) => t.record({ name: t.text, children: t.list(self) }));

const Card = t.record(
  { kind: t.literal("card"), tries: t.annotate(t.integer, { default: 1 }) },
  { name: "Card" },
);
const Transfer = t.record(
  { kind: t.literal("transfer"), tries: t.annotate(t.integer, { default: 2 }) },
  { name: "Transfer" },
);

test("types follow from the declaration", () => {
  const Order = t.record({
    id: t.text,
    units: t.bigint,
    note: t.optional(t.text),
    state: t.literal("open", "paid"),
    point: t.tuple(t.number, t.boolean),
    tags: t.list(t.enum("Tag", ["a", "b"])),
    counts: t.map(t.integer),
    payment: t.union(Card, t.null),
  });
  typed<
    Equal<
      Infer<typeof Order>,
      {
        readonly id: string;
        readonly units: bigint;
        readonly note: string | null;
        readonly state: "open" | "paid";
        readonly point: readonly [number, boolean];
        readonly tags: readonly ("a" | "b")[];
        readonly counts: Readonly<Record<string, number>>;
        readonly payment: { readonly kind: "card"; readonly tries: number } | null;
      }
    >
  >();
  typed<Equal<Infer<typeof Tree>, Tree>>();
  typed<Equal<Infer<typeof t.json>, JsonValue>>();

  // Only the compiler looks at these.
  const invalid = () => {
    // @ts-expect-error A default has the type of its field.
    t.annotate(t.integer, { default: "ten" });
    // @ts-expect-error A union has at least two options.
    t.union(t.text);
    // @ts-expect-error The keys of a map are text.
    t.map(t.text, { key: t.integer });
    // @ts-expect-error The body has to describe the named type.
    t.recursive<Tree>("Tree", () => t.record({ name: t.integer }));
    // @ts-expect-error A row is a record.
    const row: Type<unknown, "record"> = t.list(t.text);
    return row;
  };
  assert.equal(typeof invalid, "function");
});

test("a schema has the fields of the contract", () => {
  assert.deepEqual(schemaOf(t.record({ id: t.text })), { root: { record: { fields: [{ name: "id", type: { text: {} } }] } } });
  assert.equal(schemaOf(Tree), schemaOf(Tree));
  assert.deepEqual(schemaOf(t.integerOf({ min: -5, max: 2n ** 63n - 1n })), { root: { integer: { minimum: "-5" } } });
  assert.deepEqual(schemaOf(t.textOf({ min: 0, max: 0 })), { root: { text: { maxLength: 0 } } });
  assert.deepEqual(schemaOf(t.list(Tree)), {
    root: { list: { item: { ref: "Tree" } } },
    definitions: [
      {
        name: "Tree",
        type: {
          record: {
            fields: [
              { name: "name", type: { text: {} } },
              { name: "children", type: { list: { item: { ref: "Tree" } } } },
            ],
          },
        },
      },
    ],
  });
  // Nothing that only a model reads is part of the schema.
  const described = t.record(
    { id: t.annotate(t.text, { title: "ID", description: "The id", default: "x", schema: { pattern: "x" } }) },
    { name: "Described", title: true, description: "An order" },
  );
  assert.deepEqual(schemaOf(described), schemaOf(t.record({ id: t.text })));
});

test("integers keep all 64 bits", () => {
  both(t.integer, Number.MAX_SAFE_INTEGER, "9007199254740991");
  both(t.bigint, 9007199254740993n, "9007199254740993");
  both(t.bigint, 1n, "1");
  both(t.literal(1n, 9007199254740993n), 9007199254740993n, "9007199254740993");
  assert.throws(() => decode(t.integer, "9007199254740993"), /Use t\.bigint/);
  assert.throws(() => encode(t.bigint, 2n ** 63n), /64 bits/);
  assert.throws(() => decode(t.bigint, "9223372036854775808"), /64 bits/);
  for (const value of [2 ** 53, 0.5, -0, NaN]) assert.throws(() => encode(t.integer, value), RangeError);
  for (const json of ["1.0", "1e0", '"1"', "null"]) assert.throws(() => decode(t.integer, json), TypeError);

  both(t.integerOf({ min: 1, max: 9 }), 9, "9");
  assert.throws(() => encode(t.integerOf({ min: 1 }), 0), /not a valid integer/);
  assert.throws(() => decode(t.bigintOf({ max: 9 }), "10"), /not a valid integer/);
  assert.throws(() => t.integerOf({ min: 0.5 }), RangeError);
  assert.throws(() => t.integerOf({ max: 2n ** 63n }), RangeError);
});

test("numbers stay floats and are never rounded", () => {
  both(t.number, 1, "1.0");
  both(t.number, -0, "-0.0");
  both(t.number, 0.1, "0.1");
  both(t.number, 1e-5, "1e-05");
  both(t.number, 1e16, "1e+16");
  both(t.number, 5e-324, "5e-324");
  both(t.number, Number.MAX_VALUE, "1.7976931348623157e+308");
  // Materialize writes a whole float without a point.
  assert.equal(decode(t.number, "1"), 1);
  assert.equal(decode(t.number, "1.50"), 1.5);
  assert.equal(decode(t.number, "0.10000000000000001"), 0.1);
  for (const json of ["9007199254740993", "0.10000000000000001111", "1e400", "1e-400"]) {
    assert.throws(() => decode(t.number, json), RangeError);
  }
  for (const value of [NaN, Infinity]) assert.throws(() => encode(t.number, value), RangeError);
  both(t.numberLiteral(1, 0.00001), 0.00001, "1e-05");
  assert.equal(decode(t.numberLiteral(1), "1"), 1);
});

test("decimals keep every digit", () => {
  both(t.decimal, "1.00", '"1.00"');
  const read = (json: string) => decode(t.decimal, json);
  assert.equal(read("1.50"), "1.50");
  assert.equal(read("123456789012345678901234567890.10"), "123456789012345678901234567890.10");
  assert.equal(read("-1.5e-3"), "-0.0015");
  assert.equal(read("1.5e3"), "1500");
  assert.equal(read("-0.00"), "0.00");
  assert.throws(() => read("1e999999999"), RangeError);
  for (const text of ["1e3", "-0", "01", ".5", ""]) assert.throws(() => encode(t.decimal, text), /not a valid scalar/);
});

test("timestamps are read with any offset and written in UTC", () => {
  both(t.timestamp, "2026-12-24T09:30:00Z", '"2026-12-24T09:30:00Z"');
  const read = (text: string) => decode(t.timestamp, JSON.stringify(text));
  assert.equal(read("2026-12-24 09:30:00+00"), "2026-12-24T09:30:00Z");
  assert.equal(read("2026-12-24 23:30:00.5-01:30"), "2026-12-25T01:00:00.500000Z");
  assert.equal(read("2026-12-24T09:30:00.000000Z"), "2026-12-24T09:30:00Z");
  assert.equal(read("0001-01-01T00:00:00Z"), "0001-01-01T00:00:00Z");
  for (const text of [
    "2026-02-30T00:00:00Z",
    "2026-12-24T24:00:00Z",
    "2026-12-24T09:30:00",
    "2026-12-24T09:30:00.0000001Z",
    "0001-01-01T00:00:00+01:00",
    "9999-12-31T23:59:59-01:00",
  ]) {
    assert.throws(() => read(text), text);
  }
  // Written text has to be canonical already.
  assert.throws(() => encode(t.timestamp, "2026-12-24 09:30:00+00"), /not a valid scalar/);
});

test("any JSON keeps integers and floats apart", () => {
  const json = '{"a":1,"b":1.0,"c":9007199254740993,"d":[null,true,"x",0.5],"e":1e+300,"f":-0.0}';
  const value = decode(t.json, json);
  assert.deepEqual(value, {
    a: 1,
    b: new Float(1),
    c: 9007199254740993n,
    d: [null, true, "x", 0.5],
    e: new Float(1e300),
    f: new Float(-0),
  });
  assert.equal(write(core, value, ANY_JSON), json);
  assert.equal(JSON.stringify({ b: new Float(1) }), '{"b":1.0}');
  for (const number of [1e300, -0]) assert.throws(() => encode(t.json, number), RangeError);
  for (const other of [undefined, [undefined], { a: undefined }, new Map([["a", 1]]), new Date(0), () => 1]) {
    assert.throws(() => write(core, other, ANY_JSON), TypeError);
  }
  // A name that JavaScript treats specially is an ordinary field.
  assert.equal(write(core, decode(t.json, '{"__proto__":{"a":1}}'), ANY_JSON), '{"__proto__":{"a":1}}');
});

test("invalid JSON is refused without quoting it", () => {
  for (const json of ['{"secret":1,"secret":2}', '{"secret":01}', '{"secret":1.}', '{"secret"', '"secret', "", "1 2"]) {
    assert.throws(
      () => decode(t.json, json),
      (error) => error instanceof Error && !error.message.includes("secret"),
    );
  }
  assert.throws(() => decode(t.text, '"\\ud800"'));
  assert.throws(() => encode(t.text, "\ud800"));
  assert.throws(() => decode(t.json, "[".repeat(200) + "]".repeat(200)));
});

test("text, lists and maps have limits", () => {
  // The length of text counts code points.
  both(t.textOf({ min: 1, max: 2 }), "😀😀", '"😀😀"');
  assert.throws(() => encode(t.textOf({ max: 2 }), "abc"), /not a valid text/);
  both(t.list(t.number, { max: 2 }), [1, 2], "[1.0,2.0]");
  assert.throws(() => decode(t.list(t.integer, { max: 1 }), "[1,2]"), /not a valid list/);
  assert.throws(() => encode(t.list(t.integer), new Array<number>(1)), TypeError);
  const flags = t.map(t.boolean, { key: t.textOf({ max: 2 }), min: 1 });
  both(flags, { b: true, a: false }, '{"a":false,"b":true}');
  assert.throws(() => encode(flags, {}), /not a valid map/);
  assert.throws(() => encode(flags, { long: true }), /not a valid text/);
  for (const length of [{ min: -1 }, { max: 0.5 }, { max: 2 ** 32 }]) assert.throws(() => t.textOf(length), RangeError);
});

test("a record has exactly its fields", () => {
  const Row = t.record({ id: t.text, note: t.optional(t.text) });
  both(Row, { id: "A", note: null }, '{"id":"A","note":null}');
  // A row can have more columns. A missing field is not null.
  assert.deepEqual(decode(Row, '{"extra":1e999,"id":"A","note":"x"}'), { id: "A", note: "x" });
  assert.throws(() => decode(Row, '{"id":"A"}'), /value\.note: this field is missing/);
  const extra = { id: "A", note: null, extra: 1 };
  assert.throws(() => encode(Row, extra), /value\.extra: there is no such field/);
  assert.throws(() => write(core, { id: "A", note: undefined }, schemaOf(Row)), /value\.note: this field is missing/);
  both(t.tuple(t.text, t.number), ["a", 1], '["a",1.0]');
  assert.throws(() => decode(t.tuple(t.text), '["a","b"]'), TypeError);
});

test("a union follows from the JSON", () => {
  const Payment = t.union(Card, Transfer, t.text, t.list(t.number));
  both(Payment, { kind: "transfer", tries: 1 }, '{"kind":"transfer","tries":1}');
  both(Payment, "cash", '"cash"');
  both(Payment, [1], "[1.0]");
  assert.throws(() => decode(Payment, '{"kind":"other","tries":1}'), TypeError);
  assert.equal(decode(t.optional(t.decimal), "1.50"), "1.50");
  both(t.optional(t.json), null, "null");

  assert.throws(() => t.union(t.integer, t.number), /cannot tell/);
  assert.throws(() => t.union(t.text, t.decimal), /cannot tell/);
  assert.throws(() => t.union(t.record({ a: t.text }), t.record({ a: t.timestamp })), /cannot tell/);
  assert.throws(() => t.union(t.literal(1), t.numberLiteral(1)), /cannot tell/);
  assert.throws(() => t.optional(t.optional(t.text)), /cannot tell/);
  t.union(t.record({ a: t.text }), t.record({ b: t.text }));

  both(t.literal("b", "a"), "a", '"a"');
  assert.throws(() => decode(t.literal("a"), '"c"'), TypeError);
  assert.throws(() => t.literal<string | number>("a", 1), TypeError);
});

test("a type can contain itself", () => {
  both(Tree, { name: "a", children: [{ name: "b", children: [] }] }, '{"children":[{"children":[],"name":"b"}],"name":"a"}');
  assert.throws(() => decode(Tree, '{"children":[{"name":"b"}],"name":"a"}'), /value\.children\[0\]\.children/);

  type Expression = number | { readonly sum: readonly Expression[] };
  const Expression = t.recursive<Expression>("Expression", (self) => t.union(t.integer, t.record({ sum: t.list(self) })));
  both(Expression, { sum: [1, { sum: [] }] }, '{"sum":[1,{"sum":[]}]}');

  // The inner type refers to the outer one, which has no body until its own callback returns.
  interface Ping {
    readonly pong: { readonly ping: Ping | null };
  }
  const Ping = t.recursive<Ping>("Ping", (ping) => t.record({ pong: t.record({ ping: t.optional(ping) }) }));
  both(Ping, { pong: { ping: null } }, '{"pong":{"ping":null}}');

  assert.throws(() => t.recursive<string>("Self", (self) => t.union(self, t.text)), /option of itself/);
  const other = t.recursive<Tree>("Tree", (self) => t.record({ name: t.text, children: t.list(self) }));
  assert.throws(() => schemaOf(t.tuple(Tree, other)), /two recursive types are named Tree/);
});

test("arguments have names in the code and positions on the wire", () => {
  const Route = t.arguments({ to: t.text, boxes: t.integer, from: t.text });
  const route: Infer<typeof Route> = { to: "B", boxes: 3, from: "A" };
  const schema = argumentsSchema(Route);
  assert.deepEqual(schema, tupleSchema([t.text, t.integer, t.text]));
  const json = write(core, toArguments(Route, route), schema);
  assert.equal(json, '["B",3,"A"]');
  const items = read(core, json, schema);
  assert.ok(Array.isArray(items));
  assert.deepEqual(fromArguments(Route, items), route);
  assert.throws(() => toArguments(Route, { to: "B" }), /arguments\.boxes: this field is missing/);
  assert.throws(() => toArguments(Route, { ...route, extra: 1 }), /arguments\.extra: there is no such field/);
  assert.throws(() => fromArguments(Route, []), TypeError);

  // Any other input is one argument, even if it is a record.
  assert.deepEqual(argumentsSchema(Tree), tupleSchema([Tree]));
  assert.deepEqual(fromArguments(t.text, toArguments(t.text, "a")), "a");
  assert.deepEqual(toArguments(t.arguments({}), {}), []);

  assert.throws(() => schemaOf(Route), /not a value/);
  assert.throws(() => t.list(Route), /not a value/);
  assert.throws(() => t.arguments({ 1: t.text }), TypeError);
});

const LINE =
  '{"additionalProperties":false,"description":"One line.","properties":{"sku_code":{"type":"string"},' +
  '"units":{"default":1,"maximum":9,"minimum":1,"type":"integer"}},"required":["sku_code"],"type":"object"}';
const Line = t.record(
  { sku_code: t.text, units: t.annotate(t.integerOf({ min: 1, max: 9 }), { default: 1 }) },
  { name: "Line", description: "One line." },
);

/** The schema of one field, as canonical text. */
function property(schema: string, name: string): string {
  const { properties } = JSON.parse(schema) as { properties: Record<string, unknown> };
  return core.validate(JSON.stringify(properties[name]), ANY_JSON);
}

test("a model schema has the form of each type", () => {
  const output = (type: Type<unknown>) => modelSchema(type, "output");
  assert.equal(output(t.text), '{"type":"string"}');
  assert.equal(output(t.bigint), '{"type":"integer"}');
  assert.equal(output(t.integerOf({ min: -(2 ** 31), max: 2 ** 31 - 1 })), '{"maximum":2147483647,"minimum":-2147483648,"type":"integer"}');
  assert.equal(output(t.number), '{"type":"number"}');
  assert.equal(output(t.boolean), '{"type":"boolean"}');
  assert.equal(output(t.decimal), '{"anyOf":[{"type":"number"},{"type":"string"}]}');
  assert.equal(output(t.timestamp), '{"format":"date-time","type":"string"}');
  assert.equal(output(t.null), '{"type":"null"}');
  assert.equal(output(t.json), "{}");
  assert.equal(output(t.list(t.json)), '{"items":{},"type":"array"}');
  assert.equal(output(t.literal("b", "a")), '{"enum":["b","a"],"type":"string"}');
  assert.equal(output(t.numberLiteral(1)), '{"const":1.0,"type":"number"}');
  assert.equal(
    output(t.map(t.boolean, { key: t.textOf({ max: 2 }), min: 1 })),
    '{"additionalProperties":{"type":"boolean"},"minProperties":1,"propertyNames":{"maxLength":2},"type":"object"}',
  );
  assert.equal(
    output(t.tuple(t.number, t.number)),
    '{"maxItems":2,"minItems":2,"prefixItems":[{"type":"number"},{"type":"number"}],"type":"array"}',
  );
  assert.equal(
    output(t.optional(t.decimal)),
    '{"anyOf":[{"type":"number"},{"type":"string"},{"type":"null"}]}',
  );
});

test("a model schema has no derived titles unless a type asks for them", () => {
  const Box = t.record({ line: Line, id: t.text }, { name: "Box" });
  const expected =
    `{"$defs":{"Line":${LINE}},"additionalProperties":false,"properties":` +
    '{"id":{"type":"string"},"line":{"$ref":"#/$defs/Line"}},"required":["id","line"],"type":"object"}';
  assert.equal(modelSchema(Box, "output"), expected);
  assert.equal(modelSchema(Box, "parameters"), expected);
  assert.equal(
    modelSchema(t.record({}), "parameters"),
    '{"additionalProperties":false,"properties":{},"required":[],"type":"object"}',
  );
  assert.equal(
    modelSchema(t.record({}, { name: "Nothing", title: true }), "parameters"),
    '{"additionalProperties":false,"properties":{},"type":"object"}',
  );
  assert.throws(() => modelSchema(t.text, "parameters"), /are a record/);
});

test("a titled model schema has the form of pydantic", () => {
  const Order = t.record(
    {
      order_id: t.annotate(t.text, { description: "The id" }),
      speed: t.enum("Speed", ["slow", "fast"]),
      line: t.annotate(Line, { description: "What to send" }),
      extra: t.optional(Line),
      note: t.annotate(t.optional(t.text), { default: null }),
      price: t.decimal,
      kind: t.literal("only"),
      more: t.map(t.json),
      lines: t.annotate(t.list(Line, { max: 2 }), { default: [] }),
      fooBar2x: t.annotate(t.number, { title: "Weight in kg", schema: { multipleOf: 0.5 } }),
      other_2nd: t.text,
    },
    { name: "Order", title: true },
  );
  const schema = modelSchema(Order, "output");
  const { $defs, required, title } = JSON.parse(schema) as Record<string, unknown>;
  assert.equal(title, "Order");
  assert.deepEqual(required, ["order_id", "speed", "line", "extra", "price", "kind", "more", "fooBar2x", "other_2nd"]);
  assert.deepEqual($defs, {
    Line: {
      description: "One line.",
      properties: {
        sku_code: { title: "Sku Code", type: "string" },
        units: { default: 1, maximum: 9, minimum: 1, title: "Units", type: "integer" },
      },
      required: ["sku_code"],
      title: "Line",
      type: "object",
    },
    Speed: { enum: ["slow", "fast"], title: "Speed", type: "string" },
  });
  const expected = {
    order_id: '{"description":"The id","title":"Order Id","type":"string"}',
    speed: '{"$ref":"#/$defs/Speed"}',
    line: '{"$ref":"#/$defs/Line","description":"What to send"}',
    extra: '{"anyOf":[{"$ref":"#/$defs/Line"},{"type":"null"}]}',
    note: '{"anyOf":[{"type":"string"},{"type":"null"}],"default":null,"title":"Note"}',
    price: '{"anyOf":[{"type":"number"},{"type":"string"}],"title":"Price"}',
    kind: '{"const":"only","title":"Kind","type":"string"}',
    more: '{"additionalProperties":true,"title":"More","type":"object"}',
    lines: '{"default":[],"items":{"$ref":"#/$defs/Line"},"maxItems":2,"title":"Lines","type":"array"}',
    fooBar2x: '{"multipleOf":0.5,"title":"Weight in kg","type":"number"}',
    other_2nd: '{"title":"Other 2Nd","type":"string"}',
  };
  for (const [name, text] of Object.entries(expected)) assert.equal(property(schema, name), text);

  const parameters = JSON.parse(modelSchema(Order, "parameters")) as Record<string, unknown>;
  assert.equal("title" in parameters, false);
  assert.equal(parameters["additionalProperties"], false);
});

test("a recursive model schema refers to its definition", () => {
  const Titled = t.recursive<Tree>("Tree", (self) =>
    t.record({ name: t.text, children: t.annotate(t.list(self), { default: [] }) }, { title: true, name: "Tree" }),
  );
  const body =
    '"properties":{"children":{"default":[],"items":{"$ref":"#/$defs/Tree"},"title":"Children","type":"array"},' +
    '"name":{"title":"Name","type":"string"}},"required":["name"],';
  const definitions = `{"$defs":{"Tree":{${body}"title":"Tree","type":"object"}},`;
  assert.equal(modelSchema(Titled, "output"), `${definitions}"$ref":"#/$defs/Tree"}`);
  assert.equal(modelSchema(Titled, "parameters"), `${definitions}"additionalProperties":false,${body}"type":"object"}`);
  assert.deepEqual(applyDefaults(Titled, { name: "a", children: [{ name: "b" }] }), {
    name: "a",
    children: [{ name: "b", children: [] }],
  });
});

test("a missing field gets its default at every level", () => {
  const Bill = t.record({ payment: t.union(Card, Transfer), tip: t.optional(t.decimal), lines: t.map(Line), at: t.timestamp });
  const complete = (type: Type<unknown>, json: string) =>
    write(core, applyDefaults(type, read(core, json, ANY_JSON)), ANY_JSON);
  assert.equal(
    complete(
      Bill,
      '{"at":"2026-12-24T10:30:00+01:00","lines":{"a":{"sku_code":"A"}},"payment":{"kind":"transfer"},"tip":1.5}',
    ),
    '{"at":"2026-12-24T09:30:00Z","lines":{"a":{"sku_code":"A","units":1}},' +
      '"payment":{"kind":"transfer","tries":2},"tip":"1.5"}',
  );
  const Search = t.record({
    place: t.text,
    weight: t.annotate(t.number, { default: 2 }),
    tags: t.annotate(t.list(t.text), { default: [] }),
  });
  assert.equal(complete(Search, '{"place":"Rome"}'), '{"place":"Rome","tags":[],"weight":2.0}');
  assert.equal(complete(Search, '{"place":"Rome","tags":[],"weight":10}'), '{"place":"Rome","tags":[],"weight":10.0}');
  assert.equal(property(modelSchema(Search, "output"), "weight").includes('"default":2'), true);
  // What does not fit stays for the check, which tells the model.
  assert.equal(complete(Search, "[1]"), "[1]");
  assert.equal(complete(Search, '{"place":3,"tags":null,"weight":"x"}'), '{"place":3,"tags":null,"weight":"x"}');
  // Every call returns a new default.
  assert.notEqual(applyDefaults(Search, {}), applyDefaults(Search, {}));
});

test("a default and a name have to fit", () => {
  const OutOfRange = t.record({ limit: t.annotate(t.integerOf({ max: 9 }), { default: 10 }) });
  assert.throws(() => modelSchema(OutOfRange, "parameters"), /limit: the default does not fit/);
  assert.throws(() => modelSchema(t.list(t.annotate(t.text, { default: "a" })), "output"), /only for a field/);
  const twice = t.record({ a: t.record({}, { name: "Same" }), b: t.record({}, { name: "Same" }) });
  assert.throws(() => modelSchema(twice, "output"), /two types are named Same/);
  assert.throws(() => t.annotate(t.text, { schema: { $ref: "x" } }), /cannot set \$ref/);
  assert.throws(() => t.annotate(t.text, { schema: { anyOf: [1] } }), /not a list of objects/);
  assert.throws(() => t.record({}, { title: true }), /needs a name/);
});
