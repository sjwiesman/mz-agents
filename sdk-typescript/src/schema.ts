// The portable types of rows, arguments, targets, receipts and results.
//
// A type exists twice. TypeScript checks the code of the application against `T`, and the Rust core
// checks each value against the schema, which `schemaOf` returns to the rest of the SDK. What a type
// says only to a model stays in its details and never reaches the schema.
import { Float, type JsonValue, asBigint, canonicalJson, checkUnions, literalScalar, membersOf } from "./internal/codec.js";

export { Float, type JsonValue } from "./internal/codec.js";

interface Sizes {
  readonly minLength?: number;
  readonly maxLength?: number;
}

/** The fields of `mz_workflows_contracts.Type`. */
export type TypeNode =
  | { readonly text: Sizes }
  | { readonly integer: { readonly minimum?: string; readonly maximum?: string } }
  | { readonly scalar: "JSON" | "NULL" | "BOOLEAN" | "NUMBER" | "DECIMAL" | "TIMESTAMP" }
  | { readonly literal: { readonly values: readonly string[] } }
  | { readonly list: Sizes & { readonly item: TypeNode } }
  | { readonly tuple: { readonly items: readonly TypeNode[] } }
  | { readonly map: Sizes & { readonly key: TypeNode; readonly value: TypeNode } }
  | { readonly record: { readonly fields: readonly { readonly name: string; readonly type: TypeNode }[] } }
  | { readonly union: { readonly options: readonly TypeNode[] } }
  | { readonly ref: string };

/** The fields of `mz_workflows_contracts.Schema`. Only recursive types have definitions. */
export interface Schema {
  readonly root: TypeNode;
  readonly definitions?: readonly { readonly name: string; readonly type: TypeNode }[];
}

/** What a model reads about a value, and what it can leave out. The artifact has none of this. */
export interface Annotation<T> {
  readonly title?: string;
  readonly description?: string;
  /** The value of a field that a model leaves out. Application code always writes the field. */
  readonly default?: T;
  /**
   * More keywords of JSON Schema, which replace those of the type. They only describe the value to the
   * model, and the SDK does not check them.
   */
  readonly schema?: Readonly<Record<string, JsonValue>>;
}

/** What a model reads about a record or enum itself, wherever it is used. */
export interface Naming {
  /** The name in `$defs`. Without one, the type is written out where it is used. */
  readonly name?: string;
  /**
   * The title, or true to use the name. A title on the outermost type also gives titles to all fields,
   * as pydantic does.
   */
  readonly title?: string | true;
  readonly description?: string;
}

/** A recursive type. The body is missing while its callback runs. */
interface Recursive {
  readonly name: string;
  body?: Type<unknown>;
}

/** What the portable schema leaves out. Annotated copies of a type share `naming` and `recursive`. */
export interface Details {
  /** The types inside this one, in the order of the declaration. A map has its key and then its value. */
  readonly parts: readonly Type<unknown>[];
  /** The names of the parts of a record or argument list. */
  readonly fields?: readonly string[];
  /** The canonical values of a literal in the order of the declaration. */
  readonly values?: readonly string[];
  readonly naming?: Naming;
  readonly annotation?: Annotation<unknown>;
  readonly recursive?: Recursive;
}

// Only the compiler sees this property. It ties a Type to the values that it describes.
declare const valueType: unique symbol;

/** The type of a portable value. The members of `t` make these. */
export class Type<T, Kind extends string = string> {
  declare readonly [valueType]: T;
  readonly kind: Kind;
  readonly #root: TypeNode;
  readonly #details: Details;
  #schema: Schema | undefined;

  constructor(kind: Kind, root: TypeNode, details: Details = { parts: [] }) {
    this.kind = kind;
    this.#root = root;
    this.#details = details;
    Object.freeze(this);
  }

  static schemaOf(type: Type<unknown>): Schema {
    type.#schema ??= assemble(rootOf(type), [type]);
    return type.#schema;
  }

  static rootOf(type: Type<unknown>): TypeNode {
    return type.#root;
  }

  static detailsOf(type: Type<unknown>): Details {
    return type.#details;
  }
}

export type RecordType<T> = Type<T, "record">;

/** The values of a type, as in `type Order = Infer<typeof Order>`. */
export type Infer<T extends Type<unknown>> = T[typeof valueType];

/** The schema of a type. Every call returns the same object. */
export function schemaOf(type: Type<unknown>): Schema {
  return Type.schemaOf(type);
}

/** The schema of positional arguments. */
export function tupleSchema(types: readonly Type<unknown>[]): Schema {
  return assemble({ tuple: { items: types.map(rootOf) } }, types);
}

/**
 * The schema of the arguments of a compute or observable. `t.arguments` has one element for each field,
 * in the order of the declaration. Any other input is the only element.
 */
export function argumentsSchema(input: Type<unknown>): Schema {
  return tupleSchema(input.kind === "arguments" ? detailsOf(input).parts : [input]);
}

/** The positional arguments for one input, which `argumentsSchema` describes. */
export function toArguments(input: Type<unknown>, value: unknown): readonly unknown[] {
  if (input.kind !== "arguments") return [value];
  const { fields = [] } = detailsOf(input);
  const members = membersOf(value);
  if (!members) throw new TypeError("arguments: expected an object");
  for (const name of members.keys()) {
    if (!fields.includes(name)) throw new TypeError(`arguments.${name}: there is no such field`);
  }
  return fields.map((name) => {
    const item = members.get(name);
    if (item === undefined) throw new TypeError(`arguments.${name}: this field is missing`);
    return item;
  });
}

/** The input that `toArguments` took apart. */
export function fromArguments(input: Type<unknown>, items: readonly unknown[]): unknown {
  const { fields = [] } = detailsOf(input);
  const expected = input.kind === "arguments" ? fields.length : 1;
  if (items.length !== expected) throw new TypeError(`expected ${expected} arguments and not ${items.length}`);
  return input.kind === "arguments" ? Object.fromEntries(fields.map((name, i) => [name, items[i]])) : items[0];
}

/** What a type says beyond its schema. */
export function detailsOf(type: Type<unknown>): Details {
  return Type.detailsOf(type);
}

/** The node of a type that is one value. It can refer to definitions that only `schemaOf` has. */
export function rootOf(type: Type<unknown>): TypeNode {
  if (type.kind === "arguments") {
    throw new TypeError("t.arguments is only the input of a compute or observable, and not a value");
  }
  return Type.rootOf(type);
}

/** The recursive types that some types reach, or undefined while one of them has no body yet. */
function recursiveTypes(types: readonly Type<unknown>[]): readonly Recursive[] | undefined {
  const found = new Map<string, Recursive>();
  let complete = true;
  const visit = (type: Type<unknown>): void => {
    const { parts, recursive } = detailsOf(type);
    parts.forEach(visit);
    if (!recursive) return;
    const known = found.get(recursive.name);
    if (known === recursive) return;
    if (known) throw new TypeError(`two recursive types are named ${recursive.name}`);
    found.set(recursive.name, recursive);
    if (recursive.body) visit(recursive.body);
    else complete = false;
  };
  types.forEach(visit);
  return complete ? [...found.values()] : undefined;
}

function assemble(root: TypeNode, types: readonly Type<unknown>[]): Schema {
  const recursive = recursiveTypes(types);
  if (!recursive) throw new TypeError("a recursive type has no schema before its callback returns");
  const definitions = recursive.flatMap(({ name, body }) => (body ? [{ name, type: rootOf(body) }] : []));
  const schema: Schema = Object.freeze(definitions.length > 0 ? { root, definitions } : { root });
  checkUnions(schema);
  return schema;
}

/** Report a bad union where it is declared. Inside a recursive type this waits for the outermost one. */
function checked<T, Kind extends string>(type: Type<T, Kind>): Type<T, Kind> {
  if (recursiveTypes([type])) schemaOf(type);
  return type;
}

// Limits

/** How long a text, list or map is. Both ends are included. Text counts Unicode code points. */
export interface Length {
  readonly min?: number;
  readonly max?: number;
}

/** Both ends are included. */
export interface Range {
  readonly min?: number | bigint;
  readonly max?: number | bigint;
}

const MAX_UINT32 = 2 ** 32 - 1;
const MIN_INT64 = -(2n ** 63n);
const MAX_INT64 = 2n ** 63n - 1n;

// The messages of the core truncate a number that does not fit, so these two check it first. The core
// checks that the ends are in order.
function sizes({ min = 0, max }: Length): Sizes {
  for (const length of [min, max ?? 0]) {
    if (!Number.isInteger(length) || length < 0 || length > MAX_UINT32) {
      throw new RangeError("a length is a whole number of at most 32 bits");
    }
  }
  return { ...(min > 0 ? { minLength: min } : {}), ...(max !== undefined ? { maxLength: max } : {}) };
}

function bound(value: number | bigint): bigint {
  if (typeof value === "number" && !Number.isSafeInteger(value)) {
    throw new RangeError("the end of a range is a safe integer or a bigint");
  }
  const whole = BigInt(value);
  if (whole < MIN_INT64 || whole > MAX_INT64) throw new RangeError("the end of a range has at most 64 bits");
  return whole;
}

function integerNode({ min = MIN_INT64, max = MAX_INT64 }: Range): TypeNode {
  const [minimum, maximum] = [bound(min), bound(max)];
  return {
    integer: {
      ...(minimum === MIN_INT64 ? {} : { minimum: minimum.toString() }),
      ...(maximum === MAX_INT64 ? {} : { maximum: maximum.toString() }),
    },
  };
}

// Types with parts

type Fields = Readonly<Record<string, Type<unknown>>>;
type RecordOf<F extends Fields> = { readonly [Name in keyof F]: Infer<F[Name]> };
type TupleOf<Items extends readonly Type<unknown>[]> = {
  readonly [Index in keyof Items]: Items[Index] extends Type<infer T> ? T : never;
};

function record<F extends Fields>(fields: F, naming: Naming = {}): RecordType<RecordOf<F>> {
  const entries = Object.entries(fields);
  const nodes = entries.map(([name, type]) => ({ name, type: rootOf(type) }));
  return new Type<RecordOf<F>, "record">(
    "record",
    { record: { fields: nodes } },
    { parts: Object.values(fields), fields: Object.keys(fields), naming: checkedNaming(naming) },
  );
}

function argumentList<F extends Fields>(fields: F): Type<RecordOf<F>, "arguments"> {
  const names = Object.keys(fields);
  if (names.some((name) => /^\d+$/.test(name))) {
    throw new TypeError("an argument cannot have a number as its name, because JavaScript would move it first");
  }
  const parts = Object.values(fields);
  return new Type<RecordOf<F>, "arguments">("arguments", { tuple: { items: parts.map(rootOf) } }, { parts, fields: names });
}

function list<T>(item: Type<T>, length: Length = {}): Type<readonly T[], "list"> {
  return new Type("list", { list: { item: rootOf(item), ...sizes(length) } }, { parts: [item] });
}

function map<T>(
  value: Type<T>,
  options: Length & { readonly key?: Type<string> } = {},
): Type<Readonly<Record<string, T>>, "map"> {
  const { key = t.text } = options;
  return new Type(
    "map",
    { map: { key: rootOf(key), value: rootOf(value), ...sizes(options) } },
    { parts: [key, value] },
  );
}

function tuple<const Items extends readonly Type<unknown>[]>(...items: Items): Type<TupleOf<Items>, "tuple"> {
  return new Type("tuple", { tuple: { items: items.map(rootOf) } }, { parts: items });
}

function union<const Options extends readonly [Type<unknown>, Type<unknown>, ...Type<unknown>[]]>(
  ...options: Options
): Type<Infer<Options[number]>, "union"> {
  return checked(
    new Type<Infer<Options[number]>, "union">("union", { union: { options: options.map(rootOf) } }, { parts: options }),
  );
}

function optional<T>(type: Type<T>): Type<T | null, "union"> {
  return checked(
    new Type<T | null, "union">(
      "union",
      { union: { options: [rootOf(type), rootOf(t.null)] } },
      { parts: [type, t.null] },
    ),
  );
}

// Literals

function literalType<T>(values: readonly string[], isBigint: boolean, naming?: Naming): Type<T, "literal"> {
  if (new Set(values.map((value) => literalScalar([value]))).size !== 1) {
    throw new TypeError("a literal needs at least one value, and all of one type");
  }
  const node: TypeNode = { literal: { values } };
  return new Type("literal", isBigint ? asBigint(node) : node, {
    parts: [],
    values,
    ...(naming && { naming: checkedNaming(naming) }),
  });
}

function literal<Value extends string | number | bigint | boolean>(
  ...values: readonly [Value, ...Value[]]
): Type<Value, "literal"> {
  if (values.some((value) => typeof value === "number" && !Number.isSafeInteger(value))) {
    throw new RangeError("a literal number is a safe integer. Use t.numberLiteral for floats");
  }
  const large = values.filter((value) => typeof value === "bigint").length;
  if (large > 0 && large < values.length) throw new TypeError("a literal has only numbers or only bigints");
  return literalType(values.map((value) => canonicalJson(value)), large > 0);
}

function numberLiteral<Value extends number>(...values: readonly [Value, ...Value[]]): Type<Value, "literal"> {
  // The canonical text can have another exponent than that of JavaScript.
  return literalType(values.map((value) => canonicalJson(new Float(value))), false);
}

function enumeration<const Value extends string>(
  name: string,
  values: readonly [Value, ...Value[]],
  naming: Omit<Naming, "name"> = {},
): Type<Value, "literal"> {
  return literalType(values.map((value) => canonicalJson(value)), false, { ...naming, name });
}

// Names and annotations

function checkedNaming(naming: Naming): Naming {
  if (naming.title === true && naming.name === undefined) throw new TypeError("title: true needs a name");
  if (naming.name !== undefined && !/^[a-zA-Z0-9_-]+$/.test(naming.name)) {
    throw new TypeError("the name of a type has only letters, digits, _ and -");
  }
  return Object.freeze({ ...naming });
}

/**
 * Declare a type that contains itself. TypeScript cannot infer the type of its values, so name it:
 *
 *     interface Tree { readonly name: string; readonly children: readonly Tree[] }
 *     const Tree = t.recursive<Tree>("Tree", (self) => t.record({ name: t.text, children: t.list(self) }));
 */
function recursive<T, Kind extends string = string>(
  name: string,
  define: (self: Type<T>) => Type<NoInfer<T>, Kind>,
): Type<T, Kind> {
  checkedNaming({ name });
  const declaration: Recursive = { name };
  const root: TypeNode = { ref: name };
  const body = define(new Type<T>("recursive", root, { parts: [], recursive: declaration }));
  const { naming, recursive: other } = detailsOf(body);
  if (other) throw new TypeError(`${name}: a recursive type needs a type of its own, such as a record`);
  if (naming?.name !== undefined && naming.name !== name) {
    throw new TypeError(`${name}: the record has another name, ${naming.name}`);
  }
  declaration.body = body;
  return checked(new Type<T, Kind>(body.kind, root, { parts: [], recursive: declaration }));
}

const RESERVED = ["$defs", "$ref", "default"];

function annotate<T, Kind extends string>(
  type: Type<T, Kind>,
  annotation: Annotation<NoInfer<T>>,
): Type<T, Kind> {
  const { schema } = annotation;
  const reserved = RESERVED.find((keyword) => schema && Object.hasOwn(schema, keyword));
  if (reserved !== undefined) throw new TypeError(`schema cannot set ${reserved}`);
  // An optional type or a union takes the options apart.
  const anyOf = schema?.["anyOf"];
  if (anyOf !== undefined && !(Array.isArray(anyOf) && anyOf.length > 0 && anyOf.every(membersOf))) {
    throw new TypeError("schema: anyOf is not a list of objects");
  }
  const details = detailsOf(type);
  return new Type(type.kind, Type.rootOf(type), {
    ...details,
    annotation: Object.freeze({ ...details.annotation, ...annotation }),
  });
}

/**
 * The types that a definition can use.
 *
 *     const Order = t.record({ id: t.text, zone: t.text, boxes: t.integer });
 *     type Order = Infer<typeof Order>;
 */
export const t = Object.freeze({
  text: new Type<string, "text">("text", { text: {} }),
  /** Text with a limited length, as in `t.textOf({ min: 1, max: 80 })`. */
  textOf: (length: Length) => new Type<string, "text">("text", { text: sizes(length) }),
  /** A safe integer. The SDK refuses a number that JavaScript would round. */
  integer: new Type<number, "integer">("integer", { integer: {} }),
  /** A safe integer within limits, as in `t.integerOf({ min: 1 })`. */
  integerOf: (range: Range) => new Type<number, "integer">("integer", integerNode(range)),
  /** Any 64-bit integer as a bigint. Its portable type is that of `t.integer`. */
  bigint: new Type<bigint, "integer">("integer", asBigint({ integer: {} })),
  bigintOf: (range: Range) => new Type<bigint, "integer">("integer", asBigint(integerNode(range))),
  /** A 64-bit float. Its JSON always has a point or an exponent, so 1 is written as 1.0. */
  number: new Type<number, "number">("number", { scalar: "NUMBER" }),
  boolean: new Type<boolean, "boolean">("boolean", { scalar: "BOOLEAN" }),
  /** Text such as "1.00", which keeps every digit. "1.0" is a different value. */
  decimal: new Type<string, "decimal">("decimal", { scalar: "DECIMAL" }),
  /** Text in UTC such as "2026-12-24T09:30:00Z", with six digits of a second or none. */
  timestamp: new Type<string, "timestamp">("timestamp", { scalar: "TIMESTAMP" }),
  json: new Type<JsonValue, "json">("json", { scalar: "JSON" }),
  null: new Type<null, "null">("null", { scalar: "NULL" }),
  /** One of some texts, integers or booleans, as in `t.literal("paid", "open")`. */
  literal,
  /** One of some floats. */
  numberLiteral,
  /** A literal of texts that a model sees as a named type. */
  enum: enumeration,
  /** An object with exactly these fields. */
  record,
  /** Several arguments of a compute or observable, by name here and by position on the wire. */
  arguments: argumentList,
  list,
  /** An object with any names, as in `t.map(t.integer, { max: 10 })`. */
  map,
  tuple,
  /** One of several types that JSON can tell apart. */
  union,
  /** A value or null. The field itself is never missing. */
  optional,
  recursive,
  /** Describe a type to a model, or give a field a default for what the model leaves out. */
  annotate,
});
