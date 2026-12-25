// Converts between JavaScript values and the JSON of docs/contracts.md.
//
// JSON text does not say everything about a JavaScript value and the reverse: `1` can be an integer or
// a number, and Materialize writes a decimal as a number. The schema decides. This file only chooses
// the spelling, and refuses a value that would change on the way. The Rust core checks every result
// against the schema and makes it canonical, so limits, lengths and literals have no check here.
//
// No message has a value in it, because values can be private.
import type { Schema, TypeNode } from "../schema.js";
import { Core } from "./core.js";

// TypeScript 5.9 does not declare this function.
const { rawJSON } = JSON as JSON & { rawJSON(text: string): object };

/**
 * A float inside a value of `t.json` that JavaScript would show as an integer, such as `1.0` or `1e300`.
 * Reading makes one only for such a number. Every other type of the SDK uses plain numbers.
 */
export class Float {
  readonly value: number;

  constructor(value: number) {
    if (!Number.isFinite(value)) throw new RangeError("a number is finite");
    this.value = value;
    Object.freeze(this);
  }

  valueOf(): number {
    return this.value;
  }

  toJSON(): object {
    return rawJSON(numberText(this.value));
  }
}

/**
 * Any JSON. A number is an integer if it is whole, and otherwise a float. Use a bigint for an integer
 * that is not safe, and a `Float` for a whole float.
 */
export type JsonValue =
  | null
  | boolean
  | string
  | number
  | bigint
  | Float
  | readonly JsonValue[]
  | { readonly [name: string]: JsonValue };

export const ANY_JSON: Schema = Object.freeze({ root: { scalar: "JSON" as const } });

/** A number as it was written, before the schema says what it is. */
class NumberText {
  constructor(readonly text: string) {}
}

type Leaf = Exclude<TypeNode, { readonly ref: string } | { readonly union: object }>;
type Kind = "object" | "array" | "text" | "number" | "boolean" | "null";

// An integer has one portable type and two forms in JavaScript. The schema has no place for the choice,
// so this holds the nodes whose values are bigints.
const bigints = new WeakSet<TypeNode>();

/** Make reading return a bigint for every integer of this node. */
export function asBigint(node: TypeNode): TypeNode {
  bigints.add(node);
  return node;
}

/** The canonical JSON of a value, after a check against a schema. */
export function write(core: Core, value: unknown, schema: Schema): string {
  return core.validate(spell(new Types(schema), schema.root, value, "value"), schema);
}

/**
 * Read JSON in any spelling, including that of a row from Materialize. A row can have columns that its
 * record leaves out. A missing field is an error, even if its type allows null.
 */
export function read(core: Core, json: string, schema: Schema): unknown {
  const value = decode(new Types(schema), schema.root, parse(core, json), "value");
  // A value that can be written again is valid and has lost nothing.
  write(core, value, schema);
  return value;
}

let shared: Core | undefined;

/** A core for work outside a session, such as the metadata of a declaration. */
export function sharedCore(): Core {
  if (!shared || shared.trapped) shared = new Core();
  return shared;
}

/** The canonical text of any JSON value. */
export function canonicalJson(value: unknown): string {
  return write(sharedCore(), value, ANY_JSON);
}

/** The fields of an object by name, or undefined for any other kind of value. */
export function membersOf(value: unknown): Map<string, unknown> | undefined {
  if (typeof value !== "object" || value === null || kindOf(value) !== "object") return undefined;
  return new Map(Object.entries(value));
}

// Reading

const STRING_OR_NUMBER = /"[^"\\]*(?:\\[^][^"\\]*)*"|-?\d[\d.eE+-]*/g;

function parse(core: Core, json: string): unknown {
  // The parser of JavaScript drops a repeated key, and the core finds it. The core would refuse or round
  // a long decimal, so it sees every number as 0.
  core.validate(json.replace(STRING_OR_NUMBER, (token) => (token.startsWith('"') ? token : "0")), ANY_JSON);
  try {
    return JSON.parse(json, (_key, value: unknown, context?: { source?: string }) =>
      typeof value === "number" ? new NumberText(context?.source ?? String(value)) : value,
    );
  } catch {
    // The original message quotes the text.
    throw new SyntaxError("invalid JSON");
  }
}

function decode(types: Types, node: TypeNode, raw: unknown, at: string): unknown {
  const leaf = types.pick(node, raw);
  if (!leaf) throw mismatch(at, node);
  if ("scalar" in leaf) return decodeScalar(leaf.scalar, raw, at);
  if ("text" in leaf) return raw;
  if ("integer" in leaf) return decodeInteger(leaf, raw, at);
  if ("literal" in leaf) {
    const scalar = literalScalar(leaf.literal.values);
    if (scalar === "INTEGER") return decodeInteger(leaf, raw, at);
    return scalar === "NUMBER" ? decodeScalar(scalar, raw, at) : raw;
  }
  if ("list" in leaf || "tuple" in leaf) {
    if (!Array.isArray(raw)) throw mismatch(at, leaf);
    return raw.map((item: unknown, i) => decode(types, itemNode(leaf, i, at), item, `${at}[${i}]`));
  }
  const members = membersOf(raw);
  if (!members) throw mismatch(at, leaf);
  if ("map" in leaf) {
    const { value } = leaf.map;
    return Object.fromEntries(
      [...members].map(([name, item]) => [name, decode(types, value, item, `${at}.${name}`)]),
    );
  }
  return Object.fromEntries(
    leaf.record.fields.map(({ name, type }) => {
      if (!members.has(name)) throw new TypeError(`${at}.${name}: this field is missing`);
      return [name, decode(types, type, members.get(name), `${at}.${name}`)];
    }),
  );
}

function decodeScalar(scalar: Scalar, raw: unknown, at: string): unknown {
  switch (scalar) {
    case "JSON":
      return decodeJson(raw, at);
    case "NUMBER":
      return raw instanceof NumberText ? located(at, () => readNumber(raw.text)) : raw;
    case "DECIMAL":
      return raw instanceof NumberText ? located(at, () => decimalText(raw.text)) : raw;
    case "TIMESTAMP":
      return typeof raw === "string" ? located(at, () => timestampText(raw)) : raw;
    default:
      return raw;
  }
}

function decodeInteger(node: TypeNode, raw: unknown, at: string): number | bigint {
  if (!(raw instanceof NumberText) || !isInteger(raw.text)) throw mismatch(at, node);
  const value = BigInt(raw.text);
  if (bigints.has(node)) return value;
  if (!isSafe(value)) throw new RangeError(`${at}: the integer is not safe as a number. Use t.bigint`);
  return Number(value);
}

function decodeJson(raw: unknown, at: string): JsonValue {
  if (raw instanceof NumberText) {
    if (isInteger(raw.text)) {
      const value = BigInt(raw.text);
      return isSafe(value) ? Number(value) : value;
    }
    return located(at, () => jsonFloat(readNumber(raw.text)));
  }
  if (Array.isArray(raw)) return raw.map((item: unknown, i) => decodeJson(item, `${at}[${i}]`));
  const members = membersOf(raw);
  if (members) {
    return Object.fromEntries([...members].map(([name, item]) => [name, decodeJson(item, `${at}.${name}`)]));
  }
  if (raw === null || typeof raw === "string" || typeof raw === "boolean") return raw;
  throw mismatch(at, ANY_JSON.root);
}

const jsonFloat = (value: number): number | Float => (Number.isInteger(value) ? new Float(value) : value);

const isInteger = (text: string) => !/[.eE]/.test(text);

const isSafe = (value: bigint) =>
  value >= BigInt(Number.MIN_SAFE_INTEGER) && value <= BigInt(Number.MAX_SAFE_INTEGER);

// Writing

function spell(types: Types, node: TypeNode, value: unknown, at: string): string {
  const leaf = types.pick(node, value);
  if (!leaf) throw mismatch(at, node);
  if ("scalar" in leaf) return spellScalar(leaf.scalar, value, at);
  if ("text" in leaf) return spellText(value, at);
  if ("integer" in leaf) return spellInteger(value, at);
  if ("literal" in leaf) return spellScalar(literalScalar(leaf.literal.values), value, at);
  if ("list" in leaf || "tuple" in leaf) {
    if (!Array.isArray(value)) throw mismatch(at, leaf);
    // Array.from also visits the holes of a sparse array.
    const items = Array.from(value, (item: unknown, i) =>
      spell(types, itemNode(leaf, i, at), item, `${at}[${i}]`),
    );
    return `[${items.join()}]`;
  }
  const members = membersOf(value);
  if (!members) throw mismatch(at, leaf);
  if ("map" in leaf) {
    checkPlain(value, at);
    const { value: item } = leaf.map;
    return object([...members].map(([name, part]) => [name, spell(types, item, part, `${at}.${name}`)]));
  }
  const fields = leaf.record.fields.map(({ name, type }): [string, string] => {
    if (members.get(name) === undefined) throw new TypeError(`${at}.${name}: this field is missing`);
    const text = spell(types, type, members.get(name), `${at}.${name}`);
    members.delete(name);
    return [name, text];
  });
  const [unknown] = members.keys();
  if (unknown !== undefined) throw new TypeError(`${at}.${unknown}: there is no such field`);
  return object(fields);
}

function spellScalar(scalar: Scalar | "TEXT" | "INTEGER", value: unknown, at: string): string {
  switch (scalar) {
    case "JSON":
      return spellJson(value, at);
    case "NUMBER":
      if (typeof value !== "number") throw new TypeError(`${at}: expected a number`);
      return located(at, () => numberText(value));
    case "INTEGER":
      return spellInteger(value, at);
    case "BOOLEAN":
    case "NULL":
      return String(value);
    default:
      return spellText(value, at);
  }
}

function spellText(value: unknown, at: string): string {
  if (typeof value !== "string") throw new TypeError(`${at}: expected text`);
  return JSON.stringify(value);
}

function spellInteger(value: unknown, at: string): string {
  if (typeof value === "bigint") return value.toString();
  if (typeof value !== "number") throw new TypeError(`${at}: expected an integer`);
  if (!Number.isSafeInteger(value) || Object.is(value, -0)) {
    throw new RangeError(`${at}: expected a safe integer or a bigint`);
  }
  return String(value);
}

function spellJson(value: unknown, at: string): string {
  if (value === null || typeof value === "boolean") return String(value);
  if (typeof value === "string") return JSON.stringify(value);
  if (value instanceof Float) return numberText(value.value);
  if (typeof value === "number" && !Number.isInteger(value)) return located(at, () => numberText(value));
  if (typeof value === "number" || typeof value === "bigint") {
    if (typeof value === "number" && (!Number.isSafeInteger(value) || Object.is(value, -0))) {
      throw new RangeError(`${at}: use a bigint for a large integer and a Float for a whole float`);
    }
    return String(value);
  }
  if (Array.isArray(value)) {
    return `[${Array.from(value, (item: unknown, i) => spellJson(item, `${at}[${i}]`)).join()}]`;
  }
  const members = membersOf(value);
  if (!members) throw new TypeError(`${at}: a ${typeof value} has no JSON`);
  checkPlain(value, at);
  return object([...members].map(([name, item]) => [name, spellJson(item, `${at}.${name}`)]));
}

const object = (members: readonly (readonly [string, string])[]) =>
  `{${members.map(([name, text]) => `${JSON.stringify(name)}:${text}`).join()}}`;

// The entries of a Map or a Date are not its fields, so it would silently become an empty object.
function checkPlain(value: unknown, at: string): void {
  const prototype: unknown = Object.getPrototypeOf(value);
  if (prototype !== Object.prototype && prototype !== null) throw new TypeError(`${at}: expected a plain object`);
}

// Numbers, decimals and timestamps

/** A finite float as JSON that no reader takes for an integer. */
export function numberText(value: number): string {
  if (!Number.isFinite(value)) throw new RangeError("a number is finite");
  if (Object.is(value, -0)) return "-0.0";
  const text = String(value);
  return isInteger(text) ? `${text}.0` : text;
}

/** Digits without a point, and how many of them come after it. */
interface Digits {
  readonly sign: string;
  readonly digits: string;
  readonly scale: number;
}

function digitsOf(text: string): Digits {
  const [, sign = "", whole = "", fraction = "", exponent = "0"] =
    /^(-?)(\d+)(?:\.(\d+))?(?:[eE]([+-]?\d+))?$/.exec(text) ?? [];
  if (whole === "") throw new TypeError("expected a number");
  return { sign, digits: (whole + fraction).replace(/^0+/, ""), scale: fraction.length - Number(exponent) };
}

function sameAmount(left: Digits, right: Digits): boolean {
  const [one, other] = [left, right].map(({ digits, scale }) => {
    const significant = digits.replace(/0+$/, "");
    return { significant, scale: significant && scale - (digits.length - significant.length) };
  });
  return one?.significant === other?.significant && one?.scale === other?.scale;
}

// The most digits that toPrecision writes.
const MAX_PRECISION = 100;

/**
 * Read a JSON number as a float. A float rarely equals its decimal text exactly, so the text has to be
 * the shortest one for the float, or the float rounded to as many digits as the text has.
 */
function readNumber(text: string): number {
  const value = Number(text);
  if (Number.isFinite(value)) {
    const given = digitsOf(text);
    if (sameAmount(given, digitsOf(String(value)))) return value;
    const precision = given.digits.replace(/0+$/, "").length;
    if (precision > 0 && precision <= MAX_PRECISION && sameAmount(given, digitsOf(value.toPrecision(precision)))) {
      return value;
    }
  }
  throw new RangeError("a 64-bit float cannot hold the number");
}

// Bounds the digits that a short number such as 1e999999999 expands to.
const MAX_SCALE = 1000;

/** The text of a decimal that is a JSON number, with every digit that the number has. */
function decimalText(text: string): string {
  const { sign, digits, scale } = digitsOf(text);
  if (Math.abs(scale) > MAX_SCALE) throw new RangeError(`a decimal has an exponent of at most ${MAX_SCALE}`);
  if (scale <= 0) return digits === "" ? "0" : sign + digits + "0".repeat(-scale);
  const padded = digits.padStart(scale + 1, "0");
  // Zero has no sign.
  return `${digits === "" ? "" : sign}${padded.slice(0, -scale)}.${padded.slice(-scale)}`;
}

const TIMESTAMP =
  /^(\d{4}-\d\d-\d\d)[T ](\d\d:\d\d)(?::(\d\d)(?:\.(\d{1,9}))?)?(?:Z|([+-])(\d\d)(?::?(\d\d)(?::?(\d\d))?)?)$/i;

/** The text in UTC of a time with any offset. Materialize puts a space before the time and writes +00. */
function timestampText(text: string): string {
  const [, date, minutes, seconds = "00", fraction = "", sign, ...offset] = TIMESTAMP.exec(text) ?? [];
  const local = `${date}T${minutes}:${seconds}`;
  const time = date === undefined ? NaN : Date.parse(`${local}Z`);
  // Date.parse can move a day that does not exist into the next month.
  if (Number.isNaN(time) || !new Date(time).toISOString().startsWith(local)) {
    throw new TypeError("a timestamp is an ISO 8601 date and time with an offset");
  }
  const [hours = 0, minute = 0, second = 0] = offset.map((part: string | undefined) => Number(part ?? 0));
  if (hours > 18 || minute > 59 || second > 59) throw new RangeError("a timestamp has an offset of at most 18 hours");
  if (/[1-9]/.test(fraction.slice(6))) throw new RangeError("a timestamp has whole microseconds");
  const shift = ((hours * 60 + minute) * 60 + second) * 1000 * (sign === "-" ? -1 : 1);
  // A year outside 1 to 9999 gives text that the core refuses.
  const utc = new Date(time - shift).toISOString().replace(/\.\d+Z$/, "");
  const micros = fraction.slice(0, 6).padEnd(6, "0");
  return micros === "000000" ? `${utc}Z` : `${utc}.${micros}Z`;
}

/**
 * Give a JSON value the spelling of a scalar type: a decimal that is a number becomes text, a number
 * becomes a float and a timestamp moves to UTC. A value that does not fit stays as it is.
 */
export function respell(node: TypeNode, value: unknown): unknown {
  if (!("scalar" in node)) return value;
  const kind = kindOf(value);
  try {
    if (node.scalar === "NUMBER" && kind === "number") return jsonFloat(readNumber(spellJson(value, "value")));
    if (node.scalar === "DECIMAL" && kind === "number") return decimalText(spellJson(value, "value"));
    if (node.scalar === "TIMESTAMP" && typeof value === "string") return timestampText(value);
  } catch (error) {
    if (!(error instanceof RangeError || error instanceof TypeError)) throw error;
  }
  return value;
}

// Unions
//
// JSON does not name the option of a union. It follows from the kind of the value, and from the kinds of
// the fields of an object or the elements of a tuple. Nothing below these matters, so reading never
// backtracks. `checkUnions` refuses a union whose options this cannot tell apart.

type Scalar = Extract<TypeNode, { readonly scalar: string }>["scalar"];

const SCALAR_KINDS: Readonly<Record<Scalar | "TEXT" | "INTEGER", readonly Kind[]>> = {
  JSON: ["object", "array", "text", "number", "boolean", "null"],
  NULL: ["null"],
  BOOLEAN: ["boolean"],
  NUMBER: ["number"],
  INTEGER: ["number"],
  TEXT: ["text"],
  TIMESTAMP: ["text"],
  // Materialize writes a decimal as a number.
  DECIMAL: ["text", "number"],
};

/** The kinds that reading accepts. */
function kindsOf(leaf: Leaf): readonly Kind[] {
  if ("scalar" in leaf) return SCALAR_KINDS[leaf.scalar];
  if ("text" in leaf) return ["text"];
  if ("integer" in leaf) return ["number"];
  if ("literal" in leaf) return SCALAR_KINDS[literalScalar(leaf.literal.values)];
  return "list" in leaf || "tuple" in leaf ? ["array"] : ["object"];
}

function kindOf(value: unknown): Kind | undefined {
  if (value === null) return "null";
  if (Array.isArray(value)) return "array";
  switch (typeof value) {
    case "string":
      return "text";
    case "boolean":
      return "boolean";
    case "number":
    case "bigint":
      return "number";
    case "object":
      return value instanceof NumberText || value instanceof Float ? "number" : "object";
    default:
      return undefined;
  }
}

/** What all values of a literal are. A canonical number has a point or an exponent. */
export function literalScalar(values: readonly string[]): "TEXT" | "BOOLEAN" | "NUMBER" | "INTEGER" {
  const [first = ""] = values;
  if (first.startsWith('"')) return "TEXT";
  if (first === "true" || first === "false") return "BOOLEAN";
  return isInteger(first) ? "INTEGER" : "NUMBER";
}

function literalHas(values: readonly string[], value: unknown): boolean {
  if (typeof value === "string") return values.includes(JSON.stringify(value));
  if (typeof value === "boolean") return values.includes(String(value));
  if (kindOf(value) !== "number") return false;
  const text = value instanceof NumberText ? value.text : String(value);
  return literalScalar(values) === "NUMBER"
    ? values.some((item) => Object.is(Number(item), Number(text)))
    : values.includes(text);
}

/** The types of one schema, with its definitions by name. */
class Types {
  readonly #definitions: ReadonlyMap<string, TypeNode>;

  constructor(schema: Schema) {
    this.#definitions = new Map(schema.definitions?.map(({ name, type }) => [name, type]));
  }

  /** The type of a value among those behind references and unions. The record with the most fields wins. */
  pick(node: TypeNode, value: unknown): Leaf | undefined {
    const options = this.alternatives(node);
    // One type needs no choice, and its own check gives a better error.
    if (options.length === 1) {
      const [only] = options;
      return only && this.#admits(only, value) ? only : undefined;
    }
    const members = membersOf(value);
    let best: Leaf | undefined;
    let most = -1;
    for (const option of options) {
      const size = "record" in option ? option.record.fields.length : 0;
      if (size > most && this.#admits(option, value) && this.#partsFit(option, value, members)) {
        best = option;
        most = size;
      }
    }
    return best;
  }

  #partsFit(option: Leaf, value: unknown, members: ReadonlyMap<string, unknown> | undefined): boolean {
    if ("record" in option) {
      return option.record.fields.every(({ name, type }) => members?.has(name) && this.#admits(type, members.get(name)));
    }
    if ("tuple" in option) {
      const { items } = option.tuple;
      return (
        Array.isArray(value) && value.length === items.length && items.every((item, i) => this.#admits(item, value[i]))
      );
    }
    return true;
  }

  /** Whether the kind of a value fits, and for a literal the value itself. */
  #admits(node: TypeNode, value: unknown): boolean {
    const kind = kindOf(value);
    return this.alternatives(node).some((option) =>
      "literal" in option ? literalHas(option.literal.values, value) : kind !== undefined && kindsOf(option).includes(kind),
    );
  }

  alternatives(node: TypeNode, path: readonly string[] = []): readonly Leaf[] {
    if ("union" in node) return node.union.options.flatMap((option) => this.alternatives(option, path));
    if (!("ref" in node)) return [node];
    const target = this.#definitions.get(node.ref);
    if (!target) throw new TypeError(`unknown definition: ${node.ref}`);
    if (path.includes(node.ref)) {
      throw new TypeError(`${node.ref} is an option of itself. Put a record, list or map in between`);
    }
    return this.alternatives(target, [...path, node.ref]);
  }

  ambiguous(left: TypeNode, right: TypeNode): boolean {
    return this.#any(left, right, (one, other) => {
      if ("record" in one && "record" in other) {
        const others = new Map(other.record.fields.map(({ name, type }) => [name, type]));
        return (
          one.record.fields.length === others.size &&
          one.record.fields.every(({ name, type }) => {
            const same = others.get(name);
            return same !== undefined && this.#overlap(type, same);
          })
        );
      }
      if ("tuple" in one && "tuple" in other) {
        const others = other.tuple.items;
        return (
          one.tuple.items.length === others.length &&
          one.tuple.items.every((item, i) => {
            const same = others[i];
            return same !== undefined && this.#overlap(item, same);
          })
        );
      }
      return overlap(one, other);
    });
  }

  #overlap(left: TypeNode, right: TypeNode): boolean {
    return this.#any(left, right, overlap);
  }

  #any(left: TypeNode, right: TypeNode, test: (one: Leaf, other: Leaf) => boolean): boolean {
    const others = this.alternatives(right);
    return this.alternatives(left).some((one) => others.some((other) => test(one, other)));
  }
}

function overlap(one: Leaf, other: Leaf): boolean {
  if ("literal" in one && "literal" in other) {
    const some = one.literal.values;
    const more = other.literal.values;
    // JSON can spell the number 1.0 as the integer 1, so equal amounts are the same.
    const mixed = literalScalar(some) !== literalScalar(more) && [one, other].every((of) => kindsOf(of).includes("number"));
    return some.some((value) => (mixed ? more.some((same) => Number(same) === Number(value)) : more.includes(value)));
  }
  const others = kindsOf(other);
  return kindsOf(one).some((kind) => others.includes(kind));
}

/** Refuse a union if some JSON could be two of its options. */
export function checkUnions(schema: Schema): void {
  const types = new Types(schema);
  const visit = (node: TypeNode): void => {
    if ("union" in node) {
      const { options } = node.union;
      options.forEach(visit);
      if (isNullableJson(options)) return;
      options.forEach((option, i) => {
        if (options.slice(0, i).some((earlier) => types.ambiguous(earlier, option))) {
          throw new TypeError(
            `JSON cannot tell option ${i + 1} of a union from an earlier one. ` +
              "Give both a field with different literals, or use different kinds of JSON",
          );
        }
      });
    } else if ("list" in node) {
      visit(node.list.item);
    } else if ("tuple" in node) {
      node.tuple.items.forEach(visit);
    } else if ("map" in node) {
      visit(node.map.key);
      visit(node.map.value);
    } else if ("record" in node) {
      node.record.fields.forEach(({ type }) => visit(type));
    }
  };
  visit(schema.root);
  schema.definitions?.forEach(({ type }) => visit(type));
}

/** Null is the same value on both sides here, so the choice does not matter. */
function isNullableJson(options: readonly TypeNode[]): boolean {
  const [first, second] = options.map((option) => ("scalar" in option ? option.scalar : undefined));
  return options.length === 2 && first === "JSON" && second === "NULL";
}

/** Whether the shape of a value fits a type, as the choice of a union sees it. */
export function resembles(schema: Schema, value: unknown): boolean {
  const types = new Types(schema);
  // Listing the type twice makes `pick` look at the parts of a single type too.
  return types.pick({ union: { options: [schema.root, schema.root] } }, value) !== undefined;
}

// Errors

function itemNode(leaf: Extract<Leaf, { list: object } | { tuple: object }>, index: number, at: string): TypeNode {
  const node = "list" in leaf ? leaf.list.item : leaf.tuple.items[index];
  if (!node) throw new TypeError(`${at}: expected a tuple of ${index} elements`);
  return node;
}

function mismatch(at: string, node: TypeNode): TypeError {
  if ("scalar" in node) return new TypeError(`${at}: expected ${node.scalar.toLowerCase()}`);
  const [kind = "value"] = Object.keys(node);
  return new TypeError(`${at}: expected ${kind === "ref" ? "a recursive type" : kind}`);
}

function located<T>(at: string, operation: () => T): T {
  try {
    return operation();
  } catch (error) {
    if (error instanceof RangeError) throw new RangeError(`${at}: ${error.message}`);
    if (error instanceof TypeError) throw new TypeError(`${at}: ${error.message}`);
    throw error;
  }
}
