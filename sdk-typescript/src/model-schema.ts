// The JSON Schema of what a model writes, and the defaults of what it leaves out.
//
// Hosts of one application have to agree on this text, so it has the form that pydantic gives the same
// type. Named records and enums are definitions. There are two variants:
//
//   - With a title on the outermost type, the one of `mz_workflows`.
//   - Without it, the one of `mz_sdk_python`: records and fields have no derived titles, every record
//     rejects other fields, and `required` is sorted and always present.
import {
  ANY_JSON,
  type JsonValue,
  canonicalJson,
  literalScalar,
  membersOf,
  read,
  resembles,
  respell,
  sharedCore,
  write,
} from "./internal/codec.js";
import { type Annotation, type Naming, type Type, type TypeNode, detailsOf, rootOf, schemaOf } from "./schema.js";

type Keywords = Record<string, JsonValue>;

const DEFINITIONS = "#/$defs/";

/**
 * The JSON Schema of a type as canonical text.
 *
 * The parameters of a tool are always an object that rejects other fields, without a title because the
 * tool has a name. An output can have any type. A default that does not fit its field is an error.
 */
export function modelSchema(type: Type<unknown>, kind: "parameters" | "output"): string {
  // This also reports a type that is not one value or not complete.
  schemaOf(type);
  const shape = shapeOf(type);
  const isParameters = kind === "parameters";
  if (isParameters && !("record" in rootOf(shape))) throw new TypeError("the parameters of a tool are a record");
  return new Writer(detailsOf(shape).naming?.title !== undefined).root(type, isParameters);
}

/**
 * Add the defaults of missing fields to what a model wrote, at every level.
 *
 * The value is JSON as `t.json` reads it, and so is the result. A decimal that is a number becomes text,
 * because the schema allows both. Whatever does not fit the type stays as it is for the check to report.
 */
export function applyDefaults(type: Type<unknown>, value: unknown): unknown {
  const shape = shapeOf(type);
  const { parts, fields = [] } = detailsOf(shape);
  const node = rootOf(shape);
  if ("union" in node) return completeUnion(parts, value);
  if ("list" in node || "tuple" in node) {
    if (!Array.isArray(value)) return value;
    return value.map((item: unknown, i) => {
      const part = "list" in node ? parts[0] : parts[i];
      return part ? applyDefaults(part, item) : item;
    });
  }
  if (!("map" in node || "record" in node)) return respell(node, value);

  const members = membersOf(value);
  if (!members) return value;
  if ("map" in node) {
    const [, item] = parts;
    if (item) members.forEach((member, name) => members.set(name, applyDefaults(item, member)));
  }
  fields.forEach((name, i) => {
    const part = parts[i];
    if (!part) return;
    if (members.has(name)) members.set(name, applyDefaults(part, members.get(name)));
    else if (hasDefault(part)) members.set(name, defaultOf(name, part));
  });
  return Object.fromEntries(members);
}

/**
 * Complete the option that explains most of the written fields. Of several, the one with the fewest
 * fields needs the fewest defaults.
 */
function completeUnion(parts: readonly Type<unknown>[], value: unknown): unknown {
  const options = parts.filter((part) => !isNull(rootOf(part)));
  const [only] = options;
  if (only && options.length === 1) return value === null ? value : applyDefaults(only, value);
  const written = membersOf(value);
  let best = value;
  let most = -1;
  let fewest = 0;
  for (const option of options) {
    const { fields = [] } = detailsOf(shapeOf(option));
    const known = fields.filter((name) => written?.has(name)).length;
    if (known < most || (known === most && fields.length >= fewest)) continue;
    const completed = applyDefaults(option, value);
    if (resembles(schemaOf(option), completed)) {
      best = completed;
      most = known;
      fewest = fields.length;
    }
  }
  return best;
}

const isNull = (node: TypeNode) => "scalar" in node && node.scalar === "NULL";

/** The type behind a recursive one, which has the parts. */
function shapeOf(type: Type<unknown>): Type<unknown> {
  const { recursive } = detailsOf(type);
  if (!recursive) return type;
  if (!recursive.body) throw new TypeError(`${recursive.name} is not complete before its callback returns`);
  return recursive.body;
}

const hasDefault = (type: Type<unknown>) => detailsOf(type).annotation?.default !== undefined;

/** The default of a field as JSON. Every call returns a new value. */
function defaultOf(name: string, type: Type<unknown>): JsonValue {
  let text: string;
  try {
    text = write(sharedCore(), detailsOf(type).annotation?.default, schemaOf(type));
  } catch (error) {
    throw new TypeError(`${name}: the default does not fit the type`, { cause: error });
  }
  return readJson(text);
}

/** Reading any JSON makes only JSON values. */
const readJson = (text: string) => read(sharedCore(), text, ANY_JSON) as JsonValue;

class Writer {
  readonly #isTitled: boolean;
  readonly #bodies = new Map<string, Keywords>();
  readonly #references = new Map<string, number>();
  /** What each name stands for. Annotated copies of a type share it. */
  readonly #owners = new Map<string, object>();

  constructor(isTitled: boolean) {
    this.#isTitled = isTitled;
  }

  root(type: Type<unknown>, isParameters: boolean): string {
    let root = this.#element(type);
    const name = targetOf(root);
    if (name !== undefined) {
      const isRecursive = (this.#references.get(name) ?? 0) > 1;
      if (isParameters || !isRecursive) {
        const { $ref: _, ...own } = root;
        root = { ...this.#bodies.get(name), ...own };
      }
      if (!isRecursive) this.#bodies.delete(name);
    }
    if (isParameters) {
      delete root["title"];
      root["additionalProperties"] = false;
    }
    if (this.#bodies.size > 0) root["$defs"] = Object.fromEntries(this.#bodies);
    return canonicalJson(root);
  }

  /** A type that is not the field of a record, so it is never missing. */
  #element(type: Type<unknown>): Keywords {
    if (hasDefault(type)) throw new TypeError("a default is only for a field of a record");
    return this.#annotated(type);
  }

  /** The keywords of a type with those of its annotation, which come last. */
  #annotated(type: Type<unknown>): Keywords {
    const { naming, recursive, annotation } = detailsOf(type);
    let out: Keywords;
    if (recursive) {
      out = this.#define(recursive.name, recursive, () => {
        const body = shapeOf(type);
        return describe(this.#body(body, recursive.name), detailsOf(body).annotation);
      });
    } else if (naming?.name !== undefined) {
      const { name } = naming;
      out = this.#define(name, naming, () => this.#body(type, name));
    } else {
      out = this.#body(type);
    }
    return describe(out, annotation);
  }

  #define(name: string, owner: object, body: () => Keywords): Keywords {
    const known = this.#owners.get(name);
    if (known && known !== owner) throw new TypeError(`two types are named ${name}`);
    if (!known) {
      // The body can refer to itself, so the name is taken before the body is there.
      this.#owners.set(name, owner);
      this.#bodies.set(name, body());
    }
    this.#references.set(name, (this.#references.get(name) ?? 0) + 1);
    return { $ref: DEFINITIONS + name };
  }

  #body(type: Type<unknown>, name?: string): Keywords {
    const node = rootOf(type);
    const { parts, values = [], naming } = detailsOf(type);
    if ("scalar" in node) return scalar(node.scalar);
    if ("text" in node) return { ...sizes("Length", node.text), type: "string" };
    if ("integer" in node) {
      const { minimum, maximum } = node.integer;
      const out: Keywords = { type: "integer" };
      if (minimum !== undefined) out["minimum"] = BigInt(minimum);
      if (maximum !== undefined) out["maximum"] = BigInt(maximum);
      return out;
    }
    if ("literal" in node) return literal(values, naming, name);
    if ("record" in node) return this.#record(type, name);
    if ("ref" in node) throw new TypeError(`unexpected reference to ${node.ref}`);

    const elements = parts.map((part) => this.#element(part));
    if ("union" in node) return anyOf(elements);
    if ("tuple" in node) {
      const out: Keywords = { maxItems: elements.length, minItems: elements.length, type: "array" };
      // JSON Schema does not allow an empty list of elements.
      if (elements.length > 0) out["prefixItems"] = elements;
      return out;
    }
    if ("list" in node) return { items: elements[0] ?? {}, ...sizes("Items", node.list), type: "array" };
    const key: Keywords = { ...elements[0] };
    const value: Keywords = elements[1] ?? {};
    const out: Keywords = {
      additionalProperties: Object.keys(value).length === 0 ? true : value,
      ...sizes("Properties", node.map),
      type: "object",
    };
    // A name is always text.
    delete key["type"];
    if (Object.keys(key).length > 0) out["propertyNames"] = key;
    return out;
  }

  #record(type: Type<unknown>, name: string | undefined): Keywords {
    const { parts, fields = [], naming } = detailsOf(type);
    const properties: [string, Keywords][] = [];
    const required: string[] = [];
    fields.forEach((field, i) => {
      const part = parts[i];
      if (!part) return;
      properties.push([field, this.#property(field, part)]);
      if (!hasDefault(part)) required.push(field);
    });
    const out: Keywords = { ...described(naming), properties: Object.fromEntries(properties), type: "object" };
    if (this.#isTitled) {
      const title = titleOf(naming, name);
      if (title !== undefined) out["title"] = title;
    } else {
      out["additionalProperties"] = false;
      required.sort(byCodePoint);
    }
    if (!this.#isTitled || required.length > 0) out["required"] = required;
    return out;
  }

  #property(name: string, type: Type<unknown>): Keywords {
    const out = this.#annotated(type);
    if (this.#isTitled && !Object.hasOwn(out, "title") && !hasOwnTitle(out)) out["title"] = derivedTitle(name);
    if (hasDefault(type)) out["default"] = defaultOf(name, type);
    // Pydantic leaves out what the definition already says. A definition around this field has no body yet.
    const target = this.#bodies.get(targetOf(out) ?? "");
    if (!target) return out;
    return Object.fromEntries(
      Object.entries(out).filter(([key, value]) => !(Object.hasOwn(target, key) && same(value, target[key]))),
    );
  }
}

function scalar(of: Extract<TypeNode, { readonly scalar: string }>["scalar"]): Keywords {
  switch (of) {
    case "JSON":
      // An empty schema accepts everything.
      return {};
    case "NULL":
      return { type: "null" };
    case "BOOLEAN":
      return { type: "boolean" };
    case "NUMBER":
      return { type: "number" };
    case "DECIMAL":
      return { anyOf: [{ type: "number" }, { type: "string" }] };
    case "TIMESTAMP":
      return { format: "date-time", type: "string" };
  }
}

const LITERAL_TYPES = { TEXT: "string", INTEGER: "integer", NUMBER: "number", BOOLEAN: "boolean" } as const;

function literal(values: readonly string[], naming: Naming | undefined, name: string | undefined): Keywords {
  const items = values.map(readJson);
  const type = LITERAL_TYPES[literalScalar(values)];
  const title = titleOf(naming, name);
  // Only an enum has a name, and pydantic always gives it a title.
  if (title !== undefined) return { ...described(naming), enum: items, title, type };
  const [only] = items;
  return items.length === 1 && only !== undefined ? { const: only, type } : { enum: items, type };
}

/** One of several schemas, without unions inside the union. */
function anyOf(schemas: readonly Keywords[]): Keywords {
  const options = new Map<string, Keywords>();
  for (const option of schemas.flatMap((schema) => optionsOf(schema) ?? [schema])) {
    options.set(canonicalJson(option), option);
  }
  const [only, ...others] = options.values();
  return only && others.length === 0 ? { ...only } : { anyOf: [...options.values()] };
}

/** The options of a schema that says nothing else. `t.annotate` checks that they are objects. */
function optionsOf(schema: Keywords): readonly Keywords[] | undefined {
  const options = schema["anyOf"];
  if (Object.keys(schema).length !== 1 || !Array.isArray(options)) return undefined;
  return options as readonly Keywords[];
}

function sizes(what: string, of: { readonly minLength?: number; readonly maxLength?: number }): Keywords {
  const out: Keywords = {};
  if (of.minLength !== undefined) out[`min${what}`] = of.minLength;
  if (of.maxLength !== undefined) out[`max${what}`] = of.maxLength;
  return out;
}

const described = (naming: Naming | undefined): Keywords =>
  naming?.description === undefined ? {} : { description: naming.description };

function describe(schema: Keywords, annotation: Annotation<unknown> | undefined): Keywords {
  const out = { ...schema };
  if (annotation?.title !== undefined) out["title"] = annotation.title;
  if (annotation?.description !== undefined) out["description"] = annotation.description;
  return { ...out, ...annotation?.schema };
}

function targetOf(schema: Keywords): string | undefined {
  const reference = schema["$ref"];
  return typeof reference === "string" ? reference.slice(DEFINITIONS.length) : undefined;
}

/** Whether a definition describes the value, or the value of an optional type. */
function hasOwnTitle(schema: Keywords): boolean {
  const options = schema["anyOf"];
  if (!Array.isArray(options)) return Object.hasOwn(schema, "$ref");
  const [first, second] = options;
  return options.length === 2 && same(second, { type: "null" }) && membersOf(first)?.has("$ref") === true;
}

const same = (one: unknown, other: unknown) => canonicalJson(one) === canonicalJson(other);

function titleOf(naming: Naming | undefined, name: string | undefined): string | undefined {
  return typeof naming?.title === "string" ? naming.title : name;
}

/** Capitalize a name like `str.title()` in Python, where a digit or underscore also ends a word. */
function derivedTitle(name: string): string {
  let out = "";
  let inWord = false;
  for (const char of name) {
    const upper = char.toUpperCase();
    // Some letters, such as ß, have no single capital letter.
    out += inWord ? char.toLowerCase() : [...upper].length === 1 ? upper : char;
    inWord = /[\p{Lowercase}\p{Uppercase}\p{Lt}]/u.test(char);
  }
  return out.replaceAll("_", " ").trim();
}

/** The order of UTF-8 bytes. JavaScript compares UTF-16 units instead. */
const byCodePoint = (one: string, other: string) => Buffer.compare(Buffer.from(one), Buffer.from(other));
