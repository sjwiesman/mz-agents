// The portable types of rows, arguments, targets, receipts and results.
//
// A type exists twice. TypeScript checks the code of the application against `T`, and the Rust core
// checks each value against the schema, which `schemaOf` returns to the rest of the SDK.

type Empty = Readonly<Record<string, never>>;

/** The fields of `mz_workflows_contracts.Type`. */
export type TypeNode =
  | { readonly text: Empty }
  | { readonly integer: Empty }
  | { readonly scalar: "BOOLEAN" | "NULL" }
  | { readonly record: { readonly fields: readonly { readonly name: string; readonly type: TypeNode }[] } }
  | { readonly tuple: { readonly items: readonly TypeNode[] } };

/** The fields of `mz_workflows_contracts.Schema`. */
export interface Schema {
  readonly root: TypeNode;
}

// Only the compiler sees this property. It ties a Type to the values that it describes.
declare const valueType: unique symbol;

/** The type of a portable value. The members of `t` make these. */
export class Type<T, Kind extends string = string> {
  declare readonly [valueType]: T;
  readonly kind: Kind;
  readonly #schema: Schema;

  constructor(kind: Kind, root: TypeNode) {
    this.kind = kind;
    this.#schema = Object.freeze({ root });
    Object.freeze(this);
  }

  static schemaOf(type: Type<unknown>): Schema {
    return type.#schema;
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
  return Object.freeze({ root: { tuple: { items: types.map((type) => schemaOf(type).root) } } });
}

type Fields = Readonly<Record<string, Type<unknown>>>;
type RecordOf<F extends Fields> = { readonly [Name in keyof F]: Infer<F[Name]> };

function record<F extends Fields>(fields: F): RecordType<RecordOf<F>> {
  const nodes = Object.entries(fields).map(([name, type]) => ({ name, type: schemaOf(type).root }));
  return new Type<RecordOf<F>, "record">("record", { record: { fields: nodes } });
}

/**
 * The types that a definition can use.
 *
 *     const Order = t.record({ id: t.text, zone: t.text, boxes: t.integer });
 *     type Order = Infer<typeof Order>;
 */
export const t = Object.freeze({
  text: new Type<string, "text">("text", { text: {} }),
  /** A safe integer. The SDK refuses a number that JavaScript would round. */
  integer: new Type<number, "integer">("integer", { integer: {} }),
  boolean: new Type<boolean, "boolean">("boolean", { scalar: "BOOLEAN" }),
  null: new Type<null, "null">("null", { scalar: "NULL" }),
  /** An object with exactly these fields. */
  record,
});
