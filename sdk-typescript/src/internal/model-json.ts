// JSON values that keep the exact numbers of their text, for the parts of a turn that have no static type.
import { type Type, schemaOf } from "../schema.js";
import { read, sharedCore } from "./codec.js";
import { stringify } from "./plan.js";

// The library of TypeScript 5.9 does not declare this function of Node.
const { rawJSON } = JSON as JSON & { rawJSON(text: string): object };

/** What `Json.of` takes: a Json, a plain object or list, or a primitive that JSON has. */
export type JsonInput = object | string | number | bigint | boolean | null;

/**
 * A JSON value, such as the arguments that a model wrote or a JSON Schema.
 *
 * Embed it in a larger object and pass that to JSON.stringify, which writes it without a change to any
 * number. Use `value` or `read` to look inside.
 */
export class Json {
  /** The JSON text. Nothing has checked the text of `fromText`. */
  readonly text: string;

  private constructor(text: string) {
    this.text = text;
    Object.freeze(this);
  }

  /**
   * Convert a value as JSON.stringify does, and a bigint to an integer. A number that JavaScript could have
   * rounded is a RangeError.
   */
  static of(value: JsonInput): Json {
    return value instanceof Json ? value : new Json(stringify(value));
  }

  /**
   * Take JSON text as a model wrote it, without a check. A reply with malformed JSON stops the run with
   * `schema`.
   */
  static fromText(text: string): Json {
    return new Json(text);
  }

  /**
   * The value as plain objects, lists and primitives. An integer that JavaScript would round is a
   * RangeError, and malformed text is a SyntaxError.
   */
  value(): unknown {
    return JSON.parse(this.text, (_key, value: unknown, context?: { source?: string }) => {
      if (typeof value === "number" && !Number.isSafeInteger(value) && /^-?\d+$/.test(context?.source ?? "")) {
        throw new RangeError("the value has an integer that a JavaScript number cannot hold");
      }
      return value;
    });
  }

  /** The value after a check against a type, as in `result.content.read(Receipt)`. */
  read<T>(type: Type<T>): T {
    // The core has just checked the value against the schema of T.
    return read(sharedCore(), this.text, schemaOf(type)) as T;
  }

  /** For JSON.stringify, which cannot write the bigints of a plain parse. */
  toJSON(): unknown {
    return JSON.parse(this.text, (_key, value: unknown, context?: { source?: string }) =>
      typeof value === "number" && context?.source !== undefined ? rawJSON(context.source) : value,
    );
  }
}
