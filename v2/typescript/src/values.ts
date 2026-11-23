import { LosslessNumber, isLosslessNumber, parse, stringify } from "lossless-json";

export { LosslessNumber as Decimal };
export type Value = null | boolean | number | bigint | string | LosslessNumber | Value[] | { [key: string]: Value };
export type Document = { [key: string]: Value };

export function loads(text: string): unknown {
  return parse(text, null, { parseNumber: (text: string) => {
    const number = Number(text);
    if (/^-?\d+$/.test(text)) return Number.isSafeInteger(number) ? number : BigInt(text);
    return new LosslessNumber(text);
  } });
}

export function normalize(value: unknown, identity = false): Value {
  if (value === null || typeof value === "string" || typeof value === "boolean" || typeof value === "bigint") return value;
  if (typeof value === "number") {
    if (!Number.isFinite(value) || (Number.isInteger(value) && !Number.isSafeInteger(value))) {
      throw new TypeError("Use bigint or Decimal for large/exact numbers; nonfinite numbers are forbidden");
    }
    return value;
  }
  if (isLosslessNumber(value)) return identity ? value.toString() : value;
  if (value instanceof Date) return value.toISOString();
  if (Array.isArray(value)) return value.map(item => normalize(item, identity));
  if (value instanceof Set || value instanceof Map) throw new TypeError("Use JSON objects and ordered arrays");
  if (typeof value === "object" && Object.getPrototypeOf(value) === Object.prototype) {
    return Object.fromEntries(Object.entries(value).map(([key, item]) => [key, normalize(item, identity)]));
  }
  throw new TypeError("Value is not JSON serializable");
}

export function dumps(value: unknown): string {
  const text = stringify(normalize(value));
  if (text === undefined) throw new TypeError("Value is not JSON serializable");
  return text;
}

export interface Codec<T> {
  schema: Document;
  parse(value: unknown): T;
}
export const raw: Codec<unknown> = { schema: {}, parse: value => value };
