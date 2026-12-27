// How requests and handlers end.
import { whole } from "./rules.js";

/**
 * The action definitely did not happen.
 *
 * `commit` and `maintain` reject with it, and a function can catch it to choose a fallback. A handler
 * throws it only if nothing happened and nothing will. The runtime stores the message.
 */
export class Refused extends Error {
  override readonly name: string = "Refused";
}

/**
 * An observable has no answer for this input.
 *
 * `observe` rejects with it. The handler of an observable throws it, and the runtime stores the message. In
 * the handler of an action it is an error like any other, because it does not say what the action did.
 */
export class ObservationFailed extends Refused {
  override readonly name: string = "ObservationFailed";
}

/** A handler did nothing, and a later attempt can work. The runtime stores the message and tries again. */
export class Retryable extends Error {
  override readonly name = "Retryable";
}

/**
 * Nobody knows whether the action happened.
 *
 * If it leaves a function, the function pauses until somebody settles the outcome. A `lookup` handler
 * throws it to be asked again. The runtime stores the message.
 */
export class Unknown extends Error {
  override readonly name = "Unknown";
}

/** What is known about a request after a wait. */
export type Outcome<R> =
  | { readonly kind: "returned"; readonly result: R }
  | { readonly kind: "refused"; readonly reason: string }
  | { readonly kind: "unknown"; readonly reason: string };

/** A request that a function has made and not yet waited for. It belongs to that run of the function. */
export interface Effect<out R> {
  /** The result. It rejects as the direct request does, with Refused, ObservationFailed or Unknown. */
  wait(): Promise<R>;
  /**
   * What is known without waiting. It is undefined until a wait has brought an outcome. After `all` rejects,
   * it tells which of the requests failed.
   */
  outcome(): Promise<Outcome<R> | undefined>;
}

/** A result and how much of an estimate the call really used. `measured` makes these. */
export class Measured<out T> {
  readonly value: T;
  readonly usage: number;

  constructor(value: T, usage: number) {
    this.value = value;
    this.usage = whole("usage", usage, 0);
    Object.freeze(this);
  }
}

/** Return a result with its usage, which replaces what `Pool.estimate` held for the call. */
export function measured<T>(value: T, usage: number): Measured<T> {
  return new Measured(value, usage);
}
