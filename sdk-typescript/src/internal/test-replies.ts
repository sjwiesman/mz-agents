// What a function asks the test kit for, and what the test says to it. testing.ts exports all of it.
import type { AnySaga, AnyViewAgent } from "../advanced.js";
import type { AnyAction } from "../definitions.js";
import { type MeasuredReply, type ModelReply, type ModelRequest, Scripted } from "../models.js";
import type {
  Change,
  ModelSource,
  PageSource,
  Question,
  ReadSource,
  RowFunction,
  ViewSource,
} from "./test-definitions.js";

/** Something that a function asked the runtime for. */
export type TestRequest =
  /** It read a row of a view, or the result of another function. */
  | { readonly kind: "read"; readonly source: ReadSource; readonly key: string }
  | { readonly kind: "commit"; readonly action: AnyAction; readonly target: unknown }
  | {
      readonly kind: "maintain";
      readonly action: AnyAction;
      readonly target: unknown;
      /** When the hold becomes permanent. Absent if it never does. */
      readonly promoteAfterMs?: number;
    }
  /** A saga reverses the step that had this target. */
  | { readonly kind: "compensate"; readonly action: AnyAction; readonly target: unknown }
  | { readonly kind: "observe"; readonly observable: Question; readonly input: unknown }
  /** An agent asks for one turn. */
  | { readonly kind: "model"; readonly model: ModelSource; readonly request: ModelRequest };

/** Name a request in an error, without its values. */
export function describe(request: TestRequest): string {
  return `${request.kind} of ${definitionOf(request).name}`;
}

function definitionOf(request: TestRequest): { readonly name: string } {
  switch (request.kind) {
    case "read":
      return request.source;
    case "observe":
      return request.observable;
    case "model":
      return request.model;
    default:
      return request.action;
  }
}

export type ReplyContent =
  | { readonly kind: "value"; readonly value: unknown }
  | { readonly kind: "json"; readonly json: string }
  | { readonly kind: "absent" | "pending" }
  | { readonly kind: "refused" | "unknown"; readonly reason: string };

/** What a test says to a request. */
export class Reply {
  readonly content: ReplyContent;

  private constructor(content: ReplyContent) {
    this.content = Object.freeze(content);
    Object.freeze(this);
  }

  /** A row, result, receipt or answer. The kit checks it against the type that the request has. */
  static value(value: unknown): Reply {
    return new Reply({ kind: "value", value });
  }

  /**
   * A value as JSON in any spelling. The result of a saga or an agent has no other form:
   *
   *     Reply.json('{"status": "succeeded", "value": "receipt-1"}')
   */
  static json(json: string): Reply {
    return new Reply({ kind: "json", json });
  }

  /** There is no row. It fits only a read. */
  static absent(): Reply {
    return new Reply({ kind: "absent" });
  }

  /** There is no answer yet, so the run ends where the function waits for it. */
  static pending(): Reply {
    return new Reply({ kind: "pending" });
  }

  /** The action did not happen, or an observable or a model has no answer. It does not fit a read. */
  static refused(reason: string): Reply {
    return new Reply({ kind: "refused", reason });
  }

  /** Nobody knows whether the action happened. It does not fit a read. */
  static unknown(reason: string): Reply {
    return new Reply({ kind: "unknown", reason });
  }
}

/**
 * Stands in for the runtime while a function runs. Return undefined to leave a request to the next
 * responder. An error ends the run, and the function cannot handle it.
 */
export type Responder = (request: TestRequest) => Reply | undefined | Promise<Reply | undefined>;

/** A plain value, or a Reply that says something else. */
export type Answer<T> = T | Reply | Promise<T | Reply>;

function read<Row>(
  source: ViewSource<Row>,
  answer: (key: string) => Answer<NoInfer<Row> | undefined>,
): Responder;
function read<Item>(
  source: PageSource<Item>,
  answer: (key: string) => Answer<NoInfer<Item> | undefined>,
): Responder;
function read<Output>(
  source: RowFunction<"workflow" | "decision", unknown, Output>,
  answer: (key: string) => Answer<NoInfer<Output> | undefined>,
): Responder;
function read(
  source: AnySaga | AnyViewAgent,
  answer: (key: string) => Reply | undefined | Promise<Reply | undefined>,
): Responder;
function read(source: ReadSource, answer: (key: string) => unknown): Responder {
  return async (request) => {
    if (request.kind !== "read" || request.source !== source) return undefined;
    const row = await answer(request.key);
    return row === undefined ? Reply.absent() : settle(row);
  };
}

// In the functions below, a request for the same definition has a value of the type of that definition,
// because the kit read it with that type. This is what the casts rely on.

function commit<Target, Receipt>(
  action: Change<Target, Receipt>,
  answer: (target: Target) => Answer<NoInfer<Receipt>>,
): Responder {
  return async (request) =>
    request.kind === "commit" && request.action === action
      ? settle(await answer(request.target as Target))
      : undefined;
}

function maintain<Target, Receipt>(
  action: Change<Target, Receipt>,
  answer: (target: Target, promoteAfterMs: number | undefined) => Answer<NoInfer<Receipt>>,
): Responder {
  return async (request) =>
    request.kind === "maintain" && request.action === action
      ? settle(await answer(request.target as Target, request.promoteAfterMs))
      : undefined;
}

function compensate<Target>(
  action: Change<Target>,
  answer: (target: Target) => Answer<null | undefined | void> = () => null,
): Responder {
  return async (request) => {
    if (request.kind !== "compensate" || request.action !== action) return undefined;
    const done: unknown = await answer(request.target as Target);
    return settle(done ?? null);
  };
}

function observe<Input, Output>(
  observable: Question<Input, Output>,
  answer: (input: Input) => Answer<NoInfer<Output>>,
): Responder {
  return async (request) =>
    request.kind === "observe" && request.observable === observable
      ? settle(await answer(request.input as Input))
      : undefined;
}

function model(
  source: ModelSource,
  answer: Scripted | ((request: ModelRequest) => Answer<ModelReply | MeasuredReply>),
): Responder {
  return async (request) => {
    if (request.kind !== "model" || request.model !== source) return undefined;
    const turn = await (answer instanceof Scripted ? answer.reply(request.request) : answer(request.request));
    return settle(!(turn instanceof Reply) && "reply" in turn ? turn.reply : turn);
  };
}

function settle(answer: unknown): Reply {
  return answer instanceof Reply ? answer : Reply.value(answer);
}

/**
 * Makes responders that answer the requests for one definition. A value has the type of the definition.
 *
 *     kit.answering(
 *       on.read(rates, (zone) => (zone === "West" ? { price: 4 } : undefined)),
 *       on.commit(book, (order) => (order.boxes > 5 ? Reply.refused("full") : "truck-7")),
 *     )
 */
export const on = Object.freeze({
  /**
   * Answer reads of a view or of the results of a function. Undefined means that there is no row. A page
   * gives one item for each key.
   */
  read,
  commit,
  maintain,
  /** Answer the reversal of a saga step. Without a function it succeeds. */
  compensate,
  observe,
  /** Answer the turns of an agent with a function or with `scripted`. */
  model,
});
