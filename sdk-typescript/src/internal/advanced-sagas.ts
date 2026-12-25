// Runs the body of a saga, and then what the core decides after a step without a receipt.
import type { AnySaga, SagaResult } from "../advanced.js";
import type { AnyAction } from "../definitions.js";
import { Unknown } from "../effects.js";
import { schemaOf } from "../schema.js";
import { type GeneratedFunction, settle, toJson } from "./advanced-host.js";
import { read, write } from "./codec.js";
import type { Core } from "./core.js";
import type { Host } from "./host.js";
import { text } from "./model-wire.js";
import { Plan, asObject, parse } from "./plan.js";
import type { Answer } from "./wire.js";

/** A SagaHandler without its static types. */
export type AnySagaHandler = (ctx: never, row: never) => unknown;

/** Ends the body after a step without a receipt. The plan knows why. */
class Stopped extends Error {
  override readonly name = "Stopped";

  constructor() {
    super("a step of this saga was refused or is unknown, so it cannot go on");
  }
}

/** The workflow of a saga. Its argument is the row. */
export function sagaFunction(saga: AnySaga, handler: AnySagaHandler): GeneratedFunction {
  return async (host, row) => {
    const { core } = host;
    const plan = new Plan(core, "saga", {});
    const context = Object.freeze({ commit: commitWith(host, saga, plan) });
    let value: unknown;
    try {
      value = await handler(context as never, read(core, row, schemaOf(saga.over.row)) as never);
    } catch (error) {
      if (plan.kind === "proceed") throw error;
      // The step decides how the saga ends, and not what its body made of the error.
      if (!(error instanceof Stopped)) console.error(`cleanup of saga ${saga.name} failed`, error);
    }
    while (plan.kind === "reverse") {
      const { action, handle } = plan.fields;
      const answer = await host.request(`reversal of ${text(action)}`, async () => {
        const reversal = await host.ask({ compensate: { handle } });
        return settle(host, reversal.handle);
      });
      plan.send("reversed", { answer: outcome(answer) });
    }
    switch (plan.kind) {
      case "proceed":
        return toJson(core, { status: "succeeded", value: parse(write(core, value, schemaOf(saga.output))) });
      case "compensated":
      case "blocked":
        return toJson(core, { ...plan.fields, status: plan.kind });
      case "pause":
        throw new Unknown(text(plan.fields.reason));
      default:
        throw new Error(`the core planned an unknown step of a saga: ${plan.kind}`);
    }
  };
}

function commitWith(host: Host, saga: AnySaga, plan: Plan) {
  const { core } = host;
  return async (action: AnyAction, target: unknown): Promise<unknown> => {
    if (plan.kind !== "proceed") throw new Stopped();
    if (!saga.commits.includes(action)) {
      throw new TypeError(`saga ${saga.name} does not list the action ${action.name} in commits`);
    }
    const answer = await host.request(`commit of ${action.name}`, async () => {
      const json = write(core, target, schemaOf(action.target));
      const { handle } = await host.ask({ declare: { action: action.name, target: json } });
      const found = await settle(host, handle);
      plan.send("committed", { action: action.name, handle: BigInt(handle ?? 0), answer: outcome(found) });
      return found;
    });
    if (answer.terminal !== "result") throw new Stopped();
    return read(core, answer.result, schemaOf(action.receipt));
  };
}

/** An answer in the form of the plan. */
function outcome(answer: Answer): object {
  switch (answer.terminal) {
    case "result":
      return { result: answer.result, acquired: answer.acquired === true };
    case "refusal":
      return { refusal: answer.refusal };
    case "unknown":
      return { unknown: answer.unknown };
  }
}

/** Read the result that `sagaFunction` writes. */
export function readSagaResult(core: Core, saga: AnySaga, json: string): SagaResult<unknown> {
  const result = asObject(parse(json), "the result of a saga");
  const status = text(result.status);
  switch (status) {
    case "succeeded":
      return { status, value: read(core, toJson(core, result.value), schemaOf(saga.output)) };
    case "compensated":
      return { status, failedAction: text(result.failed_action), reason: text(result.reason) };
    case "blocked":
      return {
        status,
        failedAction: text(result.failed_action),
        compensation: text(result.compensation),
        reason: text(result.reason),
      };
    default:
      throw new TypeError(`a saga does not end as ${status}`);
  }
}
