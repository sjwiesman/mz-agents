// A durable reminder and a decision that reserves a truck. sdk-java/example/shipping/Reminders.java builds
// the same artifact and takes the same arguments.
//
//     node sdk-typescript/build/examples/reminders.js ARTIFACT           write the artifact
//     node sdk-typescript/build/examples/reminders.js ARTIFACT WS_URL    serve it
import { application, decision, pool, t, view, workflow } from "../src/index.js";
import { exportOrServe } from "./command.js";

export const Request = t.record({ id: t.text });

export const requests = view("app.requests", { key: "id", row: Request });
export const trucks = pool("trucks", { limit: 5 });

/** The time at which the reminder ran, in milliseconds. */
export const remind = workflow("remind", { over: requests, output: t.integer });

export const approve = decision("approve", {
  over: requests,
  output: t.text,
  limitedBy: [trucks],
  reserveAfterMs: 0,
});

export const definition = application("reminders-1", remind, approve);

/** Bind the code. */
export function reminders() {
  return definition
    .bindings()
    .bind(remind, async (ctx) => {
      await ctx.sleepUntil(new Date(2_000));
      return (await ctx.readAt()).getTime();
    })
    .bind(approve, {
      rules: () => [trucks.take("all", 1)],
      handle: () => ({ result: "yes", otherwise: "no" }),
    });
}

if (import.meta.main) await exportOrServe(definition, reminders);
