// Asks an agent for a suggestion. A proposal leaves the action for a human to approve.
// sdk-java/example/shipping/Advice.java builds the same artifact and takes the same arguments.
//
//     node sdk-typescript/build/examples/advice.js ARTIFACT           write the artifact
//     node sdk-typescript/build/examples/advice.js ARTIFACT WS_URL    serve it
import {
  ModelReply,
  action,
  agent,
  application,
  model,
  t,
  tool,
  view,
  workflow,
} from "../src/index.js";
import { exportOrServe } from "./command.js";

export const Case = t.record({ id: t.text });
export const Answer = t.record({ message: t.text });

export const cases = view("app.cases", { key: "id", row: Case });

export const refund = action("refund", { target: Case, receipt: t.text, key: "id", timeoutMs: 10_000 });

/** Proposes a refund and never makes one. */
export const suggest = tool("suggest", { description: "Suggest a refund.", args: Case, proposes: refund });

export const desk = model("desk", { version: "scripted-1" });

export const advisor = agent("advisor", {
  subject: Case,
  model: desk,
  output: Answer,
  instructions: "Help the customer.",
  tools: [suggest],
});

export const advise = workflow("advise", { over: cases, output: t.text, agents: [advisor] });

export const definition = application("advice-1", advise);

/** Bind the code. The model plays two fixed turns. */
export function advice() {
  return definition
    .bindings()
    .bind(refund, {
      apply: () => {
        throw new Error("a proposal must never issue a refund");
      },
    })
    .bind(desk, {
      adapter: {
        version: desk.version,
        reply: ({ history }) =>
          history.length === 0
            ? ModelReply.calls([{ id: "first", tool: "suggest", arguments: { id: "A" } }])
            : ModelReply.answer({ message: "check" }),
      },
    })
    .bind(advisor, {
      tools: { suggest: (_ctx, subject) => subject },
    })
    .bind(advise, async (ctx, row) => {
      const run = await ctx.run(advisor, row, "Where is my order?");
      switch (run.kind) {
        case "answered":
          return run.output.message;
        case "stopped":
          return "unanswered";
      }
    });
}

if (import.meta.main) await exportOrServe(definition, advice);
