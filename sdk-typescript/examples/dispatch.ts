// Lets an agent hold a dock for each load. The account of the load pays for the tokens.
// tests/conformance/embedded/agent_workflow.py and sdk-java/example/shipping/Dispatch.java build the same
// artifact and take the same arguments.
//
//     node sdk-typescript/build/examples/dispatch.js ARTIFACT           write the artifact
//     node sdk-typescript/build/examples/dispatch.js ARTIFACT WS_URL    serve it
import {
  type MeasuredReply,
  ModelReply,
  type ModelRequest,
  agent,
  allocation,
  application,
  model,
  pool,
  scripted,
  t,
  tool,
  view,
} from "../src/index.js";
import { exportOrServe } from "./command.js";

export const Load = t.record({ id: t.text, account: t.text, notes: t.text });
export const Slot = t.record({ load: t.text, dock: t.text });

// The titles give the model the same JSON Schemas as the Python worker does.
export const Dock = t.record({ text: t.annotate(t.text, { default: "north" }) }, { name: "Dock", title: true });
export const Answer = t.record({ message: t.text }, { name: "Answer", title: true });

export const loads = view("app.loads", { key: "id", row: Load });
export const docks = pool("docks", { limit: 2 });
export const tokens = pool("tokens", { limit: 100_000 });

/** Holds a dock for a load. The runtime carries it out without a provider. */
export const reserve = allocation("reserve", {
  target: Slot,
  key: ["load", "dock"],
  limitedBy: [docks],
  reserveAfterMs: 0,
});

export const holdDock = tool("hold_dock", {
  description: "Hold the dock with this name.",
  args: Dock,
  output: t.text,
  maintains: [reserve],
});

const script = scripted(reply);

export const planner = model("model", { version: script.version, limitedBy: [tokens], reserveAfterMs: 0 });

export const dispatcher = agent("dispatcher", {
  over: loads,
  model: planner,
  output: Answer,
  instructions: "Hold one dock and report it.",
  tools: [holdDock],
  maintains: [reserve],
});

export const definition = application("dispatch-1", dispatcher);

/** Calls the tool in the first turn and repeats its answer in the second. */
function reply({ history }: ModelRequest): MeasuredReply {
  const last = history.at(-1);
  if (!last) return { reply: ModelReply.call("hold_dock", {}), tokens: 30 };
  const [result] = last.results;
  if (!result) throw new Error("the tool call has no result");
  // The tool returns text, and so does a call that failed.
  return { reply: ModelReply.answer({ message: result.content.read(t.text) }), tokens: 50 };
}

/** Bind the code. */
export function dispatch() {
  return definition
    .bindings()
    .bind(reserve, { rules: (slot) => [docks.take(slot.dock, 1)] })
    .bind(planner, {
      adapter: script,
      rules: (turn) => [tokens.estimate(turn.account, turn.bound)],
    })
    .bind(dispatcher, {
      prompt: (load) => `Find a dock. ${load.notes}`,
      account: (load) => load.account,
      tools: {
        hold_dock: async (ctx, load, { text }) => {
          const held = await ctx.maintain(reserve, { load: load.id, dock: text });
          return `${held.load} holds ${held.dock}`;
        },
      },
    });
}

if (import.meta.main) await exportOrServe(definition, dispatch);
