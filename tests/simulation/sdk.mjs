// Execute the TypeScript SDK's built package on the Wasm worker core.
import { createInterface } from "node:readline";
import { action, application, saga, t, view, workflow } from "../../sdk-typescript/dist/index.js";
import { Reply, WorkerTestKit } from "../../sdk-typescript/dist/testing.js";

const order = t.record({ id: t.text });
const orders = view("app.orders", { key: "id", row: order });
const steps = ["pick", "pack", "send"].map(name =>
  action(name, { target: order, receipt: t.text, key: "id", timeoutMs: 5000, compensable: true })
);
const sell = saga("sell", { over: orders, output: t.text, commits: steps });
const alarms = view("app.alarms", { key: "id", row: t.record({ id: t.text, due: t.integer }) });
const wake = workflow("wake", { over: orders, output: t.text, reads: [alarms] });
const need = workflow("need", { over: orders, output: t.text, reads: [alarms] });
const app = application("campaign", sell, wake, need).bindings().bind(wake, async (ctx, row) => {
  const alarm = await ctx.rows(alarms).get(row.id);
  if (!alarm) return "absent";
  await ctx.sleepUntil(new Date(alarm.due));
  return "awake/" + (await ctx.readAt()).getTime();
}).bind(need, async (ctx, row) => {
  const alarm = await ctx.rows(alarms).getOrWait(row.id);
  await ctx.sleepUntil(new Date(alarm.due));
  return "awake/" + (await ctx.readAt()).getTime();
}).bind(sell, async (ctx, row) => {
  await ctx.commit(steps[0], row);
  await ctx.commit(steps[1], row);
  return await ctx.commit(steps[2], row);
});
for (const step of steps) app.bind(step, { apply: () => "", compensate: () => {} });
const kit = WorkerTestKit.of(app);

for await (const line of createInterface({ input: process.stdin })) {
  const [id, replies, due, how] = line.split(" ");
  if (due !== undefined) {
    const alarm = await kit.at(new Date(Number(replies))).answering(() => {
      if (due === "pending") return Reply.pending();
      if (due === "absent") return Reply.absent();
      return Reply.value({ id, due: Number(due) });
    }).run(how === "need" ? need : wake, { id });
    const [read] = alarm.requests;
    if (alarm.requests.length !== 1 || read.kind !== "read" || read.source !== alarms || read.key !== id) {
      throw new Error("unexpected read for " + line);
    }
    let status = alarm.end.kind;
    if (status === "waiting" && alarm.end.missing) {
      status = "missing/" + alarm.end.missing.source.name + "/" + alarm.end.missing.key;
    }
    if (status === "sleeping") status += "/" + alarm.end.until.getTime();
    if (status === "finished") status = alarm.result();
    console.log("read/" + id + " " + status);
    continue;
  }
  const run = await kit.answering(({ kind, action }) => {
    const undo = kind === "compensate";
    switch (replies[steps.indexOf(action) + (undo ? 3 : 0)]) {
      case "p": return Reply.pending();
      case "u": return Reply.unknown("lost");
      case "r": return Reply.refused("closed");
      case "s": return Reply.value(undo ? null : action.name + "-" + id);
      default: throw new Error(line);
    }
  }).run(sell, { id });
  const trace = run.requests.map(({ kind, action, target }) =>
    (kind === "commit" ? "+" : "-") + action.name + "/" + target.id
  );
  let outcome = run.end.kind;
  if (outcome === "finished") {
    const { status, value, failedAction, compensation, reason } = run.result();
    outcome = [status, value, failedAction, compensation, reason].filter(x => x !== undefined).join("/");
  }
  console.log(trace.join(",") + " " + outcome);
}
