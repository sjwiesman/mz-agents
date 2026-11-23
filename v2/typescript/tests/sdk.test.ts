import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import { Ctx, Decimal, Endpoint, Workflow, action, dumps, loads, raw } from "../src/index.js";
import { Core } from "../src/core.js";

function request(): Record<string, unknown> {
  return { protocol: 1, invocation_id: "00000000-0000-0000-0000-000000000001", round: 1, code_version: "v1",
    workflow: "w", case_id: "c", reason: "test", read_at: 1000, snapshot: { values: { "input:w/c": null }, absent: [] }, models: { default: "m1" }, timers: {} };
}
function subset(actual: unknown, expected: unknown): void {
  if (Array.isArray(expected)) {
    assert.ok(Array.isArray(actual)); assert.equal(actual.length, expected.length);
    expected.forEach((value, index) => subset(actual[index], value));
  } else if (expected !== null && typeof expected === "object" && !(expected instanceof Decimal)) {
    for (const [key, value] of Object.entries(expected)) subset((actual as Record<string, unknown>)[key], value);
  } else assert.equal(dumps(actual), dumps(expected));
}
const traces = loads(readFileSync(new URL("../../../tests/traces.json", import.meta.url), "utf8")) as {name: string; request: unknown; manifest: unknown; steps: {command: Record<string, unknown>; expected: unknown}[]}[];
for (const trace of traces) test(`shared trace: ${trace.name}`, () => {
  const core = new Core(dumps(trace.request), dumps(trace.manifest));
  for (const step of trace.steps) subset(core.send(step.command.op as string, step.command), step.expected);
});

test("call rounds preserve exact decimals and do not re-emit answered calls", async () => {
  const wf = new Workflow("w"); wf.run(async ctx => await ctx.model("hello"));
  const endpoint = new Endpoint([wf], { codeVersion: "v1" });
  const req = request();
  const needs = await endpoint.invoke(req);
  const key = (needs.missing as string[])[0];
  req.snapshot = { values: { "input:w/c": null }, absent: [key] };
  const pending = await endpoint.invoke(req);
  assert.equal(pending.status, "pending"); assert.equal((pending.calls as unknown[]).length, 1);
  req.snapshot = { values: { "input:w/c": null, [key]: { result: new Decimal("0.10000000000000000001") } }, absent: [] };
  const done = await endpoint.invoke(dumps(req));
  assert.equal(String(done.output), "0.10000000000000000001"); assert.deepEqual(done.calls, []);
});

test("catch cannot turn a needs signal into success", async () => {
  const wf = new Workflow("w");
  wf.run(async ctx => { try { return await ctx.model("hello"); } catch { return "wrong"; } });
  const res = await new Endpoint([wf], { codeVersion: "v1" }).invoke(request());
  assert.equal(res.status, "needs"); assert.equal(res.output, null);
});

test("all executes steps in order and Rust owns their seals", async () => {
  const wf = new Workflow("w");
  const choose = wf.step("choose", (_ctx, n: number) => n + 1);
  wf.run(async ctx => await ctx.all(ctx.step(choose, [1], {key: "a"}), ctx.step(choose, [2], {key: "b"})));
  const ep = new Endpoint([wf], {codeVersion: "v1"}); const req = request();
  const absent: string[] = []; req.snapshot = { values: {"input:w/c": null}, absent };
  let res;
  for (let i = 0; i < 8; i++) { res = await ep.invoke(req); if (res.status !== "needs") break; absent.push(...res.missing as string[]); }
  assert.equal(res!.status, "done"); assert.deepEqual(res!.output, [2,3]); assert.equal((res!.scopes_done as unknown[]).length, 2);
});

test("each and loop keep state and emit iteration seals", async () => {
  const wf = new Workflow("w");
  wf.run(async ctx => {
    const each = ctx.each("items", [1,2], 0);
    for await (const it of each) it.state += it.item;
    const loop = ctx.loop("count", each.state);
    for await (const it of loop) { it.state++; if (it.state >= 5) it.stop(); }
    return loop.state;
  });
  const ep = new Endpoint([wf], {codeVersion:"v1"}), req = request(), absent: string[] = [];
  req.snapshot = { values: {"input:w/c":null}, absent };
  let res;
  for (let i = 0; i < 8; i++) { res = await ep.invoke(req); if (res.status !== "needs") break; absent.push(...res.missing as string[]); }
  assert.equal(res!.status,"done"); assert.equal(res!.output,5); assert.equal((res!.scopes_done as unknown[]).length,4);
});

test("action declaration identities match Python fixture", async () => {
  const refund = action("refund", {key:["id"],args:raw, idempotency:{kind:"not_idempotent"}}, () => "receipt");
  const wf = new Workflow("w"); wf.run(ctx => {ctx.act(refund,{id:"order"}); return "declared";});
  const res = await new Endpoint([wf],{codeVersion:"v1",actions:[refund]}).invoke(request());
  const trace = traces.find(t => t.name === "action defaults do not change identity")!;
  const expected = trace.steps[0].expected as {value:{effect_id:string}};
  assert.equal((res.effects as {effect_id:string}[])[0].effect_id,expected.value.effect_id);
});

test("foreign sets and rounded large integers are rejected", () => {
  assert.throws(() => dumps(new Set([1])));
  assert.throws(() => dumps(9007199254740993));
  assert.equal(dumps(9007199254740993n),"9007199254740993");
});

test("core derives and serves a hold check", async () => {
  const guarded = action("guarded", {key:["id"],args:raw,idempotency:{kind:"not_idempotent"}}, () => null);
  guarded.holdWhile(() => true);
  const wf = new Workflow("w"); wf.run(() => null);
  const ep = new Endpoint([wf],{codeVersion:"v1",actions:[guarded]});
  const req = request(); req.workflow = "hold:guarded";
  req.snapshot = {values:{"input:hold:guarded/c":{args:{id:"o"}}}, absent:[]};
  const res = await ep.invoke(req);
  assert.equal(res.status,"done"); assert.equal(res.output,true); assert.equal(res.finished,false);
});

test("automatic undo workflow compensates its target", async () => {
  const cancel = action("cancel", {key:["id"],args:raw,idempotency:{kind:"not_idempotent"}}, () => null);
  const book = action("book", {key:["id"],args:raw,idempotency:{kind:"not_idempotent"},undo:cancel}, () => null);
  const wf = new Workflow("w"); wf.run(() => null);
  const ep = new Endpoint([wf],{codeVersion:"v1",actions:[book,cancel]});
  const req = request(); req.workflow = "undo:book";
  const values = {"input:undo:book/c":{effect_id:"a".repeat(32),args:{id:"o"},result:null}};
  req.snapshot = {values, absent:[]};
  const needs = await ep.invoke(req); assert.equal(needs.status,"needs");
  req.snapshot = {values,absent:needs.missing};
  const res = await ep.invoke(req); assert.equal(res.status,"pending");
  assert.equal((res.effects as {compensates:string}[])[0].compensates,"a".repeat(32));
});

test("version mismatch has a structured native error", async () => {
  const wf = new Workflow("w"); wf.run(() => null);
  const req = request(); req.code_version = "wrong";
  await assert.rejects(() => new Endpoint([wf],{codeVersion:"v1"}).invoke(req), {name:"VersionMismatch"});
});

test("integer and decimal wire values retain their distinct identity encodings", () => {
  assert.equal(loads("9007199254740993"),9007199254740993n);
  assert.ok(loads("0.10000000000000000001") instanceof Decimal);
});
