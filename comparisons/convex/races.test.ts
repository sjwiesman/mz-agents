/**
 * The interleavings of `comparisons/REACTIVITY.md`, run for Convex on
 * convex-test (an in-process mock of the backend, with the real workflow,
 * workpool and convex-helpers code). Source rows are written through
 * `mirror.apply`, the mutation the CDC bridge calls, so the triggers run.
 * Service stubs are replaced by recorders.
 *
 *     npm test
 *
 * convex-test runs one function at a time. A Convex transaction is
 * serializable (https://docs.convex.dev/database/advanced/occ), so a change
 * that overlaps a workflow's mutation is equivalent to one committed just
 * before it or just after it. The race tests run both orders.
 */
import workflowTest from "@convex-dev/workflow/test";
import { convexTest } from "convex-test";
import { afterEach, beforeEach, expect, test, vi } from "vitest";
import { api } from "./convex/_generated/api";
import schema from "./convex/schema";
import { PermanentFailure, services, type Ticket } from "./convex/services";

const modules = import.meta.glob("./convex/**/*.ts");
const HOUR = 3_600_000;
const DAY = 24 * HOUR;

type T = ReturnType<typeof convexTest>;
let t: T;
let CALLS: [string, string, string][];
let MAILS: [string, string, string][];
let HOOKS: Record<string, () => Promise<void>>;

async function hook(name: string) {
  const h = HOOKS[name];
  delete HOOKS[name];
  if (h) await h();
}

beforeEach(() => {
  vi.useFakeTimers();
  // A test-harness artifact: convex-test schedules with setTimeout, which
  // fires a delay over 2^31 - 1 ms (24.8 days) at once. The real scheduler has
  // no such limit, so clamp the delay instead of firing it.
  const fakeSetTimeout = globalThis.setTimeout;
  globalThis.setTimeout = ((cb: () => void, ms?: number) =>
    fakeSetTimeout(cb, Math.min(ms ?? 0, 2 ** 31 - 1))) as typeof setTimeout;
  process.env.CDC_SECRET = "s";
  t = convexTest(schema, modules);
  workflowTest.register(t, "workflow");
  CALLS = [];
  MAILS = [];
  HOOKS = {};
  const record = (what: string) => async (subject: string, key: string) => {
    await hook(`${what}:${subject}`);
    if (!CALLS.some((c) => c[0] === what && c[1] === subject && c[2] === key)) CALLS.push([what, subject, key]);
  };
  services.llm.remedy = async (tk: Ticket) => {
    await hook(`model:${tk.order_id}`);
    const asked = /refund \$(\d+)/.exec(tk.body);
    return asked ? { kind: "refund", amount_cents: Number(asked[1]) * 100 } : { kind: "reply_only", amount_cents: 0 };
  };
  services.payments.refund = async (order_id, amount, key) => {
    await hook(`refund:${order_id}`);
    await record("refund")(order_id, `${amount}:${key}`);
  };
  services.payments.reverseRefund = async (order_id, amount, key) => record("reverse")(order_id, `${amount}:${key}`);
  services.mail.send = async (c, subject, body) => void MAILS.push([c, subject, body]);
  services.carrier.reship = async (order_id) => `TRK-${order_id}`;
  services.warehouse.hold = record("hold");
  services.warehouse.release = record("release");
  services.perks.grant = record("grant");
  services.perks.revoke = record("revoke");
});

afterEach(() => {
  vi.useRealTimers();
});

/** Let the workpool run everything that is due, advancing a few seconds. */
async function drain(rounds = 60) {
  for (let i = 0; i < rounds; i++) {
    vi.advanceTimersByTime(100);
    await t.finishInProgressScheduledFunctions();
  }
}

async function put(table: any, key: string, row: Record<string, unknown> | null) {
  await t.mutation(api.mirror.apply, { secret: "s", table, key, row });
}

const calls = (subject: string, what?: string) =>
  CALLS.filter((c) => c[1] === subject || c[1].startsWith(`${subject}:`) || (what && c[0] === what)).map((c) => c[0]);
const refunds = (order_id: string) => CALLS.filter((c) => c[0] === "refund" && c[1] === order_id);
const reversals = (order_id: string) => CALLS.filter((c) => c[0] === "reverse" && c[1] === order_id);
const mails = (tk: Ticket) => MAILS.filter((m) => m[1] === `Ticket ${tk.ticket_id}`).map((m) => m[2]);

// ---------------------------------------------------------------- S2c

async function ticket(n: string, dollars: number): Promise<Ticket> {
  await put("refund_policy", "default", { id: "default", auto_limit_cents: 20_000 });
  await put("orders", `o-${n}`, { order_id: `o-${n}`, customer_id: "k", total_cents: 100_000, tracking_no: null });
  await put("payment_state", `o-${n}`, { order_id: `o-${n}`, refunded_cents: 0, open_chargeback: false });
  return { ticket_id: `t-${n}`, order_id: `o-${n}`, customer_id: "k", body: `Broken, please refund $${dollars}` };
}

const chargeback = (order_id: string, open: boolean) =>
  put("payment_state", order_id, { order_id, refunded_cents: 0, open_chargeback: open });
const awaiting = async (tk: Ticket) =>
  (await t.query(api.s2c_chargeback.pending, {})).some((r) => r.ticket_id === tk.ticket_id);

test("I1 opens before the decision", async () => {
  const tk = await ticket("i1", 40);
  await chargeback(tk.order_id, true);
  await t.mutation(api.s2c_chargeback.submit, { ticket: tk });
  await drain();
  expect(refunds(tk.order_id)).toEqual([]);
  expect(mails(tk)).toEqual([expect.stringContaining("chargeback")]);
});

test("I2 opens while a person is asked, then clears", async () => {
  const tk = await ticket("i2", 300);
  await t.mutation(api.s2c_chargeback.submit, { ticket: tk });
  await drain();
  expect(await awaiting(tk)).toBe(true);
  await chargeback(tk.order_id, true);
  expect(await awaiting(tk)).toBe(false); // Withdrawn in the CDC write's own transaction.
  await expect(t.mutation(api.s2c_chargeback.decide, { ticket_id: tk.ticket_id, approved: true })).rejects.toThrow();
  await chargeback(tk.order_id, false);
  expect(await awaiting(tk)).toBe(true);
  await t.mutation(api.s2c_chargeback.decide, { ticket_id: tk.ticket_id, approved: true });
  await drain();
  expect(refunds(tk.order_id).length).toBe(1);
  expect(reversals(tk.order_id)).toEqual([]);
  expect(mails(tk)).toEqual(["We refunded 300.00."]);
});

test("I2b the four-hour deadline does not restart, and no answer declines", async () => {
  const tk = await ticket("i2b", 300);
  await t.mutation(api.s2c_chargeback.submit, { ticket: tk });
  await drain();
  await chargeback(tk.order_id, true);
  await chargeback(tk.order_id, false);
  vi.advanceTimersByTime(4 * HOUR);
  await drain();
  expect(refunds(tk.order_id)).toEqual([]);
  expect(mails(tk)).toEqual([expect.stringContaining("could not approve")]);
});

test("I3 opens after the decision, before the refund is sent", async () => {
  const tk = await ticket("i3", 40);
  HOOKS[`model:${tk.order_id}`] = () => chargeback(tk.order_id, true);
  await t.mutation(api.s2c_chargeback.submit, { ticket: tk });
  await drain();
  expect(refunds(tk.order_id)).toEqual([]);
  expect(mails(tk)).toEqual([expect.stringContaining("chargeback")]);
});

test("I4 opens during the provider call", async () => {
  const tk = await ticket("i4", 40);
  HOOKS[`refund:${tk.order_id}`] = () => chargeback(tk.order_id, true);
  await t.mutation(api.s2c_chargeback.submit, { ticket: tk });
  await drain();
  expect(refunds(tk.order_id).length).toBe(1);
  expect(reversals(tk.order_id).length).toBe(1);
});

test("I5 opens after the refund", async () => {
  const tk = await ticket("i5", 40);
  await t.mutation(api.s2c_chargeback.submit, { ticket: tk });
  await drain();
  expect(refunds(tk.order_id).length).toBe(1);
  await chargeback(tk.order_id, true);
  await drain();
  expect(reversals(tk.order_id).length).toBe(1);
  expect(mails(tk)).toEqual(["We refunded 40.00.", expect.stringContaining("reversed")]);
});

test("I6 opens after the refund and clears at once; I7 then opens again", async () => {
  const tk = await ticket("i6", 40);
  await t.mutation(api.s2c_chargeback.submit, { ticket: tk });
  await drain();
  await chargeback(tk.order_id, true);
  await chargeback(tk.order_id, false);
  await drain();
  expect(reversals(tk.order_id)).toEqual([]); // The claim reads the flag again.
  await chargeback(tk.order_id, true); // Still watching.
  await drain();
  expect(reversals(tk.order_id).length).toBe(1);
});

test("I7 during the approval, open and clear back to back: one request, one refund, one mail", async () => {
  const tk = await ticket("i7", 300);
  await t.mutation(api.s2c_chargeback.submit, { ticket: tk });
  await drain();
  await chargeback(tk.order_id, true);
  await chargeback(tk.order_id, false);
  await t.mutation(api.s2c_chargeback.decide, { ticket_id: tk.ticket_id, approved: true });
  await drain();
  expect(refunds(tk.order_id).length).toBe(1);
  expect(mails(tk)).toEqual(["We refunded 300.00."]);
});

test("I8 the change commits just before or just after the ticket is registered", async () => {
  // Before: the workflow's first read sees it.
  const a = await ticket("i8a", 40);
  await chargeback(a.order_id, true);
  await t.mutation(api.s2c_chargeback.submit, { ticket: a });
  await drain();
  expect(refunds(a.order_id)).toEqual([]);
  // After the registration, before the workflow's first step ran: the refund
  // claim sees it.
  const b = await ticket("i8b", 40);
  await t.mutation(api.s2c_chargeback.submit, { ticket: b });
  await chargeback(b.order_id, true);
  await drain();
  expect(refunds(b.order_id)).toEqual([]);
  // After the refund: the trigger sees the ticket and the refund is reversed.
  const c = await ticket("i8c", 40);
  await t.mutation(api.s2c_chargeback.submit, { ticket: c });
  await drain();
  await chargeback(c.order_id, true);
  await drain();
  expect(reversals(c.order_id).length).toBe(1);
});

// ---------------------------------------------------------------- S3c

const surveys = () => MAILS.map((m) => m[1]);
const reship = (n: string) =>
  t.mutation(api.s3c_delivery.startReship, { ticket_id: `t-${n}`, order_id: `o-${n}`, customer_id: "k" });
const ship = (n: string, status: string) => put("shipments", `TRK-o-${n}`, { tracking_no: `TRK-o-${n}`, status });

test("W1 delivered before the wait starts", async () => {
  await ship("w1", "delivered");
  await reship("w1");
  await drain();
  expect(surveys()).toEqual(["How did we do?"]);
});

test("W2 delivered during the wait", async () => {
  await reship("w2");
  await ship("w2", "in_transit");
  await drain();
  expect(surveys()).toEqual([]);
  await ship("w2", "delivered");
  await drain();
  expect(surveys()).toEqual(["How did we do?"]);
});

test("W3 the delivery commits just before or just after the wait is registered", async () => {
  // Just before `register`: the reship call is the last thing before it.
  services.carrier.reship = async (order_id) => {
    if (order_id === "o-w3a") await ship("w3a", "delivered");
    return `TRK-${order_id}`;
  };
  await reship("w3a");
  await drain();
  expect(surveys()).toEqual(["How did we do?"]);
  // Just after `register`, before the workflow awaits the event: buffered.
  await reship("w3b");
  for (let i = 0; i < 60 && !(await t.run(async (ctx) => (await ctx.db.query("waits").collect()).length)); i++) {
    vi.advanceTimersByTime(100);
    await t.finishInProgressScheduledFunctions();
  }
  await ship("w3b", "delivered");
  await drain();
  expect(surveys()).toEqual(["How did we do?", "How did we do?"]);
});

test("W4 never delivered", async () => {
  await reship("w4");
  await drain();
  vi.advanceTimersByTime(7 * DAY);
  await drain();
  expect(surveys()).toEqual(["Sorry for the delay"]);
});

test("W6 delivered, then lost, with no time between", async () => {
  await reship("w6");
  await drain();
  await ship("w6", "delivered");
  await ship("w6", "lost");
  await drain();
  expect(surveys()).toEqual(["How did we do?"]);
});

// ---------------------------------------------------------------- S9

const recall = (o: string) => put("recalled_orders", o, { order_id: o, customer_id: "k" });
const lift = (o: string) => put("recalled_orders", o, null);

test("F1 F2 F5 F7 join, leave, rejoin with an equal row", async () => {
  await recall("f1");
  await recall("f2");
  await drain();
  expect([calls("f1"), calls("f2")]).toEqual([["hold"], ["hold"]]);
  await lift("f2");
  await drain();
  expect(calls("f2")).toEqual(["hold", "release"]);
  await recall("f2");
  await drain();
  expect(calls("f2")).toEqual(["hold", "release", "hold"]);
  expect(MAILS.length).toBe(3);
});

test("F3 leaves before its hold is sent", async () => {
  await recall("f3");
  await lift("f3");
  await drain();
  expect(calls("f3")).toEqual(["hold", "release"]);
});

test("F4 leaves during the hold call", async () => {
  HOOKS["hold:f4"] = () => lift("f4");
  await recall("f4");
  await drain();
  expect(calls("f4")).toEqual(["hold", "release"]);
});

test("F6 deleted and inserted again with no time between", async () => {
  await recall("f6");
  await drain();
  await lift("f6");
  await recall("f6");
  await drain();
  expect(calls("f6").sort()).toEqual(["hold", "hold", "release"]);
});

// ---------------------------------------------------------------- S10

const tier = (c: string, value: string) => put("customers", c, { customer_id: c, tier: value });

test("E1 to E3 and E6: grant, revoke, grant again, three gold periods", async () => {
  await tier("e1", "gold");
  await t.mutation(api.s10_gold_perk.start, { customer_id: "e1" });
  await drain();
  expect(calls("e1")).toEqual(["grant"]);
  for (const [value, expected] of [
    ["standard", ["grant", "revoke"]],
    ["gold", ["grant", "revoke", "grant"]],
    ["standard", ["grant", "revoke", "grant", "revoke"]],
    ["gold", ["grant", "revoke", "grant", "revoke", "grant"]],
  ] as const) {
    await tier("e1", value);
    await drain();
    expect(calls("e1")).toEqual(expected);
  }
});

test("E4 gold, standard, gold with no time between", async () => {
  await tier("e4", "gold");
  await t.mutation(api.s10_gold_perk.start, { customer_id: "e4" });
  await drain();
  await tier("e4", "standard");
  await tier("e4", "gold");
  await drain();
  expect(calls("e4")).toEqual(["grant", "revoke", "grant"]);
});

test("E5 downgraded during the grant call", async () => {
  await tier("e5", "gold");
  HOOKS["grant:e5"] = () => tier("e5", "standard");
  await t.mutation(api.s10_gold_perk.start, { customer_id: "e5" });
  await drain();
  expect(calls("e5")).toEqual(["grant", "revoke"]);
});

test("E7 the membership year ends", async () => {
  await tier("e7", "gold");
  await t.mutation(api.s10_gold_perk.start, { customer_id: "e7" });
  await drain();
  vi.advanceTimersByTime(366 * DAY);
  await drain();
  await tier("e7", "standard");
  await drain();
  expect(calls("e7")).toEqual(["grant"]); // The perk lapses with the membership, outside this workflow.
});
