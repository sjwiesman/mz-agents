"""Cases across restarts, stops, failures and children.

The module's Simulation runs maintenance every 0.3 s, so every scenario here
also checks that maintenance never changes an outcome.
"""

from __future__ import annotations

import itertools
import json
import time
from collections.abc import Callable, Iterator
from datetime import timedelta
from typing import Any

import pytest
from pydantic import BaseModel

from examples.workflows.refunds import app
from mz_workflows import (
    Action,
    ChildTimeoutError,
    Ctx,
    EffectError,
    Idempotent,
    Workflow,
    action,
    observable,
    view,
)
from mz_workflows.protocol.keys import child_result_key
from mz_workflows.runtime.sealer import Sealer
from mz_workflows.testing import Simulation

pytestmark = pytest.mark.usefixtures("mz")


class Order(BaseModel):
    sku: str


class Shipment(BaseModel):
    order_id: str
    sku: str


class Recall(BaseModel):
    order_id: str


class Decision(BaseModel):
    ship: bool


class Flag(BaseModel):
    n: int


ship_orders = view("ship.orders", key="order_id", row=Order)
decisions = view("ship.decisions", key="order_id", row=Decision)
flags = view("f.flags", key="id", row=Flag)
pool_wants = view("pool.wants", key="case_id", row=Decision)
dispatch_flags = view("d.flags", key="id", row=Flag)

shipping = Workflow("shipping", cases=ship_orders, grace=timedelta(0))


@action("wh.recall", key=("order_id",), idempotency=Idempotent(ttl=timedelta(hours=1)))
def recall(args: Recall, idempotency_key: str) -> None: ...


@action(
    "wh.ship",
    key=("order_id",),
    idempotency=Idempotent(ttl=timedelta(hours=1)),
    undo=recall,
    undo_args=lambda s, _: Recall(order_id=s.order_id),
)
def ship(args: Shipment, idempotency_key: str) -> None: ...


@shipping.run
async def decide(ctx: Ctx, order: Order) -> dict:
    d = ctx.rows(decisions).get(ctx.key)
    if d is None or not d.ship:
        return {"shipped": False}
    try:
        await ctx.maintain(ship, Shipment(order_id=ctx.key, sku=order.sku))
    except EffectError:
        return {"shipped": False, "failed": True}
    return {"shipped": True}


class Errand(BaseModel):
    id: str


errand = Workflow("errand")


@action("errand.post", key=("id",), settle=timedelta(hours=1))
def post(args: Errand, idempotency_key: str) -> None: ...


@errand.run
def run(ctx: Ctx, inp: dict) -> str:
    ctx.commit(post, Errand(id=ctx.key))
    return "posted"


# A body that returns the flag it read. `during_run` hooks run inside its
# invocation, after its read and before the runtime records it.
flagged = Workflow("flagged")
during_run: list[Callable[[], None]] = []


@flagged.run
def finish_on_flag(ctx: Ctx, inp: dict) -> dict:
    n = ctx.rows(flags)[ctx.key].n
    while during_run:
        during_run.pop()()
    return ctx.end({"flag": n})


# Two cases that ship one shared order: equal args, so one effect with two owners.
pool = Workflow("pool")


@pool.run
async def share(ctx: Ctx, inp: dict) -> str:
    w = ctx.rows(pool_wants).get(ctx.key)
    if w is None or not w.ship:
        return "kept back"
    await ctx.maintain(ship, Shipment(order_id="o9", sku="shared"))
    return "shipped"


# A parent that may stop on an approval before it reaches its child, whose
# effect waits out a settle window.
courier = Workflow("courier")


@courier.run
async def deliver(ctx: Ctx, inp: dict) -> str:
    await ctx.commit(post, Errand(id=ctx.key))
    return ctx.end("delivered")


dispatch = Workflow("dispatch", children=[courier])


@dispatch.run
async def send(ctx: Ctx, inp: dict) -> str:
    f = ctx.rows(dispatch_flags).get(ctx.key)
    if f is not None and f.n > 0:
        await ctx.approval("go", show={"n": f.n})
    return await ctx.child(courier, ctx.key, {})


# A child that always fails, and a parent that does not catch it.
brittle = Workflow("brittle")


@brittle.run
async def crack(ctx: Ctx, inp: dict) -> str:
    raise RuntimeError("cracked")


careful = Workflow("careful", children=[brittle])


@careful.run
async def lean(ctx: Ctx, inp: dict) -> str:
    return ctx.end(await ctx.child(brittle, ctx.key, {}))


# A child that waits for a person, and a parent that stops waiting for it and
# ends.
slow = Workflow("slow")


@slow.run
async def wait_for_ok(ctx: Ctx, inp: dict) -> str:
    await ctx.approval("ok", show={"case": ctx.key})
    await ctx.commit(ship, Shipment(order_id=ctx.key, sku="late"))
    return ctx.end("shipped late")


impatient = Workflow("impatient", children=[slow])


@impatient.run
async def ask_slow(ctx: Ctx, inp: dict) -> str:
    try:
        return ctx.end(await ctx.child(slow, ctx.key, {}, timeout=timedelta(hours=1)))
    except ChildTimeoutError:
        return ctx.end("timed out")


class Count(BaseModel):
    n: int


# A child whose result its parents keep for an hour, six seconds at the
# module's time scale. Each run of its body asks an observable for a new count.
counter = Workflow("counter")


@observable("counter.next")
async def next_count(what: str) -> Count:
    raise NotImplementedError


@counter.run
async def count(ctx: Ctx, inp: None) -> int:
    return ctx.end((await ctx.observe(next_count, "count")).n)


RETAIN = timedelta(hours=1)
keeper = Workflow("keeper")


@keeper.run
async def keep(ctx: Ctx, inp: dict) -> int:
    return ctx.end(await ctx.child(counter, "retained", output=int, retain=RETAIN))


@pytest.fixture(scope="module")
def sim() -> Iterator[Simulation]:
    with Simulation(
        app.wf,
        app.fraud_review,
        shipping,
        errand,
        flagged,
        pool,
        courier,
        dispatch,
        brittle,
        careful,
        slow,
        impatient,
        counter,
        keeper,
        actions=[app.refund, app.reship, app.send_email, ship, recall, post],
        observables=[app.track, app.classify, app.decide, app.risk_vote, app.write_reply, next_count],
        views=[app.orders, app.payments, app.policy, app.signals, decisions, flags, pool_wants, dispatch_flags],
        maintenance_every=timedelta(seconds=0.3),
    ) as sim:
        sim.table(app.policy).insert(
            {"policy_id": "default", "auto_limit_cents": 20000, "fraud_review_over_cents": 100000}
        )
        sim.observable(app.classify).returns(app.Intent(kind="damaged", claims=["broken"]))
        sim.observable(app.write_reply).returns("Thanks for writing in.")
        yield sim


def order(sim: Simulation, order_id: str, total: int = 40000) -> None:
    sim.table(app.orders).insert({"order_id": order_id, "total_cents": total, "tracking_no": None})
    sim.table(app.payments).insert({"order_id": order_id, "refunded_cents": 0, "open_chargeback": False})


def ticket(sim: Simulation, case_id: str, order_id: str) -> None:
    sim.cases(app.wf).insert(
        {
            "case_id": case_id,
            "order_id": order_id,
            "customer_id": "cust-1",
            "channel": "email",
            "body": "it arrived broken",
        }
    )


def latest_output(sim: Simulation, workflow: Workflow, case_id: str) -> object:
    """The output of the case's latest run: what it currently decides, sealed or not."""
    rows = sim._query("SELECT output FROM latest WHERE workflow = %s AND case_id = %s", [workflow.name, case_id])
    return rows[0][0] if rows else None


def asked_by(sim: Simulation, case_id: str, queue: str | None = None) -> list:
    """The open approvals of the case, including those its steps asked: a step
    runs as a child case whose ID starts with `<case>/`."""
    return [a for a in sim.approvals(queue) if a.case_id == case_id or a.case_id.startswith(f"{case_id}/")]


def shipped(sim: Simulation, a: Action, order_id: str) -> list[str]:
    return [k for args, k, ok in sim.action(a).log if args.order_id == order_id and ok]


def test_maintain_undoes_an_effect_the_body_no_longer_declares(sim: Simulation) -> None:
    sim.table(decisions).insert({"order_id": "s-1", "ship": True})
    sim.cases(shipping).insert({"order_id": "s-1", "sku": "blender"})
    sim.settle()
    assert len(shipped(sim, ship, "s-1")) == 1

    sim.table(decisions).update("s-1", ship=False)
    sim.settle()
    assert len(shipped(sim, recall, "s-1")) == 1 and len(shipped(sim, ship, "s-1")) == 1
    assert latest_output(sim, shipping, "s-1") == {"shipped": False}


def test_shared_effect_not_orphaned_while_another_case_declares_it(sim: Simulation) -> None:
    """A case that stops declaring an effect another case still declares leaves it
    alone. Once no case declares it, it is undone."""
    sim.table(pool_wants).insert({"case_id": "c1", "ship": True})
    sim.table(pool_wants).insert({"case_id": "c2", "ship": True})
    sim.start(pool, "c1")
    sim.start(pool, "c2")
    sim.settle()
    assert len(shipped(sim, ship, "o9")) == 1

    sim.table(pool_wants).update("c1", ship=False)
    sim.settle()
    assert latest_output(sim, pool, "c1") == "kept back"
    assert shipped(sim, recall, "o9") == []

    sim.table(pool_wants).update("c2", ship=False)
    sim.settle()
    assert len(shipped(sim, recall, "o9")) == 1


def test_child_effect_held_while_parent_redecides(sim: Simulation) -> None:
    """A parent re-run that suspends before reaching its child keeps the child, but
    the child's effect may not pass the gate until the parent reaches it again."""

    def posted() -> list:
        return [a for a in sim.action(post).calls() if a.id == "p15"]

    sim.table(dispatch_flags).insert({"id": "p15", "n": 0})
    sim.start(dispatch, "p15")
    sim.settle()
    assert [e["status"] for e in sim.effects(post) if e["args"] == {"id": "p15"}] == ["emitted"]

    sim.table(dispatch_flags).update("p15", n=1)
    sim.settle()
    assert sim._query("SELECT case_id FROM unsettled WHERE workflow = 'courier' AND case_id = 'p15'") == [("p15",)]
    sim.advance(timedelta(hours=2))
    assert posted() == []
    assert ("held by a re-deciding owner",) in sim._query("SELECT why FROM held WHERE action = 'errand.post'")

    (request,) = [a for a in sim.approvals() if a.case_id == "p15"]
    sim.respond(request, "approved")
    sim.settle()
    assert len(posted()) == 1
    assert latest_output(sim, dispatch, "p15") == "delivered"


def test_child_failure_raises(sim: Simulation) -> None:
    sim.start(careful, "p2")
    sim.settle()
    res = sim.result(careful, "p2")
    assert res is not None and res.error.startswith("ChildFailedError")


def test_child_timeout_and_a_sealed_parent_keeps_its_child(sim: Simulation) -> None:
    """A parent that stops waiting for its child and ends still owns the
    child, which runs to its end, maintenance notwithstanding."""
    sim.start(impatient, "p3")
    sim.settle()
    sim.advance(timedelta(hours=2))
    res = sim.result(impatient, "p3")
    assert res is not None and res.output == "timed out"

    deadline = time.monotonic() + 10
    while sim._query(
        "SELECT count(*) FROM retired_runs r JOIN runs USING (run_id) "
        "WHERE runs.workflow = 'impatient' AND runs.case_id = 'p3'"
    ) == [(0,)]:
        assert time.monotonic() < deadline, "the parent's run never retired"
        time.sleep(0.1)
    time.sleep(1)  # Maintenance runs every 0.3 s.
    sim.settle()
    (request,) = [a for a in sim.approvals() if a.case_id == "p3"]
    sim.respond(request, "approved")
    sim.settle()
    assert len(shipped(sim, ship, "p3")) == 1
    res = sim.result(slow, "p3")
    assert res is not None and res.output == "shipped late"


def test_approval_is_a_request(sim: Simulation) -> None:
    sim.table(dispatch_flags).insert({"id": "p16", "n": 1})
    sim.start(dispatch, "p16")
    sim.settle()
    (req,) = [a for a in sim.approvals() if a.case_id == "p16"]
    assert sim._query("SELECT kind FROM requests WHERE fingerprint = %s", [req.fingerprint]) == [("person",)]
    assert (req.name, req.show) == ("go", {"n": 1})


def test_stop_withdraws_a_commit_before_admission(sim: Simulation) -> None:
    sim.start(errand, "e-1")
    sim.settle()
    sim.stop(errand, "e-1")
    sim.advance(timedelta(hours=1))
    assert [a for a in sim.action(post).calls() if a.id == "e-1"] == []


def test_a_step_waiting_on_a_row_reruns_when_it_appears(sim: Simulation) -> None:
    sim.observable(app.decide).returns(app.Remedy(kind="refund", amount_cents=4000, rationale="damaged"))
    ticket(sim, "late-order", "o-late")  # The triage step gets the order row, which is not there yet.
    sim.settle()
    assert sim.result(app.wf, "late-order") is None

    order(sim, "o-late")
    sim.advance(timedelta(seconds=30))
    res = sim.result(app.wf, "late-order")
    assert res is not None and res.status == "done"
    assert [r.amount_cents for r in sim.action(app.refund).applied() if r.order_id == "o-late"] == [4000]


def test_a_restart_loses_nothing_and_repeats_nothing(sim: Simulation) -> None:
    sim.observable(app.decide).returns(app.Remedy(kind="refund", amount_cents=30000, rationale="damaged"))
    order(sim, "o-restart")
    ticket(sim, "restart", "o-restart")
    sim.settle()
    decided = len(sim.observable(app.decide).calls())
    (request,) = asked_by(sim, "restart", "refunds")

    sim.restart()
    sim.respond(request, "approved")
    sim.advance(timedelta(seconds=30))
    res = sim.result(app.wf, "restart")
    assert res is not None and res.status == "done" and res.output["kind"] == "refund"
    assert len(sim.observable(app.decide).calls()) == decided  # Answered calls stay answered.
    assert [r.amount_cents for r in sim.action(app.refund).applied() if r.order_id == "o-restart"] == [30000]


def test_a_restart_recovers_effects_left_mid_flight(sim: Simulation) -> None:
    """An attempt that may have run is retried with the same key if the action is
    idempotent, and goes to an operator otherwise. A reservation whose effect no
    longer holds is released."""

    def plant(effect_id: str, action: str, key: str, args: dict, *states: str) -> None:
        for state in states:
            sim.conn.execute(
                "INSERT INTO outbox (workflow, effect_id, action, key, args, state, at) "
                "VALUES ('order_exception', %s, %s, %s, %s::jsonb, %s, %s::text::mz_timestamp)",
                [effect_id, action, key, json.dumps(args), state, str(sim._now())],
            )

    def state(effect_id: str) -> str:
        row = sim.conn.execute("SELECT state FROM effect_state WHERE effect_id = %s", [effect_id]).fetchone()
        assert row is not None
        return row[0]

    refund_id, email_id, gone_id = "a" * 32, "b" * 32, "c" * 32
    refund_args = {"order_id": "o-mid", "amount_cents": 700}
    plant(refund_id, app.refund.name, '["o-mid"]', refund_args, "admitted", "attempting")
    plant(
        email_id,
        app.send_email.name,
        '["mid","resolution"]',
        {"case_id": "mid", "purpose": "resolution", "customer_id": "c", "body": "hi"},
        "admitted",
        "attempting",
    )
    plant(gone_id, app.refund.name, '["o-gone"]', {"order_id": "o-gone", "amount_cents": 1}, "admitted")

    sim.restart()
    sim.settle()
    assert [(args.order_id, k) for args, k, _ in sim.action(app.refund).log if args.order_id == "o-mid"] == [
        ("o-mid", refund_id)
    ]
    assert state(email_id) == "unknown" and not [a for a in sim.action(app.send_email).calls() if a.case_id == "mid"]
    assert state(gone_id) == "released"


def test_finish_over_stale_read_reruns(sim: Simulation) -> None:
    """A returning run whose read changed before it was recorded does not end the
    case. The body re-runs on the new value, and that run's output is the result."""
    sim.table(flags).insert({"id": "s1", "n": 1})
    during_run.append(lambda: sim.table(flags).update("s1", n=2))
    sim.start(flagged, "s1")
    sim.settle()
    assert during_run == []
    res = sim.result(flagged, "s1")
    assert res is not None and res.output == {"flag": 2}


def test_seal_recovered_after_restart(sim: Simulation, monkeypatch: pytest.MonkeyPatch) -> None:
    """A runtime that stops between reserving a seal and rechecking it leaves the
    reservation. The next runtime rechecks it on start and seals the case."""
    recheck = Sealer._sealable
    crashed: list[str] = []

    async def crash_once(self: Sealer, *args: Any) -> str | None:
        if not crashed:
            crashed.append("reserved")
            raise RuntimeError("stopped after reserving")
        return await recheck(self, *args)

    monkeypatch.setattr(Sealer, "_sealable", crash_once)
    sim.table(flags).insert({"id": "s2", "n": 7})
    sim.start(flagged, "s2")
    sim.settle()
    assert crashed and sim.result(flagged, "s2") is None
    reserved = "SELECT count(*) FROM seal_state WHERE state = 'reserved'"
    assert sim._query(reserved) == [(1,)]

    sim.restart()
    sim.settle()
    res = sim.result(flagged, "s2")
    assert res is not None and res.output == {"flag": 7}
    assert sim._query(reserved) == [(0,)]


def test_child_retain_expires(sim: Simulation) -> None:
    """A child declared with `retain=` keeps its result for that long after it sealed. Then its
    `result:case:` key disappears, maintenance archives it, and the next parent that declares it runs it
    again."""
    counts = itertools.count(1)
    sim.observable(next_count).returns(lambda what: Count(n=next(counts)))
    assert sim.start(keeper, "k1").result(timedelta(seconds=30)).output == 1
    key = child_result_key("counter", "retained")
    assert sim._query("SELECT val ->> 'output' FROM current WHERE key = %s", [key]) == [("1",)]
    lifetime = round(RETAIN / sim.time_scale / timedelta(milliseconds=1))
    assert sim._query(
        "SELECT expires_at::text::bigint - at::text::bigint FROM finished "
        "WHERE workflow = 'counter' AND case_id = 'retained'"
    ) == [(lifetime,)]
    sim.advance(RETAIN)
    deadline = time.monotonic() + 30
    while (
        sim._query("SELECT 1 FROM current WHERE key = %s", [key])
        or sim._query("SELECT 1 FROM archive_runs WHERE workflow = 'counter' AND case_id = 'retained'") == []
    ):
        assert time.monotonic() < deadline, "the expired child was not archived"
        time.sleep(0.1)
    assert sim.start(keeper, "k2").result(timedelta(seconds=30)).output == 2
    res = sim.result(keeper, "k1")
    assert res is not None and res.output == 1


def test_maintenance_runs(sim: Simulation) -> None:
    """The scenarios above re-ran bodies, so maintenance had superseded runs to delete."""
    deadline = time.monotonic() + 10

    def stale() -> int:
        row = sim.conn.execute("SELECT count(*) FROM stale_runs").fetchone()
        assert row is not None
        return row[0]

    while stale() > 0:
        assert time.monotonic() < deadline, "maintenance did not delete the superseded runs"
        time.sleep(0.1)
