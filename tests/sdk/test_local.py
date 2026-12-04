"""run_step and check_stable: workflow code run in memory, with no engine."""

from __future__ import annotations

import warnings
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from pydantic import BaseModel

from mz_workflows import (
    Ctx,
    Decision,
    EffectFailedError,
    EffectUnknownError,
    Endpoint,
    Idempotent,
    OutcomeUnknownError,
    PermanentError,
    Workflow,
    action,
    observable,
    view,
)
from mz_workflows.protocol.keys import input_key, sealed_key
from mz_workflows.sdk._scopes import step_scope
from mz_workflows.testing import LocalWorld, PeekWarning, check_stable, run_step

NOW = datetime(2026, 11, 10, 12, tzinfo=UTC)


class Ticket(BaseModel):
    order_id: str


class Order(BaseModel):
    total_cents: int


class Payment(BaseModel):
    refunded_cents: int


class Refund(BaseModel):
    order_id: str
    amount_cents: int


class Note(BaseModel):
    case_id: str
    text: str


class Tracking(BaseModel):
    status: str


tickets = view("t.tickets", key="case_id", row=Ticket)
orders = view("t.orders", key="order_id", row=Order)
payments = view("t.payments", key="order_id", row=Payment)


@action("pay.refund", key=("order_id",), settle=timedelta(seconds=1), idempotency=Idempotent(ttl=timedelta(hours=1)))
async def refund(args: Refund, idempotency_key: str) -> str:
    return "rf-1"


@action("mail.send", key=("case_id",), settle=timedelta(seconds=1), idempotency=Idempotent(ttl=timedelta(hours=1)))
async def send(args: Note, idempotency_key: str) -> None:
    return None


@observable("carrier.track")
async def track(order_id: str) -> Tracking:
    return Tracking(status="lost")


def refunded(world, r: Refund) -> str:
    row = world.table(payments).get(r.order_id)
    world.table(payments).update(r.order_id, refunded_cents=row.refunded_cents + r.amount_cents)
    return f"rf-{r.order_id}"


WORLD = {orders: {"o-1": Order(total_cents=4000)}, payments: {"o-1": Payment(refunded_cents=0)}}

# Reads refunded_cents in the body: the refund it declares changes the amount it decides on.
unstable = Workflow("unstable", cases=tickets, grace=timedelta(0))


@unstable.run
async def unstable_body(ctx: Ctx, t: Ticket) -> str:
    order = ctx.rows(orders)[t.order_id]
    paid = ctx.rows(payments)[t.order_id]
    owed = order.total_cents - paid.refunded_cents
    if owed > 0:
        await ctx.commit(refund, Refund(order_id=t.order_id, amount_cents=owed))
    return "refunded"


# The same decision inside a step, which is fixed once it returns.
stable = Workflow("stable", cases=tickets, grace=timedelta(0))


@stable.step
async def owed(ctx: Ctx, order_id: str) -> int:
    return ctx.rows(orders)[order_id].total_cents - ctx.rows(payments)[order_id].refunded_cents


@stable.run
async def stable_body(ctx: Ctx, t: Ticket) -> str:
    amount = await ctx.step(owed, t.order_id)
    if amount > 0:
        receipt = await ctx.commit(refund, Refund(order_id=t.order_id, amount_cents=amount))
        ctx.commit(send, Note(case_id=ctx.key, text=f"refunded {amount}, receipt {receipt}"))
    return "refunded"


def test_run_step_returns_effects() -> None:
    run = run_step(stable, Ticket(order_id="o-1"), rows=WORLD, now=NOW)
    assert run.status == "pending"  # It awaits the refund, which has not happened.
    assert run.effects_of(refund) == [Refund(order_id="o-1", amount_cents=4000)]
    assert sealed_key("stable", "case", step_scope(owed, ["o-1"])) in run.reads  # The step runs inline.

    done = run_step(stable, Ticket(order_id="o-1"), rows=WORLD, answers={refund: "rf-9"}, now=NOW)
    assert done.status == "done" and done.output == "refunded"
    (note,) = done.effects_of(send)
    assert note.text == "refunded 4000, receipt rf-9"


def test_run_step_runs_one_step() -> None:
    run = run_step(owed, "o-1", rows=WORLD)
    assert (run.status, run.output) == ("done", 4000)
    assert set(run.reads) == {
        input_key("stable", "case"),
        sealed_key("stable", "case", step_scope(owed, ["o-1"])),
        "row:t.orders/o-1/total_cents",
        "row:t.payments/o-1/refunded_cents",
    }


pager = Workflow("pager", cases=tickets, grace=timedelta(0))


@observable("pages.get")
async def get_page(n: int) -> int:
    return n


@pager.run
async def paging(ctx: Ctx, t: Ticket) -> int:
    pages = ctx.loop("pages", init=0)
    async for it in pages:
        n = await ctx.observe(get_page, it.index)
        ctx.commit(send, Note(case_id=f"{ctx.key}/{it.index}", text=str(n)))
        it.state += n
        if it.index == 3:
            it.stop()
    return pages.state


def test_run_step_resumes_a_loop_from_its_checkpoint() -> None:
    """Each run starts after the newest sealed iteration, and the effects of
    every sealed iteration stay the case's."""
    run = run_step(pager, Ticket(order_id="o-1"), answers={get_page: lambda n: n * 10})
    assert (run.status, run.output) == ("done", 60)
    assert [n.text for n in run.effects_of(send)] == ["0", "10", "20", "30"]
    assert len([k for k in run.reads if k.startswith("result:")]) == 1  # The last page alone.


def test_check_stable_catches_own_write() -> None:
    with pytest.raises(
        AssertionError, match=r"no longer declares effect pay.refund .*row:t.payments/o-1/refunded_cents"
    ):
        check_stable(unstable, Ticket(order_id="o-1"), WORLD, apply={refund: refunded})
    final = check_stable(stable, Ticket(order_id="o-1"), WORLD, apply={refund: refunded})
    assert final.status == "done"
    assert [e.action for e in final.effects] == ["pay.refund", "mail.send"]
    assert final.effects_of(send)[0].text == "refunded 4000, receipt rf-o-1"


class Remedy(BaseModel):
    kind: str
    amount_cents: int = 0


@observable("llm.pick")
async def pick(prompt: str) -> Remedy:
    raise NotImplementedError


chat = Workflow("chat")


@chat.run
async def chat_body(ctx: Ctx, t: Ticket) -> str:
    tracking, remedy = await ctx.all(
        ctx.observe(track, t.order_id), ctx.observe(pick, f"Pick a remedy for {t.order_id}")
    )
    if remedy.kind != "refund":
        return remedy.kind
    decision = await ctx.approval("refund", show=remedy, queue="refunds")
    if decision.outcome != "approved":
        return "declined"
    try:
        await ctx.commit(refund, Refund(order_id=t.order_id, amount_cents=remedy.amount_cents))
    except EffectFailedError:
        return "failed"
    return f"refunded, parcel {tracking.status}"


def test_answers_by_observable_and_approval() -> None:
    ticket = Ticket(order_id="o-2")
    asked = run_step(chat, ticket, answers={"llm.pick": Remedy(kind="refund", amount_cents=500)})
    assert asked.status == "pending"
    assert [(r.kind, r.name) for r in asked.requests] == [("observe", "carrier.track")]

    waiting = run_step(
        chat, ticket, answers={pick: Remedy(kind="refund", amount_cents=500), track: Tracking(status="lost")}
    )
    assert [(r.kind, r.name) for r in waiting.requests] == [("person", "refund")]

    answers = {
        pick: lambda prompt: Remedy(kind="refund", amount_cents=500 if prompt.endswith("o-2") else 0),
        track: Tracking(status="lost"),
        "refund": Decision(outcome="approved", approver="ann"),
    }
    assert run_step(chat, ticket, answers={**answers, refund: "rf"}).output == "refunded, parcel lost"
    assert run_step(chat, ticket, answers={**answers, refund: RuntimeError("declined")}).output == "failed"
    assert run_step(chat, ticket, answers={**answers, "refund": "rejected"}).output == "declined"


def test_endpoint_lints_changes() -> None:
    from mz_workflows import Changes

    @action(
        "pay.refund2",
        key=("order_id",),
        settle=timedelta(seconds=1),
        idempotency=Idempotent(ttl=timedelta(hours=1)),
        changes=[Changes(payments, "order_id", "refunded_cents")],
    )
    async def refund2(args: Refund, idempotency_key: str) -> None:
        return None

    linted = Workflow("linted", cases=tickets, grace=timedelta(0))

    @linted.run
    async def body(ctx: Ctx, t: Ticket) -> None:
        if ctx.rows(payments)[t.order_id].refunded_cents == 0:
            ctx.commit(refund2, Refund(order_id=t.order_id, amount_cents=1))

    endpoint = Endpoint([linted], actions=[refund2], views=[tickets, payments], code_version="t")
    run = run_step(linted, Ticket(order_id="o-1"), rows=WORLD, endpoint=endpoint)
    assert run.status == "failed" and run.error is not None and "decide inside a step" in run.error


reviewer = Workflow("reviewer")


@reviewer.run
async def review(ctx: Ctx, t: Ticket) -> object:
    return ctx.end("known" if t.order_id in ctx.rows(orders) else "unknown")


parent = Workflow("parent")


@parent.run
async def parent_body(ctx: Ctx, t: Ticket) -> str:
    return await ctx.child(reviewer, t.order_id, t, output=str)


def test_children_run_in_memory_or_from_answers() -> None:
    run = run_step(parent, Ticket(order_id="o-1"), rows=WORLD)
    assert (run.status, run.output, run.finished) == ("done", "known", False)  # Returning keeps the case live.
    assert run_step(parent, Ticket(order_id="o-9"), rows=WORLD).output == "unknown"
    assert run_step(parent, Ticket(order_id="o-1"), answers={reviewer: "answered"}).output == "answered"


timed = Workflow("timed")


@timed.run
async def timed_body(ctx: Ctx, t: Ticket) -> str:
    await ctx.sleep_until(datetime(2020, 1, 1, tzinfo=UTC), name="long-ago")
    return "woke"


def test_a_timer_already_due_fires() -> None:
    """A timer whose deadline is at or before `now` fires, and the case runs again to see it."""
    assert run_step(timed, Ticket(order_id="o-1"), now=NOW).output == "woke"
    assert run_step(timed, Ticket(order_id="o-1"), now=datetime(2019, 1, 1, tzinfo=UTC)).status == "pending"


reshipper = Workflow("reshipper")
ON_UNKNOWN: list[Any] = ["raise"]


@reshipper.run
async def reship_body(ctx: Ctx, t: Ticket) -> str:
    try:
        await ctx.commit(refund, Refund(order_id=t.order_id, amount_cents=1), on_unknown=ON_UNKNOWN[0])
    except EffectUnknownError:
        return "ask an operator"
    except EffectFailedError:
        return "failed"
    return "refunded"


def test_an_unknown_answer_leaves_the_effect_unknown() -> None:
    """An OutcomeUnknownError answer records the effect `unknown`, any other exception `failed`. By
    default awaiting an unknown effect waits for an operator's decision."""
    unknown = {refund: OutcomeUnknownError("timed out")}
    assert run_step(reshipper, Ticket(order_id="o-1"), answers=unknown).output == "ask an operator"
    ON_UNKNOWN[0] = "wait"
    try:
        assert run_step(reshipper, Ticket(order_id="o-1"), answers=unknown).status == "pending"
    finally:
        ON_UNKNOWN[0] = "raise"
    assert run_step(reshipper, Ticket(order_id="o-1"), answers={refund: RuntimeError("declined")}).output == "failed"


class Seat(BaseModel):
    trip_id: str


@action("t.release", key=("trip_id",), idempotency=Idempotent(ttl=timedelta(hours=1)))
async def release_seat(args: Seat, idempotency_key: str) -> None: ...


@action("t.reserve", key=("trip_id",), idempotency=Idempotent(ttl=timedelta(hours=1)), undo=release_seat)
async def reserve_seat(args: Seat, idempotency_key: str) -> None: ...


@action("t.charge", key=("trip_id",), idempotency=Idempotent(ttl=timedelta(hours=1)))
async def charge_card(args: Seat, idempotency_key: str) -> None: ...


saga = Workflow("saga")


@saga.run
async def saga_body(ctx: Ctx, t: Ticket) -> str:
    ctx.maintain(reserve_seat, Seat(trip_id=ctx.key))  # Not awaited.
    try:
        await ctx.commit(charge_card, Seat(trip_id=ctx.key))
    except EffectFailedError:
        await ctx.undo()
        return "unwound"
    return "booked"


def test_undo_waits_for_an_unawaited_effect_then_undoes_it() -> None:
    """The reservation has no outcome when the charge fails, so `ctx.undo()` waits for it, and then
    undoes it: nothing is left behind."""
    declined = PermanentError("declined")
    waiting = run_step(saga, Ticket(order_id="o-1"), answers={charge_card: declined})
    assert waiting.status == "pending" and waiting.effects_of(release_seat) == []
    (reserved,) = [e for e in waiting.effects if e.action == "t.reserve"]
    undoing = run_step(saga, Ticket(order_id="o-1"), answers={charge_card: declined, reserve_seat: None})
    assert undoing.status == "pending"  # It waits for the undo it declared.
    assert [(e.args, e.compensates) for e in undoing.effects if e.action == "t.release"] == [
        (Seat(trip_id="case"), reserved.effect_id)
    ]
    answers = {charge_card: declined, reserve_seat: None, release_seat: None}
    assert run_step(saga, Ticket(order_id="o-1"), answers=answers).output == "unwound"


def test_dunning_waits_for_the_moved_deadline_and_withdraws_the_suspension() -> None:
    """The awaited dunning body: a policy change that moves the suspension's deadline out after it fired gives
    a run that waits only for time. It is a timed wait: it holds nothing, so the suspension is withdrawn, and
    the case keeps the outcome of its newest done run."""
    from examples.workflows.dunning import app as dunning

    due = NOW - timedelta(days=20)
    inv = dunning.Invoice(customer_id="acme", amount_cents=120000, due_at=due)

    def run(suspend_after: timedelta, standing: Any = None) -> Any:
        rule = dunning.Policy(reminders=[timedelta(days=1), timedelta(days=3)], suspend_after=suspend_after)
        rows = {dunning.policy: {"default": rule}, dunning.unpaid: {}}
        return run_step(dunning.wf, inv, rows=rows, now=NOW, case_id="inv-1", standing=standing)

    suspended = run(timedelta(days=14))
    assert (suspended.status, suspended.output) == ("done", "suspended")
    assert suspended.effects_of(dunning.suspend) == [dunning.Suspension(customer_id="acme", invoice_id="inv-1")]
    assert [r.n for r in suspended.effects_of(dunning.send_reminder)] == [1, 2]

    moved = run(timedelta(days=30), standing=suspended)
    assert moved.status == "pending"
    assert moved.sleeps_until == int((due + timedelta(days=30)).timestamp() * 1000)
    assert moved.effects_of(dunning.suspend) == [] and moved.holds == []
    assert [r.n for r in moved.effects_of(dunning.send_reminder)] == [1, 2]
    assert moved.stands["output"] == "suspended"  # The outcome of the newest done run.


@observable("w.quote")
async def quote(sku: str) -> int:
    raise NotImplementedError


waits = Workflow("waits")


@waits.step
async def nap_step(ctx: Ctx, days: int) -> str:
    await ctx.sleep(timedelta(days=days), name="nap")
    return "rested"


@waits.step
async def quote_step(ctx: Ctx) -> int:
    return await ctx.observe(quote, "x")


@waits.run
async def waits_body(ctx: Ctx, inp: dict) -> Any:
    mode = inp["mode"]
    if mode == "sleep":
        await ctx.sleep(timedelta(days=2), name="t")
    elif mode == "two":
        await ctx.all(ctx.sleep(timedelta(days=2), name="t"), ctx.sleep(timedelta(days=1), name="u"))
    elif mode == "until":
        await ctx.rows(choices).until("t-1", lambda c: c.hotel == "B", timeout=timedelta(days=2))
    elif mode == "first":
        await ctx.first(ctx.sleep(timedelta(days=2), name="t"), ctx.approval("ok", show={}), name="pick")
    elif mode == "all":
        await ctx.all(ctx.sleep(timedelta(days=2), name="t"), ctx.observe(quote, "x"))
    elif mode == "approval":
        await ctx.approval("ok", show={}, timeout=timedelta(days=2))
    elif mode == "step":
        return await ctx.step(nap_step, inp["days"], timeout=timedelta(days=2))
    elif mode == "step_quote":
        return await ctx.step(quote_step, timeout=timedelta(days=2))
    elif mode == "each":
        async for _ in ctx.each("items", ["a"], init=0):
            await ctx.sleep(timedelta(days=3), name="inner")
    return "done"


def wait_of(mode: str, **inp: Any) -> Any:
    rows = {choices: {"t-1": Choice(hotel="A")}}
    return run_step(waits, {"mode": mode, **inp}, rows=rows, now=NOW, case_id="w-1")


def ms_at(t: datetime) -> int:
    return int(t.timestamp() * 1000)


def test_a_wait_on_future_timers_alone_is_a_timed_wait() -> None:
    """A run that waits only on timers not yet due says until when, the earliest of them. A step whose body
    sleeps, under a timeout, waits until the earlier of the two; a wait inside an iteration is one too."""
    assert wait_of("sleep").sleeps_until == ms_at(NOW + timedelta(days=2))
    assert wait_of("two").sleeps_until == ms_at(NOW + timedelta(days=1))
    assert wait_of("step", days=1).sleeps_until == ms_at(NOW + timedelta(days=1))
    assert wait_of("step", days=5).sleeps_until == ms_at(NOW + timedelta(days=2))
    assert wait_of("each").sleeps_until == ms_at(NOW + timedelta(days=3))


def test_a_wait_an_answer_can_end_holds() -> None:
    """A row, an approval, an observation or a race: the run is pending and no timed wait. (A timer already
    due fires in memory; the engine's case is in tests/scenarios/test_rules.py.)"""
    for mode in ("until", "first", "all", "approval", "step_quote"):
        run = wait_of(mode)
        assert (run.status, run.sleeps_until) == ("pending", None), mode


class Stay(BaseModel):
    trip: str
    hotel: str


class Choice(BaseModel):
    hotel: str


choices = view("t.choices", key="trip", row=Choice)


@action("t.unbook", key=("trip", "hotel"))
async def release_hotel(args: Stay, idempotency_key: str) -> None: ...


@action("t.book", key=("trip",), undo=release_hotel)
async def book_hotel(args: Stay, idempotency_key: str) -> str:
    raise NotImplementedError


booker = Workflow("booker")


@booker.run
async def booker_body(ctx: Ctx, inp: dict) -> str:
    choice = ctx.rows(choices)[ctx.key].hotel
    booking = ctx.maintain(book_hotel, Stay(trip=ctx.key, hotel=choice))
    if inp["await"]:
        await booking
    elif inp["ask"] and choice != "A":
        await ctx.approval("switch", show={"hotel": choice})
    return choice


def test_a_pending_run_reports_what_it_holds_and_a_self_blocked_await_fails() -> None:
    def run(hotel: str, standing: Any = None, **inp: bool) -> Any:
        flags = {"await": False, "ask": False} | inp
        rows = {choices: {"t-1": Choice(hotel=hotel)}}
        return run_step(booker, flags, rows=rows, answers={book_hotel: "BK-A"}, standing=standing, case_id="t-1")

    booked = run("A", **{"await": True})
    assert booked.status == "done" and booked.stands["effects"][0]["state"] == "confirmed"

    asking = run("B", standing=booked, ask=True)  # Declares B, then waits on a person: it holds A.
    assert asking.status == "pending"
    assert [(e.action, e.args.hotel) for e in asking.holds] == [("t.book", "A")]

    with pytest.raises(AssertionError, match="a version its own case holds"):
        rows = {choices: {"t-1": Choice(hotel="B")}}
        run_step(booker, {"await": True, "ask": False}, rows=rows, standing=booked, case_id="t-1")
    reading = run("B", standing=booked)  # Leaves the handle unawaited: the run finishes.
    assert reading.status == "done" and reading.holds == []


class Limit(BaseModel):
    amount: int


class Addr(BaseModel):
    city: str


limits = view("p.limits", key="id", row=Limit)
addresses = view("p.addresses", key="id", row=Addr)


class Credit(BaseModel):
    id: str
    amount: int


@action("p.uncredit", key=("id",))
async def uncredit(args: Credit, idempotency_key: str) -> None: ...


@action("p.credit", key=("id",), undo=uncredit)
async def credit(args: Credit, idempotency_key: str) -> None: ...


peeker = Workflow("peeker")


@peeker.run
async def peeker_body(ctx: Ctx, inp: dict) -> Any:
    ctx.rows(addresses).get(ctx.key)  # A premise.
    mode = inp["mode"]
    row = ctx.rows(limits).peek("default")
    if mode == "from_peek":
        assert row is not None
        ctx.maintain(credit, Credit(id=ctx.key, amount=row.amount))
    elif mode == "fallback":
        ctx.maintain(credit, Credit(id=ctx.key, amount=row.amount if row else 10))
    elif mode == "raises":
        ctx.maintain(credit, Credit(id=ctx.key, amount=row.amount))  # ty: ignore[missing-union-attribute]
    elif mode == "limit":
        return "needs approval" if (row.amount if row else 0) < 40 else "refund"
    return "ok"


def peek_world(amount: int) -> dict:
    return {limits: {"default": Limit(amount=amount)}, addresses: {"c-1": Addr(city="Oslo")}}


def test_a_peeked_limit_takes_effect_on_the_next_run_for_another_reason() -> None:
    """Lowering the limit runs nothing; the run an address edit causes sees it."""
    first = run_step(peeker, {"mode": "limit"}, rows=peek_world(200), case_id="c-1")
    assert first.output == "refund" and first.peeks and not any(k.startswith("row:p.limits") for k in first.reads)
    later = run_step(peeker, {"mode": "limit"}, rows=peek_world(20), case_id="c-1")
    assert later.output == "needs approval"


def test_check_stable_warns_about_a_maintained_effect_that_may_follow_a_peek() -> None:
    with pytest.warns(PeekWarning, match="derives from the peeked"):
        check_stable(peeker, {"mode": "from_peek"}, peek_world(50), case_id="c-1")
    with pytest.warns(PeekWarning, match="may derive from"):
        check_stable(peeker, {"mode": "fallback"}, peek_world(10), case_id="c-1")
    with pytest.warns(PeekWarning, match="derives from the peeked"):
        check_stable(peeker, {"mode": "raises"}, peek_world(50), case_id="c-1")
    with warnings.catch_warnings():
        warnings.simplefilter("error", PeekWarning)
        check_stable(peeker, {"mode": "limit"}, peek_world(50), case_id="c-1")


class Count(BaseModel):
    n: int


counts = view("p.counts", key="id", row=Count)


class Bump(BaseModel):
    id: str
    to: int


@action("p.unbump", key=("id",))
async def unbump(args: Bump, idempotency_key: str) -> None: ...


@action("p.bump", key=("id",), undo=unbump)
async def bump(args: Bump, idempotency_key: str) -> None: ...


counter = Workflow("counter")


@counter.run
async def counter_body(ctx: Ctx, inp: dict) -> int:
    row = ctx.rows(counts).peek(ctx.key)
    n = row.n if row else 0
    ctx.maintain(bump, Bump(id=ctx.key, to=n + 1))
    return n


def test_a_body_that_peeks_what_it_writes_runs_once_per_outside_change() -> None:
    world = LocalWorld({counts: {"k": Count(n=0)}})
    apply: dict[Any, Any] = {bump: lambda w, b: w.table(counts).update(b.id, n=b.to)}
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", PeekWarning)
        res = check_stable(counter, {}, world, apply=apply, case_id="k")
    assert res.output == 0 and [b.to for b in res.effects_of(bump)] == [1]
    assert world.table(counts).get("k").n == 1  # One write, and the confirmation ran nothing more.
