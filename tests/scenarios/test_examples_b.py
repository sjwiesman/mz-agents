"""Acceptance scenarios 8 to 14 of maintain, commit and end, on both engines: merchant onboarding, a recall
hold, data-quality tickets, a loyalty tier, dunning, a trip booking saga and an issue bot's reply. A day
passes in one second of real time."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from pydantic import BaseModel

from mz_agents.sdk import Action, Ctx, EffectFailedError, Workflow, action, observable, view
from tests.scenarios.conftest import simulate

DAY = timedelta(days=1)


def applied(sim: Any, a: Any, **match: Any) -> list[Any]:
    """The args of every successful call of `a` whose fields equal `match`."""
    return [args for args, _, ok in sim.action(a).log if ok and all(getattr(args, k) == v for k, v in match.items())]


# 8. Merchant onboarding: a step decides with a credit report, a sanctions read, a model and a person.


class Applicant(BaseModel):
    name: str


class Sanction(BaseModel):
    listed: bool


class Merchant(BaseModel):
    merchant: str


class Note(BaseModel):
    to: str
    subject: str


applicants = view("onboard.applicants", key="id", row=Applicant)
sanctions = view("onboard.sanctions", key="name", row=Sanction)


@observable("onboard.credit")
async def credit_report(name: str) -> int:
    raise NotImplementedError


@observable("onboard.assess")
async def assess(name: str, credit: int) -> str:
    raise NotImplementedError


@action("onboard.open_account", key=("merchant",))
async def open_account(args: Merchant, idempotency_key: str) -> None: ...


@action("onboard.mail", key=("to", "subject"))
async def onboard_mail(args: Note, idempotency_key: str) -> None: ...


setup = Workflow("onboard.setup")


@setup.run
async def setup_body(ctx: Ctx, inp: dict) -> str:
    return ctx.end(f"set up {inp['merchant']}")


onboarding = Workflow("onboard.merchant", cases=applicants, grace=timedelta(0), children=[setup])


@onboarding.step
async def vet(ctx: Ctx, name: str) -> bool:
    credit = await ctx.observe(credit_report, name)
    listed = ctx.rows(sanctions).get(name)
    if listed is not None and listed.listed:
        return False
    verdict = await ctx.observe(assess, name, credit)
    decision = await ctx.approval("onboard", show={"name": name, "verdict": verdict})
    return decision.outcome == "approved"


@onboarding.run
async def onboarding_body(ctx: Ctx, a: Applicant) -> str:
    if not await ctx.step(vet, a.name):
        return ctx.end("declined")
    await ctx.commit(open_account, Merchant(merchant=ctx.key))
    await ctx.child(setup, ctx.key, {"merchant": ctx.key})
    await ctx.commit(onboard_mail, Note(to=ctx.key, subject="welcome"))
    return ctx.end("onboarded")


# 9. Recall hold: hold every order with a recalled lot, mail the shipped ones, end on destruction.


class RecalledOrder(BaseModel):
    shipped: bool


class Destruction(BaseModel):
    done: bool


class Order(BaseModel):
    order_id: str


recalled = view("recall.orders", key="order_id", row=RecalledOrder)
destroyed = view("recall.destroyed", key="order_id", row=Destruction)


@action("recall.release", key=("order_id",))
async def release_order(args: Order, idempotency_key: str) -> None: ...


@action("recall.hold", key=("order_id",), undo=release_order)
async def hold_order(args: Order, idempotency_key: str) -> None: ...


@action("recall.mail", key=("order_id",))
async def recall_mail(args: Order, idempotency_key: str) -> None: ...


recall_hold = Workflow("recall.hold", cases=recalled, grace=timedelta(0))


@recall_hold.run
async def recall_body(ctx: Ctx, o: RecalledOrder) -> str:
    ctx.maintain(hold_order, Order(order_id=ctx.key))
    if o.shipped:
        ctx.commit(recall_mail, Order(order_id=ctx.key))
    if ctx.key in ctx.rows(destroyed):
        ctx.commit(hold_order, Order(order_id=ctx.key))
        return ctx.end("destroyed")
    return "held"


# 10. Data-quality tickets: a ticket per failing check, edited in place, closed when the check passes.


class Failing(BaseModel):
    rows_bad: int


class Issue(BaseModel):
    check: str
    body: str


failing_checks = view("dq.failing", key="check", row=Failing)


@action("dq.close", key=("check",))
async def close_issue(args: Issue, idempotency_key: str) -> None: ...


@action("dq.edit", key=("check",))
async def edit_issue(args: Issue, idempotency_key: str) -> None: ...


@action("dq.open", key=("check",), undo=close_issue, update=edit_issue)
async def dq_ticket(args: Issue, idempotency_key: str) -> None: ...


dq = Workflow("dq.tickets", cases=failing_checks, grace=timedelta(0))


@dq.run
async def dq_body(ctx: Ctx, f: Failing) -> str:
    ctx.maintain(dq_ticket, Issue(check=ctx.key, body=f"{f.rows_bad} bad rows"))
    return "open"


# 11. Loyalty tier: a tier while over the threshold, a welcome once per promotion, and a 14-day grace.


class Spender(BaseModel):
    spend: int


class TierSet(BaseModel):
    customer: str
    tier: str


class Welcome(BaseModel):
    customer: str


over_threshold = view("loyalty.over", key="customer", row=Spender)


@action("loyalty.reset", key=("customer",))
async def reset_tier(args: TierSet, idempotency_key: str) -> None: ...


@action("loyalty.set", key=("customer",), undo=reset_tier)
async def set_tier(args: TierSet, idempotency_key: str) -> None: ...


@action("loyalty.welcome", key=("customer",))
async def welcome(args: Welcome, idempotency_key: str) -> None: ...


loyalty = Workflow("loyalty.tier", cases=over_threshold, grace=timedelta(days=14))


@loyalty.run
async def loyalty_body(ctx: Ctx, s: Spender) -> str:
    ctx.maintain(set_tier, TierSet(customer=ctx.key, tier="gold"))
    ctx.commit(welcome, Welcome(customer=ctx.key), once_per="case")  # Each promotion is welcomed.
    return "gold"


# 12. Dunning: reminders on days 1, 3 and 7, and a suspension from day 14 until paid.


class PastDue(BaseModel):
    customer: str


class Reminder(BaseModel):
    invoice: str
    day: int


class Suspension(BaseModel):
    customer: str


past_due = view("billing.past_due", key="invoice", row=PastDue)


@action("billing.remind", key=("invoice", "day"))
async def remind(args: Reminder, idempotency_key: str) -> None: ...


@action("billing.unsuspend", key=("customer",))
async def unsuspend(args: Suspension, idempotency_key: str) -> None: ...


@action("billing.suspend", key=("customer",), undo=unsuspend)
async def suspend(args: Suspension, idempotency_key: str) -> None: ...


dunning = Workflow("billing.dunning", cases=past_due, grace=timedelta(0))


@dunning.run
async def dunning_body(ctx: Ctx, p: PastDue) -> str:
    for day, gap in ((1, 1), (3, 2), (7, 4)):  # Each sleep counts from reaching it.
        await ctx.sleep(timedelta(days=gap), name=f"day{day}")
        ctx.commit(remind, Reminder(invoice=ctx.key, day=day))
    await ctx.sleep(timedelta(days=7), name="day14")
    ctx.maintain(suspend, Suspension(customer=p.customer))
    return "suspended"


# 13. Trip booking saga.


class Trip(BaseModel):
    departs_at: datetime
    hotel_ok: bool


class Booking(BaseModel):
    trip: str


trips = view("travel.trips", key="trip", row=Trip)


@action("travel.cancel_flight", key=("trip",))
async def cancel_flight(args: Booking, idempotency_key: str) -> None: ...


@action("travel.cancel_hotel", key=("trip",))
async def cancel_hotel(args: Booking, idempotency_key: str) -> None: ...


@action("travel.cancel_car", key=("trip",))
async def cancel_car(args: Booking, idempotency_key: str) -> None: ...


@action("travel.flight", key=("trip",), undo=cancel_flight)
async def book_flight(args: Booking, idempotency_key: str) -> None: ...


@action("travel.hotel", key=("trip",), undo=cancel_hotel)
async def book_hotel(args: Booking, idempotency_key: str) -> None: ...


@action("travel.car", key=("trip",), undo=cancel_car)
async def book_car(args: Booking, idempotency_key: str) -> None: ...


saga = Workflow("travel.saga", cases=trips, grace=timedelta(0))


@saga.run
async def saga_body(ctx: Ctx, t: Trip) -> str:
    b = Booking(trip=ctx.key)
    try:
        await ctx.maintain(book_flight, b)
        await ctx.maintain(book_hotel, b)
        await ctx.maintain(book_car, b)
    except EffectFailedError:
        await ctx.undo()
        return ctx.end("unwound")
    await ctx.sleep_until(t.departs_at, name="departure")
    for book in (book_flight, book_hotel, book_car):  # Departed: the bookings stay.
        ctx.commit(book, b)
    return ctx.end("departed")


# 14. An issue bot's reply: one comment per issue, edited in place, kept once the issue closes.


class GhIssue(BaseModel):
    title: str
    closed: bool


class Comment(BaseModel):
    issue: str
    text: str


issues = view("gh.issues", key="number", row=GhIssue)


@action("gh.delete_comment", key=("issue",))
async def delete_comment(args: Comment, idempotency_key: str) -> None: ...


@action("gh.edit_comment", key=("issue",))
async def edit_comment(args: Comment, idempotency_key: str) -> None: ...


@action("gh.comment", key=("issue",), undo=delete_comment, update=edit_comment)
async def bot_comment(args: Comment, idempotency_key: str) -> None: ...


issue_bot = Workflow("gh.bot", cases=issues, grace=timedelta(0))


@issue_bot.run
async def issue_body(ctx: Ctx, i: GhIssue) -> str:
    comment = Comment(issue=ctx.key, text=f"Looking at: {i.title}")
    ctx.maintain(bot_comment, comment)
    if i.closed:
        ctx.commit(bot_comment, comment)  # Kept once the issue closes.
        return ctx.end("closed")
    return "watching"


WORKFLOWS = [setup, onboarding, recall_hold, dq, loyalty, dunning, saga, issue_bot]
ACTIONS: list[Action[Any, Any]] = [
    open_account,
    onboard_mail,
    hold_order,
    release_order,
    recall_mail,
    dq_ticket,
    close_issue,
    edit_issue,
]
ACTIONS += [set_tier, reset_tier, welcome, remind, suspend, unsuspend, book_flight, book_hotel, book_car]
ACTIONS += [cancel_flight, cancel_hotel, cancel_car, bot_comment, edit_comment, delete_comment]
VIEWS = [applicants, sanctions, recalled, destroyed, failing_checks, over_threshold, past_due, trips, issues]


@pytest.fixture(scope="module")
def sim(engine: str) -> Iterator[Any]:
    observables = [credit_report, assess]
    with simulate(engine, *WORKFLOWS, actions=ACTIONS, observables=observables, views=VIEWS, time_scale=86400) as s:
        s.observable(credit_report).returns(720)
        s.observable(assess).returns("low risk")
        yield s


def test_8_merchant_onboarding(sim: Any) -> None:
    sim.cases(onboarding).insert({"id": "m8", "name": "Acme"})
    sim.cases(onboarding).insert({"id": "m8x", "name": "Shady"})
    sim.table(sanctions).insert({"name": "Shady", "listed": True})
    sim.settle()
    (req,) = sim.approvals()
    sim.respond(req, "approved")
    sim.settle()
    assert sim.result(onboarding, "m8").output == "onboarded"
    assert sim.result(onboarding, "m8x").output == "declined"
    assert len(applied(sim, open_account, merchant="m8")) == 1 and len(applied(sim, onboard_mail, to="m8")) == 1
    assert sim.result(setup, "m8").output == "set up m8"
    assert applied(sim, open_account, merchant="m8x") == []


def test_9_recall_hold(sim: Any) -> None:
    for order, shipped in (("o9a", False), ("o9b", True), ("o9c", False)):
        sim.cases(recall_hold).insert({"order_id": order, "shipped": shipped})
    sim.settle()
    assert len(applied(sim, hold_order)) >= 3 and [m.order_id for m in applied(sim, recall_mail)] == ["o9b"]
    sim.table(destroyed).insert({"order_id": "o9c", "done": True})  # Destroyed: the hold is committed.
    sim.settle()
    assert sim.result(recall_hold, "o9c").output == "destroyed"
    for order in ("o9a", "o9b", "o9c"):  # The recall is lifted.
        sim.cases(recall_hold).delete(order)
    sim.settle()
    assert sorted(r.order_id for r in applied(sim, release_order)) == ["o9a", "o9b"]


def test_10_data_quality_tickets(sim: Any) -> None:
    sim.cases(dq).insert({"check": "nulls", "rows_bad": 3})
    sim.settle()
    sim.cases(dq).update("nulls", rows_bad=5)  # The body text is edited in place.
    sim.settle()
    assert [i.body for i in applied(sim, dq_ticket, check="nulls")] == ["3 bad rows"]
    assert [i.body for i in applied(sim, edit_issue, check="nulls")] == ["5 bad rows"]
    sim.cases(dq).delete("nulls")  # The check passes: the ticket closes.
    sim.settle()
    assert [i.body for i in applied(sim, close_issue, check="nulls")] == ["5 bad rows"]


def test_11_loyalty_tier(sim: Any) -> None:
    sim.cases(loyalty).insert({"customer": "c11", "spend": 1200})
    sim.settle()
    sim.cases(loyalty).delete("c11")  # A dip shorter than the grace sends nothing.
    sim.settle()
    sim.cases(loyalty).insert({"customer": "c11", "spend": 1300})
    sim.settle()
    assert (len(applied(sim, welcome, customer="c11")), applied(sim, reset_tier, customer="c11")) == (1, [])
    sim.cases(loyalty).delete("c11")  # Out for longer than the grace: demoted.
    sim.advance(timedelta(days=20))
    assert len(applied(sim, reset_tier, customer="c11")) == 1
    sim.cases(loyalty).insert({"customer": "c11", "spend": 1500})  # Promoted again: welcomed again.
    sim.settle()
    assert len(applied(sim, welcome, customer="c11")) == 2


def test_12_dunning(sim: Any) -> None:
    sim.cases(dunning).insert({"invoice": "inv12", "customer": "c12"})
    sim.advance(timedelta(days=8))
    # Each sleep counts from when the run reaches it, so run latency adds up: wait a day at a time.
    for _ in range(10):
        if len(applied(sim, remind, invoice="inv12")) == 3:
            break
        sim.advance(DAY)
    assert [r.day for r in applied(sim, remind, invoice="inv12")] == [1, 3, 7]
    sim.advance(timedelta(days=8))
    for _ in range(10):
        if applied(sim, suspend, customer="c12"):
            break
        sim.advance(DAY)
    assert len(applied(sim, suspend, customer="c12")) == 1
    sim.cases(dunning).delete("inv12")  # Paid: unsuspended.
    sim.settle()
    assert len(applied(sim, unsuspend, customer="c12")) == 1


def test_13_trip_saga(sim: Any) -> None:
    later = datetime.now(UTC) + timedelta(days=365)
    soon = datetime.now(UTC) + timedelta(seconds=3)
    sim.cases(saga).insert({"trip": "t13a", "departs_at": later, "hotel_ok": True})  # Cancelled by the traveller.
    sim.cases(saga).insert({"trip": "t13b", "departs_at": soon, "hotel_ok": True})  # Departs.
    sim.settle()
    sim.cases(saga).delete("t13a")
    sim.settle()
    assert len(applied(sim, cancel_flight, trip="t13a")) == 1 and len(applied(sim, cancel_car, trip="t13a")) == 1
    deadline = datetime.now(UTC) + timedelta(seconds=30)
    while sim.result(saga, "t13b") is None and datetime.now(UTC) < deadline:
        sim.advance(timedelta(hours=1))
    assert sim.result(saga, "t13b").output == "departed"
    sim.cases(saga).delete("t13b")
    sim.settle()
    assert applied(sim, cancel_flight, trip="t13b") == []

    sim.action(book_car).fails()  # The car fails: the hotel and the flight are undone.
    try:
        sim.cases(saga).insert({"trip": "t13c", "departs_at": later, "hotel_ok": True})
        sim.settle()
    finally:
        sim.action(book_car).succeeds()
    assert sim.result(saga, "t13c").output == "unwound"
    assert len(applied(sim, cancel_hotel, trip="t13c")) == 1 and len(applied(sim, cancel_flight, trip="t13c")) == 1


def test_14_issue_bot_reply(sim: Any) -> None:
    sim.cases(issue_bot).insert({"number": "42", "title": "A", "closed": False})
    sim.settle()
    for title in ("B", "A"):
        sim.cases(issue_bot).update("42", title=title)
        sim.settle()
    assert [c.text for c in applied(sim, bot_comment, issue="42")] == ["Looking at: A"]
    assert [c.text for c in applied(sim, edit_comment, issue="42")] == ["Looking at: B", "Looking at: A"]
    sim.cases(issue_bot).update("42", closed=True)  # Closed: the comment stays.
    sim.settle()
    assert sim.result(issue_bot, "42").output == "closed"
    sim.cases(issue_bot).delete("42")
    sim.settle()
    assert applied(sim, delete_comment, issue="42") == []
