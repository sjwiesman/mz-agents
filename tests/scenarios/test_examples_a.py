"""Acceptance scenarios 1 to 7 of maintain, commit and end, on both engines: a fraud reviewer, a refund
with a chargeback window, an order release, inventory reorder, a support chat, an SLA pager and a
subscription entitlement. Durations pass 600 times faster than real time."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from pydantic import BaseModel

from mz_workflows import Ctx, View, Workflow, action, observable, view
from tests.scenarios.conftest import simulate

MINUTE = timedelta(minutes=1)


def applied(sim: Any, a: Any, **match: Any) -> list[Any]:
    """The args of every successful call of `a` whose fields equal `match`."""
    return [args for args, _, ok in sim.action(a).log if ok and all(getattr(args, k) == v for k, v in match.items())]


# 1. AI fraud reviewer: flag while a model says high risk, commit on an analyst's ruling.


class Account(BaseModel):
    activity: int


class Ruling(BaseModel):
    fraud: bool


class AccountRef(BaseModel):
    account: str


accounts = view("fraud.accounts", key="id", row=Account)
rulings = view("fraud.rulings", key="id", row=Ruling)


@observable("fraud.score")
async def score(activity: int) -> str:
    raise NotImplementedError


@action("fraud.unflag", key=("account",))
async def unflag(args: AccountRef, idempotency_key: str) -> None: ...


@action("fraud.flag", key=("account",), undo=unflag)
async def flag(args: AccountRef, idempotency_key: str) -> None: ...


@action("fraud.dequeue", key=("account",))
async def dequeue(args: AccountRef, idempotency_key: str) -> None: ...


@action("fraud.enqueue", key=("account",), undo=dequeue)
async def enqueue(args: AccountRef, idempotency_key: str) -> None: ...


reviewer = Workflow("fraud.reviewer", cases=accounts, grace=timedelta(0))


@reviewer.run
async def review(ctx: Ctx, a: Account) -> str:
    ref = AccountRef(account=ctx.key)
    ruling = ctx.rows(rulings).get(ctx.key)
    if ruling is not None and ruling.fraud:
        await ctx.commit(flag, ref)
        return ctx.end("confirmed")
    if await ctx.observe(score, a.activity) == "high":
        ctx.maintain(flag, ref)
        ctx.maintain(enqueue, ref)
        return "high"
    return "low"


# 2. Refund with a 120-day chargeback window.


class RefundRequest(BaseModel):
    order_id: str
    paid_at: datetime
    amount_cents: int


class Payment(BaseModel):
    open_chargeback: bool


class Refund(BaseModel):
    order_id: str
    amount_cents: int


class Mail(BaseModel):
    to: str
    subject: str


refund_requests = view("refunds.requests", key="id", row=RefundRequest)
payments = view("refunds.payments", key="order_id", row=Payment)


@observable("refunds.decide")
async def decide(order_id: str) -> int:
    raise NotImplementedError


@action("refunds.reverse", key=("order_id",))
async def reverse(args: Refund, idempotency_key: str) -> None: ...


@action("refunds.refund", key=("order_id",), undo=reverse)
async def refund(args: Refund, idempotency_key: str) -> None: ...


@action("refunds.mail", key=("to", "subject"))
async def send_mail(args: Mail, idempotency_key: str) -> None: ...


refunds = Workflow("refunds.window", cases=refund_requests, grace=timedelta(0))


@refunds.step
async def choose(ctx: Ctx, order_id: str) -> int:
    amount = await ctx.observe(decide, order_id)
    await ctx.approval("refund", show={"order_id": order_id, "amount_cents": amount})
    return amount


@refunds.run
async def refund_body(ctx: Ctx, r: RefundRequest) -> str:
    amount = await ctx.step(choose, r.order_id)
    if ctx.rows(payments)[r.order_id].open_chargeback:
        return "chargeback"
    paid = Refund(order_id=r.order_id, amount_cents=amount)
    ctx.maintain(refund, paid)
    ctx.commit(send_mail, Mail(to=r.order_id, subject="refunded"))
    await ctx.sleep_until(r.paid_at + timedelta(days=120), name="window")
    ctx.commit(refund, paid)  # The window passed: the refund stays.
    return ctx.end("refunded")


# 3. Order release, with a cancellation before shipping recalling it.


class Fulfilment(BaseModel):
    cancelled: bool


class Shipment(BaseModel):
    tracking_no: str


class Release(BaseModel):
    order_id: str


fulfilment = view("orders.fulfilment", key="order_id", row=Fulfilment)
shipments = view("orders.shipments", key="order_id", row=Shipment)


@action("orders.recall", key=("order_id",))
async def recall(args: Release, idempotency_key: str) -> None: ...


@action("orders.release", key=("order_id",), undo=recall)
async def release(args: Release, idempotency_key: str) -> None: ...


releaser = Workflow("orders.releaser", cases=fulfilment, grace=timedelta(0))


@releaser.run
async def release_body(ctx: Ctx, o: Fulfilment) -> str:
    shipped = ctx.key in ctx.rows(shipments)
    if o.cancelled and not shipped:
        return "cancelled"
    ctx.maintain(release, Release(order_id=ctx.key))
    if shipped:  # Shipped: the release stays.
        ctx.commit(release, Release(order_id=ctx.key))
        return ctx.end("shipped")
    return "released"


# 4. Inventory reorder: a purchase order per dip below the reorder point.


class Low(BaseModel):
    on_hand: int


class PurchaseOrder(BaseModel):
    sku: str
    qty: int


low_stock = view("stock.low", key="sku", row=Low)


@action("stock.create_po", key=("sku",), settle=timedelta(minutes=5))
async def create_po(args: PurchaseOrder, idempotency_key: str) -> None: ...


reorder = Workflow("stock.reorder", cases=low_stock, grace=timedelta(0))


@reorder.run
async def reorder_body(ctx: Ctx, s: Low) -> str:
    await ctx.commit(create_po, PurchaseOrder(sku=ctx.key, qty=100 - s.on_hand), once_per="case")  # Per dip.
    return "ordered"


# 5. Support chat: a reply per customer message, a handoff, and a ticket reopened after grace.


class Ticket(BaseModel):
    last_id: int
    last_text: str
    wants_human: bool


class Reply(BaseModel):
    ticket: str
    in_reply_to: int
    text: str


class Assign(BaseModel):
    ticket: str


open_tickets = view("support.open", key="id", row=Ticket)


@observable("support.respond")
async def respond(text: str) -> str:
    raise NotImplementedError


@action("support.post", key=("ticket", "in_reply_to"))
async def post_message(args: Reply, idempotency_key: str) -> None: ...


@action("support.assign", key=("ticket",))
async def assign(args: Assign, idempotency_key: str) -> None: ...


chat = Workflow("support.chat", cases=open_tickets, grace=timedelta(minutes=10))


@chat.run
async def chat_body(ctx: Ctx, t: Ticket) -> str:
    if t.wants_human:
        await ctx.commit(assign, Assign(ticket=ctx.key))
        return "handed off"
    text = await ctx.observe(respond, t.last_text)
    await ctx.commit(post_message, Reply(ticket=ctx.key, in_reply_to=t.last_id, text=text))
    return "replied"


# 6. SLA pager: a ladder of pages while an incident is open and not acknowledged.


class Incident(BaseModel):
    service: str


class Page(BaseModel):
    incident: str
    level: int


open_incidents = view("sla.open", key="id", row=Incident)


@action("sla.page", key=("incident", "level"))
async def page(args: Page, idempotency_key: str) -> None: ...


pager = Workflow("sla.pager", cases=open_incidents, grace=timedelta(0))


@pager.run
async def pager_body(ctx: Ctx, i: Incident) -> str:
    # Level 2 is far enough past level 1 that the settles after `advance` finish before it.
    for level, after in enumerate((0, 10, 120)):
        if after:
            await ctx.sleep(timedelta(minutes=after), name=f"level{level}")
        ctx.commit(page, Page(incident=ctx.case_id, level=level))
    return "paged everyone"


# 7. Subscription entitlement: access while active or trialing, updated in place on a plan change.


class Subscription(BaseModel):
    status: str
    plan: str


class Grant(BaseModel):
    user: str
    plan: str


subscriptions = view("subs.all", key="user", row=Subscription)


@action("subs.revoke", key=("user",))
async def revoke_access(args: Grant, idempotency_key: str) -> None: ...


@action("subs.change_plan", key=("user",))
async def change_plan(args: Grant, idempotency_key: str) -> None: ...


@action("subs.grant", key=("user",), undo=revoke_access, update=change_plan)
async def grant_access(args: Grant, idempotency_key: str) -> None: ...


entitlement = Workflow("subs.entitlement", cases=subscriptions, grace=timedelta(0))


@entitlement.run
async def entitlement_body(ctx: Ctx, s: Subscription) -> str:
    if s.status in ("active", "trialing"):
        ctx.maintain(grant_access, Grant(user=ctx.key, plan=s.plan))
        return s.plan
    return s.status


WORKFLOWS = [reviewer, refunds, releaser, reorder, chat, pager, entitlement]
ACTIONS = [
    flag,
    unflag,
    enqueue,
    dequeue,
    refund,
    reverse,
    send_mail,
    release,
    recall,
    create_po,
    post_message,
    assign,
    page,
    grant_access,
    revoke_access,
    change_plan,
]
VIEWS: list[View[Any]] = [accounts, rulings, refund_requests, payments, fulfilment, shipments, low_stock, open_tickets]
VIEWS += [open_incidents, subscriptions]


@pytest.fixture(scope="module")
def sim(engine: str) -> Iterator[Any]:
    with simulate(engine, *WORKFLOWS, actions=ACTIONS, observables=[score, decide, respond], views=VIEWS) as s:
        s.observable(score).returns(lambda activity: "high" if activity > 5 else "low")
        s.observable(decide).returns(4000)
        s.observable(respond).returns(lambda text: f"re: {text}")
        yield s


def test_1_fraud_reviewer(sim: Any) -> None:
    sim.cases(reviewer).insert({"id": "acct1", "activity": 9})
    sim.settle()
    assert len(applied(sim, flag, account="acct1")) == 1 and len(applied(sim, enqueue, account="acct1")) == 1
    sim.cases(reviewer).update("acct1", activity=1)  # Low risk: the flag and the queue item are undone.
    sim.settle()
    assert len(applied(sim, unflag, account="acct1")) == 1 and len(applied(sim, dequeue, account="acct1")) == 1
    sim.cases(reviewer).update("acct1", activity=9)  # High again: flagged again.
    sim.settle()
    assert len(applied(sim, flag, account="acct1")) == 2
    sim.table(rulings).insert({"id": "acct1", "fraud": True})  # The ruling commits the flag without a send.
    sim.settle()
    assert sim.result(reviewer, "acct1").output == "confirmed"
    assert len(applied(sim, flag, account="acct1")) == 2 and len(applied(sim, dequeue, account="acct1")) == 2
    sim.cases(reviewer).delete("acct1")
    sim.settle()
    assert len(applied(sim, unflag, account="acct1")) == 1

    sim.cases(reviewer).insert({"id": "acct2", "activity": 9})  # A quiet account with no ruling.
    sim.settle()
    sim.cases(reviewer).delete("acct2")
    sim.settle()
    assert len(applied(sim, unflag, account="acct2")) == 1


def test_2_refund_with_a_chargeback_window(sim: Any) -> None:
    paid_at = datetime.now(UTC) - timedelta(days=120) + timedelta(seconds=20)
    sim.table(payments).insert({"order_id": "o2", "open_chargeback": False})
    sim.cases(refunds).insert({"id": "r2", "order_id": "o2", "paid_at": paid_at, "amount_cents": 4000})
    sim.settle()
    (req,) = sim.approvals()
    sim.respond(req, "approved")
    sim.settle()
    assert len(applied(sim, refund, order_id="o2")) == 1 and len(applied(sim, send_mail, to="o2")) == 1
    sim.table(payments).update("o2", open_chargeback=True)  # A chargeback in the window undoes the refund.
    sim.settle()
    assert len(applied(sim, reverse, order_id="o2")) == 1
    sim.table(payments).update("o2", open_chargeback=False)  # Withdrawn: refunded again, with no new mail.
    sim.settle()
    assert len(applied(sim, refund, order_id="o2")) == 2 and len(applied(sim, send_mail, to="o2")) == 1
    sim.advance(timedelta(hours=1))  # The window passes: the refund is committed.
    deadline = datetime.now(UTC) + timedelta(seconds=40)
    while sim.result(refunds, "r2") is None and datetime.now(UTC) < deadline:
        sim.advance(MINUTE)
    assert sim.result(refunds, "r2").output == "refunded"
    sim.table(payments).update("o2", open_chargeback=True)
    sim.cases(refunds).delete("r2")
    sim.settle()
    assert len(applied(sim, reverse, order_id="o2")) == 1


def test_3_order_release_and_recall(sim: Any) -> None:
    sim.cases(releaser).insert({"order_id": "o3a", "cancelled": False})
    sim.cases(releaser).insert({"order_id": "o3b", "cancelled": False})
    sim.settle()
    assert len(applied(sim, release, order_id="o3a")) == 1
    sim.cases(releaser).update("o3a", cancelled=True)  # Cancelled before shipping: recalled.
    sim.settle()
    assert len(applied(sim, recall, order_id="o3a")) == 1
    sim.table(shipments).insert({"order_id": "o3b", "tracking_no": "TRK"})  # Shipped: the release is committed.
    sim.settle()
    assert sim.result(releaser, "o3b").output == "shipped"
    sim.cases(releaser).update("o3b", cancelled=True)
    sim.cases(releaser).delete("o3b")
    sim.settle()
    assert applied(sim, recall, order_id="o3b") == []


def test_4_inventory_reorder(sim: Any) -> None:
    # The settle window starts at the run that declares the order. Wait for that run before advancing.
    sim.cases(reorder).insert({"sku": "sku4", "on_hand": 10})
    sim.settle()
    sim.advance(timedelta(minutes=10))
    assert [p.qty for p in applied(sim, create_po, sku="sku4")] == [90]
    sim.cases(reorder).delete("sku4")  # Restocked: the order stands.
    sim.settle()
    sim.cases(reorder).insert({"sku": "sku4", "on_hand": 20})  # A second dip orders again.
    sim.settle()
    sim.advance(timedelta(minutes=10))
    assert [p.qty for p in applied(sim, create_po, sku="sku4")] == [90, 80]
    # A wobble: the row leaves before its order is sent. The settle window keeps the order back for five
    # minutes, which the time scale makes half a second, so a pause holds it while the row comes and goes.
    sim.client.pause(action=create_po.name)
    sim.cases(reorder).insert({"sku": "sku4w", "on_hand": 20})
    sim.settle()
    sim.cases(reorder).delete("sku4w")
    sim.settle()
    sim.client.resume(action=create_po.name)
    sim.advance(timedelta(minutes=10))
    assert applied(sim, create_po, sku="sku4w") == []


def test_5_support_chat(sim: Any) -> None:
    sim.cases(chat).insert({"id": "t5", "last_id": 1, "last_text": "hi", "wants_human": False})
    sim.settle()
    sim.cases(chat).update("t5", last_id=2, last_text="still broken")
    sim.settle()
    assert [r.text for r in applied(sim, post_message, ticket="t5")] == ["re: hi", "re: still broken"]
    sim.cases(chat).update("t5", wants_human=True)
    sim.settle()
    assert len(applied(sim, assign, ticket="t5")) == 1
    sim.cases(chat).delete("t5")  # Closed, then reopened after the grace: a new case.
    sim.advance(timedelta(minutes=30))
    sim.cases(chat).insert({"id": "t5", "last_id": 3, "last_text": "again", "wants_human": False})
    sim.settle()
    assert sim.stays(chat, "t5") == ["t5", "t5~1"]
    assert [r.text for r in applied(sim, post_message, ticket="t5")][-1] == "re: again"


def test_6_sla_pager(sim: Any) -> None:
    sim.cases(pager).insert({"id": "inc6", "service": "api"})
    sim.advance(timedelta(minutes=15))
    assert sorted(p.level for p in applied(sim, page, incident="inc6")) == [0, 1]
    sim.cases(pager).delete("inc6")  # Acknowledged: the ladder stops.
    sim.advance(timedelta(minutes=30))
    assert sorted(p.level for p in applied(sim, page, incident="inc6")) == [0, 1]
    sim.cases(pager).insert({"id": "inc6", "service": "api"})  # Reopened: the ladder restarts.
    sim.settle()
    # Level 1 is ten scaled minutes, about a second, away, so a slow settle may already reach it.
    assert sorted(p.level for p in applied(sim, page, incident="inc6~1"))[:1] == [0]


def test_7_subscription_entitlement(sim: Any) -> None:
    sim.cases(entitlement).insert({"user": "u7", "status": "trialing", "plan": "basic"})
    sim.settle()
    sim.cases(entitlement).update("u7", status="active", plan="pro")  # A plan change updates in place.
    sim.settle()
    assert [g.plan for g in applied(sim, change_plan, user="u7")] == ["pro"]
    sim.cases(entitlement).update("u7", status="paused")  # Paused: access is revoked.
    sim.settle()
    assert [g.plan for g in applied(sim, revoke_access, user="u7")] == ["pro"]
    sim.cases(entitlement).update("u7", status="active")  # Resumed: granted again.
    sim.settle()
    assert [g.plan for g in applied(sim, grant_access, user="u7")] == ["basic", "pro"]
