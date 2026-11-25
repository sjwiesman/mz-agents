"""The interleavings of `comparisons/REACTIVITY.md`, run for Pathway.

One Pathway program runs all four scenarios in a background thread, with
persistence on (the UDF disk cache needs it). The CDC connectors are replaced by
Python connectors in upsert sessions, which deliver what `pw.io.postgres.read`
delivers: an insertion, update or deletion per primary key, committed in
batches. The clock is a table the test advances. Services are recorders.

    uv run --with pathway --with pytest pytest comparisons/races/test_pathway.py
"""

from __future__ import annotations

import queue
import re
import threading
import time
from collections.abc import Callable, Iterator
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

pw = pytest.importorskip("pathway")

from comparisons.common import services  # noqa: E402
from comparisons.common.services import Order, PaymentState, Remedy, Ticket  # noqa: E402
from comparisons.pathway import app, s2c_chargeback as s2c, s3c_delivery as s3c, s9_recall_hold as s9  # noqa: E402
from comparisons.pathway import s10_gold_perk as s10  # noqa: E402

T0 = datetime(2026, 1, 1, tzinfo=UTC)
NOW = [T0]
REFUNDS: list[tuple[str, int, str]] = []
REVERSALS: list[tuple[str, int, str]] = []
MAILS: list[tuple[str, str]] = []
CALLS: list[tuple[str, str, str]] = []
MODEL: list[str] = []
HOOKS: dict[str, Callable[[], None]] = {}
QUEUE: dict[str, int] = {}


class Feed(pw.io.python.ConnectorSubject):
    """A table the test writes: `put` upserts, `drop` deletes, `commit` closes a batch.

    A source that never commits holds back every join it feeds, so `tick`
    commits every source every 50 ms, as autocommit would. A batch is enqueued
    under a lock, so a tick never splits it."""

    def __init__(self) -> None:
        super().__init__(session_type="upsert")
        self.q: queue.Queue = queue.Queue()
        self.lock = threading.Lock()

    def tick(self) -> None:
        with self.lock:
            self.q.put(("commit", None))

    def run(self) -> None:
        while (item := self.q.get()) is not None:
            op, row = item
            if op == "put":
                self.next(**row)
            elif op == "drop":
                self.delete(**row)
            else:
                self.commit()

    def put(self, *rows: dict[str, Any], drop: tuple[dict[str, Any], ...] = ()) -> None:
        """One batch: the rows in order, then the deletions."""
        self.batch(*(("put", r) for r in rows), *(("drop", r) for r in drop))

    def batch(self, *ops: tuple[str, Any]) -> None:
        with self.lock:
            for op in ops:
                self.q.put(op)
            self.q.put(("commit", None))


class Log(pw.io.python.ConnectorSubject):
    """An insert-only table, as `asof_now_join` requires of its left side."""

    def __init__(self) -> None:
        super().__init__()
        self.q: queue.Queue = queue.Queue()

    def run(self) -> None:
        while (row := self.q.get()) is not None:
            if row:
                self.next(**row)
            self.commit()

    def tick(self) -> None:
        self.q.put({})

    @property
    def _deletions_enabled(self) -> bool:
        return False


class ClockSchema(pw.Schema):
    id: int = pw.column_definition(primary_key=True)
    now: pw.DateTimeUtc


FEEDS: dict[str, Any] = {}


def read(name: str, subject: Any, schema: type) -> pw.Table:
    FEEDS[name] = subject
    return pw.io.python.read(subject, schema=schema, autocommit_duration_ms=None, name=name)


def until(what: Callable[[], bool], seconds: float = 20) -> None:
    deadline = time.monotonic() + seconds
    while not what():
        assert time.monotonic() < deadline, "the state never arrived"
        time.sleep(0.05)


def settle(seconds: float = 1.0) -> None:
    time.sleep(seconds)


@pytest.fixture(scope="module", autouse=True)
def program(tmp_path_factory: pytest.TempPathFactory) -> Iterator[None]:
    async def remedy(ticket: Ticket, order: Order, payment: PaymentState) -> Remedy:
        MODEL.append(ticket.ticket_id)
        HOOKS.pop(f"model:{ticket.order_id}", lambda: None)()
        asked = re.search(r"refund \$(\d+)", ticket.body)
        return Remedy("refund", int(asked.group(1)) * 100) if asked else Remedy("reply_only")

    async def refund(order_id: str, amount_cents: int, key: str) -> None:
        HOOKS.pop(f"refund:{order_id}", lambda: None)()
        REFUNDS.append((order_id, amount_cents, key))

    async def reverse(order_id: str, amount_cents: int, key: str) -> None:
        REVERSALS.append((order_id, amount_cents, key))

    async def send(customer_id: str, subject: str, body: str) -> None:
        MAILS.append((customer_id, body if subject == "About your support request" else subject))

    async def reship(order_id: str, key: str) -> str:
        return f"TRK-{order_id}"

    def record(what: str) -> Any:
        async def call(subject: str, key: str) -> None:
            HOOKS.pop(f"{what}:{subject}", lambda: None)()
            CALLS.append((what, subject, key))

        return staticmethod(call)

    mp = pytest.MonkeyPatch()
    mp.setattr(services.llm, "remedy", staticmethod(remedy))
    mp.setattr(services.payments, "refund", staticmethod(refund))
    mp.setattr(services.payments, "reverse_refund", staticmethod(reverse))
    mp.setattr(services.mail, "send", staticmethod(send))
    mp.setattr(services.carrier, "reship", staticmethod(reship))
    for cls, what in ((services.warehouse, "hold"), (services.warehouse, "release")):
        mp.setattr(cls, what, record(what))
    for cls, what in ((services.perks, "grant"), (services.perks, "revoke")):
        mp.setattr(cls, what, record(what))

    src = app.Sources(
        tickets=read("tickets", Log(), app.TicketSchema),
        orders=read("orders", Feed(), app.OrderSchema),
        payment_state=read("payment_state", Feed(), app.PaymentSchema),
        refund_policy=read("refund_policy", Feed(), app.PolicySchema),
        approvals=read("approvals", Feed(), app.ApprovalSchema),
        reships=read("reships", Log(), app.ReshipSchema),
        shipments=read("shipments", Feed(), app.ShipmentSchema),
        recalled_orders=read("recalled_orders", Feed(), app.RecallSchema),
        customers=read("customers", Feed(), app.CustomerSchema),
        memberships=read("memberships", Feed(), app.MembershipSchema),
        clock=read("clock", Feed(), ClockSchema).select(pw.this.now),
    )
    tmp = tmp_path_factory.mktemp("pathway")
    ledger = app.Ledger(str(tmp / "effects.db"))
    review_queue = s2c.wire(src, ledger)
    s3c.wire(src, ledger)
    s9.wire(src, ledger)
    s10.wire(src, ledger)

    def on_queue(key: Any, row: dict, time: int, is_addition: bool) -> None:
        if is_addition:
            QUEUE[row["ticket_id"]] = row["amount"]
        elif QUEUE.get(row["ticket_id"]) == row["amount"]:
            del QUEUE[row["ticket_id"]]

    pw.io.subscribe(review_queue, on_change=on_queue)
    FEEDS["refund_policy"].put({"id": 1, "auto_limit_cents": 20_000})
    FEEDS["clock"].put({"id": 1, "now": T0})
    runner = threading.Thread(target=app.run, args=(str(tmp / "state"),), daemon=True)
    runner.start()
    stop = threading.Event()

    def tick() -> None:
        while not stop.wait(0.05):
            for subject in FEEDS.values():
                subject.tick()

    ticker = threading.Thread(target=tick, daemon=True)
    ticker.start()
    yield
    stop.set()
    ticker.join()
    for subject in FEEDS.values():
        subject.q.put(None)
    runner.join(30)
    mp.undo()


def advance(by: timedelta) -> None:
    NOW[0] += by
    FEEDS["clock"].put({"id": 1, "now": NOW[0]})


# S2c ------------------------------------------------------------------------


def ticket(n: str, dollars: int, chargeback: bool = False) -> Ticket:
    o = f"o-{n}"
    FEEDS["orders"].put({"order_id": o, "customer_id": f"c-{n}", "total_cents": 100_000})
    FEEDS["payment_state"].put({"order_id": o, "refunded_cents": 0, "open_chargeback": chargeback})
    settle(0.5)  # The order reaches Pathway before the ticket (see NOTES.md, asof_now_join).
    t = Ticket(f"t-{n}", o, f"c-{n}", f"Broken, please refund ${dollars}")
    FEEDS["tickets"].q.put({**t.__dict__, "opened_at": NOW[0]})
    return t


def flag(order_id: str, *values: bool) -> None:
    """Each value of open_chargeback in its own batch."""
    for v in values:
        FEEDS["payment_state"].put({"order_id": order_id, "refunded_cents": 0, "open_chargeback": v})


def flap(order_id: str, *values: bool) -> None:
    """All values of open_chargeback in one batch."""
    FEEDS["payment_state"].put(*({"order_id": order_id, "refunded_cents": 0, "open_chargeback": v} for v in values))


def approve(t: Ticket, approved: bool = True, at: datetime | None = None) -> None:
    FEEDS["approvals"].put({"ticket_id": t.ticket_id, "approved": approved, "decided_at": at or NOW[0]})


def refunds(t: Ticket) -> list[int]:
    return [a for o, a, _ in REFUNDS if o == t.order_id]


def reversals(t: Ticket) -> list[int]:
    return [a for o, a, _ in REVERSALS if o == t.order_id]


def mails(t: Ticket) -> list[str]:
    return [body.split(" ")[0] if not body.startswith("A charge") else "Chargeback" for c, body in MAILS
            if c == t.customer_id]


def test_i1_open_before_the_decision() -> None:
    t = ticket("i1", 40, chargeback=True)
    until(lambda: mails(t) == ["Chargeback"])
    settle()
    assert refunds(t) == [] and MODEL.count(t.ticket_id) == 1  # The model is asked: the UDF runs on arrival.


def test_i2_open_during_the_approval_then_cleared() -> None:
    t = ticket("i2", 300)
    until(lambda: t.ticket_id in QUEUE)
    flag(t.order_id, True)
    until(lambda: t.ticket_id not in QUEUE)
    assert mails(t) == ["Chargeback"]
    flag(t.order_id, False)
    until(lambda: t.ticket_id in QUEUE)
    approve(t)
    until(lambda: refunds(t) == [30000])
    settle()
    assert reversals(t) == [] and MODEL.count(t.ticket_id) == 1 and t.ticket_id not in QUEUE
    assert mails(t) == ["Chargeback", "We"]


def test_i3_open_while_the_model_decides() -> None:
    """The chargeback commits during the model call, before any refund."""
    HOOKS["model:o-i3"] = lambda: flag("o-i3", True)
    t = ticket("i3", 40)
    until(lambda: "Chargeback" in mails(t))
    settle()
    print("i3 refunds", refunds(t), "reversals", reversals(t), "mails", mails(t))
    assert refunds(t) == reversals(t)  # Either nothing, or refunded and reversed.


def test_i3_open_in_the_batch_that_approves() -> None:
    """The approval and the chargeback reach the decision in one batch: nothing is sent."""
    t = ticket("i3b", 300)
    until(lambda: t.ticket_id in QUEUE)
    with FEEDS["payment_state"].lock, FEEDS["approvals"].lock:  # Both sources commit together.
        FEEDS["payment_state"].q.put(("put", {"order_id": t.order_id, "refunded_cents": 0, "open_chargeback": True}))
        FEEDS["approvals"].q.put(("put", {"ticket_id": t.ticket_id, "approved": True, "decided_at": NOW[0]}))
        FEEDS["payment_state"].q.put(("commit", None))
        FEEDS["approvals"].q.put(("commit", None))
    until(lambda: "Chargeback" in mails(t))
    settle()
    print("i3b refunds", refunds(t), "reversals", reversals(t))
    assert refunds(t) == reversals(t)


def test_i4_open_during_the_provider_call() -> None:
    HOOKS["refund:o-i4"] = lambda: flag("o-i4", True)
    t = ticket("i4", 40)
    until(lambda: reversals(t) == [4000])
    settle()
    assert refunds(t) == [4000] and reversals(t) == [4000]


def test_i5_open_after_the_refund() -> None:
    t = ticket("i5", 40)
    until(lambda: refunds(t) == [4000])
    flag(t.order_id, True)
    until(lambda: reversals(t) == [4000])
    settle()
    assert refunds(t) == [4000] and sorted(mails(t)) == ["Chargeback", "We", "Your"]


def test_i6_open_and_clear_in_one_batch_after_the_refund() -> None:
    t = ticket("i6", 40)
    until(lambda: refunds(t) == [4000])
    flap(t.order_id, True, False)
    settle(2)
    assert reversals(t) == [] and refunds(t) == [4000]


def test_i6_open_and_clear_in_two_batches_after_the_refund() -> None:
    t = ticket("i6b", 40)
    until(lambda: refunds(t) == [4000])
    flag(t.order_id, True, False)
    until(lambda: len(refunds(t)) == 2)
    settle()
    assert reversals(t) == [4000] and refunds(t) == [4000, 4000]
    keys = [k for o, _, k in REFUNDS if o == t.order_id]
    assert keys[0] != keys[1]  # The second refund is the next issue, not deduplicated by the provider.


def test_i7_open_clear_open_after_the_refund() -> None:
    t = ticket("i7", 40)
    until(lambda: refunds(t) == [4000])
    flag(t.order_id, True, False, True)
    until(lambda: len(reversals(t)) == 2)
    settle()
    assert refunds(t) == [4000, 4000] and reversals(t) == [4000, 4000]


def test_approval_deadline() -> None:
    t = ticket("dl", 300)
    late = ticket("dl2", 300)
    until(lambda: t.ticket_id in QUEUE and late.ticket_id in QUEUE)
    approve(late, at=NOW[0] + timedelta(hours=5))  # Answered after the deadline: ignored.
    advance(timedelta(hours=5))
    until(lambda: mails(t) == ["We"] and mails(late) == ["We"])
    settle()
    assert "cannot" in MAILS[-1][1] and refunds(t) == refunds(late) == []
    assert t.ticket_id not in QUEUE and late.ticket_id not in QUEUE


# S9 -------------------------------------------------------------------------


def calls(subject: str) -> list[str]:
    return [what for what, s, _ in CALLS if s == subject]


def keys(subject: str) -> list[str]:
    return [k for _, s, k in CALLS if s == subject]


def recall(*orders: str) -> None:
    FEEDS["recalled_orders"].put(*({"order_id": o, "customer_id": "k"} for o in orders))


def lift(*orders: str) -> None:
    FEEDS["recalled_orders"].put(drop=tuple({"order_id": o, "customer_id": "k"} for o in orders))


def test_f1_f2_f5_f7_join_leave_and_return() -> None:
    recall("f1", "f2")
    until(lambda: (calls("f1"), calls("f2")) == (["hold"], ["hold"]))
    lift("f2")
    until(lambda: calls("f2") == ["hold", "release"])
    recall("f2")  # The same row content as the first recall (F7, and F5).
    until(lambda: calls("f2") == ["hold", "release", "hold"])
    settle()
    assert calls("f1") == ["hold"] and keys("f2")[0] != keys("f2")[2]


def test_f3_leaves_in_the_batch_that_recalls() -> None:
    FEEDS["recalled_orders"].batch(("put", {"order_id": "f3", "customer_id": "k"}),
                                   ("drop", {"order_id": "f3", "customer_id": "k"}))
    recall("f3-marker")
    until(lambda: calls("f3-marker") == ["hold"])
    settle()
    assert calls("f3") == []


def test_f3_leaves_before_the_hold_is_sent() -> None:
    recall("f3b")
    lift("f3b")
    until(lambda: calls("f3b") == ["hold", "release"], seconds=5) if calls("f3b") else settle(2)
    print("f3b", calls("f3b"))
    assert calls("f3b") in ([], ["hold", "release"])


def test_f4_leaves_during_the_hold_call() -> None:
    HOOKS["hold:f4"] = lambda: lift("f4")
    recall("f4")
    until(lambda: calls("f4") == ["hold", "release"])


def test_f6_deleted_and_inserted_in_one_batch() -> None:
    recall("f6")
    until(lambda: calls("f6") == ["hold"])
    FEEDS["recalled_orders"].batch(("drop", {"order_id": "f6", "customer_id": "k"}),
                                   ("put", {"order_id": "f6", "customer_id": "k"}))
    settle(2)
    assert calls("f6") == ["hold"]


# S10 ------------------------------------------------------------------------


def member(customer_id: str, tier: str) -> None:
    FEEDS["memberships"].put({"customer_id": customer_id, "joined_at": NOW[0]})
    FEEDS["customers"].put({"customer_id": customer_id, "tier": tier})


def tier(customer_id: str, *values: str, one_batch: bool = False) -> None:
    rows = [{"customer_id": customer_id, "tier": v} for v in values]
    if one_batch:
        FEEDS["customers"].put(*rows)
    else:
        for r in rows:
            FEEDS["customers"].put(r)


def test_e1_e2_e3_e6_grant_revoke_and_three_periods() -> None:
    member("e1", "gold")
    until(lambda: calls("e1") == ["grant"])
    tier("e1", "standard")
    until(lambda: calls("e1") == ["grant", "revoke"])
    tier("e1", "gold")
    until(lambda: calls("e1") == ["grant", "revoke", "grant"])
    tier("e1", "standard")
    tier("e1", "gold")
    until(lambda: len(calls("e1")) == 5)
    settle()
    assert calls("e1") == ["grant", "revoke", "grant", "revoke", "grant"]
    assert len(set(keys("e1"))) == 5


def test_e4_gold_standard_gold_in_one_batch() -> None:
    member("e4", "gold")
    until(lambda: calls("e4") == ["grant"])
    tier("e4", "standard", "gold", one_batch=True)
    settle(2)
    assert calls("e4") == ["grant"]


def test_e5_downgraded_during_the_grant_call() -> None:
    HOOKS["grant:e5"] = lambda: tier("e5", "standard")
    member("e5", "gold")
    until(lambda: calls("e5") == ["grant", "revoke"])


# S3c and the deadlines, which advance the shared clock ------------------------


START: dict[str, int] = {}


def reship(n: str) -> None:
    START[n] = len(MAILS)
    FEEDS["reships"].q.put({"ticket_id": f"r-{n}", "order_id": f"o-{n}", "customer_id": f"c-{n}",
                            "requested_at": NOW[0]})


def followups(n: str) -> list[str]:
    return [s for c, s in MAILS[START[n]:] if c == f"c-{n}"]


def status(n: str, *values: str) -> None:
    FEEDS["shipments"].put(*({"tracking_no": f"TRK-o-{n}", "status": v} for v in values))


def test_w1_w2_w5_w6_delivery_and_corrections() -> None:
    status("w1", "delivered")
    settle(0.5)
    reship("w1")  # W1: delivered before the case starts.
    reship("w2")
    reship("w5")
    reship("w6")
    status("w2", "in_transit")
    status("w5", "in_transit")
    settle(0.5)
    status("w2", "delivered")  # W2.
    status("w5", "delivered")
    status("w6", "delivered", "lost")  # W6: delivered, then lost, in one batch.
    until(lambda: followups("w1") == followups("w2") == followups("w5") == ["How did we do?"])
    status("w5", "lost")  # W5: corrected after the survey.
    reship("w4")
    settle()
    assert followups("w6") == []
    advance(timedelta(days=8))
    until(lambda: followups("w4") == ["Sorry for the delay"] and followups("w6") == ["Sorry for the delay"])
    status("w4", "delivered")  # Delivered after the apology.
    settle(2)
    assert followups("w5") == ["How did we do?"] and followups("w4") == ["Sorry for the delay"]


def test_membership_year_ends() -> None:
    member("y1", "gold")
    until(lambda: calls("y1") == ["grant"])
    advance(timedelta(days=366))
    until(lambda: calls("y1") == ["grant", "revoke"])
