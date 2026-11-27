"""The interleavings of `comparisons/REACTIVITY.md`, run for DBOS with triggers.

Needs Postgres: `DBOS_TEST_URL=postgresql://postgres:pw@localhost:15432/postgres`.
The tables other teams own and the DBOS system tables share the database, as
the trigger route requires. The service stubs are replaced by recorders, and
`db` by queries.

    uv run --with dbos --with pytest pytest comparisons/races/test_dbos.py
"""

from __future__ import annotations

import asyncio
import os
import re
import time
import uuid
from collections.abc import Awaitable, Callable, Iterator
from typing import Any

import psycopg
import pytest

dbos = pytest.importorskip("dbos")
from dbos import DBOS  # noqa: E402

from comparisons.common import services  # noqa: E402
from comparisons.common.services import Order, PaymentState, Remedy, Ticket  # noqa: E402
from comparisons.dbos import (  # noqa: E402
    s2c_chargeback_trigger as s2c,
    s3c_delivery_trigger as s3c,
    s9_recall_hold as s9,
    s10_gold_perk as s10,
    s11_dunning as s11,
)

URL = os.environ.get("DBOS_TEST_URL", "postgresql://postgres:pw@localhost:15432/postgres")
REFUNDS: list[tuple[str, int, str]] = []
REVERSALS: list[tuple[str, int, str]] = []
MAILS: list[tuple[str, str]] = []
HOOKS: dict[str, Callable[[], None]] = {}
CALLS: list[tuple[str, str, str]] = []
LOOP = asyncio.new_event_loop()


def sql(q: str, *args: Any) -> list[tuple]:
    with psycopg.connect(URL, autocommit=True) as c:
        cur = c.execute(q, args or None)
        return cur.fetchall() if cur.description else []


def run(coro: Awaitable[Any]) -> Any:
    return LOOP.run_until_complete(coro)


def until(what: Callable[[], bool], seconds: float = 20) -> None:
    deadline = time.monotonic() + seconds
    while not what():
        assert time.monotonic() < deadline, "the state never arrived"
        run(asyncio.sleep(0.05))


@pytest.fixture(scope="module", autouse=True)
def app() -> Iterator[None]:
    try:
        sql("SELECT 1")
    except psycopg.Error:
        pytest.skip(f"Postgres not reachable at {URL}")
    sql("DROP SCHEMA IF EXISTS dbos CASCADE")
    sql("DROP TABLE IF EXISTS payment_state, shipments, recalled_orders, customers, invoices, invoice_payments CASCADE")
    sql(
        "DROP FUNCTION IF EXISTS notify_chargeback, notify_delivered, recall_changed, tier_changed,"
        " invoice_created, invoice_paid CASCADE"
    )
    sql("CREATE TABLE recalled_orders (order_id text PRIMARY KEY, customer_id text)")
    sql("CREATE TABLE customers (customer_id text PRIMARY KEY, tier text)")
    sql("CREATE TABLE payment_state (order_id text PRIMARY KEY, refunded_cents int, open_chargeback bool)")
    sql("CREATE TABLE shipments (tracking_no text PRIMARY KEY, status text)")
    sql("CREATE TABLE invoices (invoice_id text PRIMARY KEY, customer_id text, amount_cents int, due_at timestamptz)")
    sql("CREATE TABLE invoice_payments (invoice_id text PRIMARY KEY, paid_at timestamptz)")

    async def payment_state(order_id: str) -> PaymentState | None:
        rows = sql("SELECT refunded_cents, open_chargeback FROM payment_state WHERE order_id = %s", order_id)
        return PaymentState(order_id, *rows[0]) if rows else None

    async def shipment_status(tracking_no: str) -> str | None:
        rows = sql("SELECT status FROM shipments WHERE tracking_no = %s", tracking_no)
        return rows[0][0] if rows else None

    async def order(order_id: str) -> Order:
        return Order(order_id, "k", 100_000, None)

    async def limit() -> int:
        return 20_000

    async def remedy(ticket: Ticket, o: Order, p: PaymentState) -> Remedy:
        HOOKS.pop(f"model:{ticket.order_id}", lambda: None)()
        asked = re.search(r"refund \$(\d+)", ticket.body)
        return Remedy("refund", int(asked.group(1)) * 100) if asked else Remedy("reply_only")

    async def refund(order_id: str, amount_cents: int, key: str) -> None:
        HOOKS.pop(f"refund:{order_id}", lambda: None)()
        if (order_id, amount_cents, key) not in REFUNDS:
            REFUNDS.append((order_id, amount_cents, key))

    async def reverse(order_id: str, amount_cents: int, key: str) -> None:
        if (order_id, amount_cents, key) not in REVERSALS:
            REVERSALS.append((order_id, amount_cents, key))

    async def send(customer_id: str, subject: str, body: str) -> None:
        MAILS.append((subject, body))

    async def reship(order_id: str, key: str) -> str:
        HOOKS.pop(f"reship:{order_id}", lambda: None)()
        return f"TRK-{order_id}"

    def record(what: str) -> Any:
        async def call(subject: str, key: str) -> None:
            HOOKS.pop(f"{what}:{subject}", lambda: None)()
            CALLS.append((what, subject, key))

        return staticmethod(call)

    async def tier(customer_id: str) -> str | None:
        rows = sql("SELECT tier FROM customers WHERE customer_id = %s", customer_id)
        return rows[0][0] if rows else None

    async def policy() -> services.DunningPolicy:
        return services.DunningPolicy(reminder_days=[1, 3, 7], suspend_after_days=14)

    def account(what: str) -> Any:
        async def call(customer_id: str, invoice_id: str, key: str) -> None:
            if (what, invoice_id, key) not in CALLS:  # The service deduplicates by key.
                CALLS.append((what, invoice_id, key))

        return staticmethod(call)

    mp = pytest.MonkeyPatch()
    mp.setattr(services.db, "dunning_policy", staticmethod(policy))
    mp.setattr(services.accounts, "suspend", account("suspend"))
    mp.setattr(services.accounts, "reinstate", account("reinstate"))
    mp.setattr(services.warehouse, "hold", record("hold"))
    mp.setattr(services.warehouse, "release", record("release"))
    mp.setattr(services.perks, "grant", record("grant"))
    mp.setattr(services.perks, "revoke", record("revoke"))
    mp.setattr(services.db, "customer_tier", staticmethod(tier))
    mp.setattr(services.db, "payment_state", staticmethod(payment_state))
    mp.setattr(services.db, "shipment_status", staticmethod(shipment_status))
    mp.setattr(services.db, "order", staticmethod(order))
    mp.setattr(services.db, "auto_limit_cents", staticmethod(limit))
    mp.setattr(services.llm, "remedy", staticmethod(remedy))
    mp.setattr(services.payments, "refund", staticmethod(refund))
    mp.setattr(services.payments, "reverse_refund", staticmethod(reverse))
    mp.setattr(services.mail, "send", staticmethod(send))
    mp.setattr(services.carrier, "reship", staticmethod(reship))
    mp.setattr(s3c, "DELIVERY_TIMEOUT_S", 4)

    asyncio.set_event_loop(LOOP)
    DBOS(config={"name": "races", "system_database_url": URL, "application_version": uuid.uuid4().hex})
    DBOS.launch()
    DBOS.register_queue(s9.QUEUE)
    DBOS.register_queue(s11.QUEUE)
    for module in (s2c, s3c, s9, s10, s11):
        sql(module.TRIGGER_SQL)
    yield
    DBOS.destroy()
    mp.undo()


def ticket(n: str, dollars: int) -> Ticket:
    sql("INSERT INTO payment_state VALUES (%s, 0, false)", f"o-{n}")
    return Ticket(f"t-{n}", f"o-{n}", "k", f"Broken, please refund ${dollars}")


def chargeback(order_id: str, is_open: bool) -> None:
    sql("UPDATE payment_state SET open_chargeback = %s WHERE order_id = %s", is_open, order_id)


def refunds(order_id: str) -> list[int]:
    return [a for o, a, _ in REFUNDS if o == order_id]


def reversals(order_id: str) -> list[int]:
    return [a for o, a, _ in REVERSALS if o == order_id]


def mails(t: Ticket) -> list[str]:
    return [body for subject, body in MAILS if subject == f"Ticket {t.ticket_id}"]


def awaiting(t: Ticket) -> bool:
    rows = sql(
        "SELECT attributes ->> 'awaiting_approval' FROM dbos.workflow_status WHERE workflow_uuid = %s",
        s2c.workflow_id(t),
    )
    return bool(rows) and rows[0][0] == "true"


def test_i1_before_the_decision() -> None:
    t = ticket("i1", 40)
    chargeback(t.order_id, True)
    run(s2c.submit_ticket(t))
    until(lambda: len(mails(t)) == 1)
    assert refunds(t.order_id) == [] and "chargeback" in mails(t)[0]


def test_i2_during_the_approval_then_cleared() -> None:
    t = ticket("i2", 300)
    run(s2c.submit_ticket(t))
    until(lambda: awaiting(t))
    chargeback(t.order_id, True)
    until(lambda: not awaiting(t))
    chargeback(t.order_id, False)
    until(lambda: awaiting(t))
    run(s2c.decide(t, True))
    until(lambda: refunds(t.order_id) == [30000])
    assert reversals(t.order_id) == []


def test_i3_after_the_decision_before_the_refund() -> None:
    """The chargeback commits while the model is deciding: the step that
    refunds reads the flag again."""
    t = ticket("i3", 40)
    HOOKS[f"model:{t.order_id}"] = lambda: chargeback(t.order_id, True)
    run(s2c.submit_ticket(t))
    until(lambda: len(mails(t)) == 1)
    assert refunds(t.order_id) == [] and "chargeback" in mails(t)[0]


def test_i4_during_the_provider_call() -> None:
    t = ticket("i4", 40)
    HOOKS[f"refund:{t.order_id}"] = lambda: chargeback(t.order_id, True)
    run(s2c.submit_ticket(t))
    until(lambda: reversals(t.order_id) == [4000])
    assert refunds(t.order_id) == [4000]


def test_i5_after_the_refund() -> None:
    t = ticket("i5", 40)
    run(s2c.submit_ticket(t))
    until(lambda: refunds(t.order_id) == [4000] and len(mails(t)) == 1)
    chargeback(t.order_id, True)
    until(lambda: reversals(t.order_id) == [4000])


def test_i7_open_and_clear_back_to_back_after_the_refund() -> None:
    t = ticket("i7", 40)
    run(s2c.submit_ticket(t))
    until(lambda: refunds(t.order_id) == [4000] and len(mails(t)) == 1)
    chargeback(t.order_id, True)
    chargeback(t.order_id, False)
    run(asyncio.sleep(2))
    assert reversals(t.order_id) == []
    chargeback(t.order_id, True)  # The workflow still watches.
    until(lambda: reversals(t.order_id) == [4000])


def test_i8_change_commits_around_the_workflow_start() -> None:
    """The payments transaction updates the flag before the workflow exists and
    commits after the workflow refunded. The trigger found no workflow, and the
    workflow read the old value twice. The refund stands with a chargeback open."""
    t = ticket("i8", 40)
    with psycopg.connect(URL) as payments_tx:
        payments_tx.execute("UPDATE payment_state SET open_chargeback = true WHERE order_id = %s", [t.order_id])
        run(s2c.submit_ticket(t))
        until(lambda: refunds(t.order_id) == [4000] and len(mails(t)) == 1)
        payments_tx.commit()
    run(asyncio.sleep(2))
    assert sql("SELECT open_chargeback FROM payment_state WHERE order_id = %s", t.order_id) == [(True,)]
    assert refunds(t.order_id) == [4000] and reversals(t.order_id) == []  # Missed revision.


def survey(n: str) -> list[str]:
    return [s for s, _ in MAILS[START[n] :]]


START: dict[str, int] = {}


def reship(n: str) -> None:
    START[n] = len(MAILS)
    run(s3c.start_reship(f"t-{n}", f"o-{n}", "k"))


def test_w1_delivered_before_the_wait_starts() -> None:
    sql("INSERT INTO shipments VALUES ('TRK-o-w1', 'delivered')")
    reship("w1")
    until(lambda: survey("w1") == ["How did we do?"])


def test_w2_delivered_during_the_wait() -> None:
    reship("w2")
    sql("INSERT INTO shipments VALUES ('TRK-o-w2', 'in_transit')")
    run(asyncio.sleep(1))
    sql("UPDATE shipments SET status = 'delivered' WHERE tracking_no = 'TRK-o-w2'")
    until(lambda: survey("w2") == ["How did we do?"], seconds=3)


def test_w3_delivery_commits_around_the_registration() -> None:
    """The carrier's transaction marks the delivery before the workflow
    registers and commits after the workflow's first read. Neither the trigger
    nor the read sees the other. The read at the deadline finds it."""
    sql("INSERT INTO shipments VALUES ('TRK-o-w3', 'in_transit')")
    with psycopg.connect(URL) as carrier_tx:
        carrier_tx.execute("UPDATE shipments SET status = 'delivered' WHERE tracking_no = 'TRK-o-w3'")
        reship("w3")
        run(asyncio.sleep(1.5))
        carrier_tx.commit()
    began = time.monotonic()
    until(lambda: len(survey("w3")) == 1)
    assert survey("w3") == ["How did we do?"]
    assert time.monotonic() - began > 1.5  # Found only at the deadline, which is seven days in production.


def calls(subject: str) -> list[str]:
    """The distinct calls made about an order or customer, once per idempotency key."""
    seen: list[tuple[str, str, str]] = []
    for c in CALLS:
        if c[1] == subject and c not in seen:
            seen.append(c)
    return [what for what, _, _ in seen]


def recall(order_id: str) -> None:
    sql("INSERT INTO recalled_orders VALUES (%s, 'k')", order_id)


def lift(order_id: str) -> None:
    sql("DELETE FROM recalled_orders WHERE order_id = %s", order_id)


def test_f_members_join_leave_and_rejoin() -> None:
    recall("f1")
    recall("f2")
    until(lambda: (calls("f1"), calls("f2")) == (["hold"], ["hold"]))
    lift("f2")
    until(lambda: calls("f2") == ["hold", "release"])
    recall("f2")
    until(lambda: calls("f2") == ["hold", "release", "hold"])


def test_f_leaves_before_and_during_the_hold_and_back_to_back() -> None:
    with psycopg.connect(URL) as tx:  # Recalled and lifted in one transaction.
        tx.execute("INSERT INTO recalled_orders VALUES ('f5', 'k')")
        tx.execute("DELETE FROM recalled_orders WHERE order_id = 'f5'")
    until(lambda: calls("f5") == ["hold", "release"])
    HOOKS["hold:f3"] = lambda: lift("f3")
    recall("f3")
    until(lambda: calls("f3") == ["hold", "release"])
    recall("f4")
    until(lambda: calls("f4") == ["hold"])
    lift("f4")
    recall("f4")
    until(lambda: calls("f4") == ["hold", "release", "hold"])
    run(asyncio.sleep(1))
    assert calls("f4") in (["hold", "release", "hold"], ["hold", "hold", "release"])
    print("f4:", [c for c in CALLS if c[1] == "f4"])


def set_tier(customer_id: str, value: str) -> None:
    sql("UPDATE customers SET tier = %s WHERE customer_id = %s", value, customer_id)


def test_e_grant_revoke_regrant_and_flaps() -> None:
    sql("INSERT INTO customers VALUES ('e1', 'gold'), ('e3', 'gold')")
    run(s10.start("e1"))
    until(lambda: calls("e1") == ["grant"])
    set_tier("e1", "standard")
    until(lambda: calls("e1") == ["grant", "revoke"])
    set_tier("e1", "gold")
    until(lambda: calls("e1") == ["grant", "revoke", "grant"])
    set_tier("e1", "standard")
    set_tier("e1", "gold")
    run(asyncio.sleep(2))
    print("e1 flap:", calls("e1")[3:])
    assert calls("e1")[3:] in ([], ["revoke", "grant"])
    HOOKS["grant:e3"] = lambda: set_tier("e3", "standard")
    run(s10.start("e3"))
    until(lambda: calls("e3") == ["grant", "revoke"])


# S11. Dunning, in real time: due dates in the past put an invoice partway through its schedule.


def invoice(invoice_id: str, due: str) -> None:
    sql("INSERT INTO invoices VALUES (%s, %s, 12000, now() + %s::interval)", invoice_id, f"k-{invoice_id}", due)


def pay(invoice_id: str) -> None:
    sql("INSERT INTO invoice_payments VALUES (%s, now())", invoice_id)


def reminders(invoice_id: str) -> int:
    return len([1 for subject, _ in MAILS if subject == f"Invoice {invoice_id} is overdue"])


def account_calls(invoice_id: str) -> list[str]:
    return [what for what, subject, _ in CALLS if subject == invoice_id]


def dunned(invoice_id: str) -> str | None:
    rows = sql("SELECT status FROM dbos.workflow_status WHERE workflow_uuid = %s", f"s11-{invoice_id}")
    return rows[0][0] if rows else None


def test_s11_paid_before_the_first_reminder() -> None:
    invoice("d1", "1 day")
    pay("d1")
    until(lambda: dunned("d1") == "SUCCESS")
    assert reminders("d1") == 0 and account_calls("d1") == []


def test_s11_paid_between_reminders() -> None:
    invoice("d2", "-4 days")  # Days 1 and 3 have passed, day 7 has not.
    until(lambda: reminders("d2") == 2)
    pay("d2")
    until(lambda: dunned("d2") == "SUCCESS")
    assert reminders("d2") == 2 and account_calls("d2") == []


def test_s11_suspended_then_paid_is_reinstated() -> None:
    invoice("d3", "-15 days")
    until(lambda: account_calls("d3") == ["suspend"])
    assert reminders("d3") == 3
    pay("d3")
    until(lambda: dunned("d3") == "SUCCESS")
    assert account_calls("d3") == ["suspend", "reinstate"]


def test_s11_a_payment_for_an_invoice_not_being_dunned_is_accepted() -> None:
    """The payments team's write must not fail because no workflow waits for it."""
    pay("d9")
    assert sql("SELECT 1 FROM invoice_payments WHERE invoice_id = 'd9'") == [(1,)]
