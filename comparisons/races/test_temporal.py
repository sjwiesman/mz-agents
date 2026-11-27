"""The interleavings of `comparisons/REACTIVITY.md`, run for Temporal with a
change feed.

Runs on Temporal's time-skipping test server, which the SDK downloads. The
tables other teams own are a dict, the service stubs are recorders, and the
test calls `cdc_bridge.on_change` where the Kafka consumer would. The pipeline
in front of the consumer (logical replication, Debezium, Kafka) is not run.

    uv run --with temporalio --with pytest pytest comparisons/races/test_temporal.py
"""

from __future__ import annotations

import asyncio
import re
import uuid
from collections.abc import Callable
from datetime import timedelta
from typing import Any

import pytest

temporalio = pytest.importorskip("temporalio")
from temporalio.api.enums.v1 import IndexedValueType  # noqa: E402
from temporalio.api.operatorservice.v1 import AddSearchAttributesRequest  # noqa: E402
from temporalio.client import Client, WorkflowHandle  # noqa: E402
from temporalio.testing import WorkflowEnvironment  # noqa: E402
from temporalio.worker import Worker  # noqa: E402

from comparisons.common import services  # noqa: E402
from comparisons.common.services import Order, PaymentState, Remedy, Ticket  # noqa: E402
from comparisons.temporal import (  # noqa: E402
    activities as shared,
    cdc_bridge,
    s2c_chargeback_signal as s2c,
    s9_recall_hold as s9,
    s10_gold_perk as s10,
)
from comparisons.temporal.s1_refund import Decision  # noqa: E402
from comparisons.temporal.s2c_chargeback_signal import ChargebackSignalRefundWorkflow as Refund  # noqa: E402
from comparisons.temporal.s3_delivery_wait import reship  # noqa: E402
from comparisons.temporal.s3c_delivery_signal import ReshipSignalWorkflow  # noqa: E402
from comparisons.temporal.s10_gold_perk import GoldPerkWorkflow as Perk  # noqa: E402

FLAGS: dict[str, bool] = {}
STATUS: dict[str, str] = {}
REFUNDS: list[tuple[str, int, str]] = []
REVERSALS: list[tuple[str, int, str]] = []
MAILS: list[tuple[str, str, str]] = []
HOOKS: dict[str, Callable[[], Any]] = {}


async def hook(name: str) -> None:
    h = HOOKS.pop(name, None)
    if h is not None:
        await h()


@pytest.fixture(autouse=True)
def stubs(monkeypatch: pytest.MonkeyPatch) -> None:
    async def payment_state(order_id: str) -> PaymentState:
        return PaymentState(order_id, 0, FLAGS[order_id])

    async def shipment_status(tracking_no: str) -> str | None:
        return STATUS.get(tracking_no)

    async def order(order_id: str) -> Order:
        return Order(order_id, "k", 100_000, None)

    async def limit() -> int:
        return 20_000

    async def remedy(ticket: Ticket, o: Order, p: PaymentState) -> Remedy:
        await hook(f"model:{ticket.order_id}")
        asked = re.search(r"refund \$(\d+)", ticket.body)
        return Remedy("refund", int(asked.group(1)) * 100) if asked else Remedy("reply_only")

    async def refund(order_id: str, amount_cents: int, key: str) -> None:
        await hook(f"refund:{order_id}")
        if (order_id, amount_cents, key) not in REFUNDS:
            REFUNDS.append((order_id, amount_cents, key))

    async def reverse(order_id: str, amount_cents: int, key: str) -> None:
        if (order_id, amount_cents, key) not in REVERSALS:
            REVERSALS.append((order_id, amount_cents, key))

    async def send(customer_id: str, subject: str, body: str) -> None:
        MAILS.append((customer_id, subject, body))

    async def do_reship(order_id: str, key: str) -> str:
        return f"TRK-{order_id}"

    monkeypatch.setattr(services.db, "payment_state", staticmethod(payment_state))
    monkeypatch.setattr(services.db, "shipment_status", staticmethod(shipment_status))
    monkeypatch.setattr(services.db, "order", staticmethod(order))
    monkeypatch.setattr(services.db, "auto_limit_cents", staticmethod(limit))
    monkeypatch.setattr(services.llm, "remedy", staticmethod(remedy))
    monkeypatch.setattr(services.payments, "refund", staticmethod(refund))
    monkeypatch.setattr(services.payments, "reverse_refund", staticmethod(reverse))
    monkeypatch.setattr(services.mail, "send", staticmethod(send))
    monkeypatch.setattr(services.carrier, "reship", staticmethod(do_reship))


class World:
    def __init__(self, client: Client) -> None:
        self.client = client

    async def chargeback(self, order_id: str, is_open: bool, *, feed: bool = True) -> None:
        """The payments team's write, and the change event that follows it."""
        FLAGS[order_id] = is_open
        if feed:
            await cdc_bridge.on_change(self.client, "payment_state", order_id, is_open)

    async def status(self, tracking_no: str, value: str) -> None:
        STATUS[tracking_no] = value
        await cdc_bridge.on_change(self.client, "shipments", tracking_no, value)

    async def ticket(self, n: str, dollars: int) -> tuple[Ticket, WorkflowHandle]:
        t = Ticket(f"t-{n}", f"o-{n}-{uuid.uuid4().hex[:6]}", f"k-{n}", f"Broken, please refund ${dollars}")
        FLAGS.setdefault(t.order_id, False)
        h = await self.client.start_workflow(
            Refund.run, t, id=f"ticket:{t.ticket_id}:{t.order_id}", task_queue="support"
        )
        return t, h

    async def stage(self, h: WorkflowHandle, want: str) -> None:
        for _ in range(400):
            if await h.query(Refund.stage) == want:
                return
            await asyncio.sleep(0.05)
        raise AssertionError(f"never reached {want}, at {await h.query(Refund.stage)}")


def scenario(body: Callable[[World], Any]) -> None:
    async def main() -> None:
        async with await WorkflowEnvironment.start_time_skipping() as env:
            await env.client.operator_service.add_search_attributes(
                AddSearchAttributesRequest(
                    namespace="default",
                    search_attributes={"AwaitingApproval": IndexedValueType.INDEXED_VALUE_TYPE_BOOL},
                )
            )
            activities = [
                *shared.ALL,
                *s2c.ACTIVITIES,
                *s9.ACTIVITIES,
                *s10.ACTIVITIES,
                reship,
                cdc_bridge.Subscriptions(env.client).subscribe,
            ]
            workflows = [Refund, ReshipSignalWorkflow, cdc_bridge.RowWatch, s9.RecallHoldWorkflow, Perk]
            async with Worker(env.client, task_queue="support", workflows=workflows, activities=activities):
                await body(World(env.client))

    asyncio.run(main())


def refunds(t: Ticket) -> list[int]:
    return [a for o, a, _ in REFUNDS if o == t.order_id]


def reversals(t: Ticket) -> list[int]:
    return [a for o, a, _ in REVERSALS if o == t.order_id]


def mails(customer_id: str) -> list[str]:
    return [body for c, _, body in MAILS if c == customer_id]


def test_i1_before_the_decision() -> None:
    async def body(w: World) -> None:
        t = Ticket("t-i1", "o-i1", "k-i1", "Broken, please refund $40")
        await w.chargeback("o-i1", True)
        h = await w.client.start_workflow(Refund.run, t, id="ticket:t-i1", task_queue="support")
        await w.stage(h, "held_for_chargeback")
        assert refunds(t) == [] and "chargeback" in mails("k-i1")[0]

    scenario(body)


def test_i2_during_the_approval_then_cleared() -> None:
    async def body(w: World) -> None:
        t, h = await w.ticket("i2", 300)
        await w.stage(h, "awaiting_approval")
        await w.chargeback(t.order_id, True)
        await w.stage(h, "held_for_chargeback")
        await w.chargeback(t.order_id, False)
        await w.stage(h, "awaiting_approval")
        await h.execute_update(Refund.decide, Decision(True, "r"))
        await w.stage(h, "watching_after_refund")
        assert refunds(t) == [30000] and reversals(t) == []

    scenario(body)


def test_i3_after_the_decision_before_the_refund_with_a_lagging_feed() -> None:
    """The chargeback commits while the model decides and its change event has
    not arrived: the refund activity reads the flag again."""

    async def body(w: World) -> None:
        t, h = await w.ticket("i3", 40)
        HOOKS[f"model:{t.order_id}"] = lambda: w.chargeback(t.order_id, True, feed=False)
        await w.stage(h, "held_for_chargeback")
        assert refunds(t) == []

    scenario(body)


def test_i4_during_the_provider_call() -> None:
    async def body(w: World) -> None:
        t, h = await w.ticket("i4", 40)
        HOOKS[f"refund:{t.order_id}"] = lambda: w.chargeback(t.order_id, True)
        assert (await h.result()).reason == "reversed_after_chargeback"
        assert refunds(t) == [4000] and reversals(t) == [4000]

    scenario(body)


def test_i5_after_the_refund() -> None:
    async def body(w: World) -> None:
        t, h = await w.ticket("i5", 40)
        await w.stage(h, "watching_after_refund")
        await w.chargeback(t.order_id, True)
        assert (await h.result()).reason == "reversed_after_chargeback"
        assert refunds(t) == [4000] and reversals(t) == [4000]

    scenario(body)


def test_i7_open_and_clear_back_to_back_after_the_refund() -> None:
    """Two change events, sent one after the other as the consumer does. The
    workflow reverses if it runs between the two signals and does not if both
    arrive in one workflow task."""

    async def body(w: World) -> None:
        t, h = await w.ticket("i7", 40)
        await w.stage(h, "watching_after_refund")
        await w.chargeback(t.order_id, True)
        await w.chargeback(t.order_id, False)
        await asyncio.sleep(3)
        RECORD["i7"] = reversals(t)

    scenario(body)
    assert RECORD["i7"] in ([], [4000])
    print("i7 reversals:", RECORD["i7"])


RECORD: dict[str, Any] = {}


async def reship_wf(w: World, n: str) -> WorkflowHandle:
    return await w.client.start_workflow(
        ReshipSignalWorkflow.run, args=[f"o-{n}", f"k-{n}"], id=f"r-{n}", task_queue="support"
    )


def test_w1_delivered_before_the_wait_starts() -> None:
    async def body(w: World) -> None:
        await w.status("TRK-o-w1", "delivered")
        h = await w.client.start_workflow(
            ReshipSignalWorkflow.run, args=["o-w1", "k-w1"], id="r-w1", task_queue="support"
        )
        assert await h.result() is True

    scenario(body)


def test_w2_delivered_during_the_wait_and_w4_never() -> None:
    async def body(w: World) -> None:
        a = await w.client.start_workflow(
            ReshipSignalWorkflow.run, args=["o-w2", "k-w2"], id="r-w2", task_queue="support"
        )
        b = await w.client.start_workflow(
            ReshipSignalWorkflow.run, args=["o-w4", "k-w4"], id="r-w4", task_queue="support"
        )
        await w.status("TRK-o-w2", "in_transit")
        await asyncio.sleep(1)
        await w.status("TRK-o-w2", "delivered")
        assert await a.result() is True
        assert await b.result() is False  # Seven days, skipped.

    scenario(body)


def test_w6_delivered_then_lost_back_to_back() -> None:
    """The workflow sends the survey if it runs between the two signals."""

    async def body(w: World) -> None:
        h = await w.client.start_workflow(
            ReshipSignalWorkflow.run, args=["o-w6", "k-w6"], id="r-w6", task_queue="support"
        )
        await asyncio.sleep(1)
        await w.status("TRK-o-w6", "delivered")
        await w.status("TRK-o-w6", "lost")
        RECORD["w6"] = await h.result()

    scenario(body)
    print("w6 delivered:", RECORD["w6"])


HOLDS: list[tuple[str, str]] = []
PERKS: list[tuple[str, str]] = []
TIERS: dict[str, str] = {}


@pytest.fixture(autouse=True)
def more_stubs(monkeypatch: pytest.MonkeyPatch) -> None:
    def record(log: list[tuple[str, str]], what: str) -> Any:
        async def call(subject: str, key: str) -> None:
            await hook(f"{what}:{subject}")
            log.append((what, subject))

        return staticmethod(call)

    async def tier(customer_id: str) -> str | None:
        return TIERS.get(customer_id)

    monkeypatch.setattr(services.warehouse, "hold", record(HOLDS, "hold"))
    monkeypatch.setattr(services.warehouse, "release", record(HOLDS, "release"))
    monkeypatch.setattr(services.perks, "grant", record(PERKS, "grant"))
    monkeypatch.setattr(services.perks, "revoke", record(PERKS, "revoke"))
    monkeypatch.setattr(services.db, "customer_tier", staticmethod(tier))


def calls(log: list[tuple[str, str]], subject: str) -> list[str]:
    return [what for what, s in log if s == subject]


async def quiet(what: Callable[[], Any], want: Any) -> None:
    for _ in range(200):
        if what() == want:
            return
        await asyncio.sleep(0.05)
    raise AssertionError(f"{what()} never became {want}")


def test_f_members_join_leave_and_rejoin() -> None:
    async def body(w: World) -> None:
        for o in ("f1", "f2"):
            await s9.on_member(w.client, o, "k")
        await quiet(lambda: (calls(HOLDS, "f1"), calls(HOLDS, "f2")), (["hold"], ["hold"]))
        await s9.on_member(w.client, "f2", None)
        await quiet(lambda: calls(HOLDS, "f2"), ["hold", "release"])
        await s9.on_member(w.client, "f2", "k")  # Recalled again: a new run under the same ID.
        await quiet(lambda: calls(HOLDS, "f2"), ["hold", "release", "hold"])
        await s9.on_member(w.client, "f9", None)  # A delete with no workflow: starts one that ends at once.
        assert await w.client.get_workflow_handle("recall:f9").result() == 0

    scenario(body)


def test_f_leaves_during_the_hold_call_and_back_to_back() -> None:
    async def body(w: World) -> None:
        HOOKS["hold:f3"] = lambda: s9.on_member(w.client, "f3", None)
        await s9.on_member(w.client, "f3", "k")
        await quiet(lambda: calls(HOLDS, "f3"), ["hold", "release"])
        await s9.on_member(w.client, "f4", "k")
        await quiet(lambda: calls(HOLDS, "f4"), ["hold"])
        await s9.on_member(w.client, "f4", None)
        await s9.on_member(w.client, "f4", "k")
        await asyncio.sleep(3)
        RECORD["f4"] = calls(HOLDS, "f4")

    scenario(body)
    print("f4:", RECORD["f4"])
    assert RECORD["f4"] in (["hold"], ["hold", "release", "hold"])


def test_e_grant_revoke_regrant_and_flaps() -> None:
    async def body(w: World) -> None:
        async def tier(customer_id: str, value: str) -> None:
            TIERS[customer_id] = value
            await cdc_bridge.on_change(w.client, "customers", customer_id, value)

        TIERS["e1"] = "gold"
        await w.client.start_workflow(Perk.run, "e1", id="perk:e1", task_queue="support")
        await quiet(lambda: calls(PERKS, "e1"), ["grant"])
        await tier("e1", "standard")
        await quiet(lambda: calls(PERKS, "e1"), ["grant", "revoke"])
        await tier("e1", "gold")
        await quiet(lambda: calls(PERKS, "e1"), ["grant", "revoke", "grant"])
        await tier("e1", "standard")
        await tier("e1", "gold")
        await asyncio.sleep(3)
        RECORD["e1"] = calls(PERKS, "e1")[3:]

        TIERS["e3"] = "gold"
        HOOKS["grant:e3"] = lambda: tier("e3", "standard")  # Downgraded during the grant call.
        await w.client.start_workflow(Perk.run, "e3", id="perk:e3", task_queue="support")
        await quiet(lambda: calls(PERKS, "e3"), ["grant", "revoke"])

    scenario(body)
    print("e1 flap:", RECORD["e1"])
    assert RECORD["e1"] in ([], ["revoke", "grant"])


# S11. Dunning, on the time-skipping server: `env.sleep` moves time past the policy's days.

ACCOUNTS: list[tuple[str, str]] = []  # (call, invoice_id)


@pytest.fixture(autouse=True)
def dunning_stubs(monkeypatch: pytest.MonkeyPatch) -> None:
    from comparisons.common.services import DunningPolicy

    async def policy() -> DunningPolicy:
        return DunningPolicy(reminder_days=[1, 3, 7], suspend_after_days=14)

    def account(call: str) -> Any:
        async def fn(customer_id: str, invoice_id: str, key: str) -> None:
            if (call, invoice_id) not in ACCOUNTS:  # The service deduplicates by key.
                ACCOUNTS.append((call, invoice_id))

        return staticmethod(fn)

    monkeypatch.setattr(services.db, "dunning_policy", staticmethod(policy))
    monkeypatch.setattr(services.accounts, "suspend", account("suspend"))
    monkeypatch.setattr(services.accounts, "reinstate", account("reinstate"))


def dunning(body: Callable[[WorkflowEnvironment, Callable[[str], Any], Callable[[str], Any]], Any]) -> None:
    from comparisons.temporal import s11_dunning as s11

    async def main() -> None:
        async with await WorkflowEnvironment.start_time_skipping() as env:
            now = (await env.get_current_time()).timestamp()

            async def invoice(invoice_id: str) -> Any:
                inv = services.DueInvoice(invoice_id, f"k-{invoice_id}", 12_000, now)
                await s11.on_invoice(env.client, inv)
                return env.client.get_workflow_handle(f"dunning:{invoice_id}")

            async def pay(invoice_id: str) -> None:
                await cdc_bridge.on_change(env.client, "invoice_payments", invoice_id, "2026-11-24T00:00:00Z")

            activities = [*shared.ALL, *s11.ACTIVITIES, cdc_bridge.Subscriptions(env.client).subscribe]
            workflows = [s11.DunningWorkflow, cdc_bridge.RowWatch]
            async with Worker(env.client, task_queue="support", workflows=workflows, activities=activities):
                await body(env, invoice, pay)

    asyncio.run(main())


def reminders(invoice_id: str) -> int:
    return len([1 for c, subject, _ in MAILS if c == f"k-{invoice_id}" and invoice_id in subject])


def test_s11_paid_after_the_first_reminder() -> None:
    async def body(env: WorkflowEnvironment, invoice: Callable, pay: Callable) -> None:
        h = await invoice("d1")
        await env.sleep(timedelta(days=2))
        await quiet(lambda: reminders("d1"), 1)
        await pay("d1")
        assert await h.result() == "paid"
        assert reminders("d1") == 1 and calls(ACCOUNTS, "d1") == []

    dunning(body)


def test_s11_suspended_then_paid_is_reinstated() -> None:
    async def body(env: WorkflowEnvironment, invoice: Callable, pay: Callable) -> None:
        h = await invoice("d2")
        await env.sleep(timedelta(days=15))
        await quiet(lambda: (reminders("d2"), calls(ACCOUNTS, "d2")), (3, ["suspend"]))
        await pay("d2")
        assert await h.result() == "reinstated"
        assert reminders("d2") == 3 and calls(ACCOUNTS, "d2") == ["suspend", "reinstate"]

    dunning(body)


def test_s11_paid_before_the_workflow_subscribes() -> None:
    """The payment's change event reaches the bridge before the invoice's: the
    subscription replays it, so nothing is sent."""

    async def body(env: WorkflowEnvironment, invoice: Callable, pay: Callable) -> None:
        await pay("d3")
        h = await invoice("d3")
        assert await h.result() == "paid"
        assert reminders("d3") == 0 and calls(ACCOUNTS, "d3") == []

    dunning(body)


def test_s11_a_late_redelivery_does_not_dun_again() -> None:
    from temporalio.exceptions import WorkflowAlreadyStartedError

    async def body(env: WorkflowEnvironment, invoice: Callable, pay: Callable) -> None:
        await pay("d4")
        h = await invoice("d4")
        assert await h.result() == "paid"
        with pytest.raises(WorkflowAlreadyStartedError):
            await invoice("d4")

    dunning(body)
