"""Camunda 8 runs: S1 to S8 against stubbed services, and the interleavings of
`comparisons/REACTIVITY.md` for S2c and S3c.

Needs a Camunda 8.10 orchestration cluster with an unprotected REST API and
engine clock control, for example:

    docker run -d --name cmp-camunda-server -p 26080:8080 \\
      -e CAMUNDA_DATA_SECONDARYSTORAGE_TYPE=rdbms \\
      -e CAMUNDA_DATA_SECONDARYSTORAGE_RDBMS_URL='jdbc:h2:mem:camunda;DB_CLOSE_DELAY=-1;MODE=PostgreSQL' \\
      -e CAMUNDA_DATA_SECONDARYSTORAGE_RDBMS_USERNAME=sa \\
      -e CAMUNDA_SECURITY_AUTHENTICATION_UNPROTECTEDAPI=true \\
      -e CAMUNDA_SECURITY_AUTHORIZATIONS_ENABLED=false \\
      -e CAMUNDA_SYSTEM_CLOCKCONTROLLED=true camunda/camunda:8.10.11

    CAMUNDA_REST_ADDRESS=http://localhost:26080/v2 \\
      uv run --with camunda-orchestration-sdk==10.2.2 --with pytest pytest comparisons/races/test_camunda.py

The job workers run in the test process. The tables other teams own are dicts
and the service stubs are recorders. Where the Kafka inbound connector would
correlate a Debezium event, the test publishes the same message (name, key,
TTL, variables) itself; Debezium, Kafka and the connector runtime are not run.
Long waits are skipped by pinning and moving the engine clock (`/v2/clock`). Start a fresh
container for each session: the clock is left pinned in the future.
"""

from __future__ import annotations

import asyncio
import os
import re
import time
import uuid
from collections.abc import Awaitable, Callable
from typing import Any

import pytest

pytest.importorskip("camunda_orchestration_sdk")
httpx = pytest.importorskip("httpx")

from camunda_orchestration_sdk import (  # noqa: E402
    CamundaAsyncClient,
    MessagePublicationRequest,
    MessagePublicationRequestVariables,
    ProcessCreationById,
    ProcessDefinitionId,
    ProcessInstanceCreationInstructionBaseVariables,
)
from camunda_orchestration_sdk.errors import ApiError  # noqa: E402

from comparisons.camunda import (  # noqa: E402
    s1_refund,
    s3_delivery_wait,
    s5_agent_loop,
    s6_statement,
    s8_rollout,
    worker,
)
from comparisons.common import services  # noqa: E402
from comparisons.common.services import (  # noqa: E402
    Invoice,
    InvoicePage,
    ModelTurn,
    Order,
    PaymentState,
    PermanentFailure,
    Remedy,
    Ticket,
)

REST = os.environ.get("CAMUNDA_REST_ADDRESS", "http://localhost:8080/v2").rstrip("/")


def _reachable() -> bool:
    try:
        return httpx.get(f"{REST}/topology", timeout=2).status_code == 200
    except httpx.HTTPError:
        return False


pytestmark = pytest.mark.skipif(not _reachable(), reason=f"no Camunda cluster at {REST}")

FLAGS: dict[str, bool] = {}
STATUS: dict[str, str] = {}
TIERS: dict[str, str] = {}
REFUNDS: list[tuple[str, int, str]] = []
REVERSALS: list[tuple[str, int, str]] = []
MAILS: list[tuple[str, str, str]] = []
CALLS: list[str] = []
HOOKS: dict[str, Callable[[], Awaitable[Any]]] = {}


async def hook(name: str) -> None:
    h = HOOKS.pop(name, None)
    if h is not None:
        await h()


@pytest.fixture(autouse=True)
def stubs(monkeypatch: pytest.MonkeyPatch) -> None:
    for log in (REFUNDS, REVERSALS, MAILS, CALLS):
        log.clear()
    HOOKS.clear()

    async def order(order_id: str) -> Order:
        return Order(order_id, "k", 100_000, None)

    async def payment_state(order_id: str) -> PaymentState:
        return PaymentState(order_id, 0, FLAGS.get(order_id, False))

    async def limit() -> int:
        return 20_000

    async def remedy(ticket: Ticket, o: Order, p: PaymentState) -> Remedy:
        CALLS.append(f"model:{ticket.ticket_id}")
        await hook(f"model:{ticket.order_id}")
        asked = re.search(r"refund \$(\d+)", ticket.body)
        return Remedy("refund", int(asked.group(1)) * 100) if asked else Remedy("reply_only")

    async def refund(order_id: str, amount_cents: int, key: str) -> None:
        await hook(f"refund:{order_id}")
        if all(k != key for _, _, k in REFUNDS):  # The provider deduplicates by key.
            REFUNDS.append((order_id, amount_cents, key))

    async def reverse(order_id: str, amount_cents: int, key: str) -> None:
        if all(k != key for _, _, k in REVERSALS):
            REVERSALS.append((order_id, amount_cents, key))

    async def send(customer_id: str, subject: str, body: str) -> None:
        MAILS.append((customer_id, subject, body))

    async def reship(order_id: str, key: str) -> str:
        return f"TRK-{order_id}"

    async def shipment_status(tracking_no: str) -> str | None:
        return STATUS.get(tracking_no)

    async def tier(customer_id: str) -> str | None:
        return TIERS.get(customer_id)

    async def fraud(customer_id: str) -> str:
        CALLS.append(f"fraud:{customer_id}")
        await asyncio.sleep(0.5)
        return "low"

    for target, name, fn in [
        (services.db, "order", order),
        (services.db, "payment_state", payment_state),
        (services.db, "auto_limit_cents", limit),
        (services.db, "shipment_status", shipment_status),
        (services.db, "customer_tier", tier),
        (services.llm, "remedy", remedy),
        (services.llm, "fraud_review", fraud),
        (services.payments, "refund", refund),
        (services.payments, "reverse_refund", reverse),
        (services.mail, "send", send),
        (services.carrier, "reship", reship),
    ]:
        monkeypatch.setattr(target, name, staticmethod(fn))


class World:
    def __init__(self, client: CamundaAsyncClient, http: httpx.AsyncClient) -> None:
        self.client, self.http = client, http
        self.started: list[str] = []

    async def advance(self, ms: int) -> None:
        global _now
        _now += ms
        await self.http.put("/clock", json={"timestamp": _now})

    async def publish(self, name: str, key: str, variables: dict[str, Any], ttl_ms: int = 0, msg_id: str = "") -> None:
        await self.client.publish_message(
            data=MessagePublicationRequest(
                name=name,
                correlation_key=key,
                time_to_live=ttl_ms,
                message_id=msg_id or str(uuid.uuid4()),
                variables=MessagePublicationRequestVariables.from_dict(variables),
            )
        )

    async def chargeback(self, order_id: str, is_open: bool, *, feed: bool = True) -> None:
        """The payments team's write, and the message the Kafka connector correlates
        for the Debezium event that follows it (TTL 0, as in s2c_chargeback.bpmn)."""
        FLAGS[order_id] = is_open
        if feed:
            await self.publish("payment_state_changed", order_id, {"chargeback_open": is_open})

    async def shipment(self, tracking_no: str, status: str) -> None:
        """The carrier's write, and what the connector of s3c_delivery_wait.bpmn
        publishes for it: only `delivered`, with a 7-day TTL and the tracking number as ID."""
        STATUS[tracking_no] = status
        if status == "delivered":
            await self.publish("shipment_delivered", tracking_no, {}, ttl_ms=7 * DAY, msg_id=tracking_no)

    async def ticket(self, process: str, n: str, dollars: int, customer: str = "") -> tuple[Ticket, str]:
        t = Ticket(f"t-{n}-{uuid.uuid4().hex[:6]}", f"o-{n}-{uuid.uuid4().hex[:6]}", customer or f"k-{n}", "")
        t.body = f"Broken, please refund ${dollars}"
        key = await s1_refund.start_ticket(self.client, t, process)
        self.started.append(key)
        return t, key

    async def elements(self, pik: str) -> list[tuple[str, str]]:
        r = await self.http.post(
            "/element-instances/search", json={"filter": {"processInstanceKey": pik}, "page": {"limit": 1000}}
        )
        return [(e["elementId"], e["state"]) for e in r.json()["items"]]

    async def until(self, what: Callable[[], Awaitable[Any]], timeout: float = 20) -> Any:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if result := await what():
                return result
            await asyncio.sleep(0.2)
        raise AssertionError(f"timed out waiting for {what}")

    async def holds(self, pred: Callable[[], bool], timeout: float = 20) -> None:
        async def check() -> bool:
            return pred()

        await self.until(check, timeout)

    async def at(self, pik: str, element: str) -> None:
        async def active() -> bool:
            return (element, "ACTIVE") in await self.elements(pik)

        try:
            await self.until(active)
        except AssertionError:
            raise AssertionError(f"{element} never active: {await self.elements(pik)}") from None

    async def passed(self, pik: str, element: str) -> None:
        async def done() -> bool:
            return (element, "COMPLETED") in await self.elements(pik)

        await self.until(done)

    async def finished(self, pik: str) -> None:
        async def done() -> bool:
            r = await self.http.get(f"/process-instances/{pik}")
            return r.json().get("state") == "COMPLETED"

        await self.until(done)

    async def task(self, pik: str) -> str:
        async def created() -> str | None:
            r = await self.http.post(
                "/user-tasks/search", json={"filter": {"processInstanceKey": pik, "state": "CREATED"}}
            )
            items = r.json()["items"]
            return items[0]["userTaskKey"] if items else None

        return await self.until(created)


DAY = 24 * 60 * 60 * 1000
LONG_POLL_MS = 1_000
# The engine clock is pinned for the whole session and only moves forward. Moving it back strands the broker's own
# scheduled work (batch operations among it) at the later time, so run against a fresh cluster each session.
_now = 0
HOUR = 60 * 60 * 1000
_deployed = False


def scenario(body: Callable[[World], Awaitable[None]]) -> None:
    async def main() -> None:
        global _deployed
        async with (
            CamundaAsyncClient(configuration={"CAMUNDA_REST_ADDRESS": REST}) as client,
            httpx.AsyncClient(base_url=REST, timeout=30) as http,
        ):
            w = World(client, http)
            await w.advance(max(0, int(time.time() * 1000) - _now))
            if not _deployed:
                await worker.deploy(client)
                _deployed = True
            # Short long-polls: a poll still open on the gateway when its process stops takes the next jobs and
            # holds them for the job timeout. Teardown waits for the last ones to expire.
            worker.start_workers(client, long_poll_ms=LONG_POLL_MS)
            runner = asyncio.create_task(client.run_workers())
            try:
                await body(w)
            finally:
                for key in w.started:
                    await http.post(f"/process-instances/{key}/cancellation", json={})
                runner.cancel()
                await asyncio.gather(runner, return_exceptions=True)
                await asyncio.sleep(LONG_POLL_MS / 1000 + 0.5)

    asyncio.run(main())


def refunds(t: Ticket) -> list[int]:
    return [a for o, a, _ in REFUNDS if o == t.order_id]


def reversals(t: Ticket) -> list[int]:
    return [a for o, a, _ in REVERSALS if o == t.order_id]


def mails(customer_id: str) -> list[str]:
    return [body for c, _, body in MAILS if c == customer_id]


RECORD: dict[str, Any] = {}

# --- S1 to S8 ------------------------------------------------------------------------------------------------------


def test_s1_approved_and_timed_out() -> None:
    async def body(w: World) -> None:
        a, ka = await w.ticket("s1_refund", "s1a", 300)
        b, kb = await w.ticket("s1_refund", "s1b", 300)
        c, kc = await w.ticket("s1_refund", "s1c", 40)
        await s1_refund.decide(w.client, await w.task(ka), True)
        await w.task(kb)
        await w.finished(ka)
        await w.finished(kc)
        # Move the clock only when no job is in flight: a jump past a job's timeout re-activates it, and a mail
        # job that was running would send twice (at least once, as documented for job workers).
        await w.advance(4 * HOUR + 1000)
        await w.finished(kb)
        assert refunds(a) == [30000] and refunds(b) == [] and refunds(c) == [4000]
        assert mails(b.customer_id) == ["We could not approve a refund for this order."]
        assert len(MAILS) == 3

    scenario(body)


def test_s2_polling_withdraws_then_resumes() -> None:
    """S2 with the timer-cycle poller: each 15 s of engine time is one read."""

    async def body(w: World) -> None:
        t, k = await w.ticket("s2_chargeback", "s2", 300)
        await w.task(k)
        await w.chargeback(t.order_id, True, feed=False)
        await w.advance(15_000)
        await w.at(k, "cleared")
        assert "chargeback is in progress" in mails(t.customer_id)[0]
        await w.chargeback(t.order_id, False, feed=False)
        await w.advance(15_000)
        await s1_refund.decide(w.client, await w.task(k), True)
        await w.at(k, "opened_after_refund")
        await w.chargeback(t.order_id, True, feed=False)
        await w.advance(15_000)
        await w.finished(k)
        assert refunds(t) == [30000] and reversals(t) == [30000]
        assert CALLS.count(f"model:{t.ticket_id}") == 1

    scenario(body)


def test_s3_polling_delivered_and_late() -> None:
    async def body(w: World) -> None:
        a = await s3_delivery_wait.start_reship(w.client, "s3a", "o-s3a", "k-s3a")
        b = await s3_delivery_wait.start_reship(w.client, "s3b", "o-s3b", "k-s3b")
        w.started += [a, b]
        await w.at(a, "interval")
        STATUS["TRK-o-s3a"] = "delivered"
        await w.advance(15 * 60 * 1000)
        await w.finished(a)
        await w.advance(7 * DAY)
        await w.finished(b)
        assert "arrived" in mails("k-s3a")[0] and "late" in mails("k-s3b")[0]

    scenario(body)


def test_s4_one_review_per_customer_one_refund_per_order_and_amount() -> None:
    async def body(w: World) -> None:
        customer = f"k-s4-{uuid.uuid4().hex[:6]}"
        a, ka = await w.ticket("s4_ticket", "s4a", 250, customer)
        b, kb = await w.ticket("s4_ticket", "s4b", 250, customer)
        # A third ticket for the first one's order, deciding the same amount, while the review is retained.
        c = Ticket(f"t-s4c-{uuid.uuid4().hex[:6]}", a.order_id, customer, "Broken, please refund $250")
        kc = await s1_refund.start_ticket(w.client, c, "s4_ticket")
        w.started.append(kc)
        for k in (ka, kb, kc):  # $250 is over the auto limit too: a person approves each
            await s1_refund.decide(w.client, await w.task(k), True)
            await w.finished(k)
        assert CALLS.count(f"fraud:{customer}") == 1
        assert refunds(a) == [25000] and refunds(b) == [25000]  # one refund for a's order: c's key equals a's
        assert len(mails(customer)) == 3

    scenario(body)


def test_s5_agent_loop_with_a_tool_and_a_queued_message() -> None:
    async def body(w: World) -> None:
        turns: dict[str, int] = {}

        async def chat(history: list[Any]) -> ModelTurn:
            last_user = next(m.content for m in reversed(history) if m.role == "user")
            turns[last_user] = turns.get(last_user, 0) + 1
            await asyncio.sleep(0.3)
            if turns[last_user] == 1:
                return ModelTurn(tool="track_shipment", tool_arg="TRK1")
            return ModelTurn(answer=f"answer to {last_user} after {len(history)} messages")

        async def track(tracking_no: str) -> str:
            return "in transit"

        services.llm.chat = staticmethod(chat)  # type: ignore[method-assign]
        services.carrier.track = staticmethod(track)  # type: ignore[method-assign]
        conv = f"c-{uuid.uuid4().hex[:6]}"
        await s5_agent_loop.on_user_message(w.client, conv, "m1", "k-s5", "where is it?")
        await s5_agent_loop.on_user_message(w.client, conv, "m2", "k-s5", "and now?")  # arrives while busy
        await s5_agent_loop.on_user_message(w.client, conv, "m2", "k-s5", "and now?")  # redelivered
        await w.holds(lambda: len(mails("k-s5")) == 2)
        await asyncio.sleep(2)
        r = await w.http.post(
            "/process-instances/search", json={"filter": {"processDefinitionId": "s5_conversation", "state": "ACTIVE"}}
        )
        w.started += [i["processInstanceKey"] for i in r.json()["items"]]
        assert mails("k-s5") == ["answer to where is it? after 3 messages", "answer to and now? after 7 messages"]
        assert turns == {"where is it?": 2, "and now?": 2}

    scenario(body)


def test_s6_two_hundred_pages() -> None:
    async def body(w: World) -> None:
        fetched: list[str | None] = []

        async def page(customer_id: str, cursor: str | None) -> InvoicePage:
            fetched.append(cursor)
            n = int(cursor or 0)
            nxt = str(n + 1) if n + 1 < 200 else None
            return InvoicePage([Invoice(f"i{n}", "EUR", 100), Invoice(f"j{n}", "USD", 50)], nxt)

        services.invoices.list_page = staticmethod(page)  # type: ignore[method-assign]
        started = time.monotonic()
        k = await s6_statement.build_statement(w.client, "k-s6", "2026-10")
        w.started.append(k)
        await w.holds(lambda: bool(mails("k-s6")), timeout=300)
        RECORD["s6_seconds"] = round(time.monotonic() - started, 1)
        assert len(fetched) == 200 and len(set(fetched)) == 200
        assert mails("k-s6") == ["EUR: 200, USD: 100"]

    scenario(body)
    print("s6 seconds for 200 pages:", RECORD["s6_seconds"])


def test_s7_saga_unwinds_newest_first() -> None:
    async def body(w: World) -> None:
        log: list[str] = []

        def booker(step: str, fail: bool) -> Any:
            async def book(trip_id: str, key: str) -> str:
                if fail:
                    raise PermanentFailure("sold out")
                log.append(f"book {step}")
                return f"{step}-ref"

            async def cancel(ref: str, key: str) -> None:
                await asyncio.sleep(0.2)
                log.append(f"cancel {ref}")

            return staticmethod(book), staticmethod(cancel)

        for step, fail in (("flight", False), ("hotel", False), ("car", True)):
            book, cancel = booker(step, fail)
            setattr(services.travel, f"book_{step}", book)
            setattr(services.travel, f"cancel_{step}", cancel)
        r = await w.client.create_process_instance(
            data=ProcessCreationById(
                process_definition_id=ProcessDefinitionId("s7_trip"),
                variables=ProcessInstanceCreationInstructionBaseVariables.from_dict(
                    {"trip_id": "trip-1", "traveller_id": "k-s7"}
                ),
            )
        )
        w.started.append(r.process_instance_key)
        await w.finished(r.process_instance_key)
        assert log == ["book flight", "book hotel", "cancel hotel-ref", "cancel flight-ref"]
        assert mails("k-s7") == ["We could not book your trip. Nothing was charged."]

    scenario(body)


def test_s8_rule_change_reaches_waiting_cases() -> None:
    """Three cases wait on approval under version 1: a gold customer now under the
    doubled limit, a gold customer still over it, and a standard customer. After three
    hours the operator rolls out version 2."""

    async def body(w: World) -> None:
        await w.client.deploy_resources_from_files([worker.HERE / "s1_refund.bpmn"])  # version 1 is the latest
        gold_under, k1 = await w.ticket("s1_refund", "s8a", 300, "gold-1")
        gold_over, k2 = await w.ticket("s1_refund", "s8b", 500, "gold-2")
        standard, k3 = await w.ticket("s1_refund", "s8c", 300, "std-3")
        TIERS.update({"gold-1": "gold", "gold-2": "gold"})
        tasks = {k: await w.task(k) for k in (k1, k2, k3)}
        await w.advance(3 * HOUR)

        # Batch operations are scheduled on the engine clock, which the test pins: tick it while they run.
        async def tick() -> None:
            while True:
                await w.advance(1000)
                await asyncio.sleep(0.2)

        ticker = asyncio.create_task(tick())
        try:
            batches = await s8_rollout.roll_out(w.client)
        finally:
            ticker.cancel()
        RECORD["s8_batches"] = [(b.state, b.operations_total_count, b.operations_failed_count) for b in batches]
        await w.finished(k1)
        assert refunds(gold_under) == [30000]
        assert await w.task(k2) == tasks[k2] and await w.task(k3) == tasks[k3]  # same requests
        with pytest.raises(ApiError):  # the withdrawn request cannot be answered
            await s1_refund.decide(w.client, tasks[k1], False)
        await w.advance(HOUR + 1000)  # the original four hours, not four more
        await w.finished(k2)
        await w.finished(k3)
        assert refunds(gold_over) == [] and refunds(standard) == []
        for t in (gold_under, gold_over, standard):
            assert CALLS.count(f"model:{t.ticket_id}") == 1

    scenario(body)
    print("s8 migration batches:", RECORD["s8_batches"])


# --- REACTIVITY interleavings, S2c ---------------------------------------------------------------------------------


def test_i1_before_the_decision() -> None:
    async def body(w: World) -> None:
        order = f"o-i1-{uuid.uuid4().hex[:6]}"
        await w.chargeback(order, True)  # No case yet: the TTL-0 message is dropped, the case reads the row.
        t = Ticket(f"t-i1-{uuid.uuid4().hex[:6]}", order, "k-i1", "Broken, please refund $40")
        k = await s1_refund.start_ticket(w.client, t, "s2c_chargeback")
        w.started.append(k)
        await w.at(k, "cleared")
        assert refunds(t) == [] and "chargeback" in mails("k-i1")[0]
        assert CALLS.count(f"model:{t.ticket_id}") == 0

    scenario(body)


def test_i2_during_the_approval_then_cleared() -> None:
    async def body(w: World) -> None:
        t, k = await w.ticket("s2c_chargeback", "i2", 300)
        first = await w.task(k)
        await w.chargeback(t.order_id, True)
        await w.at(k, "cleared")
        with pytest.raises(ApiError):  # the request was withdrawn
            await s1_refund.decide(w.client, first, True)
        await w.chargeback(t.order_id, False)
        second = await w.task(k)
        assert second != first  # a new request, with a new four hours
        await s1_refund.decide(w.client, second, True)
        await w.at(k, "opened_after_refund")
        assert refunds(t) == [30000] and reversals(t) == []
        assert CALLS.count(f"model:{t.ticket_id}") == 1

    scenario(body)


def test_i3_after_the_decision_before_the_refund_with_a_lagging_feed() -> None:
    async def body(w: World) -> None:
        tid = uuid.uuid4().hex[:6]
        t = Ticket(f"t-i3-{tid}", f"o-i3-{tid}", "k-i3", "Broken, please refund $40")
        HOOKS[f"model:{t.order_id}"] = lambda: w.chargeback(t.order_id, True, feed=False)
        k = await s1_refund.start_ticket(w.client, t, "s2c_chargeback")
        w.started.append(k)
        await w.at(k, "cleared")
        assert refunds(t) == []

    scenario(body)


def test_i4_during_the_provider_call() -> None:
    async def body(w: World) -> None:
        tid = uuid.uuid4().hex[:6]
        t = Ticket(f"t-i4-{tid}", f"o-i4-{tid}", "k-i4", "Broken, please refund $40")
        HOOKS[f"refund:{t.order_id}"] = lambda: w.chargeback(t.order_id, True)
        k = await s1_refund.start_ticket(w.client, t, "s2c_chargeback")
        w.started.append(k)
        await w.finished(k)
        assert refunds(t) == [4000] and reversals(t) == [4000]

    scenario(body)


def test_i5_after_the_refund() -> None:
    async def body(w: World) -> None:
        t, k = await w.ticket("s2c_chargeback", "i5", 40)
        await w.at(k, "opened_after_refund")
        await w.chargeback(t.order_id, True)
        await w.finished(k)
        assert refunds(t) == [4000] and reversals(t) == [4000]

    scenario(body)


def test_i6_open_and_clear_back_to_back_after_the_refund() -> None:
    async def body(w: World) -> None:
        t, k = await w.ticket("s2c_chargeback", "i6", 40)
        await w.at(k, "opened_after_refund")
        await w.chargeback(t.order_id, True)
        await w.chargeback(t.order_id, False)
        await asyncio.sleep(3)
        RECORD["i6"] = reversals(t)

    scenario(body)
    print("i6 reversals:", RECORD["i6"])
    assert RECORD["i6"] in ([], [4000])


def test_i7_open_clear_open_after_the_refund() -> None:
    async def body(w: World) -> None:
        t, k = await w.ticket("s2c_chargeback", "i7", 40)
        await w.at(k, "opened_after_refund")
        for is_open in (True, False, True):
            await w.chargeback(t.order_id, is_open)
        await w.finished(k)
        RECORD["i7"] = reversals(t)

    scenario(body)
    print("i7 reversals:", RECORD["i7"])
    assert RECORD["i7"] == [4000]


def test_two_tickets_on_one_order_hear_one_change() -> None:
    """Message cardinality: one message is correlated once per BPMN process ID, so
    of two cases of one order waiting on approval, only one is withdrawn."""

    async def body(w: World) -> None:
        a, ka = await w.ticket("s2c_chargeback", "g1", 300)
        b = Ticket(f"t-g2-{uuid.uuid4().hex[:6]}", a.order_id, "k-g2", "Broken, please refund $300")
        kb = await s1_refund.start_ticket(w.client, b, "s2c_chargeback")
        w.started.append(kb)
        await w.task(ka)
        await w.task(kb)
        await w.chargeback(a.order_id, True)
        await asyncio.sleep(3)
        held = [("cleared", "ACTIVE") in await w.elements(k) for k in (ka, kb)]
        RECORD["g"] = held

    scenario(body)
    print("held of two tickets:", RECORD["g"])
    assert sorted(RECORD["g"]) == [False, True]


# --- REACTIVITY interleavings, S3c ---------------------------------------------------------------------------------


def test_w1_delivered_before_the_wait_starts() -> None:
    async def body(w: World) -> None:
        n = uuid.uuid4().hex[:6]
        await w.shipment(f"TRK-o-w1-{n}", "delivered")
        k = await s3_delivery_wait.start_reship(w.client, f"w1-{n}", f"o-w1-{n}", "k-w1", "s3c_delivery_wait")
        w.started.append(k)
        await w.finished(k)
        assert "arrived" in mails("k-w1")[0]

    scenario(body)


def test_w2_delivered_during_the_wait_and_w4_never() -> None:
    async def body(w: World) -> None:
        n = uuid.uuid4().hex[:6]
        a = await s3_delivery_wait.start_reship(w.client, f"w2-{n}", f"o-w2-{n}", "k-w2", "s3c_delivery_wait")
        b = await s3_delivery_wait.start_reship(w.client, f"w4-{n}", f"o-w4-{n}", "k-w4", "s3c_delivery_wait")
        w.started += [a, b]
        await w.at(a, "wait")
        await w.shipment(f"TRK-o-w2-{n}", "in_transit")
        await w.shipment(f"TRK-o-w2-{n}", "delivered")
        await w.finished(a)
        await w.at(b, "wait")
        await w.advance(7 * DAY + 1000)
        await w.finished(b)
        assert "arrived" in mails("k-w2")[0] and "late" in mails("k-w4")[0]

    scenario(body)


def test_w6_delivered_then_lost_back_to_back() -> None:
    async def body(w: World) -> None:
        n = uuid.uuid4().hex[:6]
        k = await s3_delivery_wait.start_reship(w.client, f"w6-{n}", f"o-w6-{n}", "k-w6", "s3c_delivery_wait")
        w.started.append(k)
        await w.at(k, "wait")
        await w.shipment(f"TRK-o-w6-{n}", "delivered")
        await w.shipment(f"TRK-o-w6-{n}", "lost")
        await w.finished(k)
        RECORD["w6"] = mails("k-w6")

    scenario(body)
    print("w6 mails:", RECORD["w6"])
