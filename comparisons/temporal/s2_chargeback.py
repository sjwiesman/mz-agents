"""S2. Refund with approval that reacts to chargebacks.

The payments team writes ``payment_state.open_chargeback`` and cannot call
Temporal. Temporal has no way to subscribe to a database row, so the workflow
runs a watcher activity that polls the row and returns when the flag differs
from what the workflow last saw. Latency is the poll interval plus one workflow
task, about ``POLL_INTERVAL`` in the worst case.

The push alternative is a CDC consumer (Debezium or logical replication) that
maps each changed row to a workflow id and sends a signal. That is a separate
service to build, deploy and keep in sync with workflow ids, which Temporal
does not provide.
"""

from __future__ import annotations

import asyncio
from datetime import timedelta

from temporalio import activity, workflow
from temporalio.exceptions import ActivityError, ApplicationError

with workflow.unsafe.imports_passed_through():
    from comparisons.common.services import Ticket, db, payments
    from comparisons.temporal import activities as acts
    from comparisons.temporal.activities import DEFAULT_RETRY, MODEL, SHORT
    from comparisons.temporal.s1_refund import (
        APPROVAL_TIMEOUT,
        AWAITING_APPROVAL,
        Decision,
        RefundOutcome,
        _email,
    )

POLL_INTERVAL = timedelta(seconds=10)
WATCH_BUDGET = timedelta(hours=1)
# How long to hold a case while a chargeback is open before giving up on it.
CHARGEBACK_HOLD = timedelta(days=7)
# How long after a refund a chargeback still triggers a reversal. Chargebacks
# can arrive months later, but an unbounded watch is not an option.
REVERSAL_WINDOW = timedelta(days=60)


@activity.defn
async def wait_for_chargeback_change(order_id: str, known: bool) -> bool | None:
    """Poll until ``open_chargeback`` differs from ``known`` and return the new
    value, or return None when ``WATCH_BUDGET`` runs out so the workflow can
    restart the watch. Heartbeats let the server detect a dead worker quickly
    and deliver cancellation when the workflow no longer needs the watch."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + WATCH_BUDGET.total_seconds()
    while loop.time() < deadline:
        state = await db.payment_state(order_id)
        if state is not None and state.open_chargeback != known:
            return state.open_chargeback
        activity.heartbeat()
        await asyncio.sleep(POLL_INTERVAL.total_seconds())
    return None


@activity.defn
async def refund_unless_chargeback(order_id: str, amount_cents: int, idempotency_key: str) -> None:
    """Re-read the flag right before paying out. This narrows the race with
    the watcher's poll interval to the gap between this read and the provider
    call. A chargeback that lands inside that gap is caught after the fact and
    reversed."""
    state = await db.payment_state(order_id)
    if state is not None and state.open_chargeback:
        raise ApplicationError("chargeback open", type="ChargebackOpen", non_retryable=True)
    await payments.refund(order_id, amount_cents, idempotency_key)


@workflow.defn
class ChargebackAwareRefundWorkflow:
    def __init__(self) -> None:
        self._stage = "loading"
        self._chargeback = False
        self._awaiting_approval = False
        self._decision: Decision | None = None

    @workflow.run
    async def run(self, ticket: Ticket) -> RefundOutcome:
        order = await workflow.execute_activity(acts.load_order, ticket.order_id, **SHORT)
        payment = await workflow.execute_activity(acts.load_payment_state, ticket.order_id, **SHORT)
        self._chargeback = payment.open_chargeback
        watcher = asyncio.create_task(self._watch(ticket.order_id))
        try:
            return await self._handle(ticket, order, payment)
        finally:
            watcher.cancel()
            try:
                await watcher
            except (asyncio.CancelledError, ActivityError):
                pass

    async def _handle(self, ticket, order, payment) -> RefundOutcome:
        self._stage = "deciding"
        remedy = await workflow.execute_activity(acts.decide_remedy, args=[ticket, order, payment], **MODEL)
        if remedy.kind == "reply_only":
            return await self._finish(ticket, RefundOutcome(remedy, refunded=False, reason="reply_only"))

        limit = await workflow.execute_activity(acts.load_auto_limit_cents, **SHORT)
        needs_approval = remedy.amount_cents > limit
        approved = not needs_approval
        notified_chargeback = False
        key = f"refund:{workflow.info().workflow_id}"

        while True:
            if self._chargeback:
                if not notified_chargeback:
                    await self._send(
                        ticket,
                        f"About order {ticket.order_id}",
                        "A chargeback is in progress, so we cannot refund this order right now.",
                    )
                    notified_chargeback = True
                self._stage = "held_for_chargeback"
                try:
                    await workflow.wait_condition(lambda: not self._chargeback, timeout=CHARGEBACK_HOLD)
                except TimeoutError:
                    return RefundOutcome(remedy, refunded=False, reason="chargeback")
                continue

            if not approved:
                decision = await self._wait_for_approval()
                if decision is None and self._chargeback:
                    continue
                if decision is None or not decision.approved:
                    return await self._finish(ticket, RefundOutcome(remedy, refunded=False, reason="declined"))
                approved = True

            self._stage = "refunding"
            try:
                await workflow.execute_activity(
                    refund_unless_chargeback, args=[ticket.order_id, remedy.amount_cents, key], **SHORT
                )
            except ActivityError as err:
                if isinstance(err.cause, ApplicationError) and err.cause.type == "ChargebackOpen":
                    self._chargeback = True
                    continue
                raise
            break

        outcome = await self._finish(ticket, RefundOutcome(remedy, refunded=True, reason="refunded"))

        self._stage = "watching_after_refund"
        try:
            await workflow.wait_condition(lambda: self._chargeback, timeout=REVERSAL_WINDOW)
        except TimeoutError:
            return outcome
        self._stage = "reversing"
        await workflow.execute_activity(
            acts.reverse_refund, args=[ticket.order_id, remedy.amount_cents, f"reverse:{key}"], **SHORT
        )
        await self._send(
            ticket,
            f"About order {ticket.order_id}",
            "A chargeback was opened, so we reversed our refund to avoid paying twice.",
        )
        return RefundOutcome(remedy, refunded=False, reason="reversed_after_chargeback")

    async def _wait_for_approval(self) -> Decision | None:
        """Return the reviewer's decision, or None on timeout or when a
        chargeback opens. In both None cases the request is withdrawn: the
        search attribute is cleared so the reviewer's queue drops the case, and
        the update validator starts rejecting late clicks."""
        self._stage = "awaiting_approval"
        self._decision = None
        self._awaiting_approval = True
        workflow.upsert_search_attributes([AWAITING_APPROVAL.value_set(True)])
        try:
            await workflow.wait_condition(
                lambda: self._decision is not None or self._chargeback, timeout=APPROVAL_TIMEOUT
            )
        except TimeoutError:
            pass
        self._awaiting_approval = False
        workflow.upsert_search_attributes([AWAITING_APPROVAL.value_set(False)])
        return self._decision

    async def _watch(self, order_id: str) -> None:
        while True:
            changed = await workflow.execute_activity(
                wait_for_chargeback_change,
                args=[order_id, self._chargeback],
                start_to_close_timeout=WATCH_BUDGET + timedelta(minutes=1),
                heartbeat_timeout=POLL_INTERVAL * 3,
                retry_policy=DEFAULT_RETRY,
            )
            if changed is not None:
                self._chargeback = changed

    async def _finish(self, ticket: Ticket, outcome: RefundOutcome) -> RefundOutcome:
        await self._send(ticket, *_email(ticket, outcome))
        return outcome

    async def _send(self, ticket: Ticket, subject: str, body: str) -> None:
        await workflow.execute_activity(acts.send_email, args=[ticket.customer_id, subject, body], **SHORT)

    @workflow.update
    def decide(self, decision: Decision) -> None:
        self._decision = decision

    @decide.validator
    def _validate_decide(self, decision: Decision) -> None:
        if not self._awaiting_approval:
            raise ValueError("this case is not waiting for approval")

    @workflow.query
    def stage(self) -> str:
        return self._stage

    @workflow.query
    def chargeback_open(self) -> bool:
        return self._chargeback


ACTIVITIES = [wait_for_chargeback_change, refund_unless_chargeback]
