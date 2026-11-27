"""The route from another team's table to Temporal workflows.

Temporal does not ingest change data. The documented shape is a consumer that
signals workflows (https://docs.temporal.io/sending-messages). This module is
that consumer's logic and the workflow it signals. The pipeline in front of it
is Postgres logical replication, Debezium and a Kafka topic per table, keyed by
primary key so one row's changes stay ordered.

A row's changes and the workflows that care about the row meet in `RowWatch`,
one workflow per (table, key) with a known ID. The consumer and the subscribers
both reach it with Signal-With-Start, which is atomic, so neither needs to know
whether the other came first. A visibility query for "the workflows of this
order" is not used: visibility is eventually consistent, and a signal sent to
the result of a stale query is lost.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from temporalio import activity, workflow
from temporalio.client import Client
from temporalio.exceptions import ApplicationError

TASK_QUEUE = "support"
MAX_SIGNALS = 1_000  # Continue as new before history grows without bound.


def watch_id(table: str, key: str) -> str:
    return f"row:{table}:{key}"


@dataclass
class WatchState:
    known: bool = False
    value: Any = None
    subscribers: list[str] | None = None


@workflow.defn
class RowWatch:
    """Holds the latest value of one row and forwards it to subscribers as the
    signal `row_changed`. A subscriber gets the latest value when it subscribes
    and every value after."""

    def __init__(self) -> None:
        self._state = WatchState(subscribers=[])
        self._outbox: list[tuple[str, Any]] = []
        self._seen = 0

    @workflow.run
    async def run(self, state: WatchState | None = None) -> None:
        if state is not None:
            self._state = state
        while self._seen < MAX_SIGNALS or self._outbox:
            await workflow.wait_condition(lambda: bool(self._outbox) or self._seen >= MAX_SIGNALS)
            while self._outbox:
                subscriber, value = self._outbox.pop(0)
                try:
                    await workflow.get_external_workflow_handle(subscriber).signal("row_changed", value)
                except ApplicationError:  # The subscriber closed.
                    if subscriber in self._state.subscribers:
                        self._state.subscribers.remove(subscriber)
        workflow.continue_as_new(self._state)

    @workflow.signal
    def changed(self, value: Any) -> None:
        self._seen += 1
        self._state.known, self._state.value = True, value
        self._outbox += [(s, value) for s in self._state.subscribers]

    @workflow.signal
    def subscribe(self, workflow_id: str) -> None:
        self._seen += 1
        if workflow_id not in self._state.subscribers:
            self._state.subscribers.append(workflow_id)
        if self._state.known:
            self._outbox.append((workflow_id, self._state.value))


async def on_change(client: Client, table: str, key: str, value: Any) -> None:
    """Called by the Kafka consumer for each change event, in partition order.
    Commit the offset after it returns: a redelivered event sends the same
    value again, which subscribers treat as a level, not a count."""
    await client.start_workflow(
        RowWatch.run, id=watch_id(table, key), task_queue=TASK_QUEUE, start_signal="changed", start_signal_args=[value]
    )


class Subscriptions:
    """The activity a workflow calls to subscribe itself to a row."""

    def __init__(self, client: Client) -> None:
        self._client = client

    @activity.defn
    async def subscribe(self, table: str, key: str) -> None:
        await self._client.start_workflow(
            RowWatch.run,
            id=watch_id(table, key),
            task_queue=TASK_QUEUE,
            start_signal="subscribe",
            start_signal_args=[activity.info().workflow_id],
        )


async def consume(client: Client, bootstrap: str) -> None:
    """The consumer process. Debezium's default topic is `<prefix>.<schema>.<table>`
    and its event value carries the row as `after`."""
    import json

    from aiokafka import AIOKafkaConsumer

    columns = {
        "pg.public.payment_state": ("order_id", "open_chargeback"),
        "pg.public.shipments": ("tracking_no", "status"),
        "pg.public.invoice_payments": ("invoice_id", "paid_at"),
    }
    consumer = AIOKafkaConsumer(
        *columns, bootstrap_servers=bootstrap, group_id="temporal-bridge", enable_auto_commit=False
    )
    await consumer.start()
    try:
        async for record in consumer:
            after = json.loads(record.value)["payload"]["after"]
            if after is not None:
                key, field = columns[record.topic]
                await on_change(client, record.topic.rsplit(".", 1)[1], after[key], after[field])
            await consumer.commit()
    finally:
        await consumer.stop()
