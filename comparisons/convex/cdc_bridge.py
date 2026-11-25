"""The route from another team's Postgres table to Convex.

Convex functions cannot subscribe to anything outside Convex, and the
documented import route (Airbyte) writes tables without running mutations, so
the convex-helpers triggers never see its writes. This consumer is the other
route: Postgres logical replication, Debezium and a Kafka topic per table,
keyed by primary key, then one call of the `mirror:apply` mutation per change
event, in partition order. The mutation writes the mirror row and runs the
scenarios' triggers in the same transaction.

Commit the offset after the call returns. A redelivered event writes the same
row again, which the triggers see as no change.
"""

from __future__ import annotations

import json
import os

from aiokafka import AIOKafkaConsumer
from convex import ConvexClient

KEYS = {
    "orders": "order_id",
    "payment_state": "order_id",
    "refund_policy": "id",
    "shipments": "tracking_no",
    "recalled_orders": "order_id",
    "customers": "customer_id",
}


async def consume(deployment_url: str, bootstrap: str) -> None:
    """Debezium's default topic is `<prefix>.<schema>.<table>`. Its event value
    carries the row as `after`, and `before` for a delete."""
    convex = ConvexClient(deployment_url)
    secret = os.environ["CDC_SECRET"]
    consumer = AIOKafkaConsumer(
        *(f"pg.public.{t}" for t in KEYS), bootstrap_servers=bootstrap, group_id="convex-bridge", enable_auto_commit=False
    )
    await consumer.start()
    try:
        async for record in consumer:
            if record.value is None:  # A tombstone after a delete.
                continue
            payload = json.loads(record.value)["payload"]
            table = record.topic.rsplit(".", 1)[1]
            row = payload["after"]
            key = (row or payload["before"])[KEYS[table]]
            convex.mutation("mirror:apply", {"secret": secret, "table": table, "key": str(key), "row": row})
            await consumer.commit()
    finally:
        await consumer.stop()
