"""Shared wiring for the Pathway versions of S2c, S3c, S9 and S10.

Pathway (https://pathway.com) is an incremental dataflow engine in Python with
a Rust core. Tables are changelogs of insertions and retractions, and an output
connector receives both. That makes a derived table such as "refunds that are
due" a live view, and a subscription to it a place to call services.

What Pathway provides and what this file adds:

- **Inputs.** `pw.io.postgres.read(mode="streaming")` reads a table by logical
  replication with a temporary slot and a publication on the other team's
  database, with no Kafka. It needs a Scale or Enterprise licence key
  (https://pathway.com/developers/api-docs/pathway-io/postgres). The free
  route is Debezium and Kafka into `pw.io.debezium.read`.
- **Now.** `pw.temporal.utc_now` is a Python connector that appends the wall
  clock every `refresh_rate`. A deadline is a join with it and a filter, so it
  fires within one refresh of its time.
- **Effects.** `pw.io.subscribe` calls `on_change(key, row, time, is_addition)`
  for every insertion and retraction. Pathway records nothing about what the
  callback did. `Ledger` and `maintain` below are the action layer this
  comparison needs and Pathway does not have: which effects are live, under
  which idempotency key, and which retraction undoes which call. They are
  infrastructure a Pathway user writes, which `NOTES.md` counts.
"""

from __future__ import annotations

import asyncio
import json
import logging
import sqlite3
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import timedelta
from typing import Any

import pathway as pw

from comparisons.common.services import PermanentFailure

log = logging.getLogger("comparisons.pathway")


class TicketSchema(pw.Schema):
    ticket_id: str = pw.column_definition(primary_key=True)
    order_id: str
    customer_id: str
    body: str
    opened_at: pw.DateTimeUtc


class OrderSchema(pw.Schema):
    order_id: str = pw.column_definition(primary_key=True)
    customer_id: str
    total_cents: int


class PaymentSchema(pw.Schema):
    order_id: str = pw.column_definition(primary_key=True)
    refunded_cents: int
    open_chargeback: bool


class PolicySchema(pw.Schema):
    id: int = pw.column_definition(primary_key=True)
    auto_limit_cents: int


class ApprovalSchema(pw.Schema):
    """Written by the reviewers' application, one row per answered request."""

    ticket_id: str = pw.column_definition(primary_key=True)
    approved: bool
    decided_at: pw.DateTimeUtc


class ReshipSchema(pw.Schema):
    ticket_id: str = pw.column_definition(primary_key=True)
    order_id: str
    customer_id: str
    requested_at: pw.DateTimeUtc


class ShipmentSchema(pw.Schema):
    tracking_no: str = pw.column_definition(primary_key=True)
    status: str


class RecallSchema(pw.Schema):
    order_id: str = pw.column_definition(primary_key=True)
    customer_id: str


class CustomerSchema(pw.Schema):
    customer_id: str = pw.column_definition(primary_key=True)
    tier: str


class MembershipSchema(pw.Schema):
    customer_id: str = pw.column_definition(primary_key=True)
    joined_at: pw.DateTimeUtc


@dataclass
class Sources:
    tickets: pw.Table
    orders: pw.Table
    payment_state: pw.Table
    refund_policy: pw.Table
    approvals: pw.Table
    reships: pw.Table
    shipments: pw.Table
    recalled_orders: pw.Table
    customers: pw.Table
    memberships: pw.Table
    clock: pw.Table  # One row, `now`.


APPEND_ONLY = {"tickets", "reships"}


def cdc_sources(postgres: dict, publication: str) -> Sources:
    """Every table by logical replication. `tickets` and `reships` are insert-only,
    which `asof_now_join` requires of its left side."""
    schemas = {
        "tickets": TicketSchema,
        "orders": OrderSchema,
        "payment_state": PaymentSchema,
        "refund_policy": PolicySchema,
        "approvals": ApprovalSchema,
        "reships": ReshipSchema,
        "shipments": ShipmentSchema,
        "recalled_orders": RecallSchema,
        "customers": CustomerSchema,
        "memberships": MembershipSchema,
    }
    tables = {
        name: pw.io.postgres.read(
            postgres,
            name,
            schema,
            mode="streaming",
            publication_name=publication,
            is_append_only=name in APPEND_ONLY,
            name=name,
        )
        for name, schema in schemas.items()
    }
    return Sources(**tables, clock=latest(pw.temporal.utc_now(refresh_rate=timedelta(seconds=60))))


def latest(ticks: pw.Table) -> pw.Table:
    return ticks.reduce(now=pw.reducers.max(pw.this.timestamp_utc))


class Ledger:
    """Which effect is live under which issue. Pathway keeps no record of what a
    subscriber did, so a retraction cannot tell by itself whether its addition
    was acted on, and a replayed batch cannot tell that it was."""

    def __init__(self, path: str) -> None:
        self.db = sqlite3.connect(path, check_same_thread=False, isolation_level=None)
        self.db.execute("CREATE TABLE IF NOT EXISTS effects (name TEXT PRIMARY KEY, issue INT, state TEXT, row TEXT)")

    def get(self, name: str) -> tuple[int, str, str]:
        found = self.db.execute("SELECT issue, state, row FROM effects WHERE name = ?", (name,)).fetchone()
        return found or (0, "none", "")

    def put(self, name: str, issue: int, state: str, row: str) -> None:
        self.db.execute("INSERT OR REPLACE INTO effects VALUES (?, ?, ?, ?)", (name, issue, state, row))


Call = Callable[[dict[str, Any], str], Awaitable[None]]


async def attempt(call: Call, row: dict[str, Any], key: str, tries: int = 5) -> bool:
    # Pathway has retry strategies for UDFs, not for subscribers. An exception
    # escaping an async subscriber is dropped by the engine without a log line
    # (observed in 0.33.1), so every call is caught here.
    for n in range(tries):
        try:
            await call(row, key)
            return True
        except PermanentFailure:
            log.warning("refused: %s", key)
            return False
        except Exception:
            log.exception("failed: %s", key)
            await asyncio.sleep(min(2**n, 30))
    return False


def maintain(
    table: pw.Table,
    ledger: Ledger,
    effect: str,
    name_of: Callable[[dict], str],
    do: Call,
    undo: Call,
    on_failure: Call | None = None,
) -> None:
    """Call `do` when a row is inserted and `undo` when it is retracted.

    Within one batch the callbacks come "in any order"
    (https://pathway.com/developers/api-docs/pathway-io/python), so an update is
    a retraction and an insertion either way round. The ledger keeps the row an
    effect was made for: a retraction of any other row is the old half of an
    update. The issue number is written before the call, so a batch replayed
    after a crash repeats the same idempotency key."""

    async def on_change(key: pw.Pointer, row: dict, time: int, is_addition: bool) -> None:
        name, data = f"{effect}:{name_of(row)}", json.dumps(row, sort_keys=True, default=str)
        issue, state, held = ledger.get(name)
        if is_addition and state == "live":
            ledger.put(name, issue, "live", data)
        elif is_addition:
            issue += state != "pending"
            ledger.put(name, issue, "pending", data)
            ok = await attempt(do, row, f"{name}#{issue}")
            ledger.put(name, issue, "live" if ok else "failed", data)
            if not ok and on_failure:
                await attempt(on_failure, row, f"{name}#{issue}")
        elif state == "live" and held == data and await attempt(undo, row, f"{name}#{issue}:undo"):
            ledger.put(name, issue, "undone", data)

    pw.io.subscribe(table, on_change=on_change, name=effect)


def once(table: pw.Table, ledger: Ledger, effect: str, name_of: Callable[[dict], str], do: Call) -> None:
    """Call `do` once per name when a row is inserted. Retractions are ignored:
    a mail stays sent."""

    async def on_change(key: pw.Pointer, row: dict, time: int, is_addition: bool) -> None:
        name = f"{effect}:{name_of(row)}"
        if is_addition and ledger.get(name)[1] != "live":
            ledger.put(name, 1, "pending", "")
            if await attempt(do, row, name, tries=1):  # mail.send is not idempotent: no retry.
                ledger.put(name, 1, "live", "")

    pw.io.subscribe(table, on_change=on_change, name=effect)


def run(state_dir: str) -> None:
    """Persistence restores operator state and input offsets, so a restart does
    not re-emit what subscribers already saw. Its guarantee is at-least-once
    for the batch in flight at a crash
    (https://pathway.com/developers/user-guide/deployment/persistence)."""
    pw.run(
        monitoring_level=pw.MonitoringLevel.NONE,
        persistence_config=pw.persistence.Config(pw.persistence.Backend.filesystem(state_dir)),
    )
