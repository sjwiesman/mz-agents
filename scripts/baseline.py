"""Records the engine's cost baseline on a Materialize emulator.

    uv run python scripts/baseline.py --out baseline.json

Every measurement runs the `comparisons/mz_workflows` workflows in a `Simulation`
(real engine and runtime, scripted observables and actions), each in its own
scratch database:

seconds_per_hop         the mean time from an observation's `requests` row to the next
                        run of its case, over the first 50 page calls of S6.
s6_200_pages_seconds    S6 over 200 pages of 20 invoices: from the case's first
                        run to the run that finished it.
s6_intent_rows          the `intents` rows of that case, before maintenance.
bytes_per_waiting_case  the engine tables' bytes divided by 1,000 S1 cases
                        waiting on an approval.
view_count              the views and materialized views in the engine schema.
hydration_seconds       after a redeploy of the engine views over those 1,000
                        waiting cases, how long until every engine index is
                        hydrated.

`methods` in the output names how each number was taken.
"""

from __future__ import annotations

import argparse
import asyncio
import io
import json
import sys
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

from psycopg.types.json import Jsonb

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))  # The comparisons package is not installed.

from comparisons.common.services import Invoice, InvoicePage, Remedy, Ticket
from comparisons.mz_workflows import s1_refund as s1, s6_statement as s6
from mz_workflows.runtime.deploy import deploy, engine_views
from mz_workflows.runtime.schema import EngineSchema
from mz_workflows.runtime.sqltext import ident
from mz_workflows.testing import Simulation

INVOICES_PER_PAGE = 20
HOPS = 50


def page(cursor: str | None, pages: int) -> InvoicePage:
    n = 0 if cursor is None else int(cursor)
    invoices = [
        Invoice(invoice_id=f"inv-{n}-{i}", currency="USD" if i % 2 else "EUR", total_cents=100 + i)
        for i in range(INVOICES_PER_PAGE)
    ]
    return InvoicePage(invoices=invoices, next_cursor=None if n + 1 == pages else str(n + 1))


def statement(pages: int) -> dict:
    """S6 over `pages` pages: its duration, intent rows and per-hop latency."""
    with Simulation(s6.wf, actions=[s1.send_mail], observables=[s6.list_page]) as sim:
        sim.observable(s6.list_page).returns(lambda customer_id, cursor: page(cursor, pages))
        sim.start(s6.wf, "cust-1:2026-10", {"customer_id": "cust-1", "month": "2026-10"})
        sim.settle(timedelta(hours=1))
        result = sim.result(s6.wf, "cust-1:2026-10")
        assert result is not None and result.output["pages"] == pages, result
        ((first, last, runs),) = sim._query(
            "SELECT min(at)::text::bigint, max(at)::text::bigint, count(*) FROM runs "
            "WHERE workflow = 's6_statement' AND case_id = 'cust-1:2026-10'"
        )
        ((intents,),) = sim._query(
            "SELECT count(*) FROM intents i JOIN runs r USING (run_id) "
            "WHERE r.workflow = 's6_statement' AND r.case_id = 'cust-1:2026-10'"
        )
        hops = sim._query(
            "SELECT c.at::text::bigint, (SELECT min(r.at)::text::bigint FROM runs r "
            "WHERE r.workflow = c.workflow AND r.case_id = c.request ->> 'case' AND r.at > c.at) "
            "FROM requests c WHERE c.workflow = 's6_statement' AND c.kind = 'observe' ORDER BY c.at LIMIT %s",
            [HOPS],
        )
        assert hops and all(nxt is not None for _, nxt in hops), hops
        return {
            "seconds_per_hop": sum(nxt - at for at, nxt in hops) / len(hops) / 1000,
            "s6_200_pages_seconds": (last - first) / 1000,
            "s6_runs": runs,
            "s6_intent_rows": intents,
        }


def engine_tables(sim: Simulation) -> list[str]:
    rows = sim._query(
        "SELECT t.name FROM mz_tables t JOIN mz_schemas s ON s.id = t.schema_id "
        "JOIN mz_databases d ON d.id = s.database_id WHERE s.name = 'agents' AND d.name = current_database()"
    )
    return sorted(r[0] for r in rows)


def copy_bytes(sim: Simulation, table: str) -> int:
    buf = io.BytesIO()
    with sim._lock, sim.conn.cursor().copy(f"COPY (SELECT * FROM agents.{ident(table)}) TO STDOUT") as copy:
        for chunk in copy:
            buf.write(chunk)
    return buf.tell()


def storage_usage(sim: Simulation, after: datetime, wait: timedelta) -> int | None:
    """Engine table bytes from the first `mz_storage_usage` collection after `after`,
    or None if none arrives within `wait`. The emulator collects hourly."""
    deadline = time.monotonic() + wait.total_seconds()
    while True:
        rows = sim._query(
            "SELECT u.collection_timestamp, sum(u.size_bytes)::bigint FROM mz_catalog.mz_storage_usage u "
            "JOIN mz_tables t ON t.id = u.object_id JOIN mz_schemas s ON s.id = t.schema_id "
            "JOIN mz_databases d ON d.id = s.database_id "
            "WHERE s.name = 'agents' AND d.name = current_database() AND u.collection_timestamp > %s "
            "GROUP BY 1 ORDER BY 1 LIMIT 1",
            [after],
        )
        if rows:
            return int(rows[0][1])
        if time.monotonic() > deadline:
            return None
        time.sleep(15)


def hydration(sim: Simulation) -> tuple[float, float]:
    """Stops the runtime and redeploys the engine views over the current tables.
    Returns the seconds the redeploy's DDL took, and the seconds from then until
    every index in the engine schema is hydrated."""
    asyncio.run_coroutine_threadsafe(sim._stop(), sim._loop).result(timeout=30)
    engine = EngineSchema.from_manifests([sim.endpoint.manifest()])
    began = time.monotonic()
    with sim._lock:
        deploy(sim.conn, engine)
        sim.conn.execute("SET search_path = agents, public")
    start = time.monotonic()
    while True:
        ((total, hydrated),) = sim._query(
            "SELECT count(*), count(*) FILTER (WHERE h.hydrated) FROM mz_objects o "
            "JOIN mz_schemas s ON s.id = o.schema_id JOIN mz_databases d ON d.id = s.database_id "
            "LEFT JOIN mz_internal.mz_hydration_statuses h ON h.object_id = o.id "
            "WHERE o.type IN ('index', 'materialized-view') AND s.name = 'agents' "
            "AND d.name = current_database()"
        )
        if total and total == hydrated:
            return start - began, time.monotonic() - start
        time.sleep(0.05)


def waiting(cases: int, storage_wait: timedelta) -> dict:
    """`cases` S1 cases waiting on an approval: their bytes, the view count and
    the hydration time of a redeploy over them."""
    # Real time, so the approvals' four-hour timeout cannot fire while the cases are created.
    with Simulation(
        s1.wf,
        actions=[s1.refund, s1.reverse_refund, s1.send_mail],
        observables=[s1.choose_remedy],
        views=[s1.orders, s1.payment_state, s1.policy],
        time_scale=1,
    ) as sim:
        sim.observable(s1.choose_remedy).returns(Remedy(kind="refund", amount_cents=50_000))
        sim.table(s1.policy).insert({"policy_id": "default", "auto_limit_cents": 10_000})
        with sim._lock, sim.conn.transaction():
            for i in range(cases):
                order = f"o-{i}"
                sim.conn.execute(
                    "INSERT INTO support.orders (order_id, customer_id, total_cents) VALUES (%s, %s, %s)",
                    [order, Jsonb(f"c-{i}"), Jsonb(100_000)],
                )
                sim.conn.execute(
                    "INSERT INTO payments.payment_state (order_id, refunded_cents, open_chargeback) "
                    "VALUES (%s, %s, %s)",
                    [order, Jsonb(0), Jsonb(False)],
                )
        with sim._lock, sim.conn.transaction():
            for i in range(cases):
                t = Ticket(ticket_id=f"t-{i}", order_id=f"o-{i}", customer_id=f"c-{i}", body="It arrived broken.")
                sim.conn.execute(
                    "INSERT INTO facts (workflow, case_id, kind, payload, at) VALUES (%s, %s, 'start', %s, now())",
                    [s1.wf.name, t.ticket_id, Jsonb(t.__dict__)],
                )
        sim.settle(timedelta(hours=1))
        waiting_on_approval = len(sim.approvals("refunds"))
        assert waiting_on_approval == cases, (
            waiting_on_approval,
            sim._query("SELECT status, left(error, 200), count(*) FROM latest GROUP BY 1, 2"),
        )
        settled = datetime.now(UTC)
        tables = engine_tables(sim)
        logical = sum(copy_bytes(sim, t) for t in tables)
        stored = storage_usage(sim, settled, storage_wait)
        views = len(engine_views(sim.conn))
        ddl, seconds = hydration(sim)
        return {
            "bytes_per_waiting_case": (stored if stored is not None else logical) // cases,
            "bytes_per_waiting_case_logical": logical // cases,
            "storage_usage_collected": stored is not None,
            "view_count": views,
            "hydration_seconds": seconds,
            "redeploy_ddl_seconds": ddl,
        }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--pages", type=int, default=200)
    parser.add_argument("--waiting", type=int, default=1_000)
    parser.add_argument(
        "--storage-wait-minutes",
        type=float,
        default=65,
        help="how long to wait for an mz_storage_usage collection (hourly on the emulator)",
    )
    args = parser.parse_args()

    s6_numbers = statement(args.pages)
    waiting_numbers = waiting(args.waiting, timedelta(minutes=args.storage_wait_minutes))
    stored = waiting_numbers.pop("storage_usage_collected")
    out = {
        "seconds_per_hop": round(s6_numbers["seconds_per_hop"], 3),
        "s6_200_pages_seconds": round(s6_numbers["s6_200_pages_seconds"], 1),
        "s6_intent_rows": s6_numbers["s6_intent_rows"],
        "bytes_per_waiting_case": waiting_numbers["bytes_per_waiting_case"],
        "view_count": waiting_numbers["view_count"],
        "hydration_seconds": round(waiting_numbers["hydration_seconds"], 2),
        "bytes_per_waiting_case_logical": waiting_numbers["bytes_per_waiting_case_logical"],
        "s6_runs": s6_numbers["s6_runs"],
        "redeploy_ddl_seconds": round(waiting_numbers["redeploy_ddl_seconds"], 2),
        "recorded_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "methods": {
            "seconds_per_hop": f"Mean of runs.at of the case's next run minus requests.at, over the first {HOPS} "
            f"list_page calls of the S6 case.",
            "s6_200_pages_seconds": f"S6 over {args.pages} pages of {INVOICES_PER_PAGE} invoices: max(runs.at) minus "
            "min(runs.at) for the case, so it excludes Simulation startup.",
            "s6_intent_rows": "count(*) of intents joined to the case's runs, with maintenance off.",
            "bytes_per_waiting_case": (
                f"Sum of mz_storage_usage.size_bytes over the engine schema's tables at the first collection after "
                f"{args.waiting} S1 cases were waiting on an approval, divided by {args.waiting}."
                if stored
                else f"No mz_storage_usage collection arrived within {args.storage_wait_minutes} minutes, so this is "
                f"bytes_per_waiting_case_logical: the COPY text size of every engine table with {args.waiting} S1 "
                f"cases waiting on an approval, divided by {args.waiting}."
            ),
            "bytes_per_waiting_case_logical": f"COPY ... TO STDOUT text size of every engine table with "
            f"{args.waiting} S1 cases waiting, divided by {args.waiting}.",
            "view_count": "Views and materialized views in the engine schema (mz_objects).",
            "hydration_seconds": f"Runtime stopped, engine views dropped and recreated over the {args.waiting} "
            "waiting cases, then wall time from the last DDL statement until every index in the "
            "engine schema reports hydrated in mz_internal.mz_hydration_statuses.",
            "redeploy_ddl_seconds": "Wall time of that redeploy's DDL (deploy()), before hydration is timed.",
        },
    }
    args.out.write_text(json.dumps(out, indent=2) + "\n")
    print(json.dumps(out, indent=2))


if __name__ == "__main__":
    main()
