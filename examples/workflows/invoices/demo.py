"""Exercise timers, hold reconciliation and permanent reminders in a private database."""

import asyncio
import json
import os
import sys
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

import psycopg
from psycopg import sql
from psycopg.conninfo import make_conninfo

from examples.workflows.invoices.app import app
from mz_workflows.cli import DEFAULT_URL
from mz_workflows.runtime.engine import listen
from mz_workflows.runtime.install import install


@asynccontextmanager
async def provider(address: str, log: Path):
    worker = await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "mz_workflows.cli",
        "serve",
        "examples.workflows.invoices.app:app",
        "--connect",
        address,
        env={k: v for k, v in os.environ.items() if k != "MZ_URL"} | {"INVOICE_REQUESTS": str(log)},
    )
    try:
        yield worker
    finally:
        if worker.returncode is None:
            worker.terminate()
        await worker.wait()


@asynccontextmanager
async def running(url: str, log: Path):
    async with listen(app, url) as address, provider(address, log) as worker:
        yield worker


async def demonstrate(url: str) -> None:
    with psycopg.connect(url, autocommit=True) as db, TemporaryDirectory() as directory:
        log = Path(directory) / "requests"
        log.touch()
        db.execute("CREATE SCHEMA billing")
        db.execute("CREATE TABLE billing.events (id text, rev int, active bool, remind_at text)")
        db.execute("""CREATE VIEW billing.invoices AS
            SELECT id, id AS po, 10 AS qty, remind_at FROM (
                SELECT DISTINCT ON (id) * FROM billing.events ORDER BY id, rev DESC
            ) latest WHERE active""")
        db.execute("CREATE TABLE billing.deliveries (po text, qty int)")
        db.execute("CREATE TABLE billing.terms (id text, allowed bool)")
        db.execute(
            "CREATE VIEW billing.receipts AS SELECT po, sum(qty)::int AS qty FROM billing.deliveries GROUP BY po"
        )
        install(db, app)

        def invoice(key: str, rev: int, seconds: float, active: bool = True):
            deadline = datetime.now(UTC) + timedelta(seconds=seconds)
            db.execute("INSERT INTO billing.events VALUES (%s,%s,%s,%s)", (key, rev, active, deadline.isoformat()))

        def requests(key: str):
            return [a for a, k, _ in map(json.loads, log.read_text().splitlines()) if k == key]

        def output(key: str):
            return db.execute(
                "SELECT workflow, value FROM workflow_outputs WHERE row_key=%s ORDER BY workflow",
                (key,),
            ).fetchall()

        async def settle(worker, *, wake=False):
            async with asyncio.timeout(30):
                while db.execute("""
                        SELECT owner FROM dispatch
                        UNION ALL SELECT ticket FROM pending_tickets
                        LIMIT 1
                    """).fetchone() or (wake and len(output("late")) != 2):
                    if worker.returncode is not None:
                        raise RuntimeError("worker disconnected")
                    await asyncio.sleep(0.03)

        db.execute("INSERT INTO billing.terms VALUES ('early',true),('late',true)")
        db.execute("INSERT INTO billing.deliveries VALUES ('early',4)")
        invoice("early", 1, 3600)
        async with running(url, log) as worker:
            await settle(worker)
            assert requests("early") == ["set"]
            db.execute("INSERT INTO billing.deliveries VALUES ('early',1)")
            await settle(worker)
            assert not output("early") and requests("early") == ["set"]
            db.execute("INSERT INTO billing.deliveries VALUES ('early',5)")
            await settle(worker)
            assert output("early") == [("report", "matched"), ("review", "matched")]
            assert requests("early") == ["set", "clear"]
            print("4 → 5 → 10 received. One hold, one clear, no reminder. Both views report matched.")

            invoice("late", 1, 3600)
            await settle(worker)
            assert requests("late") == ["set"] and not output("late")
            invoice("late", 2, 1.5)
            await settle(worker, wake=True)
            assert output("late") == [("report", "sent-late"), ("review", "sent-late")]
            assert requests("late") == ["set", "reminder"]
            invoice("late", 3, -1, False)
            await settle(worker)
            assert not output("late")
            invoice("late", 4, -1)
            await settle(worker)
            assert requests("late") == ["set", "reminder", "clear", "set"]
            print(
                "The moved deadline fired. The returning invoice reused its reminder receipt and reacquired its hold."
            )


def main() -> None:
    url = os.getenv("MZ_URL", DEFAULT_URL)
    name = f"invoice_{uuid4().hex}"
    with psycopg.connect(url, autocommit=True) as admin:
        admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
        try:
            asyncio.run(demonstrate(make_conninfo(url, dbname=name)))
        finally:
            admin.execute(sql.SQL("DROP DATABASE {} CASCADE").format(sql.Identifier(name)))


if __name__ == "__main__":
    main()
