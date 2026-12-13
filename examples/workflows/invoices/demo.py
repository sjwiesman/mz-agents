"""Run a separate worker against a private Materialize database."""

import asyncio
import os
import sys
from uuid import uuid4

import psycopg
from psycopg import sql
from psycopg.conninfo import make_conninfo

from examples.workflows.invoices.app import app
from mz_workflows.cli import DEFAULT_URL
from mz_workflows.runtime.engine import listen
from mz_workflows.runtime.install import install


async def demonstrate(url: str) -> None:
    with psycopg.connect(url, autocommit=True) as db:
        db.execute("CREATE SCHEMA billing")
        db.execute("CREATE TABLE billing.invoices (id text, po text, qty int)")
        db.execute("CREATE TABLE billing.deliveries (po text, qty int)")
        db.execute(
            "CREATE VIEW billing.receipts AS SELECT po, sum(qty)::int AS qty FROM billing.deliveries GROUP BY po"
        )
        db.execute("INSERT INTO billing.invoices VALUES ('i','a',10)")
        db.execute("INSERT INTO billing.deliveries VALUES ('a',4)")
        install(db, app)
        worker = None
        try:
            async with listen(app, url) as address:
                worker = await asyncio.create_subprocess_exec(
                    sys.executable,
                    "-m",
                    "mz_workflows.cli",
                    "serve",
                    "examples.workflows.invoices.app:app",
                    "--connect",
                    address,
                    env={k: v for k, v in os.environ.items() if k != "MZ_URL"},
                )
                for total, increment, expected in [(4, 0, "short"), (5, 1, "short"), (10, 5, "matched")]:
                    if increment:
                        db.execute("INSERT INTO billing.deliveries VALUES ('a',%s)", (increment,))
                    async with asyncio.timeout(30):
                        while db.execute("SELECT owner FROM work LIMIT 1").fetchone():
                            if worker.returncode is not None:
                                raise RuntimeError("worker disconnected")
                            await asyncio.sleep(0.05)
                    outputs = db.execute(
                        "SELECT workflow, value FROM workflow_outputs JOIN decision_status USING (workflow,row_key)"
                        " WHERE row_key='i' AND valid ORDER BY workflow"
                    ).fetchall()
                    assert outputs == [("report", expected), ("review", expected)], outputs
                    print(f"{total}/10 received, review and report both returned {expected!r}")
        finally:
            if worker:
                try:
                    await asyncio.wait_for(worker.wait(), 10)
                except TimeoutError:
                    worker.terminate()
                    await worker.wait()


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
