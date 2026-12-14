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
from websockets.asyncio.server import ServerConnection, serve

from examples.workflows.invoices.app import app
from mz_workflows.cli import DEFAULT_URL
from mz_workflows.protocol.session import decode
from mz_workflows.runtime.engine import admit, connect, listen, step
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


@asynccontextmanager
async def controlled(url: str, log: Path):
    """Pause this executor between graph work and admission."""
    ready = asyncio.Future[ServerConnection]()

    async def accept(socket):
        hello = decode(await socket.recv(), "hello")
        assert hello.hello.manifest == app.manifest
        ready.set_result(socket)
        await socket.wait_closed()

    async with serve(accept, "127.0.0.1", 0) as server, await connect(url) as db:
        address = f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}/connect"
        async with provider(address, log), asyncio.timeout(30):
            yield db, await ready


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
                "SELECT workflow, value FROM workflow_outputs JOIN decision_status USING (workflow,row_key)"
                " WHERE row_key=%s AND valid ORDER BY workflow",
                (key,),
            ).fetchall()

        async def settle(worker, *, wake=False):
            async with asyncio.timeout(30):
                while (
                    db.execute("""
                        SELECT owner FROM dispatch
                        UNION ALL SELECT ticket FROM outstanding
                        UNION ALL SELECT operation FROM unresolved WHERE owner <> 'review:lost'
                        LIMIT 1
                    """).fetchone()
                    or (
                        db.execute("SELECT operation FROM unresolved WHERE owner = 'review:lost'").fetchone()
                        and not requests("lost")
                    )
                    or (wake and len(output("late")) != 2)
                ):
                    if worker.returncode is not None:
                        raise RuntimeError("worker disconnected")
                    await asyncio.sleep(0.03)

        db.execute("INSERT INTO billing.terms VALUES ('early',true),('late',true),('race',true)")
        invoice("race", 1, 3600)
        owner = "review:race"
        async with controlled(url, log) as (writer, socket):
            while await step(writer, socket, app, owner):
                pass
            assert requests("race") == ["set"]
            invoice("race", 2, -1)
            progressed = await step(writer, socket, app, owner)
            assert progressed
            assert db.execute("SELECT action FROM eligible WHERE owner=%s", (owner,)).fetchall() == [("remind",)]
            db.execute("INSERT INTO billing.deliveries VALUES ('race',10)")
            sent = await admit(writer, socket, app, owner)
            assert not sent

            while db.execute("SELECT action FROM work WHERE owner=%s", (owner,)).fetchone():
                progressed = await step(writer, socket, app, owner)
                assert progressed
            assert db.execute("SELECT target FROM eligible WHERE owner=%s", (owner,)).fetchall() == [(None,)]
            invoice("race", 3, 3600)
            db.execute("INSERT INTO billing.deliveries VALUES ('race',-10)")
            sent = await admit(writer, socket, app, owner)
            assert not sent
            while await step(writer, socket, app, owner):
                pass
            assert requests("race") == ["set"]
            print("Eligibility changed before admission. Both the stale reminder and the stale clear were blocked.")

        invoice("race", 4, -1, False)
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

            invoice("lost", 1, 3600)
            await settle(worker)
            assert requests("lost") == ["set"]
            operation = db.execute("SELECT operation FROM unresolved").fetchall()
            assert operation == [(json.loads(log.read_text().splitlines()[-1])[2],)]

        invoice("lost", 2, -1, False)
        async with running(url, log) as worker:
            await settle(worker)
            assert db.execute("SELECT operation FROM unresolved").fetchall() == operation
            assert requests("lost") == ["set"]
            print("Lost response. The original operation remains parked across restart and withdrawal.")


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
