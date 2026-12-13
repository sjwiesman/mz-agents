"""Run the supervisor on a scratch database with deterministic model answers."""

import asyncio
import os
from uuid import uuid4

import psycopg
from psycopg import sql
from psycopg.conninfo import make_conninfo

from examples.agents.supervisor.app import app
from mz_workflows.cli import DEFAULT_URL
from mz_workflows.runtime.engine import listen
from mz_workflows.runtime.install import install
from mz_workflows.sdk.worker import serve


def setup(db):
    db.execute("CREATE SCHEMA app")
    db.execute("CREATE TABLE app.tickets(id text,ticket text,account text,region text)")
    db.execute("CREATE TABLE app.balances(id text,overdue bool)")
    db.execute("CREATE TABLE app.reports(rev int,severity int)")
    db.execute("CREATE TABLE app.grants(rev int,allowed bool)")
    db.execute("CREATE VIEW app.access AS SELECT 'customer' AS id,allowed FROM app.grants ORDER BY rev DESC LIMIT 1")
    db.execute("CREATE VIEW app.incidents AS SELECT 'west' AS id,severity FROM app.reports ORDER BY rev DESC LIMIT 1")
    install(db, app)
    with db.transaction():
        db.execute("INSERT INTO app.balances VALUES ('customer',false)")
        db.execute("INSERT INTO app.reports VALUES (0,1)")
        db.execute("INSERT INTO app.grants VALUES (0,true)")
        db.execute("INSERT INTO app.tickets VALUES ('t1','t1','customer','west')")


async def demonstrate(db, url):
    setup(db)

    async def settle(worker, expected):
        async with asyncio.timeout(60):
            while True:
                if worker.done():
                    worker.result()
                    raise AssertionError("worker disconnected")
                ready = db.execute("""SELECT value FROM workflow_outputs JOIN decision_status USING(workflow,row_key)
                  WHERE workflow='support' AND valid AND NOT EXISTS (SELECT * FROM dispatch)""").fetchall()
                holds = db.execute("SELECT count(*) FROM confirmed WHERE target IS NOT NULL").fetchone()[0]
                if ready == [(expected,)] and holds == int(expected == "held"):
                    break
                await asyncio.sleep(0.05)
        print("Ticket", expected, "with", holds, "active holds", flush=True)

    async with listen(app, url) as ws:
        worker = asyncio.create_task(serve(app, ws))
        try:
            await settle(worker, "clear")
            db.execute("INSERT INTO app.reports VALUES (1,4)")
            await settle(worker, "held")
            db.execute("INSERT INTO app.grants VALUES (1,false)")
            await settle(worker, "restricted")
        finally:
            worker.cancel()
            await asyncio.gather(worker, return_exceptions=True)


async def main():
    url = os.getenv("MZ_URL", DEFAULT_URL)
    name = f"supervisor_{uuid4().hex}"
    with psycopg.connect(url, autocommit=True) as admin:
        admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
        try:
            with psycopg.connect(url, dbname=name, autocommit=True) as db:
                await demonstrate(db, make_conninfo(url, dbname=name))
        finally:
            admin.execute(sql.SQL("DROP DATABASE {} CASCADE").format(sql.Identifier(name)))


if __name__ == "__main__":
    asyncio.run(main())
