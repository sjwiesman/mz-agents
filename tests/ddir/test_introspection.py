"""Check the installed SQL projections. The simulator checks scheduler facts, but
only Materialize runs the actual joins, snapshot publication and maintenance SQL.
"""

import asyncio
from contextlib import suppress
from datetime import timedelta

from psycopg.conninfo import make_conninfo

from mz_workflows import App, Ctx
from mz_workflows.sdk import worker
from mz_workflows_runtime.deployment import install
from mz_workflows_runtime.listener import listen
from mz_workflows_runtime.maintenance import maintain
from mz_workflows_runtime.prefix import connect
from tests.ddir.test_quote import OUTPUT, Order, quotes, running, setup, wait
from tests.reference.db import scratch

CAPACITY = "SELECT admitted, free, busy, queued, isolated_queue FROM mw_introspection.capacity"


def test_first_result_and_slot_reuse(mz, monkeypatch):
    async def run():
        app = quotes([])
        release = asyncio.Event()
        original = worker._job

        async def delayed(*args):
            await release.wait()
            await original(*args)

        monkeypatch.setattr(worker, "_job", delayed)
        with scratch(mz) as db:
            setup(db)
            db.execute("INSERT INTO app.orders VALUES ('B',2,'West'),('C',1,'West')")
            install(db, app.build_artifact())
            url = make_conninfo(mz, dbname=db.info.dbname)
            async with asyncio.timeout(60), listen(url, workers=4) as addr:
                await wait(db, CAPACITY, [(0, 0, 0, 3, 0)])
                assert not db.execute("SELECT * FROM mw.sessions").fetchall()
                [(first,)] = db.execute("SELECT published_through FROM mw_introspection.progress").fetchall()
                while db.execute("SELECT published_through FROM mw_introspection.progress").fetchone() == (first,):
                    await asyncio.sleep(0.05)
                task = asyncio.create_task(worker.serve(app, addr))
                try:
                    await wait(db, CAPACITY, [(1, 0, 1, 2, 0)])
                    assert not db.execute("SELECT * FROM mw.waiting_requests").fetchall()
                    assert db.execute("SELECT count(*) FROM mw_introspection.leases").fetchone() == (1,)
                    release.set()
                    await wait(db, OUTPUT, [("A17", 12), ("B", 8), ("C", 4)])
                    await wait(db, CAPACITY, [(1, 1, 0, 0, 0)])
                    assert db.execute("""
                        SELECT count(*), count(DISTINCT slot), count(DISTINCT assigned_at)
                        FROM mw_introspection.assignments JOIN mw_introspection.finishes
                        USING (session,slot,assigned_at)
                        WHERE eligible_at <= assigned_at AND assigned_at < ended_at AND outcome = 'accepted'
                    """).fetchone() == (3, 1, 3)
                finally:
                    task.cancel()
                    with suppress(asyncio.CancelledError):
                        await task
                await wait(db, CAPACITY, [(0, 0, 0, 0, 0)])

    asyncio.run(run())


def test_cleanup_preserves_current_state(mz):
    async def run():
        with scratch(mz) as db:
            setup(db)
            install(db, quotes([]).build_artifact())
            db.execute("INSERT INTO mw_introspection.runtimes VALUES ('s',4)")
            db.execute("INSERT INTO mw_internal.samples VALUES ('s',1,5,5,0),('s',2,4000000,4000000,0)")
            db.execute("INSERT INTO mw_introspection.slot_history VALUES ('s',1,1,'v',2),('s',2,2,'v',2)")
            db.execute("INSERT INTO mw_internal.retirements VALUES ('s',1,10),('s',2,10)")
            db.execute("INSERT INTO mw_introspection.worker_events VALUES ('s',1,10,1,1,'v','left')")
            db.execute("""
                INSERT INTO mw_introspection.evaluation_attempts VALUES
                ('s',1,3,2,false,'quote','A','quote'),('s',2,3,2,true,'quote','B','quote')
            """)
            db.execute("INSERT INTO mw_introspection.finishes VALUES ('s',1,3,9,'accepted')")
            db.execute("INSERT INTO mw_internal.lease_starts VALUES ('s',1,3,90),('s',2,3,90)")
            db.execute("""
                INSERT INTO mw_internal.evaluation_versions VALUES
                ('s','quote','A',2,2,false,'quote'),('s','quote','A',3,NULL,NULL,NULL),
                ('s','quote','C',4,4,false,'quote')
            """)
            db.execute("INSERT INTO mw_internal.isolation_versions VALUES ('s',2,3,'running')")
            db.execute(
                "INSERT INTO mw_internal.service_versions VALUES ('s','r',4,4,false,'quote','A','ask','observe')"
            )
            async with await connect(make_conninfo(mz, dbname=db.info.dbname)) as conn:
                for _ in range(6):
                    removed = await maintain(conn, 1)
                    assert db.execute("SELECT driver_key FROM mw_introspection.evaluation_queue").fetchall() == [("C",)]
                    assert db.execute("SELECT slot FROM mw_introspection.running").fetchall() == [(2,)]
                    assert db.execute("SELECT slot FROM mw_introspection.slots").fetchall() == [(2,)]
                    if not removed:
                        break
                assert removed == 0
            assert db.execute("SELECT count(*) FROM mw_internal.evaluation_versions").fetchone() == (1,)
            assert db.execute("SELECT slot FROM mw_introspection.slot_history").fetchall() == [(2,)]
            assert db.execute("SELECT slot FROM mw_internal.lease_starts").fetchall() == [(2,)]
            assert db.execute("SELECT count(*) FROM mw_introspection.finishes").fetchone() == (0,)
            assert db.execute("SELECT count(*) FROM mw_introspection.worker_events").fetchone() == (0,)
            assert db.execute("SELECT sample_no FROM mw_internal.samples").fetchall() == [(2,)]

    asyncio.run(run())


def test_service_queue_and_authorization(mz):
    """A grouped observation consumes one slot per distinct service, including in SQL."""

    async def run():
        app = App("rates")
        orders = app.view("app.orders", "id", Order)
        release = asyncio.Event()

        @app.observable(timeout=timedelta(seconds=30))
        async def rate(zone: str) -> str:
            await release.wait()
            return zone

        @app.workflow(over=orders, uses=[rate])
        async def compare(ctx: Ctx, order: Order) -> str:
            west = ctx.call(rate, order.zone)
            answers = await ctx.all(west, ctx.call(rate, "East"), west)
            return "/".join(answers)

        async with running(mz, app) as db:
            await wait(db, CAPACITY, [(1, 0, 1, 1, 0)])
            await wait(db, "SELECT disposition FROM mw_introspection.authorizations", [("send",)])
            assert db.execute("""
                SELECT workflow, driver_key, handler, verb FROM mw_introspection.service_queue
            """).fetchall() == [("compare", "A17", "rate", "observe")]
            release.set()
            await wait(db, OUTPUT, [("A17", "West/East/West")])
            assert db.execute("""
                SELECT count(*), count(DISTINCT a.resource)
                FROM mw_introspection.service_attempts a
                JOIN mw_introspection.authorizations u USING (session,slot,assigned_at)
                JOIN mw_introspection.finishes f USING (session,slot,assigned_at)
                JOIN mw.delivery_log d ON d.operation = u.operation
                WHERE a.assigned_at = u.checked_at AND u.checked_at < f.ended_at
                  AND f.outcome = 'result' AND d.settled_at = f.ended_at
            """).fetchone() == (2, 2)
            assert db.execute("SELECT count(*) FROM mw_introspection.service_queue").fetchone() == (0,)

    asyncio.run(run())
