import asyncio
from typing import LiteralString, cast

import pytest
from psycopg.conninfo import make_conninfo
from pydantic import BaseModel

from mz_workflows import App, Retry
from mz_workflows.runtime.engine import listen
from mz_workflows.runtime.install import adapter, ddl, install
from mz_workflows.sdk.worker import serve
from tests.reference.db import scratch


class Invoice(BaseModel):
    qty: int | None


def application(schema: str = "app") -> App:
    app = App("test")
    invoices = app.view(f"{schema}.invoices", "id", Invoice, readiness=f"{schema}.coverage")

    @app.workflow(over=invoices)
    async def review(ctx, invoice: Invoice) -> bool:
        return bool(invoice.qty)

    return app


def test_install(mz: str) -> None:
    with scratch(mz) as db:
        unsupported = application()

        @unsupported.observable(retry=Retry(max_attempts=2))
        async def lookup(key: str) -> str:
            return key

        with pytest.raises(ValueError, match="single definitive"):
            install(db, unsupported)
        assert not db.execute("SHOW SCHEMAS LIKE 'mw'").fetchall()
        db.execute("CREATE SCHEMA app")
        db.execute("CREATE TABLE app.invoices (id text, qty int)")
        db.execute("CREATE TABLE app.coverage (ready bool)")
        install(db, application())
        db.execute("INSERT INTO app.invoices VALUES ('1',NULL),('2',1),('2',1)")
        assert db.execute("SELECT owner FROM work").fetchall() == []
        db.execute("INSERT INTO app.coverage VALUES (true)")
        assert db.execute("SELECT owner FROM work").fetchall() == [("review:1",)]
        assert db.execute("SELECT k,invalid FROM current_inputs WHERE source='app.invoices' ORDER BY k").fetchall() == [
            ("1", False),
            ("2", True),
        ]
        db.execute("INSERT INTO app.invoices VALUES (NULL,1)")
        assert not db.execute("SELECT owner FROM work").fetchall()


def test_source_backed_driver(mz: str) -> None:
    with scratch(mz) as db:
        db.execute("CREATE SCHEMA upstream")
        db.execute("CREATE SOURCE upstream.events FROM LOAD GENERATOR AUCTION (TICK INTERVAL '10ms', UP TO 10)")
        db.execute("CREATE TABLE upstream.users FROM SOURCE upstream.events (REFERENCE users)")
        db.execute("CREATE SCHEMA app")
        db.execute(
            "CREATE VIEW app.invoices AS SELECT id::text AS id, 1 AS qty FROM upstream.users ORDER BY id LIMIT 1"
        )
        db.execute("CREATE VIEW app.coverage AS SELECT true AS ready")
        app = application()
        install(db, app)

        async def consume():
            url = make_conninfo(mz, dbname=db.info.dbname)
            async with listen(app, url) as ws:
                worker = asyncio.create_task(serve(app, ws))
                async with asyncio.timeout(20):
                    while not db.execute("SELECT row_key FROM workflow_outputs WHERE value='true'::jsonb").fetchone():
                        await asyncio.sleep(0.05)
            await worker

        asyncio.run(consume())


def test_static_engine_and_query_shapes(mz: str) -> None:
    plans = []
    for schema in ("app", "other"):
        app = application(schema)
        statements = [stmt.as_string() for stmt in ddl(app)]
        statements.remove(adapter(app).as_string())
        plans.append(statements)
    assert plans[0] == plans[1]
    with scratch(mz) as db:
        db.execute("CREATE SCHEMA app")
        db.execute("CREATE TABLE app.invoices (id text, qty int)")
        db.execute("CREATE VIEW app.coverage AS SELECT true AS ready")
        install(db, application())
        for query, args in [
            ("SELECT *,mz_now()::text FROM work WHERE owner=%s", ("review:1",)),
            (
                "SELECT eid,pos,is_root,replacement,fn,args,result,bindings "
                "FROM repair_path WHERE owner=%s ORDER BY is_root",
                ("review:1",),
            ),
            ("SELECT * FROM ready WHERE owner=%s AND resource=%s", ("review:1", "x")),
            ("SELECT * FROM dispatch WHERE owner=%s LIMIT 1", ("review:1",)),
            ("SELECT *,mz_now()::text FROM delivery WHERE operation=%s LIMIT 1", ("review:1",)),
            ("SELECT step_key,result FROM sealable WHERE owner=%s LIMIT 1", ("review:1",)),
            ("SELECT result FROM step_values WHERE step_key=%s", ("seal",)),
            ("SELECT step_key FROM proposals_by_node WHERE eid=%s", ("proof",)),
            ("SELECT * FROM observations_by_node WHERE eid=%s", ("proof",)),
            ("SELECT payload FROM current_answers WHERE fingerprint=%s", ("q",)),
            ("SELECT owner,mz_now()::text FROM needed_calls WHERE fingerprint=%s", ("q",)),
            ("SELECT used FROM budget_usage WHERE lane=%s AND budget=%s AND bucket=%s", ("provider", "b", "p")),
            ("SELECT action FROM operations WHERE operation=%s", ("op",)),
            (
                "SELECT operation,result,refusal,acquired_by FROM effect_results WHERE resource=%s AND target=%s "
                "AND (reader IS NULL OR reader=%s) AND (mode IS NULL OR mode=%s)",
                ("r", "v", "review:1", "maintain"),
            ),
            ("SELECT * FROM declarations_by_node WHERE eid=%s", ("proof",)),
            ("SELECT * FROM receipts_by_node WHERE eid=%s", ("proof",)),
            ("SELECT * FROM timers_by_node WHERE eid=%s", ("proof",)),
            ("SELECT fn,args,result FROM evaluations WHERE eid=%s", ("proof",)),
            ("SELECT pos,source,k,expected,blocked FROM reads_by_node WHERE eid=%s", ("proof",)),
            ("SELECT pos,child FROM children WHERE eid=%s", ("proof",)),
            ("SELECT source FROM unavailable_sources WHERE source=%s", ("app.invoices",)),
            ("SELECT payload,invalid FROM current_inputs WHERE source=%s AND k=%s", ("app.invoices", "1")),
            ("SELECT seed FROM known_seeds WHERE seed=%s", ("s",)),
            ("SELECT * FROM span_plan WHERE owner=%s AND eid=%s", ("review:1", "e")),
            ("SELECT * FROM reusable_spans WHERE seed=%s AND lo=%s AND width=%s AND incoming=%s", ("s", 0, 1, "i")),
            ("SELECT eid,result FROM reusable WHERE node_key=%s", ("proof",)),
            ("SELECT value FROM workflow_outputs WHERE workflow=%s AND row_key=%s", ("review", "1")),
            ("SELECT valid FROM decision_status WHERE workflow=%s AND row_key=%s", ("review", "1")),
        ]:
            row = db.execute(cast(LiteralString, "EXPLAIN PLAN FOR " + query), args).fetchone()
            assert row and "Index Lookup" in row[0], (query, row)
        plan = db.execute("EXPLAIN PLAN FOR SUBSCRIBE work").fetchone()
        assert plan and "work_idx" in plan[0], plan
        plan = db.execute("EXPLAIN PLAN FOR SUBSCRIBE dispatch WITH (PROGRESS)").fetchone()
        assert plan and "dispatch_idx" in plan[0], plan
