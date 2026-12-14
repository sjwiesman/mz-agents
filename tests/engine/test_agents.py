"""Model turns, authorization and admission over the installed engine."""

import asyncio
from contextlib import asynccontextmanager

import pytest
from psycopg.conninfo import make_conninfo
from pydantic import BaseModel

from examples.agents.incidents import app as example
from examples.agents.incidents.demo import setup
from mz_workflows import App, Budget, Ctx
from mz_workflows.agents import Agent, Call, Final, Limits, Reply, Request, Tool, run_agent
from mz_workflows.protocol.session import ProtocolError
from mz_workflows.runtime import engine
from mz_workflows.runtime.install import install
from mz_workflows.runtime.prefix import feed, publish as close_prefix
from tests.engine.test_effects import connection
from tests.examples.answers import incidents
from tests.reference.db import scratch


class Input(BaseModel):
    id: str
    mode: str


@asynccontextmanager
async def controlled(db, url, app):
    """Expose every dispatch and close exactly one proposal before the next step."""
    async with await engine.connect(url) as writer, feed(url) as stream:

        async def tick(worker, owner=None):
            if owner:
                row = db.execute("SELECT * FROM dispatch WHERE owner=%s LIMIT 1", (owner,)).fetchone()
            else:
                row = db.execute("SELECT * FROM dispatch LIMIT 1").fetchone()
            if not row:
                return False
            await engine.step(writer, worker, app, row)
            await close_prefix(writer, await anext(stream))
            return True

        async def drain(worker, stop=None):
            for _ in range(100):
                if stop and stop():
                    return
                if not await tick(worker):
                    assert stop is None
                    return
            raise AssertionError("did not settle")

        yield tick, drain


@asynccontextmanager
async def deployed(mz, app):
    with scratch(mz) as db:
        db.execute("CREATE SCHEMA app")
        db.execute("CREATE TABLE app.events (id text,rev int,mode text)")
        db.execute("""CREATE VIEW app.driver AS SELECT id,mode FROM (
            SELECT DISTINCT ON (id) * FROM app.events ORDER BY id, rev DESC
        ) latest WHERE mode IS NOT NULL""")
        install(db, app)
        url = make_conninfo(mz, dbname=db.info.dbname)
        async with controlled(db, url, app) as (tick, drain):
            rev = 0

            def change(key, mode):
                nonlocal rev
                rev += 1
                db.execute("INSERT INTO app.events VALUES (%s,%s,%s)", (key, rev, mode))

            def rows(query, *args):
                return db.execute(query, args).fetchall()

            yield tick, change, rows, drain


def test_incident_correlation(mz, monkeypatch):
    calls = []
    runs = []
    monkeypatch.setattr(example.provider, "complete", incidents)
    for provider in (example.intake_model, example.desk_model):

        async def logged(req, provider=provider, body=provider.body):
            calls.append((provider.name, req.turn))
            return await body(req)

        monkeypatch.setattr(provider, "body", logged)
    for fn in (example.correlate, example.diagnose):

        async def tracked(ctx, row, fn=fn, body=fn.body):
            runs.append(fn.name)
            return await body(ctx, row)

        monkeypatch.setattr(fn, "body", tracked)

    async def run(db):
        url = make_conninfo(mz, dbname=db.info.dbname)

        def rows(query):
            return db.execute(query).fetchall()

        async def drain(stop=None):
            async with controlled(db, url, example.app) as (_, steps), connection(example.app) as socket:
                await steps(socket, stop)

        def result():
            return rows("SELECT value FROM workflow_outputs WHERE owner='correlate:T1'")[0][0]

        await drain()
        assert result()["incident"] is None
        assert calls.count(("intake_model", 1)) == 1
        calls.clear()
        runs.clear()
        db.execute("INSERT INTO app.updates VALUES ('west', 2, 'INC-42', 'Checking PDF workers', 2)")
        await drain()
        assert not runs and not calls
        db.execute("INSERT INTO app.updates VALUES ('west', 3, 'INC-42', 'PDF exports stall', 4)")
        await drain()
        assert result()["incident"] == "INC-42"
        assert calls == [("desk_model", 2)]
        assert "diagnose" not in runs
        calls.clear()

        # A new binding needs a fresh model answer. Revoking access before
        # dispatch must discard that request and release the existing link.
        db.execute("INSERT INTO app.incoming VALUES ('T2','studio','west','Password reset failed')")
        await drain(lambda: rows("SELECT owner FROM needed_calls WHERE owner='correlate:T2'"))
        db.execute("INSERT INTO app.grants VALUES ('studio', 2, false)")
        assert not rows("SELECT * FROM needed_calls")
        await drain()
        assert result() is None and not calls
        assert not rows("SELECT * FROM confirmed WHERE target IS NOT NULL")
        assert rows("SELECT value FROM workflow_outputs WHERE workflow='correlate'") == [(None,), (None,)]

    with scratch(mz) as db:
        db.execute("CREATE SCHEMA app")
        setup(db)
        install(db, example.app)
        asyncio.run(run(db))


class Empty(BaseModel):
    pass


class Done(BaseModel):
    receipt: str


def test_limits_and_budget(mz):
    app = App("limits")
    driver = app.view("app.driver", "id", Input)
    sent = []
    issued = []

    @app.action(key=str)
    async def publish(target: str) -> str:
        sent.append(target)
        return f"sent/{target}"

    async def deliver(ctx: Ctx, bound: Input, args: Empty):
        return await ctx.commit(publish, bound.id)

    @app.observable(
        calls=Budget(
            "last", 1, 600000, partition=lambda owner, req: "shared" if req.prompt == "race" else owner + str(req.turn)
        )
    )
    async def model(req: Request) -> Reply:
        issued.append(req.prompt)
        if req.prompt == "race":
            return Reply(answer=Final(output={"receipt": "ok"}))
        if req.turn == 2 and req.prompt == "success":
            return Reply(answer=Final(output={"receipt": req.history[0].result}))
        return Reply(answer=Call(tool="stage" if req.prompt == "stage" else "deliver", arguments={}))

    agent = Agent(
        "runner",
        model,
        Input,
        Done,
        "act",
        tools=(Tool("stage", Empty), Tool("deliver", Empty, deliver)),
        limits=Limits(turns=2),
    )

    @app.compute(loops=[agent])
    async def specialist(ctx: Ctx, row: Input) -> str:
        return (await run_agent(ctx, agent, "race", bindings=row)).output.receipt

    @app.workflow(over=driver, loops=[agent], calls=[specialist], commit=[publish])
    async def decide(ctx: Ctx, row: Input) -> str:
        if row.mode == "race":
            return await ctx.compute(specialist, row)
        decision = await run_agent(ctx, agent, row.mode, bindings=row)
        for _ in decision.proposals:
            ctx.commit(publish, row.id)
        return decision.output.receipt

    async def run():
        async with deployed(mz, app) as (tick, change, rows, drain):
            for mode in ("stage", "early"):
                change(mode, mode)
                async with connection(app) as worker:
                    with pytest.raises(ProtocolError, match="ValueError"):
                        for _ in range(22):
                            assert await tick(worker, "decide:" + mode)
                assert sent == ([] if mode == "stage" else ["early"])
                assert not rows("SELECT * FROM workflow_outputs")
                change(mode, None)
                async with connection(app) as worker:
                    await drain(worker)
            async with connection(app) as worker:
                change("ok", "success")
                await drain(worker)
                assert rows("SELECT value FROM workflow_outputs") == [("sent/ok",)]
                assert sent == ["early", "ok"]
                for key in ("a", "b"):
                    change(key, "race")
                    assert await tick(worker, "decide:" + key)
                assert len(rows("SELECT * FROM ready")) == 2
                await drain(worker)
                assert issued.count("race") == 1
                assert rows("SELECT count(*) FROM needed_calls") == [(1,)]
                assert not rows("SELECT * FROM ready")
                assert rows("SELECT used FROM budget_usage WHERE bucket='shared'") == [(1,)]

    asyncio.run(run())


def test_late_answer_after_rebinding(mz):
    """A model reply for an old binding cannot select a tool for the new one."""
    app = App("rebind")
    driver = app.view("app.driver", "id", Input)
    targets = []
    requests = []

    @app.action(key=lambda target: target.id)
    async def assign(target: Input) -> str:
        targets.append(target)
        return target.mode

    @assign.undo
    async def clear(receipt: str) -> None:
        targets.append(None)

    async def apply(ctx: Ctx, bound: Input, args: Empty):
        return await ctx.maintain(assign, bound)

    async def run():
        @app.observable()
        async def model(req: Request) -> Reply:
            requests.append(req)
            if len(requests) == 1:
                # The first reply arrives after the application has changed
                # the target under the same owner and the same prompt.
                change("case", "replacement")
                return Reply(answer=Call(tool="obsolete", arguments={}))
            if req.turn == 1:
                return Reply(answer=Call(tool="assign", arguments={}))
            return Reply(answer=Final(output={"receipt": req.history[-1].result}))

        agent = Agent("routing", model, Input, Done, "assign", tools=(Tool("assign", Empty, apply),))

        @app.workflow(over=driver, loops=[agent], maintain=[assign])
        async def route(ctx: Ctx, row: Input) -> str:
            return (await run_agent(ctx, agent, "route", bindings=row)).output.receipt

        async with deployed(mz, app) as (_, change, rows, drain), connection(app) as worker:
            change("case", "original")
            await drain(worker)
            assert [req.turn for req in requests] == [1, 1, 2]
            assert requests[0].scope != requests[1].scope == requests[2].scope
            assert targets == [Input(id="case", mode="replacement")]
            assert rows("SELECT value FROM workflow_outputs") == [("replacement",)]
            change("case", None)
            await drain(worker)
            assert targets[-1] is None

    asyncio.run(run())
