"""Model turns, authorization and admission over the installed engine."""

import asyncio

import pytest
from psycopg.conninfo import make_conninfo
from pydantic import BaseModel

from examples.agents.supervisor import app as example
from examples.agents.supervisor.demo import setup
from mz_workflows import App, Budget, Ctx, Operation
from mz_workflows.agents import Agent, Call, Final, Limits, Reply, Request, Tool, run_agent
from mz_workflows.protocol.session import ProtocolError
from mz_workflows.runtime import engine
from mz_workflows.runtime.install import install
from tests.engine.test_effects import connection
from tests.engine.test_providers import Input, deployed
from tests.examples.answers import support
from tests.reference.db import scratch


def test_supervisor(mz, monkeypatch):
    calls = []
    runs = []
    for provider in (example.billing_model, example.supervisor_model):

        async def logged(req, provider=provider):
            calls.append((provider.name, req.turn))
            return await support(req)

        monkeypatch.setattr(provider, "body", logged)
    for fn in (example.support, example.ask_billing):

        async def tracked(ctx, row, fn=fn, body=fn.body):
            runs.append(fn.name)
            return await body(ctx, row)

        monkeypatch.setattr(fn, "body", tracked)

    async def run(db):
        url = make_conninfo(mz, dbname=db.info.dbname)

        def rows(query):
            return db.execute(query).fetchall()

        async def drain(stop=None):
            async with await engine.connect(url) as writer, connection(example.app) as socket:
                for _ in range(100):
                    if stop and stop():
                        return
                    next_owner = rows("SELECT owner FROM dispatch LIMIT 1")
                    if not next_owner:
                        assert stop is None
                        return
                    assert await engine.step(writer, socket, example.app, next_owner[0][0])
                raise AssertionError("did not settle")

        def result():
            return rows("SELECT value FROM workflow_outputs WHERE workflow='support'")[0][0]

        await drain()
        assert result() == "clear"
        assert calls.count(("billing_model", 1)) == 1
        calls.clear()
        runs.clear()
        db.execute("INSERT INTO app.reports VALUES (1,2)")
        await drain()
        assert not runs and not calls
        db.execute("INSERT INTO app.reports VALUES (2,4)")
        await drain()
        assert result() == "held"
        assert calls == [("supervisor_model", 3), ("supervisor_model", 4)]
        assert "ask_billing" not in runs
        calls.clear()
        # A new ticket binding makes the model request cold. Revocation
        # precedes dispatch and must discard the entire pending request.
        db.execute("INSERT INTO app.tickets VALUES ('t2','t2','customer','west')")
        await drain(lambda: rows("SELECT owner FROM needed_calls WHERE owner='support:t2'"))
        db.execute("INSERT INTO app.grants VALUES (1,false)")
        assert not rows("SELECT * FROM needed_calls")
        await drain()
        assert result() == "restricted" and not calls
        assert not rows("SELECT * FROM confirmed WHERE target IS NOT NULL")
        assert rows("SELECT count(*) FROM workflow_outputs WHERE value='\"restricted\"'::jsonb") == [(2,)]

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

    @app.action("commit", key=str)
    async def publish(op: Operation[str, str]) -> str:
        sent.append(op.target)
        return f"sent/{op.target}"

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

    @app.compute(loops=[agent], observes=[model])
    async def specialist(ctx: Ctx, row: Input) -> str:
        return (await run_agent(ctx, agent, "race", bindings=row)).output.receipt

    @app.workflow(over=driver, loops=[agent], calls=[specialist], observes=[model], actions=[publish])
    async def decide(ctx: Ctx, row: Input) -> str:
        if row.mode == "race":
            return await ctx.compute(specialist, row)
        decision = await run_agent(ctx, agent, row.mode, bindings=row)
        for _ in decision.proposals:
            ctx.commit(publish, row.id)
        return decision.output.receipt

    async def run():
        async with deployed(mz, app) as (db, change, rows, drain):
            for mode in ("stage", "early"):
                change(mode, mode)
                async with connection(app) as worker:
                    with pytest.raises(ProtocolError, match="ValueError"):
                        for _ in range(22):
                            assert await engine.step(db, worker, app, "decide:" + mode)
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
                    assert await engine.step(db, worker, app, "decide:" + key)
                assert len(rows("SELECT * FROM eligible")) == 2
                await drain(worker)
                assert issued.count("race") == 1
                assert rows("SELECT blocked FROM capacity") == [("provider",)]
                assert rows("SELECT used FROM budget_usage WHERE bucket='shared'") == [(1,)]

    asyncio.run(run())


def test_late_answer_after_rebinding(mz):
    """A model reply for an old binding cannot select a tool for the new one."""
    app = App("rebind")
    driver = app.view("app.driver", "id", Input)
    targets = []
    requests = []

    @app.action("maintain", key=lambda target: target.id)
    async def assign(op: Operation[Input, str]) -> str:
        targets.append(op.target)
        return op.target.mode if op.target else "released"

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

        @app.workflow(over=driver, loops=[agent], observes=[model], actions=[assign])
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
