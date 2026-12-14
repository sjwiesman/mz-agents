"""Pinned reads, independent provider attempts, and durable answers on Materialize."""

import asyncio
from contextlib import asynccontextmanager

from psycopg.conninfo import make_conninfo
from pydantic import BaseModel

from mz_workflows import Budget, Ctx, EffectFailed, Measured, ObservationFailed
from mz_workflows.sdk.policy import Retryable
from tests.baseline import engine
from tests.baseline.install import install
from tests.engine.test_effects import connection
from tests.reference.actions import App, Operation, Retry
from tests.reference.db import scratch


class Input(BaseModel):
    id: str
    mode: str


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
        async with await engine.connect(url) as writer:
            rev = 0

            def change(key, mode):
                nonlocal rev
                rev += 1
                db.execute("INSERT INTO app.events VALUES (%s,%s,%s)", (key, rev, mode))

            def rows(query, *args):
                return db.execute(query, args).fetchall()

            async def drain(socket):
                for _ in range(60):
                    work = rows("SELECT owner FROM dispatch LIMIT 1")
                    if not work:
                        return
                    await engine.step(writer, socket, app, work[0][0])
                raise AssertionError(rows("SELECT * FROM dispatch"))

            yield writer, change, rows, drain


async def until(predicate):
    async with asyncio.timeout(12):
        while not predicate():
            await asyncio.sleep(0.04)


def test_scope_refresh_and_step(mz):
    app = App("refresh")
    driver = app.view("app.driver", "id", Input)
    observed = []
    computed = []
    value = 3

    @app.observable(ttl_ms=2200)
    async def score(name: str) -> int:
        observed.append(name)
        return value

    @app.compute(observes=[score])
    async def private(ctx: Ctx, name: str) -> int:
        result = await ctx.observe(score, name)
        computed.append(result)
        return result

    @app.workflow(over=driver, calls=[private])
    async def decide(ctx: Ctx, row: Input) -> int:
        if row.mode == "deny":
            return 0
        if row.mode == "freeze":
            return await ctx.step(private, "same")
        return await ctx.compute(private, "same")

    async def run():
        nonlocal value
        async with deployed(mz, app) as (db, change, rows, drain):
            # A short TTL can expire during publication. Check every call
            # against its generation and predecessor's actual expiry.
            await db.execute("""
                CREATE VIEW app.refreshes AS
                SELECT a.fingerprint, a.generation, p.started_ms, prev.expires_ms AS prior_expiry
                FROM mw.answers a
                JOIN mw.provider_attempts p ON p.job = a.fingerprint || ':' || a.generation::text
                LEFT JOIN mw.answers prev ON prev.fingerprint = a.fingerprint
                    AND prev.generation = a.generation - 1
            """)
            await db.execute("CREATE INDEX refreshes_idx ON app.refreshes (fingerprint, generation)")

            def check_calls():
                attempts = rows("SELECT * FROM app.refreshes")
                assert observed == ["same"] * len(attempts)
                assert len({(fp, gen) for fp, gen, _, _ in attempts}) == len(attempts)
                assert sum(gen == 1 for _, gen, _, _ in attempts) == 2
                for _, gen, start, expiry in attempts:
                    if gen > 1:
                        assert expiry is not None and start >= expiry
                return len(attempts)

            async with connection(app) as worker:
                change("a", "freeze")
                change("b", "live")
                await drain(worker)
                initial = check_calls()
                assert rows("SELECT count(*) FROM step_values") == [(1,)]
                assert rows("SELECT count(*) FROM answer_heads") == [(2,)]
                assert rows("SELECT value FROM workflow_outputs") == [(3,), (3,)]
                before = computed.copy()
            async with connection(app) as worker:
                await until(lambda: rows("SELECT owner FROM needed_calls"))
                assert rows("SELECT owner FROM needed_calls") == [("decide:b",)]
                assert rows("SELECT row_key FROM decision_status WHERE NOT valid") == [("b",)]
                await drain(worker)
                assert check_calls() == initial + 1 and computed == before
                value = 9
                await until(lambda: rows("SELECT owner FROM needed_calls"))
                await drain(worker)
                assert rows("SELECT row_key,value FROM workflow_outputs ORDER BY row_key") == [("a", 3), ("b", 9)]
                refreshed = check_calls()
                assert refreshed >= initial + 2
                await until(lambda: rows("SELECT owner FROM needed_calls"))
                [(fingerprint, seq)] = rows("SELECT fingerprint,generation FROM needed_calls")
                await engine.save_answer(db, {"resource": fingerprint, "seq": seq - 1}, "+111", 10000)
                assert rows("SELECT owner FROM needed_calls") == [("decide:b",)]
                change("b", "deny")
                assert not rows("SELECT * FROM needed_calls")
                await drain(worker)
                assert len(observed) == refreshed
                assert rows("SELECT value FROM workflow_outputs WHERE row_key='b'") == [(0,)]
                change("a", None)
                await drain(worker)
                change("a", "freeze")
                await drain(worker)
                assert rows("SELECT value FROM workflow_outputs WHERE row_key='a'") == [(3,)]
                assert len(observed) == refreshed

    asyncio.run(run())


def test_seal_gate(mz):
    app = App("gate")
    driver = app.view("app.driver", "id", Input)

    @app.compute(reads=[driver])
    async def private(ctx: Ctx) -> str:
        return ctx.rows(driver)["data"].mode

    @app.workflow(over=driver, calls=[private])
    async def decide(ctx: Ctx, row: Input) -> str:
        if row.mode == "freeze":
            return await ctx.step(private)
        if row.mode == "compute":
            return await ctx.compute(private)
        return row.mode

    async def run():
        async with deployed(mz, app) as (db, change, rows, drain), connection(app) as socket:
            change("data", "one")
            change("a", "freeze")
            assert await engine.step(db, socket, app, "decide:a")
            assert rows("SELECT result FROM sealable") == [('"one"',)]
            change("data", "two")
            assert not rows("SELECT * FROM sealable")
            change("a", "denied")
            await drain(socket)
            assert not rows("SELECT * FROM step_values")
            change("a", "freeze")
            change("b", "compute")
            await drain(socket)
            assert rows("SELECT result FROM step_values") == [('"two"',)]
            change("data", "three")
            await drain(socket)
            assert rows("SELECT row_key,value FROM workflow_outputs ORDER BY row_key") == [
                ("a", "two"),
                ("b", "three"),
                ("data", "three"),
            ]

    asyncio.run(run())


def test_retry_meter_and_cleanup(mz):
    app = App("meter")
    driver = app.view("app.driver", "id", Input)
    sent = []
    business = Budget("orders", 1, 60000)
    calls = Budget("calls", 4, 60000, units=lambda value: 2)

    @app.action(
        "maintain",
        key=str,
        budget=business,
        calls=calls,
        retry=Retry(max_attempts=3, backoff_ms=50, timeout_ms=500, dedup_ms=15000),
    )
    async def hold(op: Operation[str, str]) -> Measured[str]:
        sent.append(op)
        if len(sent) == 1:
            raise TimeoutError
        return Measured("held", 1)

    @app.workflow(over=driver, actions=[hold])
    async def decide(ctx: Ctx, row: Input) -> str:
        return await ctx.maintain(hold, row.id)

    async def run():
        async with deployed(mz, app) as (_db, change, rows, drain), connection(app) as socket:
            change("a", "set")
            while len(sent) < 2:
                await until(lambda: rows("SELECT * FROM dispatch"))
                await drain(socket)
            assert len(sent) == 2 and sent[0] == sent[1]
            assert rows("SELECT lane,used FROM budget_usage ORDER BY lane") == [("business", 1), ("provider", 3)]
            change("a", "again")
            await drain(socket)
            assert len(sent) == 2
            change("a", None)
            await drain(socket)
            assert len(sent) == 3 and sent[-1].target is None
            assert rows("SELECT lane,used FROM budget_usage ORDER BY lane") == [
                ("business", 1),
                ("cleanup", 1),
                ("provider", 3),
            ]

    asyncio.run(run())


def test_shared_budget_and_dependency_chain(mz):
    app = App("rolling")
    driver = app.view("app.driver", "id", Input)
    sent = []
    limit = Budget("mail", 1, 4500, units=lambda value: 2 if value == "large" else 1)

    @app.action("commit", key=str, budget=limit)
    async def send(op: Operation[str, str]) -> str:
        sent.append(op.key)
        return "ok"

    @app.workflow(over=driver)
    async def source(ctx: Ctx, row: Input) -> bool:
        return row.mode == "allowed"

    @app.workflow(over=driver, reads=[source])
    async def middle(ctx: Ctx, row: Input) -> bool:
        return ctx.rows(source)[row.id]

    @app.workflow(over=driver, reads=[middle], actions=[send])
    async def end(ctx: Ctx, row: Input) -> str:
        if not ctx.rows(middle)[row.id]:
            return "denied"
        try:
            return await ctx.commit(send, row.id)
        except EffectFailed as refusal:
            return str(refusal)

    async def run():
        async with deployed(mz, app) as (db, change, rows, drain), connection(app) as socket:
            for key in ("a", "b"):
                change(key, "allowed")
                for name in ("source", "middle"):
                    assert await engine.step(db, socket, app, name + ":" + key)
                    assert await engine.step(db, socket, app, name + ":" + key)
                assert await engine.step(db, socket, app, "end:" + key)
            assert len(rows("SELECT * FROM eligible")) == 2
            assert await engine.admit(db, socket, app, "end:a")
            assert not await engine.admit(db, socket, app, "end:b")
            assert rows("SELECT blocked FROM capacity") == [("business",)]
            change("b", "denied")
            assert not rows("SELECT * FROM await_demand WHERE owner='end:b'")
            await until(lambda: not rows("SELECT * FROM budget_usage"))
            assert not await engine.admit(db, socket, app, "end:b")
            await drain(socket)
            change("large", "allowed")
            await drain(socket)
            assert rows("SELECT value FROM workflow_outputs WHERE workflow='end' AND row_key='large'") == [
                ("request exceeds budget capacity",)
            ]
            assert sent == ["a"] and not rows("SELECT * FROM budget_usage")
            change("b", "allowed")
            await drain(socket)
            assert sent == ["a", "b"]

    asyncio.run(run())


def test_mixed_batch_and_retries(mz):
    app = App("batch")
    driver = app.view("app.driver", "id", Input)
    seen = []
    meter = Budget("api", 10, 60000, partition=lambda owner, *args: owner)
    retry = Retry(max_attempts=2, backoff_ms=20)

    @app.observable(retry=retry, calls=meter)
    async def quote(key: str) -> str:
        seen.append("read")
        if seen.count("read") == 1:
            raise Retryable("try again")
        if key == "bad":
            raise ObservationFailed("invalid")
        return "price"

    @app.action("commit", key=str, retry=retry, calls=meter)
    async def send(op: Operation[str, str]) -> str:
        seen.append(op.id)
        if seen.count(op.id) == 1:
            raise Retryable("try again")
        return "sent"

    @app.workflow(over=driver, observes=[quote], actions=[send])
    async def decide(ctx: Ctx, row: Input) -> str:
        answer = ctx.observe(quote, row.mode)
        try:
            x, y, z = await ctx.all(answer, ctx.commit(send, row.id), answer)
            assert x == z
            return x + y
        except ObservationFailed as e:
            return str(e)

    async def run():
        async with deployed(mz, app) as (_db, change, rows, drain), connection(app) as socket:
            change("a", "good")
            async with asyncio.timeout(15):
                while not rows("SELECT * FROM workflow_outputs"):
                    await until(lambda: rows("SELECT * FROM dispatch"))
                    await drain(socket)
            assert rows("SELECT value FROM workflow_outputs") == [("pricesent",)]
            assert rows("SELECT used FROM budget_usage") == [(4,)]
            assert len(set(seen)) == 2
            change("a", "bad")
            await drain(socket)
            assert rows("SELECT value FROM workflow_outputs") == [("invalid",)]
            change("a", "good")
            await drain(socket)
            assert rows("SELECT used FROM budget_usage") == [(5,)]
            assert rows("SELECT value FROM workflow_outputs") == [("pricesent",)]

    asyncio.run(run())


def test_unknown_survives_refusal_and_window(mz):
    app = App("dedup")
    driver = app.view("app.driver", "id", Input)
    sent = []

    @app.action("commit", key=str, retry=Retry(max_attempts=3, backoff_ms=40, timeout_ms=100, dedup_ms=1800))
    async def send(op: Operation[str, str]) -> str:
        sent.append(op)
        if len(sent) == 1:
            raise TimeoutError
        raise EffectFailed("too late to disprove an earlier write")

    @app.workflow(over=driver, actions=[send])
    async def decide(ctx: Ctx, row: Input) -> str:
        return await ctx.commit(send, row.id)

    async def run():
        async with deployed(mz, app) as (db, change, rows, _drain), connection(app) as socket:
            change("a", "go")
            for _ in range(3):
                await until(lambda: rows("SELECT * FROM dispatch"))
                assert await engine.step(db, socket, app, "decide:a")
            assert len(sent) == 2 and sent[0] == sent[1]
            assert rows("SELECT operation FROM unresolved") == [(sent[0].id,)]
            await until(lambda: rows("SELECT * FROM provider_work"))
            await until(lambda: not rows("SELECT * FROM provider_work"))
            assert not await engine.step(db, socket, app, "decide:a")
            assert not rows("SELECT * FROM effect_results")
            assert len(sent) == 2

    asyncio.run(run())


def test_expiry_between_evaluation_and_send(mz):
    from tests.baseline.maintenance import maintain

    app = App("expiry")
    driver = app.view("app.driver", "id", Input)
    calls = []
    sent = []

    @app.observable(ttl_ms=2500)
    async def permitted() -> bool:
        calls.append("asked")
        return len(calls) == 1

    @app.action("commit", key=str)
    async def send(op: Operation[str, str]) -> str:
        sent.append(op)
        return "sent"

    @app.workflow(over=driver, observes=[permitted], actions=[send])
    async def decide(ctx: Ctx, row: Input) -> str:
        if await ctx.observe(permitted):
            return await ctx.commit(send, row.id)
        return "declined"

    async def run():
        async with deployed(mz, app) as (db, change, rows, drain):
            change("a", "allowed")
            async with connection(app) as socket:
                for _ in range(3):
                    assert await engine.step(db, socket, app, "decide:a")
                assert rows("SELECT action FROM eligible") == [("send",)]
            # A cold worker arriving after expiry must refresh permission
            # before it can see the waiting commit.
            await until(lambda: not rows("SELECT * FROM current_answers"))
            assert not rows("SELECT * FROM await_demand")
            assert rows("SELECT action FROM eligible") == [("permitted",)]
            async with connection(app) as socket:
                await drain(socket)
                assert not sent
                assert rows("SELECT value FROM workflow_outputs") == [("declined",)]
                assert rows("SELECT count(*) FROM retire_answers") == [(1,)]
                change("a", None)
                await drain(socket)
            while await maintain(db, limit=2):
                pass
            assert not rows("SELECT * FROM retire_answers")
            assert rows("SELECT generation FROM answer_heads") == [(2,)]
            assert not rows("SELECT * FROM needed_calls")
            assert not rows("SELECT * FROM dispatch")

    asyncio.run(run())
