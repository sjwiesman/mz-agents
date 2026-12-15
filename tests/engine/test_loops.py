"""Cold and incremental execution of the same transitions over a real WebSocket."""

import asyncio
from contextlib import asynccontextmanager
from random import Random

import pytest
from psycopg.conninfo import make_conninfo
from pydantic import BaseModel

from mz_workflows import Continue, Ctx, Stop
from mz_workflows.runtime import engine
from mz_workflows.runtime.cycle import checkpoint
from mz_workflows.runtime.install import install
from mz_workflows.runtime.prefix import feed, maintain, publish
from tests.engine.test_effects import connection
from tests.reference.actions import App, Operation
from tests.reference.db import scratch


class Driver(BaseModel):
    size: int
    revision: int


class Cell(BaseModel):
    value: int


app = App("forest")
driver = app.view("app.driver", "id", Driver)
cells = app.view("app.cells", "id", Cell)
ran: list[int] = []
sent: list[Operation] = []


@app.action("maintain", key=lambda target: target.split("/")[0])
async def hold(op: Operation[str, str]) -> str:
    sent.append(op)
    return op.id


@app.observable()
async def permission(size: int) -> bool:
    raise AssertionError("a superseded prefix must not dispatch")


class State(BaseModel):
    count: int = 0
    parity: int = 0
    proposal: int | None = None


async def advance(ctx: Ctx, i: int, state: State, size: int) -> Continue[State] | Stop[State]:
    ran.append(i)
    value = ctx.rows(cells)[str(i)].value
    state.count = i + 1
    if i == 0 and value == 0:
        await ctx.observe(permission, size)
    if size == 13:
        ctx.maintain(hold, f"{i}/{value}")
    if i == 5:
        state.parity = value % 2
        if value > 10:
            state.proposal = value
    if i == 6:
        state.parity = 0
    if value < 0 or i + 1 == size:
        return Stop(state)
    return Continue(state)


@app.workflow(over=driver, reads=[cells], loops=[advance], actions=[hold], observes=[permission])
async def decide(ctx: Ctx, row: Driver) -> State:
    return await ctx.loop("pages", init=State(), inputs=row.size, transition=advance)


@asynccontextmanager
async def lab(mz, app, size=13):
    ran.clear()
    sent.clear()
    with scratch(mz) as db:
        db.execute("CREATE SCHEMA app")
        db.execute("CREATE TABLE app.events (id text,rev int,value int)")
        db.execute("CREATE VIEW app.cells AS SELECT DISTINCT ON (id) id,value FROM app.events ORDER BY id,rev DESC")
        db.execute("CREATE TABLE app.jobs (size int,revision int)")
        db.execute("CREATE VIEW app.driver AS SELECT 'i'::text AS id,* FROM app.jobs ORDER BY revision DESC LIMIT 1")
        db.execute("INSERT INTO app.events SELECT i::text,0,2 FROM generate_series(0,%s) AS g(i)", (size - 1,))
        db.execute("INSERT INTO app.jobs VALUES (%s,0)", (size,))
        install(db, app)
        db.execute("CREATE INDEX test_desired ON desired (owner)")
        url = make_conninfo(mz, dbname=db.info.dbname)
        rev = 0

        def edit(changes):
            nonlocal rev
            rev += 1
            with db.transaction():
                for key, value in changes.items():
                    if key == "driver":
                        db.execute("INSERT INTO app.jobs VALUES (%s,%s)", (value, rev))
                    else:
                        db.execute("INSERT INTO app.events VALUES (%s,%s,%s)", (str(key), rev, value))

        def rows(query, *args):
            return db.execute(query, args).fetchall()

        async with await engine.connect(url) as writer, feed(url) as stream:

            async def tick(worker):
                # Step a single SQL notification through a controlled cut.
                # A reservation and its provider answer count as one exchange.
                hints = rows("SELECT * FROM dispatch ORDER BY kind, resource LIMIT 1")
                if not hints:
                    return False
                hint = hints[0]
                await engine.step(writer, worker, app, hint)
                await publish(writer, await anext(stream))
                if hint[0] == "reserve":
                    [delivery] = rows("SELECT * FROM dispatch WHERE kind='deliver'")
                    await engine.step(writer, worker, app, delivery)
                    await publish(writer, await anext(stream))
                return True

            async def drain(worker, limit=200, *, prune=False):
                for _ in range(limit):
                    if not await tick(worker):
                        if prune:
                            await checkpoint(writer)
                            while await maintain(writer):
                                pass
                        return
                raise AssertionError((rows("SELECT * FROM work"), ran))

            yield rows, edit, tick, drain


def cold(values):
    state = State()
    desired = {}
    for i, v in enumerate(values):
        desired[str(i)] = f"{i}/{v}"
        state.count = i + 1
        if i == 5:
            state.parity = v % 2
            state.proposal = v if v > 10 else None
        if i == 6:
            state.parity = 0
        if v < 0:
            break
    return state.model_dump(), desired


@pytest.mark.parametrize("batch_size", [128, 0])
def test_fixture(mz, batch_size):
    async def run():
        async with lab(mz, app) as (rows, edit, _tick, drain), connection(app, batch_size=batch_size) as worker:
            values = [2] * 13

            previous = {}

            async def check(changes, expected=None):
                nonlocal previous
                for key, v in changes.items():
                    if isinstance(key, int):
                        values[key] = v
                ran.clear()
                sent.clear()
                edit(changes)
                await drain(worker)
                if expected is not None:
                    assert ran == expected
                state, desired = cold(values)
                updates = {
                    k: desired.get(k) for k in desired.keys() | previous.keys() if desired.get(k) != previous.get(k)
                }
                assert len(sent) == len(updates)
                assert {op.key: op.target for op in sent} == updates
                previous = desired
                assert rows("SELECT value FROM workflow_outputs") == [(state,)]
                assert dict(rows("SELECT subkey,payload::jsonb FROM desired")) == desired
                assert dict(rows("SELECT subkey,target::jsonb FROM confirmed WHERE target IS NOT NULL")) == desired
                assert not rows("SELECT * FROM dispatch")

            await check({}, list(range(13)))
            await check({"driver": 13}, [])
            assert not sent
            await check({5: 4}, [5])
            assert [o.target for o in sent] == ["5/4"]
            await check({5: 3}, [5, 6])
            await check({5: 6, 10: 11}, [5, 6, 10])
            await check({5: 12}, list(range(5, 13)))
            await check({5: -1}, [5])
            assert len([o for o in sent if o.target is None]) == 7
            if batch_size:
                await drain(worker, prune=True)
                assert set(rows("SELECT eid FROM evaluations")) == set(rows("SELECT eid FROM members"))
                rng = Random(41)
                for _ in range(12):
                    await check({rng.randrange(13): rng.choice([-1, 2, 3, 15]), 5: rng.randrange(1, 17)})

    asyncio.run(run())
