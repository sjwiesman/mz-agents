"""An engine that keeps nothing, on a runtime that outlives it.

The runtime is the one of tests/host.py. Here it reads the relations from Materialize, and its outputs are there
too, as with the real one. Each engine is a new one that knows nothing of the last.
"""

import asyncio
import json
import os
import signal
import subprocess
import tempfile
from collections import Counter
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass, field
from datetime import timedelta
from pathlib import Path
from random import Random
from typing import LiteralString, cast

import psycopg
import pytest
from psycopg.conninfo import make_conninfo
from pydantic import BaseModel

from mz_workflows import ActionCtx, App, Ctx
from mz_workflows.sdk.worker import serve
from mz_workflows_runtime.deployment import DeployError, install, prepare, publish
from mz_workflows_runtime.host import OUTPUTS, Superseded
from mz_workflows_runtime.listener import database_time, resume
from mz_workflows_runtime.prefix import connect
from mz_workflows_runtime.registry import load
from mz_workflows_runtime.sources import sources
from tests.host import Changes, Crash, Runtime, environment, relations, shaped
from tests.reference.db import scratch


class Order(BaseModel):
    id: str
    boxes: int


@dataclass
class Shop:
    """The services that the application calls. They outlive every engine and every worker."""

    random: Random = field(default_factory=lambda: Random(0))
    slow: float = 0
    # What each operation got as its first answer. A repeat gets the same.
    booked: dict[str, str] = field(default_factory=dict)
    # The operation of each message. This service would send a repeat again.
    told: list[tuple[str, str]] = field(default_factory=list)

    async def pause(self):
        await asyncio.sleep(self.random.random() * self.slow)

    def app(self) -> App:
        app = App("shop")
        orders = app.view("app.orders", "id", Order)

        @app.observable(ttl=timedelta(hours=1))
        async def weather(id: str) -> str:
            await self.pause()
            return "fair"

        @app.action(key="id", idempotent=True)
        async def book(ctx: ActionCtx, order: Order) -> str:
            await self.pause()
            self.booked.setdefault(ctx.id, f"{order.id}x{order.boxes}")
            await self.pause()
            return self.booked[ctx.id]

        @book.update
        async def change(ctx: ActionCtx, receipt: str, order: Order) -> str:
            await self.pause()
            return self.booked.setdefault(ctx.id, f"{order.id}x{order.boxes}")

        @book.undo
        async def release(ctx: ActionCtx, receipt: str) -> None:
            self.booked.setdefault(ctx.id, "released " + receipt)

        @app.action(key="self")
        async def tell(ctx: ActionCtx, id: str) -> str:
            await self.pause()
            self.told.append((ctx.id, id))
            await self.pause()
            return "told " + id

        @app.workflow(over=orders, uses=[weather], maintain=[book], commit=[tell])
        async def ship(ctx: Ctx, order: Order) -> str:
            sky = await ctx.call(weather, order.id)
            held = await ctx.maintain(book, order)
            return f"{held}, {sky}, {await ctx.commit(tell, order.id)}"

        return app


def tables(db: psycopg.Connection):
    """The outputs of the runtime. One insert carries a whole commit, so they change together."""
    db.execute("CREATE SCHEMA fake")
    db.execute("CREATE TABLE fake.log (name text, fields jsonb, diff bigint)")
    casts = {
        "text": "fields ->> {0}",
        "bigint": "(fields ->> {0})::bigint",
        "boolean": "(fields -> {0})::bigint = 1",
        "jsonb": "fields -> {0}",
    }
    for schema, outputs in OUTPUTS.items():
        db.execute(cast(LiteralString, f"CREATE SCHEMA {schema}"))
        for name, columns in outputs.items():
            picked = [
                f"{casts[kind].format(i)} AS {label}"
                for i, (label, kind) in enumerate(column.split(" ", 1) for column in columns.split(", "))
            ]
            query = f"""
                CREATE VIEW {schema}.{name} AS SELECT {", ".join(picked)}
                FROM (SELECT fields FROM fake.log WHERE name = '{name}' GROUP BY fields HAVING sum(diff) > 0) held
            """
            db.execute(cast(LiteralString, query))


@dataclass
class Demo:
    db: psycopg.Connection
    world: Shop
    # The other side of a fake runtime. A real one is out of reach.
    runtime: Runtime | None = None
    engines: int = 0

    def rows(self, query: LiteralString):
        return self.db.execute(query).fetchall()

    async def until(self, query: LiteralString, expected: list, seconds: float = 30):
        rows = None
        try:
            async with asyncio.timeout(seconds):
                while (rows := self.rows(query)) != expected:
                    self.person()
                    await asyncio.sleep(0.05)
        except TimeoutError:
            raise AssertionError((rows, expected, self.rows("SELECT * FROM mw.waiting_requests"))) from None

    def person(self):
        """Find out about each open message, send it if it was never sent, and write down that it was."""
        for operation, key in self.rows(
            "SELECT operation, action_key FROM mw.unknown_outcomes WHERE action = 'tell' "
            "AND operation NOT IN (SELECT operation FROM mw.settlements)"
        ):
            if operation not in dict(self.world.told):
                self.world.told.append((operation, key))
            self.db.execute(
                "INSERT INTO mw.settlements (operation, receipt) VALUES (%s, %s)",
                (operation, json.dumps("told " + key)),
            )

    @asynccontextmanager
    async def engine(self, workers: int = 2):
        """One engine with its workers, which end with it like containers do."""
        self.engines += 1
        app = self.world.app()
        async with resume(
            app.build_artifact(), workers=workers, shards=3, apart=self.engines % 2 == 1, timeout=40
        ) as address:
            work = [asyncio.create_task(serve(app, address)) for _ in range(workers)]
            try:
                yield
            finally:
                for task in work:
                    task.cancel()
                await asyncio.gather(*work, return_exceptions=True)


@asynccontextmanager
async def durable(mz: str, orders: dict[str, int]):
    world = Shop()
    with scratch(mz) as db, tempfile.TemporaryDirectory(dir="/tmp") as folder:
        url = make_conninfo(mz, dbname=db.info.dbname)
        db.execute("SET transaction_isolation='strict serializable'")
        db.execute("CREATE SCHEMA app")
        db.execute("CREATE TABLE app.orders (id text, boxes int)")
        for order in orders.items():
            db.execute("INSERT INTO app.orders VALUES (%s, %s)", order)
        install(db, world.app().build_artifact(), durable=True)
        tables(db)
        publish(db)
        found = sources(load(world.app().build_artifact()))
        async with await connect(url) as clock, await connect(url) as log:

            async def write(_: int, changes: Changes):
                rows = [
                    (name, json.dumps([*spread(key), *spread(value)]), diff)
                    for name, found in changes.items()
                    for (key, value), _, diff in found
                ]
                if rows:
                    values = ",".join(["(%s, %s::jsonb, %s)"] * len(rows))
                    query = f"INSERT INTO fake.log VALUES {values}"
                    await log.execute(query, [field for row in rows for field in row])

            async def source() -> AsyncIterator[tuple[int, Changes]]:
                pending: Changes = {}
                begun = False
                async with await connect(url) as conn:
                    query = cast(LiteralString, f"SUBSCRIBE ({relations(found)}) WITH (PROGRESS)")
                    async for stamp, progress, diff, name, cells in conn.cursor().stream(query):
                        if not progress:
                            row = shaped(found[name].shape, json.loads(cells))
                            pending.setdefault(name, []).append((row, int(stamp), int(diff)))
                        elif not begun:
                            begun = True  # The snapshot comes after this one.
                        else:
                            yield int(stamp), pending
                            pending = {}

            runtime = Runtime(lambda: database_time(clock), source)
            runtime.watchers.append(write)
            async with runtime.serve(Path(folder) / "ddir.sock") as env:
                with environment(env):
                    yield Demo(db, world, runtime)


def spread(part) -> tuple:
    return part if isinstance(part, tuple) else (part,)


ANSWERS = "SELECT owner, value FROM mw.workflow_outputs ORDER BY owner"
SETTLED = "SELECT count(*) FROM mw.unknown_outcomes"


def answer(id: str, boxes: int) -> tuple[str, str]:
    return f"ship:{id}", f"{id}x{boxes}, fair, told {id}"


def test_a_new_engine_repeats_nothing(mz):
    async def run():
        async with durable(mz, {"A": 1, "B": 2}) as demo, asyncio.timeout(90):
            async with demo.engine():
                await demo.until(ANSWERS, [answer("A", 1), answer("B", 2)])
                history = demo.rows("SELECT operation, status FROM mw.operation_history ORDER BY 1")
                assert len(history) == 4 and {status for _, status in history} == {"result"}
                [(session,)] = demo.rows("SELECT session FROM mw_introspection.runtimes")
                assert demo.rows("SELECT active, workers FROM mw.builds") == [(True, 2)]
            booked, told = dict(demo.world.booked), list(demo.world.told)
            # This happens while nobody is there.
            demo.db.execute("INSERT INTO app.orders VALUES ('C', 3)")
            demo.db.execute("DELETE FROM app.orders WHERE id = 'A'")
            async with demo.engine():
                await demo.until(ANSWERS, [answer("B", 2), answer("C", 3)])
                await demo.until(
                    "SELECT count(*) FROM mw.operation_history WHERE kind = 'maintain' AND target IS NULL",
                    [(1,)],
                )
                assert demo.rows("SELECT session FROM mw_introspection.runtimes") == [(session,)]
            assert demo.world.told[:2] == told and [key for _, key in demo.world.told[2:]] == ["C"]
            assert booked.items() <= demo.world.booked.items()
            assert sorted(set(demo.world.booked.values()) - set(booked.values())) == ["Cx3", "released Ax1"]

    asyncio.run(run())


@pytest.mark.parametrize("seed", range(4))
def test_an_engine_can_end_at_any_commit(mz, seed):
    async def run():
        random = Random(seed)
        orders = {f"K{i}": i + 1 for i in range(5)}
        async with durable(mz, orders) as demo, asyncio.timeout(240):
            runtime = demo.runtime
            assert runtime
            demo.world.random, demo.world.slow = random, 0.15
            changed = False
            for _ in range(12):
                target, when = runtime.commits + random.randint(1, 40), random.choice(["before", "after"])
                kind = random.choice(["commit", "commit", "moment"])

                def fault(number: int, now: str, target=target, when=when, kind=kind):
                    if kind == "commit" and number >= target and now == when:
                        raise Crash

                runtime.fault = fault
                with suppress(TimeoutError, BaseExceptionGroup, Exception):
                    async with asyncio.timeout(None if kind == "commit" else random.random() * 3), demo.engine():
                        while True:
                            demo.person()
                            await asyncio.sleep(0.05)
                if not changed and random.random() < 0.3:
                    changed = True
                    demo.db.execute("UPDATE app.orders SET boxes = 50 WHERE id = 'K0'")
            if not changed:
                demo.db.execute("UPDATE app.orders SET boxes = 50 WHERE id = 'K0'")
            runtime.fault = lambda number, when: None
            async with demo.engine():
                await demo.until(ANSWERS, [answer(id, n) for id, n in ({**orders, "K0": 50}).items()], 60)
                await demo.until(SETTLED, [(0,)])
                await demo.until("SELECT count(*) FROM mw_introspection.running", [(0,)])
            assert demo.engines == 13
            # Nobody was told twice, whether by a worker or by the person.
            assert Counter(key for _, key in demo.world.told) == Counter(list(orders))
            # One operation for each target. The service saw some of them more than once, with the same ID.
            assert set(Counter(demo.world.booked.values()).values()) == {1}, demo.world.booked

    asyncio.run(run())


def test_the_second_engine_ends_the_first(mz):
    async def run():
        async with durable(mz, {"A": 1}) as demo, asyncio.timeout(60):

            async def first():
                async with demo.engine():
                    await asyncio.Event().wait()

            task = asyncio.create_task(first())
            await demo.until(ANSWERS, [answer("A", 1)])
            async with demo.engine():
                demo.db.execute("INSERT INTO app.orders VALUES ('B', 2)")
                await demo.until(ANSWERS, [answer("A", 1), answer("B", 2)])
                with pytest.raises(BaseExceptionGroup) as raised:
                    await task
                assert raised.group_contains(Superseded, depth=None)
            assert Counter(key for _, key in demo.world.told) == {"A": 1, "B": 1}

    asyncio.run(run())


def test_no_process_goes_on_without_the_others(mz):
    async def run():
        async with durable(mz, {"A": 1}) as demo, asyncio.timeout(60):

            def children() -> list[int]:
                found = subprocess.run(["pgrep", "-P", str(os.getpid()), "-f", "processes import run"], stdout=-1)
                return [int(line) for line in found.stdout.split()]

            with pytest.raises(BaseExceptionGroup) as raised:
                async with demo.engine():
                    await demo.until(ANSWERS, [answer("A", 1)])
                    victim, *others = children()
                    assert len(others) == 2
                    os.kill(victim, signal.SIGKILL)
                    await asyncio.Event().wait()
            assert raised.group_contains(RuntimeError, match="has ended", depth=None)
            assert not children()
            demo.db.execute("INSERT INTO app.orders VALUES ('B', 2)")
            async with demo.engine():
                await demo.until(ANSWERS, [answer("A", 1), answer("B", 2)])
            assert Counter(key for _, key in demo.world.told) == {"A": 1, "B": 1}

    asyncio.run(run())


def test_the_two_halves_of_an_installation(mz):
    with scratch(mz) as db:
        db.execute("CREATE SCHEMA app")
        db.execute("CREATE TABLE app.orders (id text, boxes int)")
        install(db, Shop().app().build_artifact(), durable=True)
        with pytest.raises(DeployError, match="Has the engine started"):
            publish(db)
    with scratch(mz) as db:
        prepare(db)
        with pytest.raises(ValueError, match="without prepare"):
            install(db, Shop().app().build_artifact(), durable=True)
