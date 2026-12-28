"""Another build takes over while the runtime keeps running and orders keep coming."""

import asyncio
import re
import subprocess
from collections import Counter
from contextlib import asynccontextmanager

import pytest
from psycopg.conninfo import make_conninfo
from pydantic import BaseModel

from examples.sandbox import sandbox
from mz_workflows import App, Ctx
from mz_workflows.sdk import process
from mz_workflows.sdk.worker import serve
from mz_workflows_runtime.deployment import DeployError, activate, connected, deploy
from tests.ddir.test_cli import runtime
from tests.ddir.test_providers import setup
from tests.ddir.test_unknown import Order, until

pytestmark = pytest.mark.usefixtures("mz")
BUILDS = "SELECT active, workers FROM builds ORDER BY active"


class Parcel(BaseModel):
    order: str


def shop(version: int, sent: list[str], shelves: dict[str, int] | None = None) -> App:
    """Each version answers with its own number. The parcel and the shelf belong to the order."""
    app = App(f"shop {version}")
    source = app.view("app.orders", "id", Order)
    shelves = {} if shelves is None else shelves

    @app.action(key="order")
    async def ship(parcel: Parcel) -> str:
        await asyncio.sleep(0.01)
        sent.append(parcel.order)
        return f"parcel {len(sent)}"

    @app.action(key="order")
    async def shelf(parcel: Parcel) -> str:
        shelves[parcel.order] = version
        return parcel.order

    @shelf.undo
    async def clear(receipt: str) -> None:
        del shelves[receipt]

    @app.workflow(over=source, commit=[ship], maintain=[shelf])
    async def fulfil(ctx: Ctx, order: Order) -> str:
        await ctx.maintain(shelf, Parcel(order=order.id))
        await ctx.commit(ship, Parcel(order=order.id))
        return f"{order.zone} {version}"

    return app


@asynccontextmanager
async def serving(app: App, address: str, workers: int = 1, code: str | None = None):
    tasks = [asyncio.create_task(serve(app, address, code=code)) for _ in range(workers)]
    try:
        yield tasks
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


async def ready(demo, fingerprint: str, workers: int = 1):
    async with asyncio.timeout(20):
        while connected(demo.db, fingerprint) != workers:
            await asyncio.sleep(0.05)


def test_a_deploy_under_load_loses_nothing_and_repeats_nothing():
    async def run():
        sent, shelves = [], {}
        one, two = shop(1, sent, shelves), shop(2, sent, shelves)
        n, busy = 0, True

        async def customers():
            nonlocal n
            while busy:
                n += 1
                demo.db.execute("INSERT INTO app.orders (id, zone) VALUES (%s, 'North')", (f"o{n}",))
                if n % 7 == 0:
                    demo.db.execute("DELETE FROM app.orders WHERE id = %s", (f"o{n - 3}",))
                await asyncio.sleep(0.2)

        async with sandbox(one, setup, workers=2) as demo, asyncio.timeout(170):
            load = asyncio.create_task(customers())
            await asyncio.sleep(1)
            assert deploy(demo.db, two.build_artifact()) == two.fingerprint
            async with serving(two, demo.address, 2):
                await ready(demo, two.fingerprint, 2)
                # There, back again, and there.
                for ordinal, app in enumerate((two, one, two), 1):
                    activate(demo.db, app.fingerprint)
                    await until(
                        demo,
                        "SELECT activation_n, fingerprint FROM mw_introspection.capacity",
                        [(ordinal, app.fingerprint)],
                    )
                    await asyncio.sleep(2)
                busy = False
                await load
                left = {f"{row[0]}" for row in demo.rows("SELECT id FROM app.orders")}
                async with asyncio.timeout(120):
                    while len(demo.rows("SELECT owner FROM workflow_outputs")) != len(left):
                        await asyncio.sleep(0.1)
                await demo.expect({f"fulfil:{key}": f"{'West' if key == 'A' else 'North'} 2" for key in left})
                assert n > 20 and set(Counter(sent).values()) == {1}
                assert left <= set(sent)
                assert shelves.keys() == left
                assert demo.rows("SELECT * FROM failures") == demo.rows("SELECT * FROM unknown_outcomes") == []

    asyncio.run(run())


def test_the_new_build_gets_a_chance_at_what_the_old_one_failed():
    async def run():
        def app(version: int) -> App:
            app = App(f"v{version}")
            source = app.view("app.orders", "id", Order)

            @app.workflow(over=source)
            async def ship(ctx: Ctx, order: Order) -> str:
                if version == 1:
                    raise ValueError
                return order.zone

            return app

        async with sandbox(app(1), setup) as demo, asyncio.timeout(60):
            await until(demo, "SELECT kind FROM failures", [("raised",)])
            build = deploy(demo.db, app(2).build_artifact())
            # Nothing can run it yet.
            with pytest.raises(DeployError, match="no worker"):
                activate(demo.db, build)
            async with serving(app(2), demo.address):
                await ready(demo, build)
                assert demo.rows(BUILDS) == [(False, 1), (True, 1)]
                activate(demo.db, build)
                await until(demo, "SELECT kind FROM failures", [])
                await demo.expect({"ship:A": "West"})

    asyncio.run(run())


def test_who_may_serve(monkeypatch):
    async def run():
        one, two = shop(1, []), shop(2, [])
        async with sandbox(one, setup, workers=2) as demo, asyncio.timeout(60):
            await demo.expect({"fulfil:A": "West 1"})
            with pytest.raises(Exception, match="is not deployed"):
                await serve(two, demo.address)
            deploy(demo.db, two.build_artifact())
            async with serving(two, demo.address, code="x"):
                await ready(demo, two.fingerprint)
                with pytest.raises(Exception, match="change the build"):
                    await serve(two, demo.address, code="y")
                # One without room waits for it.
                monkeypatch.setattr(process, "FULL", 0.1)
                async with serving(two, demo.address, code="x"):
                    await ready(demo, two.fingerprint, 2)
                    third = asyncio.create_task(serve(two, demo.address, code="x"))
                    await asyncio.sleep(0.5)
                    await ready(demo, two.fingerprint, 2)
                await asyncio.sleep(0.5)
                await ready(demo, two.fingerprint, 2)
                third.cancel()
            await ready(demo, two.fingerprint, 0)

    asyncio.run(run())


def test_a_worker_that_leaves_ends_its_action_and_makes_room():
    async def run():
        acting, answer, sent = asyncio.Event(), asyncio.Event(), []
        app = App("shop")
        source = app.view("app.orders", "id", Order)

        @app.action(key="order")
        async def ship(parcel: Parcel) -> str:
            sent.append(parcel.order)
            acting.set()
            await answer.wait()
            return "sent"

        @app.workflow(over=source, commit=[ship])
        async def fulfil(ctx: Ctx, order: Order) -> str:
            return await ctx.commit(ship, Parcel(order=order.id))

        # There is room for one worker.
        async with sandbox(app, setup) as demo, asyncio.timeout(60):
            await acting.wait()
            await demo.stop()
            await until(demo, "SELECT owner FROM unknown_outcomes", [("fulfil:A",)])
            acting.clear()
            demo.db.execute("INSERT INTO app.orders (id, zone) VALUES ('B', 'North')")
            stop = asyncio.Event()
            old = asyncio.create_task(serve(app, demo.address, stop=stop))
            await acting.wait()
            stop.set()
            await ready(demo, app.fingerprint, 0)
            assert demo.rows("SELECT admitted, busy FROM mw_introspection.capacity") == [(0, 0)]
            assert demo.rows("""
                SELECT s.draining_at IS NOT NULL, a.handler, a.driver_key
                FROM mw_introspection.slots s JOIN mw_introspection.running USING (session, slot)
                JOIN mw_introspection.service_attempts a USING (session, slot, assigned_at)
            """) == [(True, "ship", "B")]
            async with serving(app, demo.address):
                await ready(demo, app.fingerprint)
                assert not old.done()
                answer.set()
                # It returns, because the runtime closed the connection normally.
                await old
                await until(demo, "SELECT owner, value FROM workflow_outputs", [("fulfil:B", "sent")])
                # Only the worker that was cancelled left a doubt.
                assert demo.rows("SELECT owner FROM unknown_outcomes") == [("fulfil:A",)]
                assert sent == ["A", "B"]

    asyncio.run(run())


def test_a_build_that_cannot_take_over_is_refused():
    def renamed(target: type, shelf: bool = True) -> App:
        app = App("other")
        source = app.view("app.orders", "id", Order)

        async def ship(parcel) -> str:
            raise AssertionError

        ship.__annotations__["parcel"] = target
        send = app.action(key="self" if target is str else "order")(ship)

        @app.workflow(over=source, commit=[send])
        async def fulfil(ctx: Ctx, order: Order) -> str:
            return ""

        return app

    async def run():
        async with sandbox(shop(1, []), setup) as demo, asyncio.timeout(60):
            await demo.expect({"fulfil:A": "West 1"})
            with pytest.raises(DeployError, match="action ship: its target"):
                deploy(demo.db, renamed(str).build_artifact())
            with pytest.raises(DeployError, match="no build"):
                activate(demo.db, "unknown")
            # The shelf of A is still there, and nothing in this build could clear it.
            build = deploy(demo.db, renamed(Parcel).build_artifact())
            with pytest.raises(DeployError, match="action shelf: 1 of its operations"):
                activate(demo.db, build)
            assert demo.rows("SELECT count(*) FROM activations") == [(1,)]

    asyncio.run(run())


def test_an_action_does_not_become_idempotent_by_going_back():
    """A call that the second build lost had no ID that the provider knows, so the first one must not repeat it."""

    def app(version: int) -> App:
        app = App(f"v{version}")
        source = app.view("app.orders", "id", Order)

        @app.action(key="order", idempotent=version == 1)
        async def ship(parcel: Parcel) -> str:
            return "sent"

        @app.workflow(over=source, commit=[ship])
        async def fulfil(ctx: Ctx, order: Order) -> str:
            return await ctx.commit(ship, Parcel(order=order.id))

        return app

    async def run():
        async with sandbox(app(1), setup) as demo, asyncio.timeout(60):
            await demo.expect({"fulfil:A": "sent"})
            activate(demo.db, deploy(demo.db, app(2).build_artifact()), force=True)
            with pytest.raises(DeployError, match="action ship: it became idempotent"):
                activate(demo.db, app(1).fingerprint, force=True)
            assert demo.rows("SELECT count(*) FROM activations") == [(2,)]

    asyncio.run(run())


def test_a_hold_that_the_new_build_cannot_undo_waits_for_the_old_one():
    async def run():
        shelves: dict[str, int] = {}
        one, other = shop(1, [], shelves), App("no shelves")
        source = other.view("app.orders", "id", Order)

        @other.workflow(over=source)
        async def fulfil(ctx: Ctx, order: Order) -> str:
            return "nothing"

        async with sandbox(one, setup) as demo, asyncio.timeout(100):
            await demo.expect({"fulfil:A": "West 1"})
            build = deploy(demo.db, other.build_artifact())
            async with serving(other, demo.address):
                await ready(demo, build)
                activate(demo.db, build, force=True)
                await until(demo, "SELECT value FROM workflow_outputs", [("nothing",)])
                await until(demo, "SELECT kind, name FROM failures", [("unanswered", "shelf")])
                assert shelves == {"A": 1}
                demo.db.execute("DELETE FROM app.orders")
                activate(demo.db, one.fingerprint)
                await until(demo, "SELECT kind, name FROM failures", [])
                async with asyncio.timeout(20):
                    while shelves:
                        await asyncio.sleep(0.05)

    asyncio.run(run())


def test_the_commands(tmp_path):
    async def call(*args) -> tuple[int | None, str]:
        async with runtime(*args, stderr=subprocess.STDOUT) as process:
            output, _ = await process.communicate()
            return process.returncode, output.decode().strip()

    async def run():
        one, two = shop(1, []), shop(2, [])
        artifact = tmp_path / "two.pb"
        artifact.write_bytes(two.build_artifact())
        async with sandbox(one, setup) as demo, asyncio.timeout(90):
            await demo.expect({"fulfil:A": "West 1"})
            url = make_conninfo(demo.db.info.dsn, password=demo.db.info.password)
            assert await call("deploy", str(artifact), "--url", url) == (0, two.fingerprint)
            code, message = await call("activate", two.fingerprint, "--url", url, "--wait", "0")
            assert code == 1 and re.fullmatch(r"no worker of build \w+ is connected", message)
            async with serving(two, demo.address):
                assert await call("activate", two.fingerprint, "--url", url) == (0, "")
                await until(demo, BUILDS, [(False, 1), (True, 1)])
                await until(demo, "SELECT value FROM workflow_outputs", [("West 2",)])
            # Without a worker nothing would run, but somebody insists.
            assert (await call("activate", one.fingerprint, "--url", url, "--force"))[0] == 0
            await until(demo, "SELECT value FROM workflow_outputs", [("West 1",)])

    asyncio.run(run())
