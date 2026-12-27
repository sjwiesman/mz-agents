"""Several workers in one process, on real threads, a real socket and Materialize.

The simulator covers orders and faults. Threads and the buffers of a socket exist only here.
"""

import asyncio
import threading
import time
from datetime import timedelta
from decimal import Decimal, localcontext

import pytest
from pydantic import BaseModel
from websockets.asyncio.client import connect
from websockets.exceptions import ConnectionClosedError

from examples.sandbox import sandbox
from mz_workflows import App, Ctx, per_worker


class Order(BaseModel):
    id: str
    size: int


def setup(count: int):
    def create(db):
        db.execute("CREATE TABLE app.orders (id text, size int)")
        for i in range(count):
            db.execute("INSERT INTO app.orders VALUES (%s, %s)", [f"{i:03}", i])

    return create


def run(app: App, count: int, check, **options):
    async def main():
        async with asyncio.timeout(80), sandbox(app, setup(count), **options) as demo:
            await check(demo)

    asyncio.run(main())


async def until(demo, condition):
    while not condition():
        await asyncio.sleep(0.02)


@pytest.mark.parametrize("each", [1, 8])
def test_a_worker_that_blocks_holds_up_only_itself(each):
    """Eight handlers block their thread at once. With eight workers they overlap, and with one they cannot."""
    app, spans, homes = App("blocked"), [], set()
    source = app.view("app.orders", "id", Order)

    @app.observable(timeout=timedelta(seconds=20))
    async def nap(id: str) -> str:
        start = time.monotonic()
        # This is wrong in an async handler, and the other workers must not suffer from it.
        time.sleep(0.3)
        spans.append((start, time.monotonic()))
        homes.add(threading.get_ident())
        return id

    @app.workflow(over=source, uses=[nap])
    async def rest(ctx: Ctx, order: Order) -> str:
        return await ctx.call(nap, order.id)

    async def check(demo):
        await demo.expect({f"rest:{i:03}": f"{i:03}" for i in range(8)})

    run(app, 8, check, each=each)
    together = max(sum(start <= at < end for start, end in spans) for at, _ in spans)
    assert (together, len(homes)) == (1, 1) if each == 1 else (together > 4 and len(homes) > 4)


def test_long_frames_of_many_workers_arrive_whole():
    app = App("long")
    source = app.view("app.orders", "id", Order)

    @app.observable()
    async def write(size: int) -> str:
        return "x" * (size * 300_000)

    @app.workflow(over=source, uses=[write])
    async def measure(ctx: Ctx, order: Order) -> int:
        return len(await ctx.call(write, order.size))

    async def check(demo):
        await demo.expect({f"measure:{i:03}": i * 300_000 for i in range(8)})

    run(app, 8, check, each=4)


def test_each_worker_has_its_own_clients_and_the_settings_of_the_import():
    app, made = App("own"), []
    source = app.view("app.orders", "id", Order)

    class Client:
        def __init__(self):
            self.loop = asyncio.get_running_loop()
            made.append(self)

    client = per_worker(Client)

    @app.observable(start=client)
    async def third(id: str) -> str:
        # The other workers get a turn, so that they share the work.
        await asyncio.sleep(0.05)
        assert client() is client() and client().loop is asyncio.get_running_loop()
        return str(Decimal(1) / 3)

    @app.workflow(over=source, uses=[third])
    async def divide(ctx: Ctx, order: Order) -> str:
        return await ctx.call(third, order.id)

    async def check(demo):
        await demo.expect({f"divide:{i:03}": "0.33333" for i in range(12)})

    with localcontext() as context:
        context.prec = 5
        run(app, 12, check, each=4)
    assert len(made) == 4 and len({id(c.loop) for c in made}) == 4


def test_the_last_words_of_a_process_count():
    """Four workers answer at the same time, and the process leaves at once."""
    app, acting, answer = App("last"), [], threading.Event()
    source = app.view("app.orders", "id", Order)

    @app.action(key="self")
    async def send(id: str) -> str:
        acting.append(id)
        while not answer.is_set():
            await asyncio.sleep(0.01)
        return id

    @app.workflow(over=source, commit=[send])
    async def ship(ctx: Ctx, order: Order) -> str:
        return await ctx.commit(send, order.id)

    async def check(demo):
        await until(demo, lambda: len(acting) == 4)
        demo.stopping.set()
        await asyncio.sleep(0.2)
        answer.set()
        await asyncio.gather(*demo.workers)
        history = "SELECT owner, result FROM operation_history ORDER BY owner"
        sent = [(f"ship:{i:03}", f'"{i:03}"') for i in range(4)]
        await until(demo, lambda: demo.rows(history) == sent)

    run(app, 4, check, each=4)


def test_a_worker_of_an_older_sdk_hears_that_it_has_to_upgrade():
    app = App("old")
    source = app.view("app.orders", "id", Order)

    @app.workflow(over=source)
    async def rest(ctx: Ctx, order: Order) -> str:
        return order.id

    async def check(demo):
        async with connect(demo.address) as socket:
            with pytest.raises(ConnectionClosedError, match="upgrade its SDK"):
                await socket.recv()

    run(app, 0, check)
