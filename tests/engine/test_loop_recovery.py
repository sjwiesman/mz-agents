"""Private batches, skipped nested spans and late input changes at a real pin."""

import asyncio
from random import Random

import pytest
from websockets.exceptions import ConnectionClosed

from mz_workflows import App, Continue, Ctx, Stop
from mz_workflows.protocol import runtime_pb2 as pb
from mz_workflows.runtime import engine
from tests.engine.test_effects import connection
from tests.engine.test_loops import Cell, Driver, lab, ran

app = App("nested")
driver = app.view("app.driver", "id", Driver)
cells = app.view("app.cells", "id", Cell)
outer_calls: list[int] = []


async def inner(ctx: Ctx, i: int, state: int, length: int) -> Continue[int] | Stop[int]:
    ran.append(i)
    v = ctx.rows(cells)[str(i)].value
    total = state + v % 2
    return Stop(total) if i + 1 == length or v < 0 else Continue(total)


async def outer(ctx: Ctx, i: int, state: int, length: int) -> Continue[int] | Stop[int]:
    outer_calls.append(i)
    if i == 2:
        state = await ctx.loop("inner", init=0, inputs=length, transition=inner)
    return Stop(state) if i == 4 else Continue(state)


@app.compute(reads=[cells], loops=[outer, inner])
async def total(ctx: Ctx, length: int) -> int:
    return await ctx.loop("outer", init=0, inputs=length, transition=outer)


@app.workflow(over=driver, calls=[total])
async def decide(ctx: Ctx, row: Driver) -> int:
    return await ctx.compute(total, row.size)


class Interrupt:
    """Lose a private postorder batch just before it reaches the writer."""

    def __init__(self, socket, expire):
        self.socket = socket
        self.expire = expire

    async def send(self, data):
        await self.socket.send(data)

    async def recv(self):
        data = await self.socket.recv()
        frame = pb.Frame.FromString(data)
        if frame.HasField("result"):
            assert len(frame.result.nodes) > 1
            if self.expire:
                async with asyncio.timeout(0):
                    await asyncio.Event().wait()
            await self.socket.close()
            return await self.socket.recv()
        return data


def test_nested_repair(mz, monkeypatch):
    async def run():
        async with lab(mz, app, size=6) as (rows, edit, tick, drain):
            for expire in (True, False):
                async with connection(app, batch_size=4) as socket:
                    with pytest.raises(TimeoutError if expire else ConnectionClosed):
                        await tick(Interrupt(socket, expire))
                assert not rows("SELECT * FROM latest")
                assert not rows("SELECT * FROM known_seeds")
            async with connection(app) as socket:
                ran.clear()
                await drain(socket)
                assert ran == list(range(6))
                assert rows("SELECT value FROM workflow_outputs") == [(0,)]
                ran.clear()
                outer_calls.clear()
                edit({3: 4})
                await drain(socket)
                assert ran == [3] and not outer_calls

                # Race the root's cached helper and the replacement leaf
                # separately. Neither stale proof may reach publication.
                for change, late in [({"driver": 6}, {5: 3}), ({5: 4}, {5: 5})]:
                    edit(change)
                    original = engine.append

                    async def race(db, job, proofs, late=late, original=original):
                        edit(late)
                        await original(db, job, proofs)

                    with monkeypatch.context() as patch:
                        patch.setattr(engine, "append", race)
                        assert await tick(socket)
                    assert not rows("SELECT * FROM publishable")
                    await drain(socket)
                    assert rows("SELECT value FROM workflow_outputs") == [(1,)]
                values = [2, 2, 2, 4, 2, 5]
                rng = Random(71)
                for _ in range(12):
                    key = rng.randrange(len(values))
                    values[key] = rng.choice([-1, 2, 3, 4])
                    edit({key: values[key]})
                    await drain(socket)
                    expected = 0
                    for v in values:
                        expected += v % 2
                        if v < 0:
                            break
                    assert rows("SELECT value FROM workflow_outputs") == [(expected,)]
                    assert not rows("SELECT * FROM dispatch")

    asyncio.run(run())
