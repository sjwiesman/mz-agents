"""Only waits on the demanded prefix can authorize a provider call."""

import asyncio
from datetime import UTC, datetime
from random import Random

from mz_workflows import Continue, Ctx, Stop
from tests.engine.test_effects import connection
from tests.engine.test_loops import Cell, Driver, lab, ran, sent
from tests.reference.actions import App, Operation

app = App("waits")
driver = app.view("app.driver", "id", Driver)
cells = app.view("app.cells", "id", Cell)
observed: list[int] = []


@app.observable()
async def quote(v: int) -> int:
    observed.append(v)
    return v * 10


@app.action("maintain", key=lambda v: v.split("/")[0])
async def hold(op: Operation[str, str]) -> str:
    sent.append(op)
    return "held/" + str(op.target)


@app.action("commit", key=lambda v: v)
async def send(op: Operation[str, str]) -> str:
    sent.append(op)
    return "sent/" + str(op.target)


@app.compute()
async def freeze(ctx: Ctx, v: int) -> int:
    return v + 1


async def request(ctx: Ctx, i: int, state: str, value: int) -> Stop[str]:
    receipt, price = await ctx.all(ctx.maintain(hold, f"5/{value}"), ctx.observe(quote, value))
    frozen = await ctx.step(freeze, price)
    return Stop(await ctx.commit(send, f"{receipt}/{frozen}"))


async def page(ctx: Ctx, i: int, state: str, limit: int) -> Continue[str] | Stop[str]:
    if i in (5, 9):
        ran.append(i)
        value = ctx.rows(cells)[str(i)].value
        if value < 0:
            return Stop(state)
        if i == 5 and value > 2:
            state = await ctx.loop("request", init="", inputs=value, transition=request)
        elif i == 5 and value == 0:
            ctx.maintain(hold, "5/0")
            await ctx.sleep_until(datetime(2100, 1, 1, tzinfo=UTC))
        elif i == 9 and value == 0:
            ctx.maintain(hold, "5/collision")
        elif i == 9 and value == 1:
            await ctx.maintain(hold, "5/ambiguous")
        else:
            ctx.maintain(hold, f"{i}/{value}")
    return Stop(state) if i + 1 == limit else Continue(state)


@app.workflow(over=driver, reads=[cells], calls=[freeze], actions=[hold, send], observes=[quote], loops=[page, request])
async def decide(ctx: Ctx, row: Driver) -> str:
    return await ctx.loop("pages", init="", inputs=row.size, transition=page)


def test_nested_waits(mz):
    async def run():
        observed.clear()
        async with lab(mz, app) as (rows, edit, tick, drain):
            async with connection(app) as socket:
                await drain(socket)
                assert sorted(str(op.target) for op in sent) == ["5/2", "9/2"]
                sent.clear()
                edit({5: 3})
                assert await tick(socket)
                assert rows("SELECT provider FROM needed_calls") == [("quote",)]
                assert rows("SELECT target::jsonb FROM ready WHERE kind='maintain'") == [("5/3",)]
                edit({5: 4, 9: 7})
                assert not rows("SELECT * FROM needed_calls")
                assert not rows("SELECT * FROM ready WHERE kind='maintain'")
                assert not sent and not observed
            # Replace the worker between answers. No private cache survives.
            rng = Random(19)
            for _ in range(50):
                async with connection(app, batch_size=rng.choice([1, 4, 128])) as socket:
                    if not await tick(socket):
                        break
                if not rows("SELECT value FROM workflow_outputs WHERE value<>'\"\"'::jsonb"):
                    assert all(op.key != "9" for op in sent)
            assert observed == [4]
            assert [op.target for op in sent] == ["5/4", "held/5/4/41", "9/7"]
            assert rows("SELECT value FROM workflow_outputs") == [("sent/held/5/4/41",)]
            assert not rows("SELECT * FROM dispatch")
            sent.clear()
            async with connection(app) as socket:
                edit({9: 0})
                await drain(socket)
                assert rows("SELECT owner FROM collisions") == [("decide:i",)]
                assert not sent
                edit({9: 1})
                await drain(socket)
                assert rows("SELECT owner FROM collisions") == [("decide:i",)]
                assert not sent
                edit({5: -1})
                await drain(socket)
                assert sorted((op.key, op.target) for op in sent) == [("5", None), ("9", None)]
                assert rows("SELECT value FROM workflow_outputs") == [("",)]
                assert observed == [4]
                sent.clear()
                edit({5: 0, 9: 8})
                await drain(socket)
                assert [op.target for op in sent] == ["5/0"]
                assert rows("SELECT valid FROM decision_status") == [(False,)]
                assert rows("SELECT result::jsonb FROM confirmed WHERE kind='commit'") == [("sent/held/5/4/41",)]
                sent.clear()
                edit({5: 4})
                await drain(socket)
                assert sorted(str(op.target) for op in sent) == ["5/4", "9/8"]
                assert rows("SELECT value FROM workflow_outputs") == [("sent/held/5/4/41",)]
                assert observed == [4]

                # Supersede the guard after zero, one or both answers.
                # Each reply must remove only its own pending request.
                for value, count in enumerate(rng.sample([0, 1, 2] * 2, 6), start=10):
                    sent.clear()
                    observed.clear()
                    edit({5: value})
                    assert not rows("SELECT * FROM needed_calls")
                    assert not rows("SELECT * FROM ready WHERE kind='maintain'")
                    assert await tick(socket)
                    assert rows("SELECT target::jsonb FROM ready WHERE kind='maintain'") == [(f"5/{value}",)]
                    assert rows("SELECT provider FROM needed_calls") == [("quote",)]
                    for _ in range(count):
                        assert await tick(socket)
                    assert len(sent) + len(observed) == count
                    assert [op.target for op in sent] in ([], [f"5/{value}"])
                    assert observed in ([], [value])
                    assert len(rows("SELECT * FROM ready WHERE kind='maintain'")) == 1 - len(sent)
                    assert len(rows("SELECT * FROM needed_calls")) == 1 - len(observed)
                    assert not rows("SELECT value FROM workflow_outputs")
                    assert rows("SELECT last_value FROM decision_status") == [("sent/held/5/4/41",)]
                sent.clear()
                observed.clear()
                edit({5: 4})
                await drain(socket)
                assert not observed
                assert [op.target for op in sent] in ([], ["5/4"])
                assert rows("SELECT valid FROM decision_status") == [(True,)]
                assert rows("SELECT value FROM workflow_outputs") == [("sent/held/5/4/41",)]

    asyncio.run(run())
