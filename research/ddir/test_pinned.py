"""Resolve new questions against retained scalar outputs without advancing source time."""

import asyncio
from pathlib import Path

import pytest

from mz_workflows.runtime.codec import Update, term
from mz_workflows.runtime.engine import INPUTS, program
from mz_workflows.runtime.providers import Answer
from mz_workflows.runtime.server import ServerError, pulse, server
from research.ddir.ephemeral import query

LOOKUP = Path(__file__).with_name("pinned.ddp").read_text()
LOAD = f"load lookup width=2 rows=mw::rows blocked=mw::blocked begin\n{LOOKUP}\nlookup end-load"


def test_read_at_pin():
    async def run():
        async with server(program(1), INPUTS) as db:

            async def ask(pin, seq, key, floor=10):
                row = f"feed lookup ask {seq} val={term(key)}"
                await db.request(
                    f"open\n{row} time=[{pin},{seq}]\n{row} diff=-1 time=[{pin},{seq + 1}]\n"
                    f"seal lookup ask [{floor},{seq + 1}]\nshut"
                )
                return await db.request(f"peek lookup::answers as-of [{pin},{seq}] as corgi")

            west = ("prices", "West")
            await db.advance(
                [
                    ("rows", Update(west, "4")),
                    ("rows", Update(("prices", "East"), "null")),
                    ("rows", Update(("prices", "duplicate"), "5", 2)),
                    ("blocked_sources", Update("loading")),
                ],
                10,
            )
            await db.request(LOAD)
            assert await ask(10, 1, west) == [Update(1, (0, "4"))]
            assert await ask(10, 2, ("loading", "absent")) == [Update(2, (1, ""))]
            assert await ask(10, 3, ("prices", "absent")) == [Update(3, (2, ""))]
            assert await ask(10, 4, ("prices", "East")) == [Update(4, (0, "null"))]
            assert await ask(10, 5, ("prices", "duplicate")) == [Update(5, (1, ""))]
            assert db.epoch == 10

            await db.advance([("rows", Update(west, "4", -1)), ("rows", Update(west, "5"))], 12)
            assert await ask(12, 6, west) == [Update(6, (0, "5"))]
            assert await ask(10, 7, west) == [Update(7, (0, "4"))]
            # A floor may pass the narrower source pin. It ends the reads that are not at or after it.
            await db.request("trim lookup::answers [10,7]")
            assert await db.request("peek lookup::answers as-of [10,7] as corgi") == [Update(7, (0, "4"))]
            assert await ask(12, 8, west) == [Update(8, (0, "5"))]
            with pytest.raises(ServerError):
                await db.request("peek lookup::answers as-of [10,6] as corgi")
            await db.request("drop lookup")
            await db.request("trim mw::rows 10")
            await db.request("trim mw::blocked 10")
            await db.request(LOAD)
            assert await ask(10, 1, west) == [Update(1, (0, "4"))]
            await db.request("drop lookup")
            await db.request("trim mw::rows 12")
            await db.request("trim mw::blocked 12")
            await db.request(LOAD)
            assert await ask(12, 1, west, 12) == [Update(1, (0, "5"))]
            with pytest.raises(ServerError):
                await db.request("peek lookup::answers as-of [10,1] as corgi")
            await db.request("drop lookup")

    asyncio.run(run())


def test_wait_group_at_pin():
    async def run():
        async with server(program(1), INPUTS) as db:
            waits = Path(__file__).with_name("pinned_waits.ddp").read_text()
            await db.request(f"load waits width=2 receipts=mw::receipts begin\n{waits}\nwaits end-load")

            async def group(pin, seq, *resources):
                edits = ["open"]
                for i, resource in enumerate(resources):
                    question = term((resource, "4", 1, ("quote", "A")))
                    feed = f"feed waits members tuple({seq},{i}) val={question}"
                    edits.extend([f"{feed} time=[{pin},{seq}]", f"{feed} diff=-1 time=[{pin},{seq + 1}]"])
                await db.request("\n".join([*edits, f"seal waits members [3,{seq + 1}]", "shut"]))
                return await db.request(f"peek waits::result {seq} as-of [{pin},{seq}] as corgi")

            await db.advance(
                [
                    ("bindings", Update("orders", ("quote", "@quote"))),
                    ("rows", Update(("orders", "A"), "4")),
                    ("slots", Update(1)),
                    ("capabilities", Update((0, "hold"), (1, -1))),
                ]
            )
            await db.stage(
                [
                    ("intent", Update((1, 1), (1, "", (0, "stock", (1, "hold", "A", "4", -1), 0, "", 0)))),
                    ("end", Update((1, 1), (2, "", (("quote", ""), ("4", 0, 0), 1, 0)))),
                ]
            )
            await db.advance(pulse("finish", (1, 1), (1, 2), 2))
            await db.advance(pulse("authorize", (1, 2), "first", 3))
            assert await group(3, 1, "stock") == [Update(1, (0, "", -1, ""))]
            await db.advance(
                [
                    *pulse("service_done", (1, 2), (), 4),
                    *pulse("settlements", (1, 2), (1, "null", -1), 4),
                ]
            )
            assert await group(4, 2, "stock", "other") == [Update(2, (1, "", -1, ""))]
            assert await group(4, 3, "stock") == [Update(3, (0, "first", 1, "null"))]
            assert await group(3, 4, "stock") == [Update(4, (0, "", -1, ""))]
            assert db.epoch == 4
            await db.request("drop waits")

            stock = ("stock", "4", 1, ("quote", "A"))
            other = ("other", "4", 1, ("quote", "A"))
            assert await query(db, 4, [stock, other], []) == {1: None}
            assert await query(db, 4, [stock], []) == {0: Answer("first", 1, "null", ("", ""))}
            assert await query(db, 3, [stock], []) == {0: None}
            assert db.epoch == 4

    asyncio.run(run())
