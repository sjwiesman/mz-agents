"""Contracts between Python, the DDP declarations and the planner."""

import asyncio
import re
import subprocess

import pytest

from mz_workflows.ddir.admission import Leg, Proposal
from mz_workflows.ddir.codec import Update
from mz_workflows.ddir.engine import INPUTS, PROGRAM, Edge, Node, Question, Read
from mz_workflows.ddir.providers import Intent, Offer, Price, Record, Request
from mz_workflows.ddir.server import RESOLVER, binary, pulse, server


def test_inputs():
    # Every input must be sealed, including inputs with no rows this epoch.
    assert sorted(re.findall(r'\binput "(\w+)"', PROGRAM)) == list(INPUTS)


@pytest.mark.parametrize("record", [Question, Node, Read, Edge, Leg, Proposal, Intent, Offer, Price, Record, Request])
def test_field_order(record):
    fields = PROGRAM.split(f"struct {record.__name__} = {{", 1)[1].split("}", 1)[0]
    assert tuple(re.findall(r"(\w+)\s*:", fields)) == record._fields


@pytest.mark.parametrize("program", [RESOLVER, PROGRAM], ids=["resolver", "workflow"])
def test_round_trip(program, tmp_path):
    planner = binary().with_name("ddir-plan")
    if not planner.exists():
        pytest.skip("build ddir-plan alongside ddir_server")
    path = tmp_path / "mw.ddp"
    path.write_text(program)
    subprocess.run(
        [planner, "--passes", "all", "--emit-ddp", "--check-roundtrip", path], check=True, stdout=subprocess.DEVNULL
    )


def test_duplicate_and_blocked_driver():
    """Both duplicate copies disappear from rows until exactly one remains."""

    async def check():
        async with server(PROGRAM, INPUTS) as db:
            key = ("orders", "A")
            duplicate = Update(key, "null", 2)
            await db.advance(
                [
                    ("bindings", Update("orders", ("quote", "@quote"))),
                    ("rows", duplicate),
                    ("slots", Update(1)),
                    *pulse("tick", (), 1, 1),
                ]
            )
            assert not await db.peek("rows", 1, key)
            assert await db.peek("duplicates", 1, key) == [Update(key)]
            assert not await db.peek("assigned", 1)
            await db.advance(
                [
                    ("rows", Update(key, "null", -1)),
                    ("blocked_sources", Update("orders", (), 2)),
                    *pulse("tick", (), 2, 2),
                ]
            )
            assert await db.peek("rows", 2, key) == [Update(key, "null")]
            assert not await db.peek("duplicates", 2, key)
            assert not await db.peek("assigned", 2)
            await db.advance([("blocked_sources", Update("orders", (), -1)), *pulse("tick", (), 3, 3)])
            assert not await db.peek("assigned", 3)
            await db.advance([("blocked_sources", Update("orders", (), -1)), *pulse("tick", (), 4, 4)])
            assert await db.peek("assigned", 4) == [Update((1, 4), (("quote", "A"), ("quote", "null")))]

    asyncio.run(check())
