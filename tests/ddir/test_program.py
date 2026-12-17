"""Contracts between Python, the DDP declarations and the planner."""

import asyncio
import re
import subprocess

import pytest

from mz_workflows.ddir import providers
from mz_workflows.ddir.admission import GuardInput, Leg, Proposal
from mz_workflows.ddir.codec import Update
from mz_workflows.ddir.engine import INPUTS, EdgeInput, NodeInput, Question, ReadInput, program
from mz_workflows.ddir.providers import DeclarationInput, Intent, Offer, Price, Record, Request
from mz_workflows.ddir.server import RESOLVER, binary, pulse, server
from research.ddir.probes import GENERAL

PROGRAM = program(1)


def test_operation_tags():
    variants = PROGRAM.split("enum Operation =", 1)[1].split(";", 1)[0].split("|")
    assert [getattr(providers, name.strip().upper()) for name in variants] == list(range(6))


def test_inputs():
    # Every input must be sealed, including inputs with no rows this epoch.
    assert sorted(re.findall(r'\binput "(\w+)"', PROGRAM)) == list(INPUTS)


@pytest.mark.parametrize(
    "record",
    [
        Question,
        NodeInput,
        ReadInput,
        EdgeInput,
        GuardInput,
        Leg,
        Proposal,
        DeclarationInput,
        Intent,
        Offer,
        Price,
        Record,
        Request,
    ],
)
def test_field_order(record):
    prefix = "Wire" if record in (Request, Intent, Record, Offer) else ""
    fields = PROGRAM.split(f"struct {prefix}{record.__name__} = {{", 1)[1].split("}", 1)[0]
    assert tuple(re.findall(r"(\w+)\s*:", fields)) == record._fields


@pytest.mark.parametrize("program", [RESOLVER, PROGRAM, GENERAL], ids=["resolver", "workflow", "general"])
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
                ]
            )
            assert not await db.peek("rows", 1, key)
            assert await db.peek("duplicates", 1, key) == [Update(key)]
            assert not await db.peek("assigned", 1)
            await db.advance(
                [
                    ("rows", Update(key, "null", -1)),
                    ("blocked_sources", Update("orders", (), 2)),
                ]
            )
            assert await db.peek("rows", 2, key) == [Update(key, "null")]
            assert not await db.peek("duplicates", 2, key)
            assert not await db.peek("assigned", 2)
            await db.advance([("blocked_sources", Update("orders", (), -1))])
            assert not await db.peek("assigned", 3)
            await db.advance([("blocked_sources", Update("orders", (), -1))])
            assert await db.peek("assigned", 4) == [Update((1, 4), (("quote", "A"), ("quote", "null")))]

    asyncio.run(check())


def test_read_and_result_variants():
    """Only an equal present value or a confirmed absence can validate a read."""

    async def check():
        async with server(PROGRAM, INPUTS) as db:
            owner = ("quote", "A")
            root = Question("quote", "")
            key = ("rates", "West")
            source = Update(key, "null")
            rows = [("bindings", Update("orders", ("quote", "@quote"))), ("rows", Update(("orders", "A"), "{}"))]

            async def prove(value, blocked, result):
                epoch = db.epoch + 1
                rows.extend(pulse("done", (1, epoch - 1), (), epoch))
                rows.extend(pulse("replies", 1, owner, epoch))
                rows.extend(pulse("returns", 1, (root, NodeInput(result, 0, 0)), epoch))
                rows.extend(pulse("evidence", 1, (root, ReadInput(0, *key, value, blocked)), epoch))
                await db.advance(rows)
                rows.clear()
                return await db.peek("live", epoch)

            assert await prove("", 0, "null") == [Update(owner, "null")]
            await db.advance([("rows", source)])
            assert not await db.peek("live", 2)
            assert await prove("null", 0, '""') == [Update(owner, '""')]
            await db.advance([("rows", Update(key, "null", -1))])
            assert not await db.peek("live", 4)
            assert not await prove("", 1, "null")
            assert not await prove("", 0, "")
            assert await prove("", 0, "null") == [Update(owner, "null")]

    asyncio.run(check())
