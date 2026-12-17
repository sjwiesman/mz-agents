"""Contracts between Python, the DDP declarations and the planner."""

import asyncio
import re
import subprocess
from collections import Counter

import pytest

from mz_workflows.ddir import inputs
from mz_workflows.ddir.codec import Update
from mz_workflows.ddir.engine import INPUTS, program
from mz_workflows.ddir.inputs import (
    Assignment,
    BoundaryInput,
    Completion,
    DeclarationInput,
    EdgeInput,
    Intent,
    LegInput,
    NodeInput,
    Price,
    Proposal,
    ProviderReply,
    Question,
    QuoteInput,
    ReadInput,
    Reference,
    Review,
)
from mz_workflows.ddir.providers import Answer, History, Offer, Request
from mz_workflows.ddir.server import binary, pulse, server
from mz_workflows.runtime.evidence import Declaration, Observation, Proof
from mz_workflows.runtime.spans import Ranges
from mz_workflows.saga import Acquisition
from mz_workflows.sdk.spans import SPAN, Boundary, Span
from research.ddir.probes import GENERAL, GUARDS

PROGRAM = program(1)


def test_operation_tags():
    variants = PROGRAM.split("enum Operation =", 1)[1].split(";", 1)[0].split("|")
    assert [getattr(inputs, name.strip().upper()) for name in variants] == list(range(6))


def test_inputs():
    # Every input must be sealed, including inputs with no rows this epoch.
    assert sorted(re.findall(r'\binput "(\w+)"', PROGRAM)) == list(INPUTS)


@pytest.mark.parametrize(
    "record",
    [
        Question,
        Span,
        Acquisition,
        NodeInput,
        ReadInput,
        EdgeInput,
        Reference,
        BoundaryInput,
        LegInput,
        QuoteInput,
        Proposal,
        Review,
        Answer,
        DeclarationInput,
        Intent,
        Offer,
        Price,
        History,
        ProviderReply,
        Request,
    ],
)
def test_field_order(record):
    prefix = "Wire" if record in (Request, Intent, Offer) else ""
    fields = PROGRAM.split(f"struct {prefix}{record.__name__} = {{", 1)[1].split("}", 1)[0]
    assert tuple(re.findall(r"(\w+)\s*:", fields)) == tuple(record.__annotations__)


@pytest.mark.parametrize("program", [GUARDS, PROGRAM, GENERAL], ids=["resolver", "workflow", "general"])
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
    """Duplicate copies block a key until exactly one remains."""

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
            assert await db.peek("rows", 1, key) == [Update(key, (1, ""))]
            assert not await db.peek("assigned", 1)
            await db.advance(
                [
                    ("rows", Update(key, "null", -1)),
                    ("blocked_sources", Update("orders", (), 2)),
                ]
            )
            assert await db.peek("rows", 2, key) == [Update(key, (0, "null"))]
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


@pytest.mark.parametrize("stop", [True, False])
def test_composition_from_leaf_boundaries(stop):
    """An early stop or suspended right child propagates through both levels."""

    async def run():
        async with server(PROGRAM, INPUTS) as db:
            owner = ("quote", "a")
            job = Assignment(1, 1, owner, "quote", "{}")
            await db.advance(
                [
                    ("bindings", Update("orders", ("quote", "@quote"))),
                    ("rows", Update(("orders", "a"), "{}")),
                    ("slots", Update(1)),
                ]
            )
            parent = Span("quote", "next", "outer", "inner", "0", "null", 2, 4, 4, "4")
            left = parent.half()
            leaf = left.half()
            boundary = Boundary(stop, 5, "5")
            first = Proof(SPAN, leaf.encode(), boundary.encode())
            answer = boundary.encode() if stop else None
            pair = Proof(SPAN, left.encode(), answer, children={0: first.eid})
            nodes = [first]
            if not stop:
                blocked = Proof(SPAN, left.half(boundary).encode(), None, gap=True)
                nodes.append(blocked)
                pair.children[1] = blocked.eid
            whole = Proof(SPAN, parent.encode(), answer, children={0: pair.eid})
            root = Proof("quote", "{}", "5" if stop else None, children={0: whole.eid})
            ranges: Ranges = {first.eid: (leaf, boundary), pair.eid: (left, None), whole.eid: (parent, None)}
            if not stop:
                ranges[nodes[1].eid] = (left.half(boundary), None)
            reply = Completion(job, [*nodes, pair, whole, root], {}, ranges)
            edits = list(inputs.changes(reply, 1, 2))
            key = (owner, (SPAN, parent.encode()))
            # Structural results never enter DDIR, even through the caller's handle.
            assert not any(name == "references" for name, _ in edits)
            for name, row in edits:
                if (
                    name == "ranges"
                    and isinstance(row.value, tuple)
                    and row.value[0] in (key[1], (SPAN, left.encode()))
                ):
                    assert row.value[2] == (0, 0, "")
            await db.advance(edits)
            assert await db.peek("range_reuse", 2, key) == ([Update(key, (1, 5, "5"))] if stop else [])
            assert await db.peek("live", 2) == ([Update(owner, "5")] if stop else [])
            if not stop:
                [assignment] = await db.peek("assigned", 2)
                assert assignment.value == (owner, (SPAN, left.half(boundary).encode()))

    asyncio.run(run())


def test_first_receipt_use_and_last_step():
    """Only the first use can break a proof. Only the last call can seal."""
    probe = (
        PROGRAM
        + """
output "used" = intents(t, (_, Intent { position, expectation = Consumed(Applied(op)), .. })) |- (t, (position, op));
output "frozen" = calls(t, (_, Edge { position, seal = 1, .. })) |- (t, position);
"""
    )

    async def run():
        async with server(probe, INPUTS) as db:
            q = Question("quote", "")
            req = DeclarationInput(inputs.MAINTAIN, "hold", "x", "null", -1)
            rows = [
                ("capabilities", Update((0, "hold"), (0, -1))),
                *pulse("intents", 1, (q, Intent(2, "r", req, 0, "")), 1),
                *pulse("step_requests", (1, q), (), 1),
            ]
            for pos in [8, 4]:
                rows.extend(pulse("receipt_uses", (1, q, 2), (pos, "op"), 1))
                rows.extend(
                    pulse(
                        "references",
                        (1, str(pos)),
                        Reference(Question("f", str(pos)), "null", BoundaryInput(0, 0, "")),
                        1,
                    )
                )
                rows.extend(pulse("calls", 1, (q, EdgeInput(pos + 1, str(pos))), 1))
            await db.advance(rows)
            assert await db.peek("used", 1) == [Update(1, (4, "op"))]
            assert await db.peek("frozen", 1) == [Update(1, 9)]

    asyncio.run(run())


def test_provider_events_release_the_original_slot():
    job = Assignment(2, 7, ("", "stock"), "", "stock")
    done = list(pulse("done", (2, 7), (), 19))
    assert list(inputs.changes(inputs.Settlement(job), 3, 19)) == done
    for channel, outcome in [("reports", 0), ("settlements", ProviderReply(0, "refused", 0))]:
        assert list(inputs.changes(inputs.Settlement(job, outcome), 3, 19)) == [
            *done,
            *pulse(channel, (2, 7), outcome, 19),
        ]


def test_requests_share_one_ticket_and_preserve_json():
    job = Assignment(2, 7, ("quote", "A"), "quote", "{}")
    node = Proof("quote", "{}", "null")
    quotes = {"business": ("cap", "A", 2), "provider": ("cap", "A", 3)}
    node.declarations.append(Declaration(0, "r", "maintain", "hold", "k", "null", quotes, promote_ms=0))
    node.observations.append(Observation(1, "o", "ask", '["西"]', (False, ""), {"provider": ("cap", "A", 1)}))
    edits = list(inputs.changes(Completion(job, [node], {}), 3, 19))
    q = Question("quote", "")
    expected = [
        ("done", (2, 7), ()),
        ("replies", 3, job.owner),
        ("returns", 3, (q, NodeInput("null", 0, 0))),
        ("intents", 3, (q, Intent(0, "r", DeclarationInput(inputs.MAINTAIN, "hold", "k", "null", 0), 0, ""))),
        ("costs", 3, (q, Price("r", inputs.MAINTAIN, "null", (0, "cap", "A"), 2))),
        ("costs", 3, (q, Price("r", inputs.MAINTAIN, "null", (1, "cap", "A"), 3))),
        ("intents", 3, (q, Intent(1, "o", DeclarationInput(inputs.OBSERVE, "ask", "", '["西"]', -1), 0, "", 2))),
        ("costs", 3, (q, Price("o", inputs.OBSERVE, '["西"]', (1, "cap", "A"), 1))),
    ]
    assert Counter(edits) == Counter(row for name, key, value in expected for row in pulse(name, key, value, 19))
