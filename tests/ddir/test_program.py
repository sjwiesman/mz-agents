"""Contracts between Python, the DDP declarations and the planner."""

import asyncio
import re
import subprocess
from collections import Counter
from datetime import timedelta
from typing import Literal

import pytest
from pydantic import BaseModel

from mz_workflows.saga import Acquisition
from mz_workflows_runtime import engine, inputs, waits
from mz_workflows_runtime.codec import Update
from mz_workflows_runtime.inputs import (
    AssignmentId,
    Command,
    DeclarationInput,
    Intent,
    NodeInput,
    ProviderReply,
    Question,
    ReadInput,
    Reference,
    Review,
    RowAnswer,
    RuleInput,
    StepAnswer,
    UseSite,
    WaitGroup,
)
from mz_workflows_runtime.providers import Answer, History
from mz_workflows_runtime.rules import Compiled, Term
from mz_workflows_runtime.server import binary, point, pulse, server
from tests.ddir.programs import GENERAL, GUARDS, INPUTS, PROGRAM


def test_operation_tags():
    variants = PROGRAM.split("enum Operation =", 1)[1].split(";", 1)[0].split("|")
    assert [getattr(inputs, name.strip().upper()) for name in variants] == list(range(7))


def test_inputs():
    assert sorted(re.findall(r'\binput "(\w+)"', engine.PROGRAM)) == list(engine.INPUTS)
    # Every input must be sealed, including inputs with no rows this epoch.
    assert sorted(re.findall(r'\binput "(\w+)"', PROGRAM)) == list(INPUTS)


@pytest.mark.parametrize(
    "record",
    [
        Question,
        Acquisition,
        NodeInput,
        ReadInput,
        Command,
        Reference,
        RowAnswer,
        StepAnswer,
        UseSite,
        WaitGroup,
        Review,
        Answer,
        DeclarationInput,
        Intent,
        RuleInput,
        Term,
        Compiled,
        History,
        ProviderReply,
        AssignmentId,
    ],
)
def test_field_order(record):
    name = {Intent: "WireIntent", Term: "Rule", Compiled: "Policy"}.get(record, record.__name__)
    fields = engine.PROGRAM.split(f"struct {name} = {{", 1)[1].split("}", 1)[0]
    assert tuple(re.findall(r"(\w+)\s*:", fields)) == tuple(record.__annotations__)


@pytest.mark.parametrize(
    "program",
    [GUARDS, engine.PROGRAM, GENERAL, waits.QUERY, PROGRAM],
    ids=["resolver", "workflow", "general", "waits", "direct"],
)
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
                    ("slots", Update(1, 1)),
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
            assert await point(db, "rows", 2, key) is None
            assert await point(db, "blocked", 2, key[0]) == ()
            assert not await db.peek("assigned", 2)
            await db.advance([("blocked_sources", Update("orders", (), -1))])
            assert not await db.peek("assigned", 3)
            await db.advance([("blocked_sources", Update("orders", (), -1))])
            assert await point(db, "rows", 4, key) == (0, "null")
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
                        Reference(Question("f", str(pos)), "null"),
                        1,
                    )
                )
                rows.extend(pulse("calls", 1, (q, (pos + 1, str(pos))), 1))
            await db.advance(rows)
            assert await db.peek("used", 1) == [Update(1, (4, "op"))]
            assert await db.peek("frozen", 1) == [Update(1, 9)]

    asyncio.run(run())


def test_provider_events_release_the_original_slot():
    job = AssignmentId(2, 7)
    done = list(pulse("service_done", (2, 7), (), 19))
    assert list(inputs.changes(inputs.Settlement(job), 3, 19)) == done
    for channel, outcome in [("reports", 0), ("settlements", ProviderReply(0, "refused", 0))]:
        assert list(inputs.changes(inputs.Settlement(job, outcome, inputs.DIED), 3, 19)) == [
            *pulse("fates", (2, 7), inputs.DIED, 19),
            *done,
            *pulse(channel, (2, 7), outcome, 19),
        ]


def test_requests_share_one_ticket_and_preserve_json():
    from mz_workflows import App, Ctx
    from mz_workflows_contracts.protocol import runtime_pb2 as pb
    from tests.ddir.test_quote import Order
    from tests.protocol.relay import Relay

    class Hold(BaseModel):
        slot: Literal["k"]
        value: str

    app = App("quotes")
    driver = app.view("app.orders", "id", Order)
    cap = app.pool("cap", limit=10, window=timedelta(milliseconds=500))
    fixed = app.pool("fixed", limit=10, window=timedelta(milliseconds=500))

    @app.action(key="slot", rules=lambda target: [cap.take("A", 2, estimate=True), fixed.take("A", 3)])
    async def hold(target: Hold) -> str:
        return "ok"

    @app.observable(rules=lambda zone: [cap.take("A", 2, estimate=True)])
    async def ask(zone: str) -> str:
        return zone

    @app.workflow(over=driver, uses=[ask], commit=[hold])
    async def quote(ctx: Ctx, row: Order) -> str:
        ctx.commit(hold, Hold(slot="k", value="null"))
        return await ctx.call(ask, row.zone)

    relay = Relay(app, pb.Invoke(owner="quote:A", fn="quote", args='{"boxes":1,"zone":"西"}'))
    asyncio.run(relay.run())
    assert [intent.request.key for intent in relay.values("intent")] == ["k"]
    held = '{"slot":"k","value":"null"}'
    rules = [v for v in relay.values("rule") if isinstance(v, RuleInput)]
    assert Counter(
        (v.kind, v.target, t.name, t.units) for v in rules for t in v.policy.terms if t.event == "held"
    ) == Counter(
        [
            (inputs.COMMIT, held, "cap/A", 2),
            (inputs.COMMIT, held, "fixed/A", 3),
            (inputs.OBSERVE, '["西"]', "cap/A", 2),
        ]
    )
