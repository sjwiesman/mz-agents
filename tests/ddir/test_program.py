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
from mz_workflows_runtime.codec import NONE, Update, some
from mz_workflows_runtime.identities import Account, CounterKey, FieldKey, Partition
from mz_workflows_runtime.inputs import (
    ActionName,
    AssignmentId,
    CallEnd,
    Command,
    CountResult,
    Decision,
    DecisionSite,
    DeclarationInput,
    DeclarationSite,
    EndSite,
    ObservationSite,
    Operation,
    Outcome,
    PoolBinding,
    ProviderReply,
    Question,
    Read,
    ReadResult,
    ReceiptKey,
    Reference,
    Review,
    ReviewTerms,
    RowAnswer,
    RuleInput,
    Shortage,
    StepAnswer,
    UseSite,
    ValidationError,
    Variant,
    WaitBalance,
    WaitGroup,
    WaitingRequest,
)
from mz_workflows_runtime.providers import Answer, History
from mz_workflows_runtime.rules import Compiled, ConditionTerm, PostingEvent, PostingRule, SizeTerm
from mz_workflows_runtime.server import binary, point, pulse, server
from tests.ddir.programs import GENERAL, GUARDS, INPUTS, Evidence, Proposal, WireIntent, evaluation, program

PROGRAM = program(1)


@pytest.mark.parametrize("enum", Variant.__subclasses__(), ids=lambda enum: enum.__name__)
def test_variant_order(enum):
    """A lane is a position in the declaration, so a new order here or there would change what a term means."""
    # The wait query declares its result and repeats the declarations that it shares with the program.
    source = re.sub(r"--.*", "", engine.program(1) + waits.QUERY)
    [variants] = set(re.findall(rf"\benum {enum.__name__} = ([^;]+);", source))
    names = [re.sub(r"\B([A-Z])", r"_\1", variant.split()[0]).upper() for variant in variants.split("|")]
    assert [(member.name, member.value) for member in enum] == [(name, lane) for lane, name in enumerate(names)]


def test_inputs():
    assert sorted(re.findall(r'\binput "(\w+)"', engine.program(1))) == list(engine.INPUTS)
    # Every input must be sealed, including inputs with no rows this epoch.
    assert sorted(re.findall(r'\binput "(\w+)"', PROGRAM)) == list(INPUTS)


@pytest.mark.parametrize(
    "record",
    [
        Acquisition,
        EndSite,
        DecisionSite,
        Read,
        Command,
        Reference,
        RowAnswer,
        StepAnswer,
        UseSite,
        WaitGroup,
        Shortage,
        ReviewTerms,
        Review,
        Proposal,
        Decision,
        Answer,
        ReceiptKey,
        DeclarationInput,
        DeclarationSite,
        ObservationSite,
        WireIntent,
        ValidationError,
        RuleInput,
        ConditionTerm,
        SizeTerm,
        PostingRule,
        Compiled,
        WaitBalance,
        ActionName,
        WaitingRequest,
        PoolBinding,
        Partition,
        CounterKey,
        FieldKey,
        History,
        ProviderReply,
        AssignmentId,
    ],
)
def test_field_order(record):
    name = "Policy" if record is Compiled else record.__name__
    fields = engine.program(1).split(f"struct {name} = {{", 1)[1].split("}", 1)[0]
    assert tuple(re.findall(r"(\w+)\s*:", fields)) == tuple(record.__annotations__)


@pytest.mark.parametrize(
    "program",
    [GUARDS, engine.program(1), GENERAL, waits.QUERY, PROGRAM],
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
            assert await point(db, "rows", 2, key) is None
            assert await point(db, "blocked", 2, key[0]) == ()
            assert not await db.peek("assigned", 2)
            await db.advance([("blocked_sources", Update("orders", (), -1))])
            assert not await db.peek("assigned", 3)
            await db.advance([("blocked_sources", Update("orders", (), -1))])
            assert await point(db, "rows", 4, key) == (0, "null")
            assert await db.peek("assigned", 4) == [Update((1, 4), evaluation(("quote", "A"), "null"))]

    asyncio.run(check())


def test_read_and_result_variants():
    """Only an equal present value or a confirmed absence can validate a read."""

    async def check():
        async with server(PROGRAM, INPUTS) as db:
            owner = ("quote", "A")
            root = Question.ROOT("quote")
            key = ("rates", "West")
            source = Update(key, "null")
            rows = [("bindings", Update("orders", ("quote", "@quote"))), ("rows", Update(("orders", "A"), "{}"))]

            async def prove(read, end):
                epoch = db.epoch + 1
                rows.extend(pulse("done", (1, epoch - 1), (), epoch))
                rows.extend(pulse("replies", 1, owner, epoch))
                rows.extend(pulse("returns", 1, (root, end), epoch))
                rows.extend(pulse("evidence", 1, (root, Read(0, *key, read)), epoch))
                await db.advance(rows)
                rows.clear()
                return await db.peek("live", epoch)

            missing, answered = ReadResult.MISSING(), CallEnd.RETURNED("null")
            assert await prove(missing, answered) == [Update(owner, "null")]
            await db.advance([("rows", source)])
            assert not await db.peek("live", 2)
            assert await prove(ReadResult.PRESENT("null"), CallEnd.RETURNED('""')) == [Update(owner, '""')]
            await db.advance([("rows", Update(key, "null", -1))])
            assert not await db.peek("live", 4)
            assert not await prove(ReadResult.BLOCKED(), answered)
            for end in (CallEnd.STOPPED(), CallEnd.WORK_LIMIT(), CallEnd.FREEZE(), CallEnd.PAUSE(), CallEnd.TIMER(99)):
                assert not await prove(missing, end)
            assert await prove(missing, answered) == [Update(owner, "null")]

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
            q = Question.ROOT("quote")
            req = DeclarationInput(Operation.MAINTAIN(), "hold", "x", "null", NONE)
            rows = [
                ("actions", Update("hold", 0)),
                *pulse("intents", 1, (q, WireIntent(2, "r", req)), 1),
                *pulse("step_requests", (1, q), (), 1),
            ]
            for pos in [8, 4]:
                rows.extend(pulse("receipt_uses", (1, q, 2), (pos, Evidence.APPLIED("op")), 1))
                rows.extend(
                    pulse(
                        "references",
                        (1, str(pos)),
                        Reference(Question.HELPER(("f", str(pos))), "null"),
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
    for channel, outcome in [
        ("reports", CountResult.COUNTED(0)),
        ("reports", CountResult.FAILED_COUNT()),
        ("settlements", ProviderReply(Outcome.REFUSAL("refused"), some(0))),
    ]:
        assert list(inputs.changes(inputs.Settlement(job, outcome), 3, 19)) == [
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
        (v.kind, v.target, t.account, t.units)
        for v in rules
        for t in v.policy.postings
        if t.event == PostingEvent.WHILE_HELD()
    ) == Counter(
        [
            (Operation.COMMIT(), held, Account.POOL_USE(("cap", "A")), 2),
            (Operation.COMMIT(), held, Account.POOL_USE(("fixed", "A")), 3),
            (Operation.OBSERVE(), '["西"]', Account.POOL_USE(("cap", "A")), 2),
        ]
    )
