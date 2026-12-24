"""What a model may do, and what it hears when something goes wrong."""

import asyncio
import json
from dataclasses import replace
from types import SimpleNamespace
from typing import Any

import pytest
from pydantic import BaseModel, Field

from mz_workflows import App, Ctx, EffectFailed, EffectUnknown, ObservationFailed, ReadCtx
from mz_workflows.agents import AgentStopped, Limits, Reply, Request, Run, ToolError
from mz_workflows.agents.testing import Scripted, answer, call, calls
from mz_workflows.agents.tools import UNKNOWN, Effect, Effects
from mz_workflows.sdk.app import Function, encode
from mz_workflows.sdk.worker import evaluate
from mz_workflows_contracts.protocol import runtime_pb2 as pb
from mz_workflows_runtime.codec import Update
from tests.protocol.relay import Relay


class Ticket(BaseModel):
    id: str
    secret: str = "hidden"


class Refund(BaseModel):
    ticket: str
    cents: int


class Answer(BaseModel):
    approved: bool


def play(replies, limits=None, output=Answer):
    """Run one agent over a ticket. Its model answers from the script."""
    app = App("agent")
    tickets = app.view("app.tickets", "id", Ticket)
    script = Scripted(replies)
    model = app.model("model", script)

    @app.action(key="ticket")
    async def refund(r: Refund) -> str:
        return "paid"

    @app.tool(proposes=refund)
    def propose(case: Ticket, cents: int) -> Refund:
        """Propose a refund."""
        if cents > 100:
            raise ToolError("At most 100 cents.")
        return Refund(ticket=case.id, cents=cents)

    @app.tool()
    def divide(ctx: ReadCtx, by: int) -> int:
        """Divide twelve."""
        return 12 // by

    agent = app.agent(
        "support",
        over=tickets,
        prompt=lambda ticket: f"Ticket {ticket.id}",
        model=model,
        output=output,
        instructions="Answer.",
        tools=[propose, divide],
        limits=limits,
    )
    job = pb.Invoke(fn=agent.name, owner="support:1", args='{"id":"1","secret":"hidden"}')
    relay = Relay(app, job)

    async def exchange(batch):
        ask = batch.facts[-1]
        if ask.HasField("fetch"):
            [query] = ask.fetch.observations
            try:
                request = model.args.validate_json(query.args)
                result, refusal = encode(model.result, await script.turn(*request)), None
            except ObservationFailed as exc:
                result, refusal = None, str(exc)
            receipt = ("op", 1, result, ("support", "1")) if result else None
            relay.db.peek.side_effect = lambda name, epoch, key: (
                [Update(key, receipt)] if receipt and name == "receipts" and key[-1] == ("support", "1") else []
            )
            assert refusal is None
        return await relay.exchange(batch)

    asyncio.run(evaluate(app, job, exchange))
    assert not any(fact.HasField("declare") for fact in relay.facts)
    ends = [fact.end for fact in relay.facts if fact.HasField("end") and not fact.end.suspended]
    run = agent.result.validate_json(ends[-1].result, strict=True)
    assert isinstance(run, Run)
    return run, script.requests, refund


DONE = answer(approved=True)


def results(request: Request):
    return [(r.error, r.content) for r in request.history[-1].results]


def test_a_run_answers_and_proposes():
    run, requests, refund = play([calls(("divide", {"by": 4}), ("propose", {"cents": 5})), DONE])
    assert run.output == Answer(approved=True) and run.stopped is None
    assert run.proposed(refund) == [Refund(ticket="1", cents=5)]
    assert results(requests[1]) == [(False, 3), (False, "Proposed. Not carried out.")]
    # The model gets the prompt and its own turns. The case stays with the tools.
    assert all("hidden" not in request.model_dump_json() for request in requests)
    assert requests[0].account == "support"
    assert "case" not in json.dumps([tool.model_dump() for tool in requests[0].tools])


def test_a_later_proposal_replaces_an_earlier_one():
    run, requests, refund = play([call("propose", cents=5), call("propose", cents=7), DONE])
    assert run.proposed(refund) == [Refund(ticket="1", cents=7)]
    assert "replaces" in requests[2].history[1].results[0].content


@pytest.mark.parametrize(
    "turn, message",
    [
        (call("send"), "There is no tool send."),
        (call("propose", cents="5"), "Invalid arguments. cents"),
        (call("propose", cents=5, ticket="2"), "Invalid arguments. ticket"),
        (call("propose", cents=101), "At most 100 cents."),
        (call("divide", by=0), "The tool failed with ZeroDivisionError."),
    ],
    ids=["unknown", "type", "extra", "tool-error", "bug"],
)
def test_the_model_hears_about_its_mistakes(turn, message):
    run, requests, refund = play([turn, DONE])
    [(error, content)] = results(requests[1])
    assert error and content.startswith(message)
    assert run.output.approved and not run.proposed(refund)


def test_a_wrong_answer_can_be_corrected():
    run, requests, _ = play([Reply(output="maybe"), answer(approved="yes"), DONE])
    assert run.output.approved
    assert "not a valid answer" in requests[1].history[0].note


@pytest.mark.parametrize(
    "replies, limits, stopped",
    [
        ([call("divide", by=1)] * 3, dict(turns=2), "limit"),
        ([DONE], dict(request_bytes=10), "limit"),
        ([Reply(output=1)] * 2, dict(turns=2), "schema"),
        ([Reply(stopped="refused", detail="policy")], {}, "refused"),
        ([Reply(stopped="truncated")], {}, "truncated"),
    ],
)
def test_a_run_that_cannot_finish_says_so(replies, limits, stopped):
    run, _, _ = play(replies, replace(Limits(), **limits))
    assert run.stopped == stopped
    with pytest.raises(AgentStopped, match=stopped):
        _ = run.output


def test_proposals_of_a_stopped_run_do_not_count():
    run, _, refund = play([call("propose", cents=5), Reply(stopped="refused")])
    assert run.proposals and run.proposed(refund) == []


@pytest.mark.parametrize(
    "limits, message", [(dict(calls=0), "limit on tool calls"), (dict(proposals=0), "0 proposals")]
)
def test_the_model_can_still_answer_at_a_limit(limits, message):
    run, requests, refund = play([call("propose", cents=5), DONE], replace(Limits(), **limits))
    assert run.output.approved and not run.proposed(refund)
    assert message in requests[1].history[0].results[0].content


@pytest.mark.parametrize(
    "outcome, tool, told",
    [
        (2, "pay", (True, f"{UNKNOWN} (timed out)")),
        (2, "careful", (False, "a person will check")),
        (2, "careless", (True, f"{UNKNOWN} (timed out)")),
        (0, "pay", (True, "timed out")),
        (0, "careful", (False, "paid in another way")),
        (0, "careless", (True, "timed out")),
    ],
)
def test_what_the_model_hears_about_an_action(outcome, tool, told):
    app = App("agent")
    tickets = app.view("app.tickets", "id", Ticket)
    script = Scripted([call(tool), DONE])
    model = app.model("model", script)

    @app.action(key="ticket")
    async def refund(r: Refund) -> str:
        return "paid"

    @app.tool(commit=[refund])
    async def pay(ctx: Ctx, case: Ticket) -> str:
        """Pay a refund."""
        return await ctx.commit(refund, Refund(ticket=case.id, cents=5))

    @app.tool(commit=[refund])
    async def careful(ctx: Ctx, case: Ticket) -> str:
        """Pay a refund and handle what goes wrong."""
        try:
            return await ctx.commit(refund, Refund(ticket=case.id, cents=5))
        except EffectFailed:
            return "paid in another way"
        except EffectUnknown:
            return "a person will check"

    @app.tool(commit=[refund])
    async def careless(ctx: Ctx, case: Ticket) -> str:
        """Pay a refund without looking at the outcome."""
        ctx.commit(refund, Refund(ticket=case.id, cents=5))
        return "paid"

    agent = app.agent(
        "support",
        over=tickets,
        prompt=lambda ticket: ticket.id,
        model=model,
        output=Answer,
        instructions="Answer.",
        tools=[pay, careful, careless],
        commit=[refund],
    )
    relay = Relay(app, pb.Invoke(fn=agent.name, owner="support:1", args='{"id":"1","secret":"hidden"}'))

    async def exchange(batch):
        ask = batch.facts[-1]
        receipts = {}
        if ask.HasField("fetch") and ask.fetch.observations:
            [query] = ask.fetch.observations
            reply = await script.turn(*model.args.validate_json(query.args))
            receipts[("support", "1")] = ("op", 1, encode(model.result, reply), ("support", "1"))
        elif ask.HasField("fetch"):
            receipts[("", "")] = ("op", outcome, "timed out", ("", ""))
        relay.db.peek.side_effect = lambda name, epoch, key: (
            [Update(key, receipts[key[-1]])] if name == "receipts" and key[-1] in receipts else []
        )
        return await relay.exchange(batch)

    asyncio.run(evaluate(app, relay.invoke, exchange))
    assert results(script.requests[1]) == [told]
    assert not any(fact.end.paused for fact in relay.facts if fact.HasField("end"))


def test_an_unknown_commit_holds_back_the_next_one():
    app = App("agent")

    @app.action(key="ticket")
    async def refund(r: Refund) -> str:
        return "paid"

    @app.tool(commit=[refund])
    async def pay(ctx: Ctx, ticket: str) -> str:
        """Pay a refund."""
        return await ctx.commit(refund, Refund(ticket=ticket, cents=5))

    def declare():
        raise AssertionError("the engine must not hear of it")

    def key(ticket):
        return encode(refund.payload, Refund(ticket=ticket, cents=5))

    known = {"refund/1": Effect(kind="commit", target=key("1"), unknown="timed out")}
    effects: Any = Effects(pay, known)
    ctx = SimpleNamespace(_recall=lambda action, answer: answer)
    with pytest.raises(ToolError, match="whether refund/1 happened"):
        effects.declare(ctx, refund, "commit", key("2"), declare)
    assert effects.declare(ctx, refund, "commit", key("1"), declare).unknown == "timed out"
    # Once it is settled, the next one goes ahead.
    effects.known["refund/1"] = Effect(kind="commit", target=key("1"), refusal="no")
    assert effects.declare(ctx, refund, "commit", key("2"), lambda: "declared") == "declared"


def test_registration():
    app = App("agent")
    tickets = app.view("app.tickets", "id", Ticket)
    model = app.model("model", Scripted([DONE]))

    @app.action(key="self")
    async def pay(ticket: str) -> str:
        return ticket

    @app.action(key="self")
    async def other(ticket: str) -> str:
        return ticket

    @app.tool(commit=[pay])
    async def act(ctx: Ctx, case: Ticket) -> str:
        """Pay."""
        return await ctx.commit(pay, case.id)

    def agent(name, **options):
        shared = dict(model=model, output=Answer, instructions="Answer.")
        return app.agent(name, **{**shared, **options})  # ty: ignore[no-matching-overload]

    row = dict(over=tickets, prompt=lambda ticket: ticket.id)
    with pytest.raises(ValueError, match="must list pay in commit="):
        agent("a", **row, tools=[act], commit=[other])
    with pytest.raises(ValueError, match="over= with prompt=, or case="):
        agent("b", over=tickets)
    with pytest.raises(ValueError, match="tool names"):
        agent("c", **row, tools=[act, act], commit=[pay])
    with pytest.raises(ValueError, match="takes a Ticket"):
        agent("d", case=Answer, tools=[act])
    with pytest.raises(ValueError, match="workflow that runs it"):
        agent("e", case=Ticket, tools=[act], commit=[pay])

    acting = agent("acting", case=Ticket, tools=[act])
    reading = agent("reading", case=Ticket)
    with pytest.raises(ValueError, match="must list pay in commit="):

        @app.workflow(over=tickets, uses=[acting], commit=[other])
        async def forgets(ctx: Ctx, ticket: Ticket) -> bool:
            return (await ctx.call(acting, ticket, "")).output.approved

    with pytest.raises(ValueError, match="must list pay in commit="):

        @app.compute(uses=[acting])
        async def hides(ctx: Ctx, ticket: Ticket) -> bool:
            return (await ctx.call(acting, ticket, "")).output.approved

    @app.compute(uses=[reading])
    async def ask(ctx: Ctx, ticket: Ticket) -> bool:
        return (await ctx.call(reading, ticket, "")).output.approved

    assert isinstance(ask, Function)

    for body in (lambda case: case, act.body):
        body.__doc__ = None
        with pytest.raises(ValueError, match="docstring"):
            app.tool()(body)


def test_settings_and_tools_are_part_of_the_fingerprint():
    def build(instructions="a", version="1", turns=3):
        app = App("one")

        class Versioned(Scripted):
            version = property(lambda self: version)

        app.agent(
            "support",
            case=Ticket,
            model=app.model("model", Versioned([DONE])),
            output=Answer,
            instructions=instructions,
            limits=Limits(turns=turns),
        )
        return app.fingerprint

    assert build() == build()
    assert len({build(), build(instructions="b"), build(version="2"), build(turns=4)}) == 4


def test_only_text_that_a_model_reads_is_part_of_the_fingerprint():
    def build(row="a", output="a", tool="a"):
        class Case(BaseModel):
            id: str
            text: str = Field(description=row)

        class Note(BaseModel):
            text: str

        async def look(ctx: Ctx, case: Case) -> str:
            return case.text

        Case.__doc__, Note.__doc__, look.__doc__ = row, output, tool
        Case.model_rebuild(force=True)
        Note.model_rebuild(force=True)
        app = App("one")
        app.agent(
            "support",
            over=app.view("app.cases", "id", Case),
            prompt=lambda case: case.text,
            model=app.model("model", Scripted([DONE])),
            output=Note,
            instructions="a",
            tools=[app.tool()(look)],
        )
        return app.fingerprint

    assert build() == build(row="b")
    assert len({build(), build(output="b"), build(tool="b")}) == 3
