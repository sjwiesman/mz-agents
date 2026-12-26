"""What a model may do, and what it hears when something goes wrong."""

import asyncio
import json
from dataclasses import replace
from datetime import timedelta
from typing import Any

import pytest
from pydantic import BaseModel, Field, TypeAdapter

from mz_workflows import App, Ctx, EffectFailed, EffectUnknown, ObservationFailed, ReadCtx
from mz_workflows.agents import AgentStopped, Limits, Reply, Request, Run, ToolError
from mz_workflows.agents.testing import Scripted, answer, call, calls
from mz_workflows.agents.tools import build_tool
from mz_workflows.sdk.app import Function, encode
from mz_workflows.sdk.worker import evaluate
from mz_workflows_contracts.protocol import runtime_pb2 as pb
from mz_workflows_contracts.protocol.session import ProtocolError
from mz_workflows_runtime.codec import Update
from mz_workflows_runtime.inputs import Outcome
from tests.protocol.relay import PRIVATE, SHARED, Relay, receipt

UNKNOWN = (
    "Nobody knows yet whether this happened. Do not repeat it or do something else in its place. "
    "Say in your answer that somebody has to check it."
)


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
            found = receipt(Outcome.SUCCESS(result), ("support", "1")) if result else None
            relay.db.peek.side_effect = lambda name, epoch, key: (
                [Update(key, found)] if found and name == "receipts" and key[-1] == PRIVATE(("support", "1")) else []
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
        (Outcome.UNKNOWN, "pay", (True, f"{UNKNOWN} (timed out)")),
        (Outcome.UNKNOWN, "careful", (False, "a person will check")),
        (Outcome.UNKNOWN, "careless", (True, f"{UNKNOWN} (timed out)")),
        (Outcome.REFUSAL, "pay", (True, "timed out")),
        (Outcome.REFUSAL, "careful", (False, "paid in another way")),
        (Outcome.REFUSAL, "careless", (True, "timed out")),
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
            receipts[PRIVATE(("support", "1"))] = receipt(
                Outcome.SUCCESS(encode(model.result, reply)), ("support", "1")
            )
        elif ask.HasField("fetch"):
            receipts[SHARED] = receipt(outcome("timed out"))
        relay.db.peek.side_effect = lambda name, epoch, key: (
            [Update(key, receipts[key[-1]])] if name == "receipts" and key[-1] in receipts else []
        )
        return await relay.exchange(batch)

    asyncio.run(evaluate(app, relay.invoke, exchange))
    assert results(script.requests[1]) == [told]
    assert not any(fact.end.paused for fact in relay.facts if fact.HasField("end"))


class Desk:
    """An agent with one tool for each test, and a runtime that answers from a table."""

    def __init__(self):
        self.app = App("agent")
        self.tickets = self.app.view("app.tickets", "id", Ticket)

        @self.app.action(key="ticket")
        async def refund(r: Refund) -> str:
            return "paid"

        @refund.undo
        async def reverse(receipt: str) -> None:
            pass

        @self.app.observable()
        async def rate(currency: str) -> int:
            return 1

        @self.app.compute(commit=[refund])
        async def settle(ctx: Ctx, ticket: str) -> str:
            return await ctx.commit(refund, Refund(ticket=ticket, cents=5))

        self.refund, self.rate, self.settle = refund, rate, settle

    def play(self, tools, replies, outcomes=None, account=None, limits=None):
        """Run the agent. outcomes has the answer to each refund by its ticket. It returns the requests and facts."""
        script, facts = Scripted(replies), []
        model = self.app.model("model", script)
        agent = self.app.agent(
            "support",
            over=self.tickets,
            prompt=lambda ticket: ticket.id,
            model=model,
            output=Answer,
            instructions="Answer.",
            tools=tools,
            maintain=list(dict.fromkeys(a for tool in tools for a in tool.maintain)),
            commit=list(dict.fromkeys(a for tool in tools for a in tool.commit)),
            account=account,
            limits=limits,
        )

        async def exchange(batch):
            facts.extend(batch.facts)
            last = batch.facts[-1]
            if last.HasField("lookup"):
                reference = pb.Reference(position=len(facts), occurrence=str(len(facts)))
                return pb.Frame(found=pb.Found(reference=reference))
            if not last.HasField("fetch"):
                return None
            answers = [
                (outcomes or {})[json.loads(facts[ordinal - 1].declare.payload)["ticket"]]
                for ordinal in last.fetch.effects
            ]
            observations = []
            for query in last.fetch.observations:
                reply = await script.turn(*model.args.validate_json(query.args))
                observations.append(pb.Answer(result=encode(model.result, reply)))
            return pb.Frame(values=pb.Values(answers=answers, observations=observations))

        job = pb.Invoke(fn=agent.name, owner="support:1", args='{"id":"1","secret":"hidden"}')
        asyncio.run(evaluate(self.app, job, exchange))
        return script.requests, [fact.declare for fact in facts if fact.HasField("declare")]


LOST, PAID = pb.Answer(unknown="timed out"), pb.Answer(result='"paid"')


@pytest.mark.parametrize(
    ("replies", "limits", "turns"),
    [([call("look"), DONE], None, 2), ([call("look")], Limits(turns=1), 1)],
    ids=["answer", "limit"],
)
def test_only_a_request_needs_an_account(replies, limits, turns):
    desk, asked = Desk(), []

    @desk.app.tool()
    async def look(ctx: Ctx) -> int:
        """Look."""
        return 1

    def account(ticket: Ticket) -> str:
        asked.append(ticket.id)
        return "team"

    requests, _ = desk.play([look], replies, account=account, limits=limits)
    assert [request.account for request in requests] == ["team"] * turns
    # Neither the step that runs the tool nor the one that ends at the limit asks.
    assert asked == ["1"] * turns


def test_an_unknown_commit_holds_back_the_next_one():
    desk = Desk()

    @desk.app.tool(commit=[desk.refund])
    async def pay(ctx: Ctx, ticket: str) -> str:
        """Pay a refund."""
        return await ctx.commit(desk.refund, Refund(ticket=ticket, cents=5))

    turns = [call("pay", ticket="1"), call("pay", ticket="2"), call("pay", ticket="1"), DONE]
    requests, declared = desk.play([pay], turns, {"1": LOST})
    told = [past.results[0].content for past in requests[-1].history]
    assert "whether refund/1 happened" in told[1]
    assert told[0] == told[2] == f"{UNKNOWN} (timed out)"
    assert len(declared) == 1


def test_a_caught_unknown_commit_holds_back_the_next_one_in_the_same_tool():
    desk = Desk()

    @desk.app.tool(commit=[desk.refund])
    async def pay(ctx: Ctx) -> str:
        """Pay a refund."""
        try:
            return await ctx.commit(desk.refund, Refund(ticket="1", cents=5))
        except EffectUnknown:
            return await ctx.commit(desk.refund, Refund(ticket="2", cents=5))

    requests, declared = desk.play([pay], [call("pay"), DONE], {"1": LOST})
    [(error, content)] = results(requests[1])
    assert error and "whether refund/1 happened" in content
    assert len(declared) == 1


@pytest.mark.parametrize("problem", ["validation", "tool", "bug"])
def test_a_tool_that_fails_still_settles_what_it_started(problem):
    desk = Desk()

    @desk.app.tool(commit=[desk.refund])
    async def pay(ctx: Ctx, ticket: str) -> str:
        """Pay a refund."""
        handle = ctx.commit(desk.refund, Refund(ticket=ticket, cents=5))
        if ticket == "1":
            match problem:
                case "validation":
                    Refund.model_validate({"ticket": "1", "cents": "many"})
                case "tool":
                    raise ToolError("No.")
                case _:
                    raise KeyError("secret")
        return await handle

    turns = [call("pay", ticket="1"), call("pay", ticket="2"), DONE]
    requests, declared = desk.play([pay], turns, {"1": LOST})
    first, second = (past.results[0] for past in requests[-1].history)
    start = {"validation": "Invalid arguments. cents", "tool": "No.", "bug": "The tool failed with KeyError."}
    assert first.error and first.content.startswith(start[problem])
    assert first.content.endswith(f"{UNKNOWN} (timed out)") and "secret" not in first.content
    assert second.error and "whether refund/1 happened" in second.content
    assert len(declared) == 1


def test_the_model_hears_of_an_unknown_outcome_behind_a_refusal():
    desk = Desk()

    @desk.app.tool(commit=[desk.refund])
    async def pay(ctx: Ctx) -> str:
        """Pay two refunds."""
        try:
            await ctx.all(*(ctx.commit(desk.refund, Refund(ticket=ticket, cents=5)) for ticket in ("1", "2")))
        except EffectFailed:
            pass
        return "nothing was paid"

    outcomes = {"1": pb.Answer(refusal="no"), "2": LOST}
    requests, _ = desk.play([pay], [call("pay"), DONE], outcomes)
    assert results(requests[1]) == [(True, f"{UNKNOWN} (timed out)")]


def test_a_repeated_request_keeps_its_terms():
    desk = Desk()

    @desk.app.tool(maintain=[desk.refund], commit=[desk.refund])
    async def hold(ctx: Ctx, days: int) -> str:
        """Hold a refund, and pay it after some days."""
        delay = timedelta(days=days) if days else None
        return await ctx.maintain(desk.refund, Refund(ticket="1", cents=5), promote_after=delay)

    turns = [call("hold", days=1), call("hold", days=1), call("hold", days=2), call("hold", days=0), DONE]
    requests, declared = desk.play([hold], turns, {"1": PAID})
    told = [past.results[0] for past in requests[-1].history]
    assert [result.error for result in told] == [False, False, True, True]
    assert all("other terms" in result.content for result in told[2:])
    assert [declaration.promote_after_ms for declaration in declared] == [86_400_000]


@pytest.mark.parametrize(
    ("use", "message"),
    [
        ("commit", "unauthorized commit"),
        ("maintain", "unauthorized maintain"),
        ("promote", "promotion requires commit authority"),
        ("read", "undeclared view"),
        ("call", "undeclared call"),
        ("ask", "unauthorized observation"),
        ("model", "unauthorized observation"),
    ],
)
def test_a_tool_has_no_grant_of_another_tool(use, message):
    desk = Desk()
    refund, target = desk.refund, Refund(ticket="1", cents=5)

    @desk.app.tool(uses=[desk.tickets, desk.rate, desk.settle], maintain=[refund], commit=[refund])
    async def trusted(ctx: Ctx) -> str:
        """Do anything."""
        return "done"

    # Promotion needs both grants, and this tool has one of them.
    @desk.app.tool(maintain=[refund] if use == "promote" else [])
    async def limited(ctx: Ctx) -> str:
        """Do what only the other tool lists."""
        match use:
            case "commit":
                await ctx.commit(refund, target)
            case "maintain":
                await ctx.maintain(refund, target)
            case "promote":
                await ctx.maintain(refund, target, promote_after=timedelta(days=1))
            case "read":
                ctx.read(desk.tickets, "1")
            case "call":
                await ctx.call(desk.settle, "1")
            case "ask":
                await ctx.call(desk.rate, "EUR")
            case _:
                model: Any = desk.app.observables["model"]
                request = Request(agent="", account="", instructions="", prompt="", history=[], tools=[], output={})
                await ctx.call(model, request)
        return "done"

    with pytest.raises(ProtocolError, match=message):
        desk.play([trusted, limited], [call("limited"), DONE], {"1": PAID})


def test_a_tool_lists_the_actions_of_what_it_calls():
    desk = Desk()

    @desk.app.tool(commit=[desk.refund])
    async def pay(ctx: Ctx) -> str:
        """Pay."""
        return "paid"

    @desk.app.tool(uses=[desk.settle])
    async def hides(ctx: Ctx) -> str:
        """Pay through a compute."""
        return await ctx.call(desk.settle, "1")

    with pytest.raises(ValueError, match="tool hides uses settle, so it must list refund in commit="):
        desk.play([pay, hides], [DONE])


def test_the_limit_on_a_request_counts_canonical_bytes():
    size = len(encode(TypeAdapter(Request), play([DONE])[1][0]).encode())
    assert play([DONE], Limits(request_bytes=size))[0].stopped is None
    run, _, _ = play([DONE], Limits(request_bytes=size - 1))
    assert (run.stopped, run.detail) == ("limit", f"the request reached {size} bytes")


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


def test_what_each_tool_may_do_is_part_of_the_fingerprint():
    def build(*grants: dict[str, list[str]]) -> str:
        """An agent with one tool for each of the grants. The tools look the same to the model."""
        app = App("one")

        @app.action(key="self")
        async def pay(ticket: str) -> str:
            return ticket

        @app.action(key="self")
        async def close(ticket: str) -> str:
            return ticket

        known: dict[str, Any] = {
            "pay": pay,
            "close": close,
            "tickets": app.view("app.tickets", "id", Ticket),
            "refunds": app.view("app.refunds", "ticket", Refund),
        }

        def tool(name: str, uses=(), commit=(), proposes=()):
            async def body(case: Ticket) -> str:
                return case.id

            body.__name__, body.__doc__ = name, "Act."
            target = known[proposes[0]] if proposes else None
            return build_tool(body, [known[n] for n in uses], (), [known[n] for n in commit], target)

        app.agent(
            "support",
            case=Ticket,
            model=app.model("model", Scripted([DONE])),
            output=Answer,
            instructions="a",
            tools=[tool(f"tool{i}", **grant) for i, grant in enumerate(grants)],
        )
        return app.fingerprint

    # The tools have the same grants between them either way.
    for option, a, b in (("commit", "pay", "close"), ("uses", "tickets", "refunds"), ("proposes", "pay", "close")):
        assert build({option: [a]}, {option: [b]}) != build({option: [b]}, {option: [a]})
    first = build({"commit": ["pay", "close"], "uses": ["tickets", "refunds"]})
    assert first == build({"uses": ["refunds", "tickets"], "commit": ["close", "pay", "close"]})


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
