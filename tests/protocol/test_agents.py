"""Scripted turns with the same typed bindings as a connected worker."""

import asyncio
from dataclasses import replace

import pytest
from pydantic import BaseModel, ValidationError

from mz_workflows import App
from mz_workflows.agents import Agent, Call, Final, Limits, Reply, Request, Tool, run_agent
from mz_workflows.protocol import runtime_pb2 as pb
from mz_workflows.runtime.codec import Update
from mz_workflows.sdk.worker import evaluate
from tests.protocol.relay import Relay


class Ticket(BaseModel):
    id: str


class Reason(BaseModel):
    reason: str


class Answer(BaseModel):
    approved: bool


def play(replies, limits=None):
    app = App("agent")
    driver = app.view("app.ticket", "id", Ticket)
    seen = []

    @app.observable()
    async def model(request: Request) -> Reply:
        seen.append(request)
        return replies[len(seen) - 1]

    agent = Agent("support", model, Ticket, Answer, "answer", tools=(Tool("hold", Reason),), limits=limits or Limits())

    @app.workflow(over=driver, loops=[agent])
    async def decide(ctx, row: Ticket) -> Answer:
        answer = await run_agent(ctx, agent, "help", bindings=row)
        assert answer.turns == len(seen)
        assert answer.units == sum(r.units for r in replies)
        assert all(isinstance(p.arguments, Reason) for p in answer.proposals)
        return answer.output

    job = pb.Invoke(fn=decide.name, owner="decide:1", args='{"id":"private"}')
    relay = Relay(app, job)

    async def exchange(batch):
        ask = batch.facts[-1]
        if ask.HasField("fetch"):
            q = ask.fetch.observations[0]
            answer = await model.body(*model.args.validate_json(q.args))
            relay.db.peek.side_effect = lambda name, epoch, key: (
                [Update(key, ("op", 1, answer.model_dump_json(), ("decide", "1")))]
                if name == "receipts" and key[-1] == ("decide", "1")
                else []
            )
        return await relay.exchange(batch)

    asyncio.run(evaluate(app, job, exchange))
    assert all(not f.HasField("declare") for f in relay.facts)
    return seen


stage = Reply(answer=Call(tool="hold", arguments={"reason": "review"}), units=2)
finish = Reply(answer=Final(output={"approved": True}), units=1)


def test_staged_last_turn_and_window():
    requests = play([stage, stage, finish], Limits(turns=3, history=1))
    assert [len(r.history) for r in requests] == [0, 1, 1]
    assert requests[-1].history[0].result == {"staged": True}
    assert "private" not in requests[0].model_dump_json()
    assert len(play([stage, stage, finish])[-1].history) == 2


@pytest.mark.parametrize("change", [dict(turns=1), dict(calls=0), dict(proposals=0), dict(request_bytes=10)])
def test_limit(change):
    with pytest.raises(ValueError, match="limit"):
        play([stage, finish], replace(Limits(), **change))


def test_untrusted_answers():
    with pytest.raises(ValidationError):
        play([Reply(answer=Final(output={"approved": "true"}))])
    with pytest.raises(ValidationError):
        play([Reply(answer=Call(tool="hold", arguments={"reason": "x", "id": "other"})), finish])
    with pytest.raises(ValueError, match="unknown tool"):
        play([Reply(answer=Call(tool="send", arguments={})), finish])


def test_adapter_sends_only_exposed_context(monkeypatch):
    from types import SimpleNamespace

    from mz_workflows import ObservationFailed
    from mz_workflows.agents import openai

    request = play([stage, finish])[0]
    seen = []
    call = SimpleNamespace(type="function_call", name="hold", arguments='{"reason":"review"}')
    response = SimpleNamespace(
        status="completed", output=[call], output_text="", usage=SimpleNamespace(total_tokens=42)
    )

    class Client:
        def __init__(self, *, api_key, max_retries):
            assert max_retries == 0
            self.responses = self

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            pass

        async def create(self, **kwargs):
            seen.append(kwargs)
            return response

    monkeypatch.setattr(openai, "import_module", lambda _: SimpleNamespace(AsyncOpenAI=Client))

    def turn():
        return asyncio.run(openai.respond(request, model="scripted", max_output_tokens=256))

    assert turn() == Reply(answer=stage.answer, units=42)
    assert request.scope not in str(seen)
    assert not seen[0]["store"] and not seen[0]["parallel_tool_calls"]
    assert "later review" in seen[0]["tools"][0]["description"]
    response.output = [call, call]
    with pytest.raises(ObservationFailed):
        turn()
    response.output = []
    response.output_text = '{"approved":true}'
    assert turn() == Reply(answer=finish.answer, units=42)
    response.status = "incomplete"
    with pytest.raises(ObservationFailed):
        turn()


def test_agent_grants_only_its_registered_model():
    app = App("agent")
    driver = app.view("app.ticket", "id", Ticket)

    async def model(request: Request) -> Reply:
        return finish

    local = app.observable()(model)
    other = App("other").observable()(model)
    agent = Agent("support", local, Ticket, Answer, "answer")

    async def decide(ctx, ticket: Ticket) -> Answer:
        return (await run_agent(ctx, agent, "help", bindings=ticket)).output

    with pytest.raises(ValueError, match="unregistered observation"):
        app.workflow(over=driver, loops=[replace(agent, model=other)])(decide)
    fn = app.workflow(over=driver, loops=[agent], observes=[local])(decide)
    assert fn.observes == (local,)
    assert not (fn.reads or fn.committed or fn.maintained or fn.calls)
