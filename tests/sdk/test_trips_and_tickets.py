"""What the trips and tickets examples do, on the real SDK and core with a simulated runtime."""

import asyncio
import json
from collections.abc import Callable
from itertools import pairwise
from typing import Any

import pytest

from examples.agents.tickets import app as tickets
from examples.workflows.trips import app as trips
from mz_workflows import App, ObservationFailed
from mz_workflows.agents import Call, Reply, Request
from mz_workflows.sdk.worker import evaluate, perform
from mz_workflows_contracts import application_pb2, decode_application, dumps
from mz_workflows_contracts.protocol import runtime_pb2 as pb

LOST = pb.Answer(unknown="timed out")
FULL = pb.Answer(refusal="full")
LATE = pb.Answer(refusal="too late")
DOUBT = "Nobody knows yet whether this happened."


class Runtime:
    """Runs one job. It reads rows from a table and calls the handlers of the application.

    `outcomes` replaces the answer of an action by its name, and the handler of that action does not run.
    """

    def __init__(self, app: App, rows: dict[str, dict[str, Any]], outcomes: dict[str, pb.Answer] | None = None):
        self.app, self.rows, self.outcomes = app, rows, outcomes or {}
        self.facts: list[pb.Fact] = []
        self.settled: dict[int, pb.Answer] = {}

    def run(self, fn: str, args: Any) -> pb.End:
        job = pb.Invoke(fn=fn, owner=f"{fn}:1", args=dumps(args))
        asyncio.run(evaluate(self.app, job, self.exchange))
        return self.facts[-1].end

    async def exchange(self, batch: pb.Batch) -> pb.Frame | None:
        self.facts.extend(batch.facts)
        last, count = self.facts[-1], len(self.facts)
        if last.HasField("lookup"):
            return pb.Frame(found=pb.Found(reference=pb.Reference(position=count, occurrence=str(count))))
        if not last.HasField("fetch"):
            return None
        if last.fetch.source:
            row = self.rows[last.fetch.source].get(last.fetch.key)
            return pb.Frame(values=pb.Values(read_id=count, payload=None if row is None else dumps(row)))
        for ordinal in last.fetch.effects:
            if ordinal not in self.settled:
                self.settled[ordinal] = await self.settle(ordinal)
        answers = [self.settled[ordinal] for ordinal in last.fetch.effects]
        observations = [
            self.answer(await perform(self.app, pb.Frame(observe=pb.Observe(query=query))))
            for query in last.fetch.observations
        ]
        return pb.Frame(values=pb.Values(answers=answers, observations=observations))

    async def settle(self, ordinal: int) -> pb.Answer:
        """Carry out a commit, or the reversal of an earlier one."""
        fact = self.facts[ordinal - 1]
        reverses = fact.HasField("compensate")
        declared = self.facts[fact.compensate - 1].declare if reverses else fact.declare
        name, target = declared.action, declared.payload
        if reverses:
            receipt = self.settled[fact.compensate].result
            target = dumps({"operation": f"op-{fact.compensate}", "receipt": receipt, "target": target})
            name += "$compensate"
        if name in self.outcomes:
            return self.outcomes[name]
        act = pb.Act(owner="test:1", action=name, target=target, operation=f"op-{ordinal}")
        return self.answer(await perform(self.app, pb.Frame(act=act)), acquired=not reverses)

    @staticmethod
    def answer(outcome: pb.Outcome, acquired: bool = False) -> pb.Answer:
        status = outcome.WhichOneof("status")
        assert status in ("result", "refusal", "unknown")
        return pb.Answer(acquired=acquired and status == "result", **{status: getattr(outcome, status)})

    @property
    def declared(self) -> list[tuple[str, Any]]:
        return [(f.declare.action, json.loads(f.declare.payload)) for f in self.facts if f.HasField("declare")]

    @property
    def reversed(self) -> list[str]:
        """The actions that were asked to be reversed, in order."""
        return [self.facts[f.compensate - 1].declare.action for f in self.facts if f.HasField("compensate")]


def declarations(app: App) -> tuple[application_pb2.Application, dict[str, application_pb2.Function]]:
    decoded = decode_application(app.build_artifact())
    return decoded, {function.name: function for function in decoded.functions}


def journey(*fares: int) -> Runtime:
    legs = {f"t1/{i}": {"id": f"t1/{i}", "fare": fare} for i, fare in enumerate(fares)}
    return Runtime(trips.app, {"app.legs": legs})


def booking(nights: int = 2, **outcomes: pb.Answer) -> tuple[Runtime, pb.End]:
    """Book a trip. `cancel_flight` and `cancel_hotel` stand for the reversals."""
    names = {"cancel_flight": "flight$compensate", "cancel_hotel": "hotel$compensate"}
    runtime = Runtime(trips.app, {}, {names.get(name, name): answer for name, answer in outcomes.items()})
    return runtime, runtime.run("book", {"id": "t1", "nights": nights})


def test_the_trips_artifact():
    app, functions = declarations(trips.app)
    assert app.build == "trips-1"
    assert [(view.name, view.key_column) for view in app.views] == [("app.legs", "id"), ("app.trips", "id")]
    assert set(functions) == {"book", "fare", "fare$range", "quote"}
    assert {name: list(function.views) for name, function in functions.items() if function.views} == {
        "fare": ["app.legs"]
    }
    actions = {action.name: action for action in app.actions}
    assert set(actions) == {"flight", "flight$compensate", "hotel", "hotel$compensate"}
    assert set(functions["book"].commit) == set(actions)
    for name in ("flight", "hotel"):
        assert list(actions[name].identity.fields) == ["id"]
        assert actions[name].provider.compensate and not actions[name].provider.undo


@pytest.mark.parametrize("fares", [(), (4,), (4, 5, 6, 7, 8)], ids=len)
def test_a_quote_adds_up_the_legs_until_one_is_missing(fares: tuple[int, ...]):
    runtime = journey(*fares)
    assert json.loads(runtime.run("quote", {"id": "t1", "nights": 2}).result) == sum(fares)
    read = [fact.fetch.key for fact in runtime.facts if fact.HasField("fetch")]
    assert read == [f"t1/{i}" for i in range(len(fares) + 1)]


def test_a_quote_calls_steps_and_then_ranges():
    runtime = journey(4, 5, 6)
    runtime.run("quote", {"id": "t1", "nights": 2})
    calls = [(f.lookup.fn, json.loads(f.lookup.args)) for f in runtime.facts if f.HasField("lookup")]
    assert calls == [
        ("fare", [0, "0", '"t1"']),
        ("fare", [1, "4", '"t1"']),
        ("fare$range", [2, 2, "9", '"t1"']),
        ("fare", [2, "9", '"t1"']),
        ("fare", [3, "15", '"t1"']),
    ]


def test_a_booking_commits_the_flight_and_then_the_hotel():
    runtime, end = booking()
    trip = {"id": "t1", "nights": 2}
    assert runtime.declared == [("flight", trip), ("hotel", trip)]
    assert json.loads(end.result) == {"status": "succeeded", "value": "flight-t1 and hotel-t1"}
    assert not runtime.reversed


def test_a_refused_hotel_cancels_the_flight(capsys: pytest.CaptureFixture[str]):
    runtime, end = booking(nights=7)
    assert json.loads(end.result) == {
        "status": "compensated",
        "failed_action": "hotel",
        "reason": "no room for that long",
    }
    assert runtime.reversed == ["flight"]
    # The compensator gets the receipt of the flight.
    assert capsys.readouterr().out == "cancelled flight-t1\n"


def test_a_refused_flight_leaves_nothing_to_cancel():
    runtime, end = booking(flight=FULL)
    assert json.loads(end.result) == {"status": "compensated", "failed_action": "flight", "reason": "full"}
    assert [action for action, _ in runtime.declared] == ["flight"]
    assert not runtime.reversed


def test_a_refused_cancellation_blocks():
    runtime, end = booking(nights=7, cancel_flight=LATE)
    assert json.loads(end.result) == {
        "status": "blocked",
        "failed_action": "hotel",
        "compensation": "flight",
        "reason": "too late",
    }
    assert runtime.reversed == ["flight"]


@pytest.mark.parametrize(
    ("nights", "outcomes", "reversed_"),
    [(2, {"flight": LOST}, []), (2, {"hotel": LOST}, []), (7, {"cancel_flight": LOST}, ["flight"])],
    ids=["flight", "hotel", "cancellation"],
)
def test_an_unknown_outcome_pauses_the_booking(nights: int, outcomes: dict[str, pb.Answer], reversed_: list[str]):
    runtime, end = booking(nights, **outcomes)
    assert end == pb.End(paused=True)
    assert runtime.reversed == reversed_


def test_the_hotel_can_be_cancelled_too(capsys: pytest.CaptureFixture[str]):
    target = dumps({"operation": "op-1", "receipt": '"hotel-t1"', "target": dumps({"id": "t1", "nights": 2})})
    act = pb.Act(owner="book:t1", action="hotel$compensate", target=target, operation="op-2")
    assert asyncio.run(perform(trips.app, pb.Frame(act=act))) == pb.Outcome(result="null")
    assert capsys.readouterr().out == "cancelled hotel-t1\n"


TICKET = {"id": "k1", "order": "o1", "text": "Where is it?"}
ORDERS = {"app.orders": {"o1": {"id": "o1", "cents": 500}}}
REFUND = ("refund", {"order": "o1", "cents": 500})
DISCOUNT = {"action": "discount", "target": {"order": "o1", "percent": 10}}
DONE = Reply(output={"message": "Done"})


@pytest.fixture
def requests(monkeypatch: pytest.MonkeyPatch) -> list[Request]:
    """Every request that the model gets while the example's own script answers."""
    return play(monkeypatch, tickets.script)


def play(monkeypatch: pytest.MonkeyPatch, answer: Callable[[Request], Reply]) -> list[Request]:
    """Let `answer` stand in for the model, and record its requests."""
    asked: list[Request] = []

    def record(request: Request) -> Reply:
        asked.append(request)
        return answer(request)

    monkeypatch.setattr(tickets, "script", record)
    return asked


def turns(*replies: Reply) -> Callable[[Request], Reply]:
    return lambda request: replies[len(request.history)]


def use(tool: str, **arguments: Any) -> Reply:
    return Reply(calls=[Call(id="c1", tool=tool, arguments=arguments)])


def answer_ticket(
    rows: dict[str, dict[str, Any]] = ORDERS, outcomes: dict[str, pb.Answer] | None = None
) -> tuple[Runtime, dict[str, Any]]:
    runtime = Runtime(tickets.app, rows, outcomes)
    return runtime, json.loads(runtime.run("support", TICKET).result)


def told(request: Request) -> list[tuple[bool, Any]]:
    """What the model has heard about each call so far."""
    return [(result.error, result.content) for exchange in request.history for result in exchange.results]


def test_the_tickets_artifact():
    app, functions = declarations(tickets.app)
    assert app.build == "support-1"
    assert [(view.name, view.key_column) for view in app.views] == [("app.orders", "id"), ("app.tickets", "id")]
    assert set(functions) == {"support", "support$turn", "support$turn$range"}
    assert functions["support"].workflow.over == "app.tickets"
    turn = functions["support$turn"]
    assert (list(turn.views), list(turn.observes), list(turn.commit)) == (["app.orders"], ["model"], ["refund"])
    assert {action.name: list(action.identity.fields) for action in app.actions} == {
        "discount": ["order"],
        "refund": ["order"],
    }
    assert [(model.name, model.version) for model in app.observables] == [("model", "scripted-1")]


def test_a_ticket_is_refunded_and_a_discount_proposed(requests: list[Request], capsys: pytest.CaptureFixture[str]):
    runtime, run = answer_ticket()
    assert run == {
        "output": {"message": "It is refunded."},
        "stopped": None,
        "detail": "",
        "proposals": [DISCOUNT],
    }
    # The proposal is not carried out.
    assert runtime.declared == [REFUND]
    assert capsys.readouterr().out == "refunded o1\n"
    assert told(requests[-1]) == [
        (False, {"id": "o1", "cents": 500}),
        (False, "refund-o1"),
        (False, "Proposed. Not carried out."),
    ]


def test_the_model_sees_the_declared_agent(requests: list[Request]):
    answer_ticket()
    first = requests[0]
    assert (first.agent, first.prompt, first.history) == ("support", "Where is it?", [])
    assert first.instructions == "Help the customer. Refund an order that did not arrive."
    assert [tool.name for tool in first.tools] == ["look", "pay_back", "suggest"]
    # The model writes the percentage and nothing else. The order comes from the ticket.
    percent = {"percent": {"title": "Percent", "type": "integer"}}
    assert [tool.parameters["properties"] for tool in first.tools] == [{}, {}, percent]
    assert first.tools[2].description.endswith("It does not carry it out.")


def test_the_history_grows_by_one_turn_and_is_the_same_in_every_run(requests: list[Request]):
    runtime, _ = answer_ticket()
    first = list(requests)
    assert [len(request.history) for request in first] == [0, 1, 2, 3]
    for before, after in pairwise(first):
        assert after.history[:-1] == before.history
    calls = [call for exchange in first[-1].history for call in exchange.reply.calls]
    assert [call.id for call in calls] == ["call-0", "call-1", "call-2"]
    assert [call.tool for call in calls] == ["look", "pay_back", "suggest"]

    requests.clear()
    again, _ = answer_ticket()
    assert requests == first
    assert again.facts == runtime.facts


@pytest.mark.parametrize(
    ("outcome", "heard"), [(pb.Answer(refusal="too old"), "too old"), (LOST, DOUBT)], ids=["refused", "unknown"]
)
def test_a_failed_refund_reaches_the_model_and_the_customer(requests: list[Request], outcome: pb.Answer, heard: str):
    runtime, run = answer_ticket(outcomes={"refund": outcome})
    error, content = told(requests[-1])[1]
    assert error and content.startswith(heard)
    assert run["output"] == {"message": "Please wait for us to check."}
    assert runtime.declared == [REFUND]


def test_a_missing_order_is_a_tool_error(requests: list[Request]):
    runtime, run = answer_ticket({"app.orders": {}})
    assert told(requests[-1])[:2] == [(True, "There is no order o1.")] * 2
    assert run["output"] == {"message": "Please wait for us to check."}
    assert not runtime.declared


def test_a_repeated_refund_is_one_commit(monkeypatch: pytest.MonkeyPatch):
    requests = play(monkeypatch, turns(use("pay_back"), use("look"), use("pay_back"), DONE))
    runtime, _ = answer_ticket()
    assert [content for _, content in told(requests[-1])] == ["refund-o1", {"id": "o1", "cents": 500}, "refund-o1"]
    assert runtime.declared == [REFUND]


@pytest.mark.parametrize(
    ("call", "message"),
    [
        (use("look", order="o2"), "Invalid arguments. order: Extra inputs are not permitted"),
        (use("suggest", percent="10"), "Invalid arguments. percent"),
        (use("close"), "There is no tool close."),
    ],
    ids=["extra", "type", "unknown"],
)
def test_the_model_hears_of_an_invalid_call(monkeypatch: pytest.MonkeyPatch, call: Reply, message: str):
    requests = play(monkeypatch, turns(call, DONE))
    runtime, run = answer_ticket()
    [(error, content)] = told(requests[-1])
    assert error and content.startswith(message)
    assert not run["proposals"] and not runtime.declared


def test_an_invalid_answer_can_be_corrected(monkeypatch: pytest.MonkeyPatch):
    requests = play(monkeypatch, turns(Reply(output={"message": 1}), DONE))
    _, run = answer_ticket()
    assert "message: Input should be a valid string" in requests[1].history[-1].note
    assert (run["output"], run["stopped"]) == ({"message": "Done"}, None)


def test_a_model_without_an_answer_stops_the_run(monkeypatch: pytest.MonkeyPatch):
    def fail(request: Request) -> Reply:
        raise ObservationFailed("no such model")

    play(monkeypatch, fail)
    _, run = answer_ticket()
    assert (run["output"], run["stopped"], run["detail"]) == (None, "failed", "no such model")


def test_the_run_stops_after_six_turns(monkeypatch: pytest.MonkeyPatch):
    requests = play(monkeypatch, lambda request: use("look"))
    _, run = answer_ticket()
    assert (len(requests), run["stopped"]) == (6, "limit")
