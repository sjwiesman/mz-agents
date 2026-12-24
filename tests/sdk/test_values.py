"""Everything a worker sends is canonical JSON, whatever the order of the fields of a model."""

import asyncio
from datetime import UTC, datetime, timedelta, timezone
from decimal import Decimal
from typing import Any

import pytest
from pydantic import BaseModel, ConfigDict, Field, JsonValue, TypeAdapter

from mz_workflows import ActionCtx, App, Continue, Ctx, Saga
from mz_workflows.agents import Limits, Reply, Request
from mz_workflows.agents.agent import Inputs, State, Steps
from mz_workflows.agents.testing import Scripted, answer
from mz_workflows.sdk.app import encode
from mz_workflows.sdk.worker import call_provider, evaluate, inquire, perform
from mz_workflows_contracts.protocol import runtime_pb2 as pb

NOON = datetime(2026, 12, 24, 12, tzinfo=UTC)


class Order(BaseModel):
    id: str
    due: datetime


class Slot(BaseModel):
    order: str
    dock: str


class Report(BaseModel):
    model_config = ConfigDict(serialize_by_alias=True, validate_by_alias=True)

    total: int = Field(alias="sum")
    at: datetime
    parts: dict[str, int]


def test_a_value_has_one_text():
    report = Report.model_validate({"sum": 3, "at": NOON, "parts": {"b": 1, "a": 2}})
    text = '{"at":"2026-12-24T12:00:00Z","parts":{"a":2,"b":1},"sum":3}'
    assert encode(TypeAdapter(Report), report) == text


@pytest.mark.parametrize(
    ("of", "value"),
    [
        (datetime, NOON.astimezone(timezone(timedelta(hours=1)))),
        (datetime, NOON.replace(tzinfo=None)),
        (Decimal, Decimal("1E+5")),
        (JsonValue, 2**63),
        (float | None, float("nan")),
        # It would come back as text.
        (str | Decimal, Decimal("1")),
        # Nothing checked the units.
        (Order, Order.model_construct(id=1, due=NOON)),
    ],
    ids=["offset", "naive", "exponent", "integer", "nan", "union", "unchecked"],
)
def test_a_value_without_a_wire_form_is_refused(of, value):
    with pytest.raises(ValueError):
        encode(TypeAdapter(of), value)


def test_requests_and_results_are_canonical():
    app = App("values")
    orders = app.view("app.orders", "id", Order)
    slots = app.pool("slots", limit=1)
    seen = []

    def one(slot: Slot):
        seen.append(slot)
        yield slots.take(slot.dock, 1)

    @app.action(key=("order", "dock"), rules=one)
    async def book(slot: Slot) -> Slot:
        return slot

    @book.lookup()
    async def find(slot: Slot) -> Slot:
        return slot

    @book.compensate
    async def cancel(ctx: ActionCtx, receipt: Slot) -> None:
        seen.append((ctx.key, receipt))

    @app.workflow(over=orders, commit=[book])
    async def ship(ctx: Ctx, order: Order) -> Slot:
        return await ctx.commit(book, Slot(order=order.id, dock="A"))

    @app.saga(over=orders, actions=[book])
    async def sell(saga: Saga, order: Order) -> str:
        return (await saga.commit(book, Slot(order=order.id, dock="A"))).dock

    text = '{"dock":"A","order":"1"}'

    def run(name: str) -> list[pb.Fact]:
        facts = []

        async def exchange(batch):
            facts.extend(batch.facts)
            if batch.facts[-1].HasField("fetch"):
                return pb.Frame(values=pb.Values(answers=[pb.Answer(result=text)]))

        # Materialize puts spaces into its JSON.
        row = '{"id": "1", "due": "2026-12-24T12:00:00Z"}'
        asyncio.run(evaluate(app, pb.Invoke(fn=name, owner=f"{name}:1", args=row), exchange))
        return facts

    facts = run("ship")
    assert facts[0].declare.payload == facts[-1].end.result == text
    assert run("sell")[-1].end.result == '{"status":"succeeded","value":"A"}'
    slot = Slot(order="1", dock="A")
    assert seen == [slot, slot]

    act = pb.Act(action="book", operation="op", owner="ship:1", key="1/A", target=text)
    assert asyncio.run(perform(app, pb.Frame(act=act))).result == text
    assert asyncio.run(inquire(app, pb.Frame(inquire=act))).result == text
    acquired = encode(TypeAdapter(dict[str, str]), {"target": text, "receipt": text, "operation": "op"})
    undo = pb.Act(action="book$compensate", operation="undo", owner="sell:1", key="op", target=acquired)
    assert asyncio.run(perform(app, pb.Frame(act=undo))).result == "null"
    assert seen[2:] == [("1/A", slot)]


def test_a_model_cannot_stop_the_worker_with_its_reply():
    app = App("model")
    model = app.model("model", Scripted([Reply(output=2**63)]))
    request = Request(agent="a", account="a", instructions="", prompt="", history=[], tools=[], output={})
    outcome = asyncio.run(call_provider(model, request))
    assert Reply.model_validate_json(outcome.result).stopped == "schema"
    assert not outcome.HasField("usage")


def test_a_model_hears_that_its_answer_has_no_wire_form():
    class Model:
        async def call(self, *args) -> Reply:
            return answer(id="1", due="2026-12-24T12:00:00+01:00")

    model: Any = Model()
    steps = Steps("a", model, Order, Order, "", (), None, Limits())
    case = '{"due":"2026-12-24T12:00:00Z","id":"1"}'
    step = asyncio.run(steps(model, 0, State(), Inputs(prompt="", case=case)))
    assert isinstance(step, Continue)
    assert step.state.history[0].note.startswith("That is not a valid answer. value.due")
