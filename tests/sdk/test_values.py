"""Everything a worker sends is canonical JSON, whatever the order of the fields of a model."""

import asyncio
from datetime import UTC, datetime, timedelta, timezone
from decimal import Decimal
from enum import StrEnum
from typing import Annotated, Any, Literal, NamedTuple

import pytest
from pydantic import (
    AfterValidator,
    BaseModel,
    ConfigDict,
    Field,
    JsonValue,
    PlainSerializer,
    TypeAdapter,
    WithJsonSchema,
)
from pydantic_core import core_schema

from mz_workflows import ActionCtx, App, Continue, Ctx, Saga
from mz_workflows.agents import Limits, Reply, Request
from mz_workflows.agents.agent import Inputs, State, Steps
from mz_workflows.agents.testing import Scripted, answer
from mz_workflows.sdk.app import encode
from mz_workflows.sdk.schemas import plain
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


class Text(str):
    pass


class Whole(int):
    pass


class Pair(NamedTuple):
    count: int
    name: str


class Color(StrEnum):
    RED = "red"


class Tagged(str):
    """A type that brings its own core schema."""

    @classmethod
    def __get_pydantic_core_schema__(cls, source, handler):
        return core_schema.no_info_after_validator_function(cls, handler(str))


def outcome(schema: TypeAdapter[Any], value: Any) -> tuple[Any, ...]:
    try:
        return ("text", encode(schema, value))
    except ValueError as exc:
        return (type(exc), str(exc))


@pytest.mark.parametrize("of", [int, bool, str, tuple[()], tuple[int], tuple[int, bool, str]], ids=str)
def test_plain_types_encode_like_any_other(of, monkeypatch):
    """The short path gives the same text, or the same error, for values that fit and values that do not."""
    schema = TypeAdapter(of)
    assert plain(schema)
    scalars: list[Any] = [
        0,
        -1,
        2**63 - 1,
        -(2**63),
        2**63,
        -(2**63) - 1,
        True,
        False,
        None,
        1.0,
        float("nan"),
        Decimal(1),
    ]
    scalars += ["", "é", "e\u0301", "日本 🚚", '"\\/\b\n\x00\x7f\u2028', "\ud800", b"a"]
    scalars += [Text("a"), Whole(3), Color.RED]
    tuples = [(), [], [1], (1, True, "é"), (1, 1, "a"), (1, True, "\ud800"), (2**63, True, "a"), Pair(1, "a")]
    samples = [*scalars, *tuples, *((item,) for item in scalars)]
    short = [outcome(schema, value) for value in samples]
    monkeypatch.setattr("mz_workflows.sdk.app.plain", lambda schema: False)
    assert short == [outcome(schema, value) for value in samples]
    assert any(found[0] == "text" for found in short)
    assert any(found[0] != "text" for found in short)


@pytest.mark.parametrize(
    "schema",
    [
        TypeAdapter(float),
        TypeAdapter(int | str),
        TypeAdapter(Literal[1]),
        TypeAdapter(Color),
        TypeAdapter(Pair),
        TypeAdapter(Tagged),
        TypeAdapter(Slot),
        TypeAdapter(list[int]),
        TypeAdapter(tuple[int, ...]),
        TypeAdapter(tuple[tuple[int]]),
        TypeAdapter(tuple[int, float]),
        TypeAdapter(Annotated[int, Field(gt=1)]),
        TypeAdapter(Annotated[str, Field(max_length=1)]),
        TypeAdapter(Annotated[int, AfterValidator(abs)]),
        TypeAdapter(Annotated[int, PlainSerializer(str)]),
        TypeAdapter(Annotated[int, WithJsonSchema({"type": "string"})]),
        TypeAdapter(tuple[Annotated[int, Field(gt=1)]]),
        TypeAdapter(Annotated[tuple[int], AfterValidator(tuple)]),
    ],
    ids=repr,
)
def test_an_adorned_type_is_not_plain(schema):
    assert not plain(schema)


def test_customization_still_applies():
    limited = TypeAdapter(tuple[Annotated[int, Field(gt=1)]])
    with pytest.raises(ValueError, match="greater than 1"):
        encode(limited, (1,))
    # The dump does not fit the schema of an integer.
    with pytest.raises(ValueError):
        encode(TypeAdapter(Annotated[int, PlainSerializer(str)]), 1)
    with pytest.raises(ValueError, match="round-trip"):
        encode(TypeAdapter(Annotated[int, AfterValidator(lambda value: value + 1)]), 1)


@pytest.mark.parametrize("config", [ConfigDict(str_to_upper=True), ConfigDict(str_max_length=2)], ids=str)
def test_the_config_of_a_plain_adapter_applies(config, monkeypatch):
    """The core schema does not show it, so validation has to run on both paths."""
    schema = TypeAdapter(tuple[str], config=config)
    assert plain(schema)
    samples = [("a",), ("ß",), ("abc",)]
    short = [outcome(schema, value) for value in samples]
    assert short != [outcome(TypeAdapter(tuple[str]), value) for value in samples]
    monkeypatch.setattr("mz_workflows.sdk.app.plain", lambda schema: False)
    assert short == [outcome(schema, value) for value in samples]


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
