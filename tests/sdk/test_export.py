"""An app becomes a portable specification, and its code stays behind."""

import subprocess
import sys
from collections.abc import Callable
from datetime import datetime
from decimal import Decimal
from enum import Enum
from importlib import import_module
from pathlib import Path
from typing import Annotated, Any, Literal, TypedDict

import pytest
from pydantic import BaseModel, ConfigDict, Field, JsonValue, PositiveInt, TypeAdapter, WithJsonSchema, computed_field

from mz_workflows import (
    App,
    Compensated,
    Continue,
    Ctx,
    Iteration,
    Live,
    Page,
    Place,
    Proposal,
    ReadCtx,
    Saga,
    Succeeded,
)
from mz_workflows.agents import Run
from mz_workflows.agents.testing import Scripted
from mz_workflows.sdk.app import encode as write
from mz_workflows.sdk.schemas import wire
from mz_workflows_contracts import (
    ContractError,
    application_id,
    decode,
    decode_application,
    dumps,
    encode,
    encode_application,
    identify,
)

ROOT = Path(__file__).resolve().parents[2]
EXAMPLES = sorted(".".join(path.relative_to(ROOT).with_suffix("").parts) for path in ROOT.glob("examples/*/*/app.py"))

type Tag = Annotated[str, Field(min_length=1, max_length=8)]
type Tags = dict[Tag, list[Tag]]
type Tree = dict[str, Tree] | int

# An integer, then any number of further items: of any type, or all strings.
OPEN_ARRAY = {"type": "array", "prefixItems": [{"type": "integer"}], "minItems": 1}
MIXED_ARRAY = {**OPEN_ARRAY, "items": {"type": "string"}}


class Color(Enum):
    RED = "red"
    BLUE = "blue"


class Order(BaseModel):
    """What somebody bought."""

    id: str
    sku: str
    units: PositiveInt = Field(description="How many")
    due: datetime
    tags: Tags = Field(default_factory=dict)


class Batch(BaseModel):
    orders: list[Order]


class Stock(BaseModel):
    sku: str
    units: Live


class Slot(BaseModel):
    order: str
    sku: str
    units: int
    price: float = 1.0


class Plan(BaseModel):
    sku: str


class Open(BaseModel):
    model_config = ConfigDict(extra="allow")


class Partial(TypedDict, total=False):
    a: int


def no_rules(order: Order):
    yield from ()


def application(build: str = "shop-1") -> App:
    app = App(build)
    orders = app.view("app.orders", "id", Order)
    batches = app.view("app.batches", "id", Batch)
    shelves = app.view("app.stock", "sku", Stock, readiness="app.loaded")
    stock = app.pool("stock", over=shelves, limit="units")
    calls = app.pool("calls", limit=2, reusable=True)
    app.counter("failures")
    model = app.model("model", Scripted([]))

    @app.observable(rules=lambda sku: [calls.take("all", 1)])
    async def price(sku: str) -> Decimal:
        return Decimal(1)

    @app.allocation(key=("order", "sku"), wait=True, place=Place(reserve_after=None))
    def reserve(slot: Slot):
        yield stock.take(slot.sku, slot.units)

    @app.action(key="self")
    async def charge(order: str) -> str:
        return order

    @charge.compensate
    async def refund(receipt: str) -> None:
        pass

    @app.compute(uses=[price])
    async def quote(ctx: Ctx, sku: str) -> Decimal:
        return await ctx.call(price, sku)

    @app.loop()
    async def add(ctx: Ctx, i: int, total: int, job: Slot) -> Iteration[int]:
        return Continue(total)

    @app.decision(over=orders, rules=no_rules)
    def admit(ctx: ReadCtx, order: Order) -> Proposal[Literal["yes", "no"]]:
        return Proposal("yes", otherwise="no")

    @app.decision(over=batches, page=Page(items="orders", key="id", limit=8))
    def screen(ctx: ReadCtx, batch: Batch) -> list[bool]:
        return [True for _ in batch.orders]

    helper = app.agent("helper", case=Order, model=model, output=Plan, instructions="Be brief.", tools=[])

    @app.workflow(over=orders, uses=[shelves, quote, add, admit, helper], maintain=[reserve])
    async def fulfill(ctx: Ctx, order: Order) -> str | None:
        return None

    @app.saga(over=orders, actions=[charge])
    async def sell(saga: Saga, order: Order) -> str:
        return await saga.commit(charge, order.id)

    return app


app = application()


def named(items: Any, name: str) -> Any:
    return next(item for item in items if item.name == name)


def test_specification_covers_every_declaration():
    spec = decode_application(app.build_artifact())
    assert spec == app.specification
    kinds = {fn.name: fn.WhichOneof("kind") for fn in spec.functions}
    assert kinds == {
        "add": "compute",
        "add$range": "compute",
        "admit": "decision",
        "fulfill": "workflow",
        "helper": "compute",
        "helper$turn": "compute",
        "helper$turn$range": "compute",
        "quote": "compute",
        "screen": "decision",
        "sell": "workflow",
    }
    fulfill = named(spec.functions, "fulfill")
    assert (list(fulfill.views), list(fulfill.outputs)) == (["app.stock"], ["admit"])
    assert list(fulfill.calls) == ["add", "add$range", "helper", "quote"]
    assert named(spec.functions, "admit").decision.HasField("rules")
    assert named(spec.functions, "screen").decision.page.items == "orders"
    assert "Be brief." in named(spec.functions, "helper$turn").settings
    assert named(spec.functions, "add").settings

    reserve, charge = named(spec.actions, "reserve"), named(spec.actions, "charge")
    assert list(reserve.identity.fields) == ["order", "sku"]
    assert reserve.allocation.rules.wait and not reserve.allocation.rules.HasField("reserve_after_ms")
    assert not charge.identity.fields and charge.provider.compensate and not charge.provider.undo
    assert named(spec.actions, "charge$compensate").inverse.action == "charge"

    shelves = named(spec.views, "app.stock")
    assert (list(shelves.live_fields), shelves.readiness) == (["units"], "app.loaded")
    assert named(spec.pools, "stock").live.field == "units"
    assert named(spec.pools, "calls").fixed == 2 and named(spec.pools, "calls").reusable
    assert [counter.name for counter in spec.counters] == ["failures"]
    assert named(spec.observables, "price").HasField("rules")


def test_code_stays_in_the_bindings():
    raw, spec, bound = app.build_artifact(), app.specification, app.bindings
    for name in (b"lambda", b"test_export", b"What somebody bought"):
        assert name not in raw
    assert bound.fingerprint == app.fingerprint == application_id(raw)
    for kind in ("functions", "actions", "observables"):
        assert getattr(bound, kind).keys() == {item.name for item in getattr(spec, kind)}
    assert all(callable(item.body) for item in (*bound.functions.values(), *bound.observables.values()))
    with pytest.raises(TypeError):
        bound.functions["other"] = bound.functions["quote"]  # ty: ignore[invalid-assignment]


def test_equal_declarations_have_equal_bytes():
    assert application().build_artifact() == app.build_artifact()
    assert application("shop-2").fingerprint != app.fingerprint

    def views(*names: str) -> bytes:
        found = App("order")
        for name in names:
            found.view(name, "id", Order)
        return found.build_artifact()

    assert views("app.a", "app.b") == views("app.b", "app.a")


def build(target: str, out: Path, seed: str = "0") -> subprocess.CompletedProcess[str]:
    command = [sys.executable, "-m", "mz_workflows.sdk.cli", "build", target, "--out", str(out)]
    env = {"PYTHONHASHSEED": seed, "PYTHONPATH": str(ROOT / "src")}
    return subprocess.run(command, cwd=ROOT, env=env, capture_output=True, text=True)


@pytest.mark.parametrize("seed", ["1", "2"])
def test_build_command(tmp_path, seed):
    done = build("tests.sdk.test_export:app", tmp_path / "app.pb", seed)
    assert done.returncode == 0, done.stderr
    assert (tmp_path / "app.pb").read_bytes() == app.build_artifact()
    assert done.stdout.strip() == app.fingerprint


LOCAL_APP = """
from mz_workflows import App

app = App("local")


@app.observable()
async def price(sku: str) -> int:
    return 1
"""


def test_console_script_imports_an_app_from_the_working_directory(tmp_path):
    (tmp_path / "local_app.py").write_text(LOCAL_APP)
    script = Path(sys.executable).with_name("mz-workflows-sdk")
    command = [str(script), "build", "local_app:app", "--out", "app.pb"]
    # The empty environment leaves out any PYTHONPATH that would hide a missing working directory.
    done = subprocess.run(command, cwd=tmp_path, env={}, capture_output=True, text=True)
    assert done.returncode == 0, done.stderr
    raw = (tmp_path / "app.pb").read_bytes()
    assert [item.name for item in decode_application(raw).observables] == ["price"]
    assert done.stdout.strip() == application_id(raw)


unordered = App("unordered")


@unordered.observable()
async def labels(order: str) -> set[str]:
    return {order}


def test_build_command_refuses_an_app_it_cannot_describe(tmp_path):
    done = build("tests.sdk.test_export:unordered", tmp_path / "app.pb")
    assert done.returncode == 2
    assert "labels: the wire format cannot express uniqueItems" in done.stderr
    assert not (tmp_path / "app.pb").exists()


@pytest.mark.parametrize("name", EXAMPLES)
def test_examples(name):
    found: App = import_module(name).app
    raw = found.build_artifact()
    spec = decode_application(raw)
    assert spec == found.specification
    assert encode_application(spec) == raw


class Seat(BaseModel):
    row: str
    number: int
    price: float
    note: str | None
    holder: Plan


SEAT = {"row": "a/b~c", "number": -7, "price": 1.0, "note": None, "holder": {"sku": "a"}}


@pytest.mark.parametrize(
    ("of", "key", "value", "expected"),
    [
        (str, "self", "a/b~c", "a/b~c"),
        (int, "self", 7, "7"),
        (Seat, "row", SEAT, "a/b~c"),
        (Seat, "number", SEAT, "-7"),
        (Seat, ("row", "number"), SEAT, "a~1b~0c/-7"),
        (Seat, ("number", "row"), SEAT, "-7/a~1b~0c"),
    ],
)
def test_the_specification_and_a_canonical_target_give_the_key(of, key, value, expected):
    async def book(target):
        return ""

    book.__annotations__ = {"target": of, "return": str}
    found = App("keys")
    action = found.action(key=key)(book)
    (declared,) = decode_application(found.build_artifact()).actions
    text = dumps(value)
    assert identify(declared.identity, decode(declared.target, text)) == expected
    assert write(action.payload, action.payload.validate_json(text)) == text
    assert action.identify(text)[1] == expected


def test_no_part_of_a_key_is_empty():
    with pytest.raises(ContractError, match="empty"):
        app.actions["charge"].identify('""')
    with pytest.raises(ContractError, match="empty"):
        app.actions["reserve"].identify('{"order":"a","price":1.0,"sku":"","units":1}')
    with pytest.raises(ContractError, match="canonical"):
        app.actions["reserve"].identify('{"order":"a","sku":"b","units":1,"price":1.0}')


@pytest.mark.parametrize(
    "key",
    [
        "missing",
        "price",
        "note",
        "holder",
        "holder.sku",
        "self",
        (),
        ("row", "row"),
        ("row", "missing"),
        ("row", 1),
        ["row"],
        None,
        str,
        lambda seat: seat.row,
    ],
)
def test_invalid_keys(key):
    with pytest.raises(ContractError):

        @App("keys").action(key=key)
        async def book(seat: Seat) -> str:
            return seat.row


@pytest.mark.parametrize(
    ("of", "valid", "invalid"),
    [
        (Tags, [{}, {"a": ["b"]}], [{"": []}, {"a": [""]}, {"a": ["too long a"]}]),
        (Tree, [1, {"a": {"b": 1}}], ["a", {"a": "b"}]),
        (JsonValue, [None, {"a": [1, 1.5, "b"]}], []),
        (Annotated[int, Field(gt=0, lt=10)], [1, 9], [0, 10, 1.0]),
        (Annotated[int, Field(ge=0, le=10)], [0, 10], [-1, 11]),
        (Annotated[list[int], Field(max_length=1)], [[], [1]], [[1, 2]]),
        (Literal["a", 1, None], ["a", 1, None], ["b", 2, True]),
        (Color, ["red"], ["RED"]),
        (Decimal, ["1.00"], [1.0, "1e5"]),
        (datetime, ["2026-12-24T09:30:00Z"], ["2026-12-24"]),
        (float, [1.0], [1, "1.0"]),
        (tuple[int, str], [[1, "a"]], [[1], [1, 2]]),
        (tuple[()], [[]], [[1]]),
        (dict[Literal["a"], int], [{"a": 1}], [{"b": 1}]),
        (Slot, [{"order": "a", "sku": "b", "units": 1, "price": 1.0}], [{"order": "a", "sku": "b", "units": 1}]),
        (
            Succeeded[int] | Compensated,
            [
                {"status": "succeeded", "value": 1},
                {"status": "compensated", "failed_action": "charge", "reason": "no"},
            ],
            [{"value": 1}, {"status": "succeeded", "value": "a"}],
        ),
        (
            Run[Plan],
            [{"output": {"sku": "a"}, "stopped": None, "detail": "", "proposals": []}],
            [{"answer": {"sku": "a"}, "stopped": None, "detail": "", "proposals": []}],
        ),
    ],
    ids=str,
)
def test_schemas(of, valid, invalid):
    schema = wire(TypeAdapter(of))
    for value in valid:
        assert encode(schema, value) == dumps(value)
    for value in invalid:
        with pytest.raises(ContractError):
            encode(schema, value)
            pytest.fail(f"accepted {value}")


@pytest.mark.parametrize(
    "of",
    [
        set[int],
        int | set[int],
        Callable[[], int],
        int | Callable[[], int],
        Open,
        Partial,
        pytest.param(Annotated[list[Any], WithJsonSchema(OPEN_ARRAY)], id="open array"),
        pytest.param(Annotated[list[Any], WithJsonSchema(MIXED_ARRAY)], id="mixed array"),
    ],
    ids=str,
)
def test_types_without_a_wire_form(of):
    with pytest.raises(ContractError):
        wire(TypeAdapter(of))


def test_a_view_has_plain_columns():
    class Row(BaseModel):
        id: str
        note: str = ""

        @computed_field
        @property
        def label(self) -> str:
            return self.id

    found = App("rows")
    found.view("app.rows", "id", Row)
    (view,) = found.specification.views
    assert [field.name for field in view.row.root.record.fields] == ["id", "note"]
    found.view("unqualified", "id", Row)
    with pytest.raises(ContractError, match=r"schema\.relation"):
        found.build_artifact()
