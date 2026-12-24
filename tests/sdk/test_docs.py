"""The doc comments are complete, and their examples work."""

import ast
import inspect
import re
import shutil
import subprocess
import sys
import textwrap
from collections.abc import Iterator
from datetime import timedelta
from types import ModuleType
from typing import TypeAliasType

import pytest
from pydantic import BaseModel

import mz_workflows
from mz_workflows import ActionCtx, App, Ctx, HelperCtx, Live, ReadCtx, agents
from mz_workflows.agents import testing

IMPORTS = """
from collections.abc import Iterator
from datetime import datetime, timedelta
from typing import Any
from pydantic import BaseModel
from mz_workflows import *
from mz_workflows.agents import *
from mz_workflows.agents.testing import Scripted, answer, call
from mz_workflows.agents.anthropic import Claude
"""

# What the examples take for granted. Each one gets only the names it uses.
SHOP = {
    "app": 'app = App("docs")',
    "ctx": "ctx: Ctx",
    "service": "service: Any = None",
    "bank": "bank: Any = None",
    "carrier": "carrier: Any = None",
    "Order": "class Order(BaseModel):\n    id: str\n    sku: str\n    units: int\n    customer: str\n"
    "    tracking: str\n    expires_at: datetime\n",
    "Customer": "class Customer(BaseModel):\n    id: str\n",
    "Receipt": "class Receipt(BaseModel):\n    id: str\n    units: int\n",
    "Cart": "class Cart(BaseModel):\n    id: str\n    sku: str\n    units: int\n    buyer: str\n    cents: int\n",
    "Tender": "class Tender(BaseModel):\n    load: str\n",
    "Booking": "class Booking(BaseModel):\n    id: str\n    pallets: int\n",
    "Move": "class Move(BaseModel):\n    source: str\n    destination: str\n    units: int\n",
    "Request": "class Request(BaseModel):\n    id: str\n    hall: str\n",
    "Job": "class Job(BaseModel):\n    id: str\n",
    "Row": "class Row(BaseModel):\n    id: str\n    count: int\n    cents: Live\n    units: Live\n    seats: Live\n",
    "Item": "class Item(BaseModel):\n    id: str\n",
    "OrderPage": "class OrderPage(BaseModel):\n    id: str\n    orders: list[Item]\n",
    "Load": "class Load(BaseModel):\n    id: str\n    notes: str\n",
    "Dock": "class Dock(BaseModel):\n    dock: str\n    spaces: Live\n",
    "Slot": "class Slot(BaseModel):\n    load: str\n    dock: str\n",
    "Plan": "class Plan(BaseModel):\n    dock: str | None\n",
    "Shortage": "class Shortage(BaseModel):\n    id: str\n    bulletin: str\n",
    "Purchase": "class Purchase(BaseModel):\n    shortage: str\n    part: str\n",
    "Payment": "class Payment(BaseModel):\n    id: str\n    pay_by: datetime\n",
    "order": 'order = Order(id="1", sku="a", units=1, customer="c", tracking="t", expires_at=datetime.now())',
    "job": 'job = Job(id="1")',
    "want": 'want = Order(id="1", sku="a", units=1, customer="c", tracking="t", expires_at=datetime.now())',
    "cart": 'cart = Cart(id="1", sku="a", units=1, buyer="b", cents=1)',
    "move": 'move = Move(source="a", destination="b", units=1)',
    "payment": 'payment = Payment(id="1", pay_by=datetime.now())',
    "case": 'case = Shortage(id="1", bulletin="b")',
    "user": 'user = "u"',
    "sku": 'sku = "a"',
    "dock": 'dock = "A"',
    "orders": 'orders = app.view("app.orders", "id", Order)',
    "customers": 'customers = app.view("app.customers", "id", Customer)',
    "receipts": 'receipts = app.view("app.receipts", "id", Receipt)',
    "requests": 'requests = app.view("app.requests", "id", Request)',
    "loads": 'loads = app.view("app.loads", "id", Load)',
    "docks": 'docks = app.view("app.docks", "dock", Dock)',
    "halls": 'halls = app.view("app.halls", "id", Row)',
    "rates": 'rates = app.view("app.rates", "id", Row)',
    "limits": 'limits = app.view("app.limits", "id", Row)',
    "votes": 'votes = app.view("app.votes", "id", Row)',
    "pages": 'pages = app.view("app.pages", "id", Row)',
    "order_pages": 'order_pages = app.view("app.order_pages", "id", OrderPage)',
    "stock": 'stock = app.pool("stock", limit=9)',
    "credit": 'credit = app.pool("credit", limit=9)',
    "seats": 'seats = app.pool("seats", limit=9)',
    "tokens": 'tokens = app.pool("tokens", limit=9)',
    "failures": 'failures = app.counter("failures")',
    "strikes": 'strikes = app.counter("strikes")',
    "blocked": 'blocked = app.counter("blocked")',
    "one_call": "def one_call(currency: str) -> Iterator[Any]:\n    yield tokens.take(currency, 1)\n",
    "turn_rules": "def turn_rules(turn: Turn) -> Iterator[Any]:\n    yield tokens.take(turn.account, 1)\n",
    "reserve": "@app.allocation(key=lambda o: o.id)\ndef reserve(o: Order):\n    yield stock.take(o.sku, 1)\n",
    "hold": "@app.action(key=str)\nasync def hold(o: str) -> str:\n    return o\n"
    "@hold.undo\nasync def unhold(receipt: str) -> None: pass\n",
    "hold_dock": "@app.allocation(key=lambda o: o.id)\ndef hold_dock(o: Order):\n    yield stock.take(o.sku, 1)\n",
    "send_reminder": "@app.action(key=str)\nasync def send_reminder(o: str) -> str:\n    return o\n",
    "ship": "@app.action(key=lambda o: o.id)\nasync def ship(o: Order) -> str:\n    return o.id\n",
    "purchase": "@app.action(key=lambda p: p.part)\nasync def purchase(p: Purchase) -> str:\n    return p.part\n",
    "charge": "@app.action(key=str)\nasync def charge(o: str) -> str:\n    return o\n"
    "@charge.compensate\nasync def refund(receipt: str) -> None: pass\n",
    "send": "@app.action(key=str)\nasync def send(o: str) -> str:\n    return o\n"
    "@send.compensate\nasync def recall(receipt: str) -> None: pass\n",
    "book_van": "@app.action(key=lambda b: b.id)\nasync def book_van(b: Booking) -> str:\n    return b.id\n",
    "tender": "@app.action(key=lambda t: t.load)\nasync def tender(t: Tender) -> str:\n    return t.load\n",
    "exchange_rate": "@app.observable()\nasync def exchange_rate(currency: str) -> int:\n    return 1\n",
    "received": "@app.compute()\nasync def received(ctx: HelperCtx, order: str, units: int) -> bool:\n"
    "    return True\n",
    "add_page": "@app.loop()\nasync def add_page(ctx: HelperCtx, i: int, s: int, job: str) -> Iteration[int]:\n"
    "    return Stop(s)\n",
    "claude": 'claude = app.model("claude", Scripted([]))',
    "tracer": 'tracer = app.agent("tracer", case=Order, model=claude, output=Plan, instructions="Trace it.", tools=[])',
    "buyer": 'buyer = app.agent("buyer", case=Shortage, model=claude, output=Purchase, instructions="Buy.", tools=[])',
}

STUB_BODY = "invalid-implicit-return-in-function-with-stub-body"

# These describe a reader of their own, or say the same thing about different things.
LOCAL = {
    "App.tool": {
        "reserve": "@app.allocation(key=lambda s: s.dock)\ndef reserve(s: Slot):\n    yield seats.take(s.dock, 1)\n"
    },
    "App.agent": {
        "reserve": "@app.allocation(key=lambda s: s.dock)\ndef reserve(s: Slot):\n    yield seats.take(s.dock, 1)\n",
        "hold_dock": "@app.tool(maintain=[reserve])\nasync def hold_dock(ctx: Ctx, dock: str) -> str:\n"
        '    """Hold a dock."""\n'
        "    await ctx.maintain(reserve, Slot(load=dock, dock=dock))\n    return dock\n",
    },
    "Page": {"pages": SHOP["order_pages"].replace("order_pages =", "pages =")},
    "ReadCtx.read": {"order": SHOP["order"]},
    "Adapter": {"Request": "from mz_workflows.agents import Request"},
    "testing": {"Request": "from mz_workflows.agents import Request"},
}


def symbols() -> Iterator[tuple[str, object]]:
    """Every public name with its public methods. A name's own text counts, and not an inherited one."""
    for module, names in (
        (mz_workflows, mz_workflows.__all__),
        (agents, agents.__all__),
        (testing, ["Scripted", "answer", "call", "calls"]),
    ):
        yield module.__name__.split(".")[-1], module
        for name in names:
            found = getattr(module, name)
            if isinstance(found, TypeAliasType) or name in ("Live", "Model"):
                continue  # Python keeps no doc comment for an alias
            yield name, found
            for part, member in vars(found).items() if inspect.isclass(found) else ():
                member = member.__func__ if isinstance(member, classmethod | staticmethod) else member
                if not part.startswith("_") and (inspect.isfunction(member) or isinstance(member, property)):
                    yield f"{name}.{part}", member


SYMBOLS = dict(symbols())


def text(symbol: object) -> str:
    own = vars(symbol).get("__doc__") if inspect.isclass(symbol) else symbol.__doc__
    generated = inspect.isclass(symbol) and re.match(rf"{symbol.__name__}\(.*\)( -> None)?$", own or "", re.DOTALL)
    return "" if generated else inspect.cleandoc(own or "")


def blocks(doc: str) -> Iterator[str]:
    """The indented parts, without the lists of Args and Raises."""
    doc = re.split(r"^(?:Args|Raises):$", doc, flags=re.MULTILINE)[0]
    for part in re.findall(r"(?:^(?: {4}.*)?\n?)+", doc, flags=re.MULTILINE):
        if part.strip():
            yield textwrap.dedent(part).strip("\n")


def table(block: str) -> bool:
    return all(re.search(r"\S {2,}\S", line) for line in block.splitlines() if line.strip())


def parses(block: str) -> bool:
    try:
        ast.parse(textwrap.dedent(block))
    except SyntaxError:
        return False
    return True


EXAMPLES = {
    f"{name}-{i}": block
    for name, symbol in SYMBOLS.items()
    for i, block in enumerate(blocks(text(symbol)))
    if parses(block) or not table(block)
}


def module(name: str) -> str:
    """The example as a file of its own, after the definitions it needs."""
    block, owner = EXAMPLES[name], name.rsplit("-", 1)[0]
    shop = SHOP | LOCAL.get(owner, {})
    tree = ast.parse(block)
    declares = any(isinstance(n, ast.ClassDef | ast.FunctionDef | ast.AsyncFunctionDef | ast.Import) for n in tree.body)
    if not declares and not block.startswith(tuple(f"{word} = app." for word in ("claude", "seats", "halls", "app"))):
        block = "async def example():\n" + textwrap.indent(block, "    ")
    needed: dict[str, str] = {}

    def need(source: str, own: frozenset[str] = frozenset()) -> None:
        nodes = list(ast.walk(ast.parse(source)))
        made = {n.id for n in nodes if isinstance(n, ast.Name) and isinstance(n.ctx, ast.Store)} | {
            n.name for n in nodes if isinstance(n, ast.ClassDef | ast.FunctionDef | ast.AsyncFunctionDef)
        }
        for node in nodes:
            if isinstance(node, ast.Name) and node.id in shop and node.id not in made | own | needed.keys():
                need(shop[node.id], own | {node.id})
                needed.setdefault(node.id, shop[node.id])

    need(block)
    return "\n".join([IMPORTS, *needed.values(), block, ""])


@pytest.mark.parametrize("name", SYMBOLS)
def test_every_public_name_has_its_own_doc_comment(name):
    assert text(SYMBOLS[name]), f"{name} has no doc comment"


@pytest.mark.parametrize("name", EXAMPLES)
def test_every_example_registers(name):
    found = ModuleType("example")
    exec(compile(module(name), name, "exec"), found.__dict__)
    if app := found.__dict__.get("app"):
        assert app.manifest


def test_every_example_has_the_right_types(tmp_path):
    for name in EXAMPLES:
        (tmp_path / f"{name.replace('.', '_').replace('-', '_')}.py").write_text(module(name))
    # An example can leave out a body with "..." and unpack a name that it takes for granted.
    ty = shutil.which("ty")
    assert ty, "run the tests with uv run"
    command = [ty, "check", "--output-format", "concise", "--ignore", STUB_BODY, "--python", sys.prefix]
    done = subprocess.run([*command, str(tmp_path)], capture_output=True, text=True)
    assert done.returncode == 0, done.stdout + done.stderr


class Case(BaseModel):
    id: str
    units: Live


@pytest.fixture
def app():
    return App("rules")


def one(*rules):
    def policy(case: Case):
        yield from rules

    return policy


def test_a_hold_needs_an_undo_handler(app):
    @app.action(key=str)
    async def book(room: str) -> str:
        return room

    with pytest.raises(ValueError, match="undo"):

        @app.workflow(over=app.view("app.cases", "id", Case), maintain=[book])
        async def stay(ctx: Ctx, case: Case) -> str:
            return await ctx.maintain(book, case.id)


def test_a_pool_is_reusable_or_has_a_window(app):
    with pytest.raises(ValueError):
        app.pool("slots", limit=1, reusable=True, window=timedelta(seconds=1))


def test_the_limit_of_a_pool_is_a_live_field(app):
    class Plain(BaseModel):
        id: str
        units: int

    with pytest.raises(ValueError, match="Live"):
        app.pool("stock", over=app.view("app.plain", "id", Plain), limit="units")


def test_a_decision_has_rules_or_a_page(app):
    class Batch(BaseModel):
        id: str
        items: list[Case]

    with pytest.raises(ValueError):

        @app.decision(
            over=app.view("app.batches", "id", Batch),
            rules=one(),
            page=mz_workflows.Page(items="items", key="id", limit=3),
        )
        def screen(ctx: ReadCtx, page: Batch) -> list[bool]:
            return [True for _ in page.items]


def test_a_decision_is_not_async(app):
    with pytest.raises(ValueError):

        @app.decision(over=app.view("app.cases", "id", Case))
        async def decide(ctx: ReadCtx, case: Case) -> str:
            return "yes"


def test_a_model_tool_needs_a_docstring(app):
    with pytest.raises(ValueError, match="docstring"):

        @app.tool()
        async def look(ctx: HelperCtx, name: str) -> str:
            return name


def test_a_comparison_cannot_be_used_in_an_if(app):
    with pytest.raises((TypeError, ValueError)):
        if app.pool("stock", limit=1).left("a") <= 1:
            pass


def test_an_action_takes_one_target(app):
    with pytest.raises(ValueError):

        @app.action(key=str)
        async def book(ctx: ActionCtx, room: str, night: str) -> str:
            return room
