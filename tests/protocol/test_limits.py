"""What a worker's facts count toward the limits on projected payload, as docs/protocol.md defines it.

The expected sizes are written out by hand. They hold for every representation of a fact in the engine, so
a change of private types must not change a number here.
"""

import asyncio
from datetime import timedelta
from typing import Any

import pytest
from pydantic import BaseModel

from mz_workflows import App, Ctx, Live, Proposal, ReadCtx, Saga
from mz_workflows_contracts.protocol import runtime_pb2 as pb
from mz_workflows_contracts.protocol.session import ProtocolError
from mz_workflows_contracts.rules_pb2 import Add, Amount, Balance, Check, LiveField, Rule, Rules, Take, Term
from mz_workflows_runtime import stream
from mz_workflows_runtime.codec import NONE, Update
from mz_workflows_runtime.inputs import Outcome
from mz_workflows_runtime.waits import Group
from tests.protocol.relay import PRIVATE, SHARED, Relay, receipt

MIB = 1 << 20
# A resource or observation ID.
DIGEST = 64
ONE = Amount(constant=1)


class Row(BaseModel):
    name: str
    units: Live


class Vote(BaseModel):
    name: str
    outcome: str


ROW = '{"name":"a","units":2}'


def shop():
    app = App("shop")
    rows = app.view("app.rows", "name", Row)
    app.pool("stock", limit=10)
    app.pool("live", over=rows, limit="units")
    app.pool("calls", limit=10, window=timedelta(seconds=1))
    app.counter("seen")

    votes = app.view("app.votes", "name", Vote)

    def policy(name: str):
        return []

    def choices(row: Row):
        return []

    @app.observable(ttl=timedelta(seconds=30))
    async def count(name: str) -> int:
        return 1

    shelf = app.pool("shelf", over=count)

    @app.compute()
    async def child(ctx: Ctx, name: str) -> str:
        return name

    @app.action(key="self", rules=policy)
    async def book(name: str) -> str:
        return name

    @book.undo
    async def cancel(receipt: str) -> None:
        pass

    @app.action(key="self")
    async def buy(name: str) -> str:
        return name

    @app.allocation(applied_by=buy)
    def pick(name: str):
        yield shelf.take(name, 1)

    @app.observable()
    async def look(name: str) -> str:
        return name

    @app.workflow(over=rows, uses=[rows, child, look], maintain=[book], commit=[pick, buy])
    async def work(ctx: Ctx, row: Row) -> str:
        return "done"

    @app.saga(over=rows, actions=[book])
    async def sell(saga: Saga, row: Row) -> str:
        return await saga.commit(book, row.name)

    @app.decision(over=rows, uses=[votes], rules=choices)
    def decide(ctx: ReadCtx, row: Row) -> Proposal[str]:
        return Proposal("yes", otherwise="no")

    @app.decision(over=rows)
    def plain(ctx: ReadCtx, row: Row) -> str:
        return "yes"

    return app


APP = shop()


def start(fn="work", **found):
    """A relay whose lookups answer from these indexes. Only the owner reads a receipt that it acquired."""
    relay = Relay(APP, pb.Invoke(owner=f"{fn}:a", fn=fn, args=ROW))

    def peek(index, epoch, key):
        value = found.get(index)
        if index == "receipts" and value is not None:
            value = value if key[-1] == (SHARED if value[-1] == NONE else PRIVATE((fn, "a"))) else None
        return [] if value is None else [Update(key, value)]

    relay.db.peek.side_effect = peek
    return relay


def sizes(relay, *facts):
    """What each fact adds."""

    async def run():
        # Nobody drains the queue here, and it has no bound.
        found = []
        for fact in facts:
            before = relay.stream.size
            await relay.stream.batch(pb.Batch(first=relay.stream.sequence + 1, facts=[fact]))
            found.append(relay.stream.size - before)
        return found

    return asyncio.run(run())


def fetch(key, source="app.rows"):
    return pb.Fact(fetch=pb.Fetch(fn="work", source=source, key=key))


def group(*effects, fn="work", questions=0):
    asked = [pb.Query(name="look", args='["西"]')] * questions
    return pb.Fact(fetch=pb.Fetch(fn=fn, effects=effects, observations=asked))


def declare(action, kind, payload='"西"', **rules):
    return pb.Fact(declare=pb.Declaration(action=action, kind=kind, payload=payload, **rules))


LIVE = Amount(terms=[Term(times=1, live=LiveField(view="app.rows", field="units", key="西"))])


def take(pool, units=ONE, **fields):
    return Rule(take=Take(pool=pool, key="西", units=units, **fields))


@pytest.mark.parametrize(
    "found, payload",
    [
        ({}, 0),
        ({"blocked": ()}, 0),
        ({"rows": (1, "")}, 0),
        ({"rows": (0, "null")}, 4),
        ({"rows": (0, '"西"')}, 5),
    ],
    ids=["missing", "blocked source", "blocked row", "null", "text"],
)
def test_reads(found, payload):
    # The source has 8 bytes and the key has 3.
    assert sizes(start(**found), fetch("西"), pb.Fact(reread=1)) == [16 + 8 + 3 + payload, 16]


def test_calls():
    lookup = pb.Fact(lookup=pb.Lookup(caller="work", fn="child", args='["西"]'))
    returned = pb.Fact(end=pb.End(result='"西"'))
    repeat = pb.Fact(repeat=pb.Reference(position=0, occurrence="1"))
    assert sizes(start(), lookup, returned, repeat) == [16 + 1, 32 + 5 + 7 + 5, 16 + 1]
    # A reused answer adds the occurrence, the function, the arguments and the result.
    assert sizes(start(reuse='"西"'), lookup, repeat) == [16 + 1 + (1 + 5 + 7 + 5), 16 + 1]


@pytest.mark.parametrize(
    "end, result",
    [
        (pb.End(result='"西"'), 5),
        (pb.End(suspended=True), 0),
        (pb.End(paused=True), 0),
        (pb.End(deadline_ms=2**40), 0),
    ],
)
def test_every_end_has_the_same_fixed_size(end, result):
    # A workflow does not count its driver row.
    assert sizes(start(), pb.Fact(end=end)) == [32 + 4 + result]


def test_a_gap():
    lookup = pb.Fact(lookup=pb.Lookup(caller="work", fn="child", args='["西"]'))
    assert sizes(start(), lookup, pb.Fact(end=pb.End(gap=True))) == [17, 32 + 5 + 7]


INTENT = 40 + DIGEST + 3 + 3 + 5


@pytest.mark.parametrize(
    "found, texts",
    [
        (None, 0),
        (receipt(Outcome.SUCCESS('"西"'), ("work", "a")), 2 + 5),
        (receipt(Outcome.SUCCESS('"西"')), 2),
        (receipt(Outcome.REFUSAL("refused")), 2),
        # A use of an unknown outcome counts 8 bytes more than its operation ID.
        (receipt(Outcome.UNKNOWN("lost")), 2 + 8),
    ],
    ids=["pending", "acquired", "obtained", "refused", "unknown"],
)
def test_effects(found, texts):
    assert sizes(start(receipts=found), declare("buy", "commit"), group(1)) == [INTENT, 40 + texts]


@pytest.mark.parametrize(
    "found, text",
    [
        (None, 0),
        (receipt(Outcome.SUCCESS('"西"')), 5),
        (receipt(Outcome.REFUSAL("")), 0),
        (receipt(Outcome.REFUSAL("no")), 2),
    ],
    ids=["pending", "success", "empty refusal", "refusal"],
)
def test_observations(found, text):
    assert sizes(start(receipts=found), group(questions=1)) == [56 + DIGEST + 4 + 7 + text]


def test_a_withheld_answer(monkeypatch):
    """The observation is still pending, so the group hides that the effect has an answer."""

    async def pending(*_):
        return Group(True, {1: None})

    monkeypatch.setattr(stream, "resolve", pending)
    assert sizes(start(), declare("buy", "commit"), group(1, questions=1)) == [INTENT, 24 + (56 + DIGEST + 4 + 7)]


def test_a_compensation():
    relay = start("sell", receipts=receipt(Outcome.SUCCESS('"西"'), ("sell", "a")))
    inverse = '{"operation":"op","receipt":"\\"西\\"","target":"\\"西\\""}'
    facts = (declare("book", "commit", rules=Rules()), group(1, fn="sell"), pb.Fact(compensate=1))
    [_, _, undone] = sizes(relay, *facts)
    # The key of the inverse is the operation that it undoes.
    assert undone == 16 + (40 + DIGEST + len("book$compensate") + len("op") + len(inverse.encode()))


# 32 for each term, and then its texts. The balance stock/西 has 9 bytes.
POLICIES = [
    # The constant and the balance of the condition, then held, done and failed.
    ("book", "maintain", [take("stock")], 32 + (32 + 9) + (32 + 9 + 4) + (32 + 9 + 4) + (32 + 9 + 6)),
    # The limit is app.rows.units/西 with 18 bytes.
    ("book", "maintain", [take("live")], 32 + (32 + 18) + (32 + 8) + 2 * (32 + 8 + 4) + (32 + 8 + 6)),
    # The usage that the provider reports counts 6 where the hold has a constant. The window lets an undo take too.
    (
        "book", "maintain", [take("calls", estimate=True)],
        32 + (32 + 9) + (32 + 9 + 4) + (32 + 9 + 4 + 6) + (32 + 9 + 6 + 6)
        + 24 + DIGEST + 5
        + 32 + (32 + 17) + (32 + 17 + 4) + (32 + 17 + 4 + 6) + (32 + 17 + 6 + 6),
    ),
    # The live amount is a term of the condition and of each posting, and a size of its own.
    ("book", "maintain", [take("stock", LIVE)],
     32 + (32 + 9) + (32 + 18) + (32 + 9 + 4 + 18) + (32 + 9 + 4 + 18) + (32 + 9 + 6 + 18) + (32 + 18 + 4)),
    # Takes of the same number count once in the postings, and takes of different numbers count apart.
    ("book", "maintain", [take("stock"), take("stock")], 32 + 41 + 45 + 45 + 47),
    ("book", "maintain", [take("stock"), take("stock", Amount(constant=2))], 32 + 41 + 2 * (45 + 45 + 47)),
    # A check that refuses.
    (
        "book", "maintain",
        [
            Rule(check=Check(
                amount=Amount(constant=1, terms=[Term(times=1, count=Balance(name="seen", key="西"))]),
                on_failure=Check.REFUSE,
            )),
            Rule(add=Add(counter="seen", key="西", when="done", units=ONE)),
        ],
        (32 + 6) + (32 + 8 + 6) + (32 + 8 + 4),
    ),
    # The newest count, the constant and the balance, each of which refuses and names the pool key, then the grant.
    ("pick", "commit", [take("shelf")], (32 + 6 + 9) + (32 + 10 + 6 + 9) + (32 + 9 + 6 + 9) + (32 + 9 + 5)),
]  # fmt: skip


@pytest.mark.parametrize(
    "action, kind, rules, terms",
    POLICIES,
    ids=["fixed", "live", "estimate", "size", "equal", "different", "check", "sampled"],
)
def test_rules(action, kind, rules, terms):
    relay = start()
    [size] = sizes(relay, declare(action, kind, rules=Rules(rules=rules)))
    # The sampled key names both resources, the target, the pool and the key.
    stock = 2 * DIGEST + 5 + 5 + 3 if action == "pick" else 0
    assert size == 40 + DIGEST + 4 + 3 + 5 + (24 + DIGEST + 5 + terms) + stock


@pytest.mark.parametrize(
    "terms, texts, extra",
    [
        ({"otherwise": '"no"'}, 4, 0),
        ({"otherwise": '"no"', "deadline_ms": 1}, 4, 0),
        # The constant and the balance each refuse, and the taken unit lands with the grant.
        ({"otherwise": '"no"', "rules": [take("stock")]}, 4, 24 + (32 + 6) + (32 + 9 + 6) + (32 + 9 + 5)),
        # app.votes and yes. Each release has a label and a value.
        ({"otherwise": '"no"', "pending": pb.Until(source="app.votes", accept="yes")}, 4 + 9 + 3, 0),
        (
            {
                "otherwise": '"no"',
                "pending": pb.Until(source="app.votes", accept="yes", timeout_ms=1, release={"expired": '"西"'}),
            },
            4 + 9 + 3,
            7 + 5,
        ),
    ],
    ids=["fallback", "deadline", "rules", "review", "timeout"],
)
def test_decisions(terms, texts, extra):
    terms: dict[str, Any] = {**terms, "rules": Rules(rules=terms.get("rules", []))}
    final = pb.Final(result='"西"', **terms)
    # The result counts as an item and again at the end.
    assert sizes(start("decide"), pb.Fact(end=pb.End(final=final))) == [(56 + texts) + (8 + 5) + extra + (32 + 6 + 5)]


def test_a_read_can_reach_its_limit():
    key = "x" * (8 * MIB - 16 - 8)
    assert sizes(start(), fetch(key)) == [8 * MIB]
    # Two bytes of UTF-8 for one character.
    for longer in (key + "x", key[:-1] + "é"):
        with pytest.raises(ProtocolError, match="data limit"):
            sizes(start(), fetch(longer))
    # The payload of a present row counts, and its presence does not.
    assert sizes(start(rows=(0, "1")), fetch(key[:-1])) == [8 * MIB]
    with pytest.raises(ProtocolError, match="data limit"):
        sizes(start(rows=(0, "1")), fetch(key))


@pytest.mark.parametrize("fn", ["work", "plain"])
def test_an_end_can_reach_its_limit(fn):
    """A final result counts at the end even though the engine gets it as an item, which has room to spare."""

    def end(length):
        result = '"' + "x" * (length - 2) + '"'
        return pb.Fact(end=pb.End(result=result) if fn == "work" else pb.End(final=pb.Final(result=result)))

    most = 8 * MIB - 32 - len(fn)
    others = 0 if fn == "work" else 56 + 8 + most
    assert sizes(start(fn), end(most)) == [8 * MIB + others]
    with pytest.raises(ProtocolError, match="data limit"):
        sizes(start(fn), end(most + 1))


def test_an_assignment_can_reach_its_limit():
    fact = fetch("x" * (8 * MIB - 16 - 8))
    relay = start()
    assert sizes(relay, *[fact] * 8) == [8 * MIB] * 8
    # Not even the smallest fact fits now.
    with pytest.raises(ProtocolError, match="data limit"):
        sizes(relay, pb.Fact(reread=1))
    # A last fact of 16 bytes fits exactly.
    relay = start()
    sizes(relay, *[fact] * 7, fetch("x" * (8 * MIB - 16 - 8 - 16)), pb.Fact(reread=1))
    assert relay.stream.size == 64 * MIB
