"""Check that the async Python SDK and a second SDK give providers, rules and allocations the same meaning.

This application and the `providers` example of the second SDK are written separately. The check compares
their artifacts, starts both workers and plays the runtime for them. It needs no database. MZ_SECOND_SDK
chooses the second SDK as in `paired`.

    uv run --locked python -m tests.conformance.embedded.providers

With a path it writes the artifact. With an address as well it serves the application.
"""

import asyncio
import sys
from collections.abc import Iterator
from datetime import timedelta
from pathlib import Path

from pydantic import BaseModel
from websockets.asyncio.server import ServerConnection

from mz_workflows import (
    ActionCtx,
    App,
    Ctx,
    EffectFailed,
    Live,
    Measured,
    ObservationFailed,
    Place,
    require,
    wait_for,
)
from mz_workflows.sdk.policy import Retryable
from mz_workflows.sdk.worker import serve
from mz_workflows_contracts import rules_pb2 as rules
from mz_workflows_contracts.protocol import runtime_pb2 as pb
from tests.conformance.embedded.paired import paired


class Request(BaseModel):
    id: str
    zone: str
    units: int


class Site(BaseModel):
    zone: str
    cents: Live
    price: Live


app = App("providers-1")
requests = app.view("app.requests", "id", Request)
sites = app.view("app.sites", "zone", Site)
tokens = app.pool("tokens", limit=100, window=timedelta(minutes=1))
budget = app.pool("budget", over=sites, limit="cents", price="price")
failures = app.counter("failures", window=timedelta(seconds=10))
booked = app.counter("booked")


def quote_rules(zone: str, units: int):
    yield tokens.take(zone, units * 2, estimate=True)
    yield wait_for(failures.count(zone) <= 1)
    yield failures.add(zone, when="failed")


@app.observable(
    version="2",
    ttl=timedelta(minutes=1),
    timeout=timedelta(seconds=5),
    rules=quote_rules,
    place=Place(defer=timedelta(seconds=1), reserve_after=None),
)
async def quote(zone: str, units: int) -> Measured[int]:
    match zone:
        case "closed":
            raise ObservationFailed("closed")
        case "busy":
            raise Retryable("busy")
        case "broken":
            raise RuntimeError("this text stays in the worker")
    return Measured(units * 4, units)


def book_rules(request: Request):
    yield tokens.take("book", request.units * 2, estimate=True)
    yield booked.add(request.zone, when="done")


@app.action(key="id", timeout=timedelta(seconds=5), rules=book_rules)
async def book(ctx: ActionCtx, request: Request) -> Measured[str]:
    match request.zone:
        case "closed":
            raise EffectFailed("closed")
        case "busy":
            raise Retryable("busy")
    return Measured(f"{ctx.key}/{request.units}", request.units)


@book.update
async def change(ctx: ActionCtx, receipt: str, request: Request) -> Measured[str]:
    return Measured(f"{receipt}>{ctx.key}/{request.units}", request.units)


@book.undo
async def release(ctx: ActionCtx, receipt: str) -> None:
    if not receipt.startswith(f"{ctx.key}/"):
        raise ValueError("the receipt is for another booking")


@app.allocation(key="id", wait=True, place=Place(reserve_after=timedelta(seconds=30)))
def reserve(request: Request):
    yield budget.take(request.zone, request.units)
    yield require(sites.live(request.zone).price <= 100)
    yield require(booked.count(request.zone) <= 9)


@app.workflow(over=requests, uses=[quote])
async def price(ctx: Ctx, request: Request) -> int:
    try:
        return await ctx.call(quote, request.zone, request.units)
    except ObservationFailed:
        return -1


@app.workflow(over=requests, uses=[price], maintain=[book])
async def invoice(ctx: Ctx, request: Request) -> str:
    cents = ctx.read(price, request.id)
    if cents is None:
        return "unpriced"
    try:
        receipt = await ctx.maintain(book, request)
    except EffectFailed:
        return "refused"
    return f"{receipt}={cents}"


@app.workflow(over=requests, maintain=[reserve], commit=[reserve])
async def stow(ctx: Ctx, request: Request) -> str:
    try:
        # The receipt of an allocation is its target.
        held = await ctx.maintain(reserve, request, promote_after=timedelta(minutes=1))
    except EffectFailed:
        return "full"
    return f"{held.zone}/{held.units}"


# What the runtime sees, written out so that a mistake in both SDKs cannot pass.

WEST = '{"id":"A","units":3,"zone":"west"}'
MORE = '{"id":"A","units":5,"zone":"west"}'


def take(pool: str, key: str, units: int, *, estimate: bool = False) -> rules.Rule:
    return rules.Rule(take=rules.Take(pool=pool, key=key, units=rules.Amount(constant=units), estimate=estimate))


def count(counter: str, key: str, when: str) -> rules.Rule:
    return rules.Rule(add=rules.Add(counter=counter, key=key, units=rules.Amount(constant=1), when=when))


def at_most(limit: int, value: rules.Term, *, waits: bool = False) -> rules.Rule:
    amount = rules.Amount(constant=-limit, terms=[value])
    return rules.Rule(check=rules.Check(amount=amount, on_failure=rules.Check.WAIT if waits else rules.Check.REFUSE))


def counted(counter: str) -> rules.Term:
    return rules.Term(times=1, count=rules.Balance(name=counter, key="west"))


PRICE = rules.Term(times=1, live=rules.LiveField(view="app.sites", key="west", field="price"))


QUOTE = rules.Rules(
    rules=[
        take("tokens", "west", 6, estimate=True),
        at_most(1, counted("failures"), waits=True),
        count("failures", "west", "failed"),
    ]
)
BOOK = rules.Rules(rules=[take("tokens", "book", 6, estimate=True), count("booked", "west", "done")])
RESERVE = rules.Rules(
    rules=[
        take("budget", "west", 3),
        at_most(100, PRICE),
        at_most(9, counted("booked")),
    ]
)


async def replay(socket: ServerConnection, fn: str, epoch: int, *replies: pb.Values) -> list[pb.Fact]:
    """Run a workflow and answer each of its fetches in turn. Every reply has to be used."""
    pin = pb.AssignmentId(slot=1, epoch=epoch)
    invoke = pb.Invoke(fn=fn, owner=fn + ":A", args=WEST)
    await socket.send(pb.Frame(assignment=pin, invoke=invoke).SerializeToString())
    facts: list[pb.Fact] = []
    pending = iter(replies)
    while True:
        frame = pb.Frame.FromString(await socket.recv(decode=False))
        assert frame.assignment == pin, frame
        if frame.HasField("finish"):
            assert frame.finish.count == len(facts) and next(pending, None) is None, (facts, replies)
            return facts
        assert frame.HasField("batch") and frame.batch.first == len(facts) + 1, frame
        facts.extend(frame.batch.facts)
        if facts[-1].HasField("fetch"):
            await socket.send(pb.Frame(assignment=pin, values=next(pending)).SerializeToString())


async def provide(socket: ServerConnection, epoch: int, request: pb.Frame) -> pb.Outcome:
    """Give a worker one call to a provider."""
    pin = pb.AssignmentId(slot=1, epoch=epoch)
    request.assignment.CopyFrom(pin)
    await socket.send(request.SerializeToString())
    reply = pb.Frame.FromString(await socket.recv(decode=False))
    assert reply.assignment == pin and reply.HasField("outcome"), reply
    return reply.outcome


def end(result: str | None = None) -> pb.Fact:
    return pb.Fact(end=pb.End(suspended=True) if result is None else pb.End(result=result))


async def observations(first: ServerConnection, second: ServerConnection, epochs: Iterator[int]) -> None:
    query = pb.Query(name="quote", args='["west",3]', rules=QUOTE)
    asked = pb.Fact(fetch=pb.Fetch(fn="price", observations=[query]))
    for socket, answer, ended in (
        (first, pb.Answer(), end()),
        (second, pb.Answer(result="12"), end("12")),
        (first, pb.Answer(refusal="closed"), end("-1")),
    ):
        facts = await replay(socket, "price", next(epochs), pb.Values(observations=[answer]))
        assert facts == [asked, ended], facts
    for zone, expected in (
        ("west", pb.Outcome(result="12", usage=3)),
        ("closed", pb.Outcome(refusal="closed")),
        ("busy", pb.Outcome(retryable="busy")),
        ("broken", pb.Outcome(unknown="the provider failed")),
    ):
        observe = pb.Observe(query=pb.Query(name="quote", args=f'["{zone}",3]'))
        outcome = await provide(second, next(epochs), pb.Frame(observe=observe))
        assert outcome == expected, (zone, outcome)


async def bookings(first: ServerConnection, second: ServerConnection, epochs: Iterator[int]) -> None:
    """One worker books. The other changes the booking, and the first one ends it."""
    read = pb.Fact(fetch=pb.Fetch(fn="invoice", source="@price", key="A"))
    declared = [
        read,
        pb.Fact(declare=pb.Declaration(action="book", kind="maintain", payload=WEST, rules=BOOK)),
        pb.Fact(fetch=pb.Fetch(fn="invoice", effects=[2])),
    ]
    priced = pb.Values(payload="12")
    # The price has no row, has no result yet, or is there.
    assert await replay(first, "invoice", next(epochs), pb.Values()) == [read, end('"unpriced"')]
    assert await replay(first, "invoice", next(epochs), pb.Values(blocked=True)) == [read, end()]
    for socket, answer, ended in (
        (first, pb.Answer(), end()),
        (second, pb.Answer(result='"A/3"'), end('"A/3=12"')),
        (second, pb.Answer(refusal="closed"), end('"refused"')),
    ):
        facts = await replay(socket, "invoice", next(epochs), priced, pb.Values(answers=[answer]))
        assert facts == [*declared, ended], facts

    def act(**terms: str) -> pb.Act:
        return pb.Act(action="book", owner="invoice:A", key="A", operation="book-A", **terms)

    changed = '"A/3>A/5"'
    for socket, request, expected in (
        (first, act(target=WEST), pb.Outcome(result='"A/3"', usage=3)),
        (second, act(target=MORE, previous=WEST, receipt='"A/3"'), pb.Outcome(result=changed, usage=5)),
        (first, act(previous=MORE, receipt=changed), pb.Outcome(result="null")),
        (second, act(target=WEST.replace("west", "closed")), pb.Outcome(refusal="closed")),
        (second, act(target=WEST.replace("west", "busy")), pb.Outcome(retryable="busy")),
    ):
        outcome = await provide(socket, next(epochs), pb.Frame(act=request))
        assert outcome == expected, (request, outcome)


async def allocations(first: ServerConnection, second: ServerConnection, epochs: Iterator[int]) -> None:
    """The engine carries these out, so no worker gets an act."""
    declaration = pb.Declaration(
        action="reserve", kind="maintain", payload=WEST, promote_after_ms=60_000, rules=RESERVE
    )
    declared = [pb.Fact(declare=declaration), pb.Fact(fetch=pb.Fetch(fn="stow", effects=[1]))]
    for socket, answer, ended in (
        (first, pb.Answer(), end()),
        (second, pb.Answer(result=WEST), end('"west/3"')),
        (first, pb.Answer(refusal="full"), end('"full"')),
    ):
        facts = await replay(socket, "stow", next(epochs), pb.Values(answers=[answer]))
        assert facts == [*declared, ended], facts


async def check() -> None:
    command = (sys.executable, "-m", "tests.conformance.embedded.providers")
    epochs = iter(range(1, 1000))
    async with paired(command, "Providers") as (python, other):
        for scenario in (observations, bookings, allocations):
            await scenario(python, other, epochs)
            await scenario(other, python, epochs)
            print(f"{scenario.__name__.capitalize()} in both directions passed", flush=True)


def main() -> None:
    match sys.argv[1:]:
        case []:
            asyncio.run(check())
        case [path]:
            Path(path).write_bytes(app.build_artifact())
        case [path, address]:
            if app.build_artifact() != Path(path).read_bytes():
                sys.exit("the artifact is not the one that this application builds")
            asyncio.run(serve(app, address))
        case _:
            sys.exit("usage: providers [<artifact-path> [<websocket-address>]]")


if __name__ == "__main__":
    main()
