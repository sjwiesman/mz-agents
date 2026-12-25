"""The worker supplies the rules of each request, and the relay decides which it can accept."""

import asyncio
from datetime import timedelta

import pytest
from pydantic import BaseModel

from mz_workflows import App, Ctx, Proposal, ReadCtx, Saga, require
from mz_workflows_contracts.protocol import runtime_pb2 as pb
from mz_workflows_contracts.protocol.session import ProtocolError
from mz_workflows_contracts.rules_pb2 import Add, Amount, Balance, Check, Rule, Rules, Take, Term
from mz_workflows_runtime.codec import Update
from mz_workflows_runtime.identities import Account
from mz_workflows_runtime.inputs import Operation, Outcome, RuleInput
from mz_workflows_runtime.rules import PostingEvent
from tests.protocol.relay import PRIVATE, Relay, receipt

HELD = PostingEvent.WHILE_HELD()


class Row(BaseModel):
    name: str
    units: int


ROW = Row(name="a", units=2).model_dump_json()
ONE = Amount(constant=1)


def shop():
    """One request of each kind, and every call of the policy they share."""
    app, quoted = App("shop"), []
    rows = app.view("app.rows", "name", Row)
    stock = app.pool("stock", limit=10)
    app.pool("calls", limit=10, window=timedelta(seconds=1))
    app.counter("seen")

    def policy(*args):
        quoted.append(args)
        return []

    def choices(row: Row):
        return policy(row)

    @app.action(key="self", rules=policy)
    async def book(name: str) -> str:
        return name

    @book.undo
    async def cancel(receipt: str) -> None:
        pass

    @app.action(key="self")
    async def free(name: str) -> str:
        return name

    @app.allocation(key="self")
    def reserve(name: str):
        yield stock.take(name, 1)

    @app.observable(rules=policy)
    async def ask(name: str) -> str:
        return name

    @app.observable()
    async def look(name: str) -> str:
        return name

    @app.workflow(over=rows, uses=[ask, look], maintain=[book, reserve], commit=[book, free])
    async def work(ctx: Ctx, row: Row) -> str:
        ctx.maintain(book, row.name)
        await ctx.all(ctx.call(ask, row.name), ctx.call(ask, row.name))
        return "done"

    @app.decision(over=rows, rules=choices)
    def decide(ctx: ReadCtx, row: Row) -> Proposal[str]:
        row.units = 1_000
        return Proposal("yes", otherwise="no")

    @app.decision(over=rows)
    def plain(ctx: ReadCtx, row: Row) -> str:
        return "yes"

    return app, quoted


def send(app, fn, *facts):
    relay = Relay(app, pb.Invoke(owner=f"{fn}:a", fn=fn, args=ROW))
    try:
        asyncio.run(relay.exchange(pb.Batch(first=1, facts=facts)))
    finally:
        # Nothing that fails here gets as far as a read.
        relay.db.peek.assert_not_called()
    return relay


def declare(action="book", kind="maintain", payload='"a"', **rules):
    return pb.Fact(declare=pb.Declaration(action=action, kind=kind, payload=payload, **rules))


def ask(name="ask", **rules):
    return pb.Fact(fetch=pb.Fetch(fn="work", observations=[pb.Query(name=name, args='["a"]', **rules)]))


def final(**fields):
    return pb.Fact(end=pb.End(final=pb.Final(result='"yes"', **fields)))


def take(pool="stock", key="a", units=1, **fields):
    return Rules(rules=[Rule(take=Take(pool=pool, key=key, units=Amount(constant=units), **fields))])


@pytest.mark.parametrize(
    ("fn", "fact", "message"),
    [
        ("work", declare(), "missing"),
        ("work", declare("reserve"), "missing"),
        ("work", ask(), "missing"),
        ("decide", final(otherwise='"no"'), "missing"),
        ("work", declare("free", "commit", rules=Rules()), "unexpected"),
        ("work", ask("look", rules=Rules()), "unexpected"),
        ("plain", final(rules=Rules()), "unexpected"),
    ],
)
def test_rules_are_present_exactly_when_the_application_says_so(fn, fact, message):
    app, _ = shop()
    with pytest.raises(ProtocolError, match=f"{message} rules"):
        send(app, fn, fact)


@pytest.mark.parametrize(
    ("fact", "message"),
    [
        (declare("free", rules=take("other")), "lifecycle"),
        (declare("other", rules=take("other")), "unauthorized action"),
        (ask("other", rules=take("other")), "unauthorized observation"),
    ],
)
def test_authority_comes_before_the_rules(fact, message):
    with pytest.raises(ProtocolError, match=message):
        send(shop()[0], "work", fact)


@pytest.mark.parametrize(
    ("rules", "message"),
    [
        (take("other"), "unknown pool"),
        (take("seen"), "unknown pool"),
        (take(key=""), "empty"),
        (take(units=-1), "positive"),
        (take(units=10**15 + 1), "at most"),
        (take(otherwise=[Add(counter="seen", key="a", units=ONE)]), "in place of otherwise"),
        (Rules(rules=[Rule(add=Add(counter="seen", key="a", units=ONE, when="yes"))]), "done or failed"),
        (Rules(rules=[Rule()]), "expected a check"),
    ],
)
def test_the_runtime_checks_what_a_worker_sends(rules, message):
    app, _ = shop()
    with pytest.raises(ValueError, match=message):
        send(app, "work", declare(rules=rules))


def test_an_observable_cannot_be_refused_and_an_allocation_cannot_be_empty():
    app, _ = shop()
    seen = Term(times=1, count=Balance(name="seen", key="a"))
    refuse = Rules(rules=[Rule(check=Check(amount=Amount(terms=[seen]), on_failure=Check.REFUSE))])
    with pytest.raises(ValueError, match="only reads"):
        send(app, "work", ask(rules=refuse))
    with pytest.raises(ValueError, match="empty allocation"):
        send(app, "work", declare("reserve", rules=Rules()))


def test_one_request_has_one_set_of_rules():
    app, _ = shop()
    asyncio.run(send(app, "work", declare(rules=take()), declare(rules=take())).stream.flush())
    for other in (take(units=2), Rules()):
        for first, second in ((take(), other), (other, take())):
            with pytest.raises(ProtocolError, match="conflicting rules"):
                send(app, "work", declare(rules=first), declare(rules=second))
    # Another target is another request.
    send(app, "work", declare(rules=take()), declare(payload='"b"', rules=take(units=2)))


def test_a_policy_runs_once_for_each_site_and_only_in_the_worker():
    app, quoted = shop()
    relay = Relay(app, pb.Invoke(owner="work:a", fn="work", args=ROW))
    asyncio.run(relay.run())
    # Once for the hold and once for the question, which the group asks twice.
    assert quoted == [("a",), ("a",)]
    [declaration, group, _] = relay.facts
    assert declaration.declare.HasField("rules")
    assert [query.HasField("rules") for query in group.fetch.observations] == [True]
    assert not relay.values("rule")


def test_a_hold_brings_the_rules_for_its_release():
    app, _ = shop()
    relay = send(app, "work", declare(rules=take("calls")))
    asyncio.run(relay.stream.flush())
    rows = [row.value[-1] for name, row in relay.events.get_nowait().rows if name == "rule"]
    assert all(isinstance(row, RuleInput) for row in rows)
    held = [(row.kind, post.account) for row in rows for post in row.policy.postings if post.event == HELD]
    pool = ("calls", "a")
    assert held == [(Operation.MAINTAIN(), Account.POOL_USE(pool)), (Operation.UNDO(), Account.UNDO_USE(pool))]


def test_a_decision_is_judged_on_the_row_it_was_sent():
    app, quoted = shop()
    relay = Relay(app, pb.Invoke(owner="decide:a", fn="decide", args=ROW))
    asyncio.run(relay.run())
    # The body changes its own copy of the row.
    assert quoted == [(Row(name="a", units=2),)]
    assert relay.facts[-1].end.final.HasField("rules")


def test_a_compensation_uses_the_rules_that_the_forward_action_was_sent_with():
    """The worker cannot charge the release to anything else, because it names only the forward declaration."""
    app = App("saga")
    rows = app.view("app.rows", "name", Row)
    slots = app.pool("slots", limit=5, reusable=True)
    count = app.counter("count")

    def policy(name: str):
        yield slots.take(name, 3)
        yield require(count.count(name) <= 1)

    @app.action(key="self", rules=policy)
    async def book(name: str) -> str:
        return name

    @book.undo
    async def cancel(receipt: str) -> None:
        pass

    @app.saga(over=rows, actions=[book])
    async def sell(saga: Saga, row: Row) -> str:
        return await saga.commit(book, row.name)

    owner = ("sell", "a")
    relay = Relay(app, pb.Invoke(owner="sell:a", fn="sell", args=ROW))
    relay.db.peek.side_effect = lambda name, epoch, key: (
        [Update(key, receipt(Outcome.SUCCESS('"a"'), owner))] if key[-1] == PRIVATE(owner) else []
    )
    # These rules differ from the policy, so the test sees which of the two the release follows.
    sent = declare(kind="commit", rules=take("slots", "b", 2))

    async def run():
        fetch = pb.Fact(fetch=pb.Fetch(fn="sell", effects=[1]))
        await relay.exchange(pb.Batch(first=1, facts=[sent, fetch]))
        await relay.exchange(pb.Batch(first=3, facts=[pb.Fact(compensate=1)]))
        await relay.stream.flush()

    asyncio.run(run())
    rules = [row.value[-1] for name, row in relay.events.get_nowait().rows if name == "rule"]
    held = [(post.account, post.units) for rule in rules for post in rule.policy.postings if post.event == HELD]
    assert held == [(Account.POOL_USE(("slots", "b")), 2), (Account.UNDO_USE(("slots", "b")), 2)]
    forged = declare("book$compensate", "commit", payload="{}", rules=take("slots"))
    with pytest.raises(ProtocolError, match="compensation reference"):
        send(app, "sell", forged)
