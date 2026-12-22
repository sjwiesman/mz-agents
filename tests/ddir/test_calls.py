"""Provider calls start only when their rules pass, and hold what they take until they settle."""

import asyncio
from itertools import count

from pydantic import BaseModel

from mz_workflows import App, wait_for
from mz_workflows.runtime.codec import Update
from mz_workflows.runtime.inputs import (
    MAINTAIN,
    UNDO,
    DeclarationInput,
    Intent,
    NodeInput,
    ProviderReply,
    Question,
)
from mz_workflows.runtime.server import pulse, server
from mz_workflows.sdk.app import View
from mz_workflows.sdk.rules import call_terms, fact
from research.ddir.direct import INPUTS, program

ROOT = Question("claim", "")
BALANCES = '\noutput "balances_now" = balances | filter(((_, side), _) -> (side, 0) eq) | map(((a, _), n) -> (a, n));'


class Desk:
    """Each order asks for one hold. A cut returns the names of the calls that got a worker."""

    def __init__(self, db, workers: int):
        self.db, self.tickets, self.running = db, count(1), {}
        self.pulses: list[tuple] = []
        self.pending = [
            ("constants", Update("", 1)),
            ("bindings", Update("orders", ("claim", "@claim"))),
            ("capabilities", Update((0, "hold"), (0, -1))),
            *(("slots", Update(n)) for n in range(1, workers + 1)),
        ]

    def ask(self, name: str, policy, **line):
        ticket = next(self.tickets)
        self.pending.append(("rows", Update(("orders", name), "1")))
        self.pulse("replies", ticket, ("claim", name))
        self.pulse("returns", ticket, (ROOT, NodeInput("1", 0, 0)))
        self.pulse("intents", ticket, (ROOT, Intent(0, name, DeclarationInput(MAINTAIN, "hold", name, "1", -1), 0, "")))
        terms = [(MAINTAIN, term) for term in call_terms(policy(), **line)]
        terms += [(UNDO, term) for term in call_terms(policy(), **line, release=True)]
        for kind, term in terms:
            self.pulse("rules", ticket, (ROOT, (name, kind, "1", term)))

    def withdraw(self, name: str):
        self.pending.append(("rows", Update(("orders", name), "1", -1)))

    def live(self, view: View, key: str, field: str, value: int, diff: int = 1):
        self.pending += [
            ("rows", Update((view.name, key), f'{{"{field}":{value}}}', diff)),
            ("facts", Update((view.name, key), (fact(view.name, field, key), value), diff)),
        ]

    def settle(self, name: str, success: int = 1, usage: int = -1):
        slot = self.running.pop(name)
        assert not any(event[:2] == ("authorize", slot) for event in self.pulses), "a call settles after it is sent"
        self.pulse("done", slot, ())
        self.pulse("settlements", slot, ProviderReply(success, "null", usage))

    def pulse(self, *event):
        self.pulses.append(event)

    async def cut(self, at: int | None = None) -> list[str]:
        t = at or self.db.epoch + 1
        rows = self.pending + [row for event in self.pulses for row in pulse(*event, t)]
        self.pending, self.pulses = [], []
        await self.db.advance(rows, t)
        started = []
        for row in await self.db.peek("assigned", t):
            (workflow, name), _ = row.value
            assert not workflow, row
            self.running[name] = row.key
            self.pulse("authorize", row.key, f"{name}@{t}")
            started.append(name)
        return sorted(started)

    async def balance(self, account: str) -> int:
        return sum(row.value for row in await self.db.peek("balances_now", self.db.epoch, account))


def drive(scenario, workers: int = 4):
    async def run():
        async with server(program(workers) + BALANCES, INPUTS) as db:
            await scenario(Desk(db, workers))

    asyncio.run(run())


def test_a_waiting_call_keeps_later_calls_behind_it():
    pool = App("line").pool("tokens", limit=10, window_ms=20)

    async def scenario(desk):
        desk.ask("A", lambda: [pool.take("t", 6)])
        assert await desk.cut() == ["A"]
        desk.ask("B", lambda: [pool.take("t", 8)])
        assert await desk.cut() == []
        # C fits beside A, but it would push B back.
        desk.ask("C", lambda: [pool.take("t", 3)])
        # D can never fit, so it cannot hold a place against anyone.
        desk.ask("D", lambda: [pool.take("t", 11)])
        assert await desk.cut() == []
        assert await desk.balance("tokens/t") == 6
        desk.settle("A")
        await desk.cut(10)
        assert await desk.cut(29) == []
        assert await desk.cut(30) == ["B"]
        await desk.cut(31)
        desk.settle("B")
        await desk.cut(32)
        assert await desk.cut(51) == []
        assert await desk.cut(52) == ["C"]

    drive(scenario)


def test_a_call_without_a_worker_holds_nothing():
    pool = App("slots").pool("sessions", limit=2, reusable=True)

    async def scenario(desk):
        for name in "ABC":
            desk.ask(name, lambda: [pool.take("p", 1)])
            await desk.cut()
        assert list(desk.running) == ["A"]
        # B and C wait for the worker. The next cut counts A alone.
        await desk.cut()
        assert await desk.balance("sessions/p") == 1
        for name, following in ("A", ["B"]), ("B", ["C"]), ("C", []):
            desk.settle(name)
            assert await desk.cut() == following
            await desk.cut()
        await desk.cut()
        assert await desk.balance("sessions/p") == 0

    drive(scenario, workers=1)


def test_failures_hold_later_calls_until_they_age_out():
    failures = App("breaker").counter("failures", window_ms=20)

    def rules():
        yield wait_for(failures.count("p") <= 1)
        yield failures.add("p", when="failed")

    async def scenario(desk):
        for name, at in ("A", 5), ("B", 8):
            desk.ask(name, rules)
            assert await desk.cut() == [name]
            await desk.cut()
            desk.settle(name, success=0)
            await desk.cut(at)
        desk.withdraw("A")
        desk.withdraw("B")
        desk.ask("C", rules)
        assert await desk.cut() == []
        assert await desk.cut(24) == []
        assert await desk.cut(25) == ["C"]
        await desk.cut()
        desk.settle("C")
        await desk.cut()
        assert await desk.balance("failures/p") == 1

    drive(scenario)


def test_a_live_limit_applies_when_the_call_starts():
    class Plan(BaseModel):
        id: str
        tokens: int

    app = App("live")
    plans = app.view("plans", "id", Plan, live=["tokens"])
    tokens = app.pool("tokens", over=plans, limit="tokens", window_ms=20)

    async def scenario(desk):
        desk.pending.append(("tracked", Update("plans")))
        desk.ask("A", lambda: [tokens.take("t", 6)])
        # Nobody knows the limit yet.
        assert await desk.cut() == []
        desk.live(plans, "t", "tokens", 5)
        assert await desk.cut() == []
        desk.live(plans, "t", "tokens", 5, -1)
        desk.live(plans, "t", "tokens", 6)
        assert await desk.cut() == ["A"]

    drive(scenario)


def test_a_deferred_call_lines_up_later():
    pool = App("defer").pool("sessions", limit=1, reusable=True)

    async def scenario(desk):
        desk.ask("A", lambda: [pool.take("p", 1)])
        assert await desk.cut() == ["A"]
        desk.ask("batch", lambda: [pool.take("p", 1)], defer_ms=50)
        assert await desk.cut(5) == []
        desk.ask("person", lambda: [pool.take("p", 1)])
        assert await desk.cut(20) == []
        desk.settle("A")
        assert await desk.cut(21) == ["person"]
        await desk.cut(22)
        desk.settle("person")
        assert await desk.cut(23) == ["batch"]

    drive(scenario)


def test_a_used_up_pool_cannot_block_an_undo():
    app = App("undo")
    calls = app.pool("calls", limit=1, window_ms=1000)
    spend = app.pool("spend", limit=100)

    def rules():
        yield calls.take("p", 1)
        yield spend.take("p", 60)

    async def scenario(desk):
        desk.ask("A", rules)
        assert await desk.cut() == ["A"]
        await desk.cut()
        desk.settle("A")
        await desk.cut()
        assert await desk.balance("calls/p") == 1
        desk.withdraw("A")
        assert await desk.cut() == ["A"]
        await desk.cut()
        # Only the rate limit applies to the release. Its money is already spent.
        assert await desk.balance("release:calls/p") == 1
        assert await desk.balance("release:spend/p") == 0
        assert await desk.balance("spend/p") == 60

    drive(scenario)
