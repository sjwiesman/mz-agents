"""One input pump. DDIR owns all competition, transitions and bindings."""

import asyncio
from collections.abc import AsyncGenerator, Iterable
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

from mz_workflows.ddir.codec import Update
from mz_workflows.ddir.server import Server, Tail, pulse, server
from mz_workflows.sdk.app import Claim as Demand, Resource

from .api import Claim, Execution, Granted, Interval, Phase, Request, Workflow, replay

PROGRAM = Path(__file__).with_name("resolve.ddp").read_text()
type Quote = tuple[int, int]
type Command = tuple[int, Phase, str]


def project(row: Request, claims: tuple[Claim, ...], capacity: Resource):
    """One calendar and one capacity family. Never accept a naked credit."""
    seen = set()
    debit = credit = 0
    interval = False
    for claim in claims:
        if isinstance(claim, Interval):
            if interval:
                raise ValueError("only one interval per bundle")
            interval = True
            yield 2, Update(row.id, (claim.dock, claim.start, claim.end))
        elif isinstance(claim, Demand) and claim.resource is capacity and claim.key not in seen:
            seen.add(claim.key)
            n, c = (0, claim.units) if claim.kind == "credit" else (claim.units, 0)
            debit += n
            credit += c
            yield 1, Update(row.id, (claim.key, n, c))
        else:
            raise ValueError("duplicate or unknown claim")
    if not claims or credit > debit:
        raise ValueError("empty or unbacked bundle")


class Pump:
    def __init__(self, db: Server, tail: Tail, capacity: Resource):
        self.db, self.tail, self.capacity = db, tail, capacity
        self.now = 0
        # Bound the sum of all possible gross debits and credits, including
        # same-cut contenders. At a 31-bit price even the intermediate
        # differences between a 62-bit ceiling and signed usage fit i64.
        self.total_units = 0
        self.inputs: dict[int, tuple[Workflow, Request]] = {}
        self.quotes: dict[str, Quote] = {}
        self.grants: dict[int, Granted] = {}
        self.pending: dict[int, Command] = {}
        self.calls: dict[int, asyncio.Task[Execution]] = {}
        self.unresolved: dict[int, str] = {}

    async def view(self, name: str) -> dict[Any, Any]:
        return {u.key: u.value for u in await self.db.peek(name, self.db.epoch)}

    async def advance(
        self,
        now: int,
        *incoming: tuple[Workflow, Request],
        quotes: dict[str, Quote | None] | None = None,
        withdraw: Iterable[int] = (),
    ):
        """Close one source cut, including any ready worker or action replies."""
        if type(now) is not int or not self.now <= now < 2**63:
            raise ValueError("expected monotone source time")
        epoch = self.db.epoch + 1
        batch = list(pulse(6, (), (epoch, now), epoch))
        additions = {}
        units = self.total_units
        for run, row in incoming:
            if type(row) is not run.over or row.id in self.inputs or row.id in additions:
                raise ValueError("expected a fresh ID and registered driver type")
            await replay(run, row, Phase.WAITING, None)
            claims = run.claims(row)
            batch.extend(project(row, claims, self.capacity))
            units += sum(c.units for c in claims if isinstance(c, Demand))
            if units >= 2**31:
                raise ValueError("experiment unit bound exceeded")
            batch.append((0, Update(row.id, (row.priority, row.valid_until, int(run.action is not None)))))
            additions[row.id] = (run, row)
        for i in set(withdraw):
            if i not in self.inputs and i not in additions:
                raise ValueError("unknown withdrawal")
            batch.append((5, Update(i)))
        for lane, quote in (quotes or {}).items():
            if old := self.quotes.get(lane):
                batch.append((3, Update(lane, old, -1)))
            if quote is not None:
                cap, price = quote
                if type(cap) is not int or type(price) is not int or not (0 <= cap < 2**62 and 0 < price < 2**31):
                    raise ValueError("invalid quote")
                batch.append((3, Update(lane, quote)))
        for lane, quote in (quotes or {}).items():
            if quote is None:
                self.quotes.pop(lane, None)
            else:
                self.quotes[lane] = quote
        self.total_units = units
        self.inputs.update(additions)
        self.now = now
        for i, task in list(self.calls.items()):
            if not task.done():
                continue
            del self.calls[i]
            if task.cancelled() or task.exception() is not None:
                self.unresolved[i] = "unknown execution outcome"
                continue
            reply = task.result()
            if type(reply) is not Execution or reply.id != i:
                self.unresolved[i] = "mismatched execution"
                continue
            target = Phase.REFUSED if reply.rejected else Phase.FILLED
            self.pending[i] = (self.grants[i].generation, target, "")
        for i, (generation, target, body) in self.pending.items():
            batch.extend(pulse(4, i, (generation, int(target), body), epoch))
        self.pending.clear()
        await self.db.advance(batch)
        for u in self.tail.drain(epoch):
            if u.diff == 1:
                await self.resume(u.key, u.value)

    async def resume(self, i: Any, record: Any):
        """Only positive changes to a closed decision can start work."""
        generation, p, _ = record
        phase = Phase(p)
        if phase in (Phase.CANCELED, Phase.BOOKED, Phase.REJECTED, Phase.EXPIRED):
            self.grants.pop(i, None)
            return
        run, row = self.inputs[i]
        if phase == Phase.HELD:
            prices = tuple((c.key, self.quotes[c.key][1]) for c in run.claims(row) if isinstance(c, Demand))
            frozen = row.freeze(dict(prices))
            if frozen.id != row.id or frozen.valid_until != row.valid_until or run.claims(frozen) != run.claims(row):
                self.unresolved[i] = "freezing changed the authorized bundle"
                return
            self.grants[i] = Granted(frozen, generation, prices)
        if phase == Phase.SENT:
            assert run.action and self.grants[i].generation == generation
            self.calls[i] = asyncio.ensure_future(run.action(self.grants[i].request))
            return
        try:
            grant = self.grants.get(i)
            target, body = await replay(run, grant.request if grant else row, phase, grant)
        except Exception as exc:  # noqa: BLE001
            # A broken formatter must never turn a fill into an available slot.
            self.unresolved[i] = str(exc)
            return
        self.pending[i] = (generation, target, body)

    async def drain(self):
        """Run ready replays to quiescence. Tests control source progress separately."""
        while self.pending or self.calls:
            if self.calls and not self.pending:
                await asyncio.wait(self.calls.values(), return_when=asyncio.FIRST_COMPLETED)
            await self.advance(self.now)


@asynccontextmanager
async def experiment(capacity: Resource, workers: int = 1) -> AsyncGenerator[Pump]:
    async with server(PROGRAM, 7, workers) as db:
        pump = Pump(db, await db.tail("decisions"), capacity)
        try:
            yield pump
        finally:
            for task in pump.calls.values():
                task.cancel()
            await asyncio.gather(*pump.calls.values(), return_exceptions=True)
