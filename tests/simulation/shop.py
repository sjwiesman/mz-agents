"""The application under test, the provider behind it, and what each row should come to.

    kind    the workflow                                 the answer
    price   reads a price through a shared compute       units times price
    fee     asks a provider and adds the price           the same and 7
    ship    commits a shipment                           its receipt, or refused
    mail    commits a letter, which can go out again     its receipt
    hold    keeps stock while the row exists             held, or short
    trip    a saga that charges and then ships           charge kept, or reversed after a refusal

The provider writes down what really happened. That record and the rows are all that the properties use.
"""

import asyncio
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import timedelta
from typing import Any

from pydantic import BaseModel

from mz_workflows import (
    ActionCtx,
    App,
    Ctx,
    EffectFailed,
    EffectUnknown,
    Live,
    ObservationFailed,
    Proposal,
    ReadCtx,
    Retryable,
    Saga,
)

from .clock import Jitter, now, sleep
from .network import PEER
from .schedule import Mood

TIMEOUT = 200
FEE = 7
# What each action makes.
THINGS = {
    "meter": "report",
    "purchase": "item",
    "ship": "van",
    "mail": "letter",
    "reserve": "shelf",
    "charge": "charge",
    "book": "ticket",
    "pack": "box",
    "stamp": "seal",
    "buy": "lot",
}


class Order(BaseModel):
    id: str
    kind: str
    sku: str
    units: int


class Price(BaseModel):
    id: str
    cents: int


class Stock(BaseModel):
    id: str
    units: Live


class Trip(BaseModel):
    id: str


class Advance(BaseModel):
    id: str
    action: str


class Request(BaseModel):
    id: str


class Parcel(BaseModel):
    order: str
    sku: str
    units: int


@dataclass
class Call:
    """One request that reached the provider."""

    operation: str
    action: str
    # do makes a thing, update changes it and undo ends it.
    verb: str
    key: str
    units: int
    worker: int
    asked: int
    owner: str
    sku: str
    receipt: str | None
    # When it took effect.
    acted: int | None = None
    flying: bool = True


@dataclass
class Provider:
    moods: tuple[Mood, ...]
    jitter: Jitter
    reached: Callable[[str], None]
    workload: str = "shop"
    # Kill a worker from inside its code. Workflow code cannot see the variables of its process.
    crash: Callable[[int], None] = lambda number: None
    calls: list[Call] = field(default_factory=list)
    used: dict[tuple[str, str], int] = field(default_factory=dict)
    # The post office decides each operation once and repeats its answer.
    decided: dict[str, bool] = field(default_factory=dict)
    observed: int = 0
    # Requests that nobody waits for any more.
    strays: list[asyncio.Task] = field(default_factory=list)
    # What it has told a fee for. An answer outlives the build that asked.
    told: set[str] = field(default_factory=set)

    def mood(self, site: str, key: str, code: int) -> str | None:
        """How this piece of code behaves this time."""
        for mood in self.moods:
            if (mood.site, mood.key) == (site, key) and mood.code in (0, code):
                n = self.used[site, key] = self.used.get((site, key), 0) + 1
                if not mood.times or n <= mood.times:
                    self.reached(f"{mood.how} in {site}")
                    return mood.how
        return None

    async def ask(self, site: str, key: str, refusal: type[Exception], call: Call | None = None) -> str | None:
        """Take a while, take effect, and take a while to answer."""
        peer = PEER.get()
        how = self.mood(site, key, peer.worker.code)
        try:
            await sleep(self.jitter.ms(site, 1, 40))
            if call and call.operation in self.decided:
                how = None
            match how:
                case "refuse":
                    if call and call.action == "mail":
                        self.decided[call.operation] = False
                    raise refusal(f"no {site} for {key}")
                case "retry":
                    raise Retryable("busy")
                case "raise":
                    raise ConnectionError("lost the provider")
                case "unknown":
                    raise EffectUnknown("cannot tell")
                case "hang":
                    await asyncio.get_running_loop().create_future()
                case "crash":
                    self.crash(peer.number)
                    await asyncio.get_running_loop().create_future()
                case "stray" if call:
                    self.strays.append(asyncio.create_task(self.land(call)))
                    call = None
                    await asyncio.get_running_loop().create_future()
            await peer.strike("act")
            if call and call.action == "mail":
                # Another request for the operation can have been decided during the strike.
                if not self.decided.get(call.operation, True):
                    raise refusal(f"no {site} for {key}")
                if call.operation not in self.decided:
                    call.acted = now()
                self.decided[call.operation] = True
            elif call:
                call.acted = now()
            await peer.strike("acted")
            await sleep(TIMEOUT * 2 if how == "late" else self.jitter.ms(site, 1, 40))
            return how
        finally:
            if call:
                call.flying = False

    async def land(self, call: Call):
        """The request is out, and it takes effect long after the worker has stopped waiting for it."""
        await sleep(TIMEOUT * 2)
        if call.action != "mail" or call.operation not in self.decided:
            call.acted = now()
        if call.action == "mail":
            self.decided.setdefault(call.operation, True)
        call.flying = False

    async def do(
        self, ctx: ActionCtx, action: str, verb: str, parcel: Parcel | None = None, receipt: str | None = None
    ) -> str | None:
        call = Call(
            ctx.id,
            action,
            verb,
            ctx.key,
            parcel.units if parcel else 0,
            PEER.get().number,
            now(),
            ctx.owner,
            parcel.sku if parcel else "",
            receipt,
        )
        self.calls.append(call)
        site = action if verb == "do" else f"{verb} {action}"
        return await self.ask(site, ctx.key.split("/")[-1], EffectFailed, call)

    def flying(self, operation: str) -> bool:
        return any(call.flying for call in self.calls if call.operation == operation)

    def happened(self, operation: str) -> bool:
        return any(call.acted is not None for call in self.calls if call.operation == operation)


def shop(provider: Provider, code: int = 1, number: int = 0, build: int = 1) -> App:
    """The application as one version of the code and one worker have it. Each version has other prices."""
    app = App(f"shop {build}")
    orders = app.view("app.orders", "id", Order)
    prices = app.view("app.prices", "id", Price)
    trips = app.view("app.trips", "id", Trip)
    requests = app.view("app.requests", "id", Request)
    stock = app.pool("stock", over=app.view("app.stock", "id", Stock), limit="units")
    seats = app.pool("seats", limit=2)

    @app.compute(uses=[prices])
    async def total(ctx: Ctx, sku: str, units: int) -> int:
        price = ctx.rows(prices).get(sku)
        if price and price.cents < 0:
            # A bug that depends on the data. A new price avoids it.
            if price.cents < -1:
                provider.crash(number)
            provider.reached("raise in total")
            raise ValueError("a negative price")
        return price.cents * units * code if price else 0

    @app.observable(timeout=timedelta(milliseconds=TIMEOUT))
    async def fee(sku: str) -> int:
        provider.observed += 1
        how = await provider.ask("fee", sku, ObservationFailed)
        if how == "invalid":
            # The SDK ends a worker whose observable returns something else than it declares.
            PEER.get().hurt = True
            return "seven"  # ty: ignore[invalid-explicit-return]
        if how != "late":
            provider.told.add(sku)
        return FEE

    @app.action(key="order", timeout=timedelta(milliseconds=TIMEOUT))
    async def ship(ctx: ActionCtx, parcel: Parcel) -> str:
        how = await provider.do(ctx, "ship", "do", parcel)
        return 5 if how == "invalid" else f"van for {parcel.order}"  # ty: ignore[invalid-explicit-return]

    @ship.compensate
    async def recall(ctx: ActionCtx, receipt: str) -> None:
        await provider.do(ctx, "ship", "undo", receipt=receipt)

    @app.action(key="order", idempotent=True, timeout=timedelta(milliseconds=TIMEOUT))
    async def mail(ctx: ActionCtx, parcel: Parcel) -> str:
        await provider.do(ctx, "mail", "do", parcel)
        return f"letter for {parcel.order}"

    @app.action(key="self", timeout=timedelta(milliseconds=TIMEOUT))
    async def charge(ctx: ActionCtx, trip: str) -> str:
        await provider.do(ctx, "charge", "do")
        return f"charge for {trip}"

    @charge.compensate
    async def refund(ctx: ActionCtx, receipt: str) -> None:
        await provider.do(ctx, "charge", "undo", receipt=receipt)

    @app.allocation(key="order")
    def room(parcel: Parcel):
        yield stock.take(parcel.sku, parcel.units)

    @app.action(key="order", timeout=timedelta(milliseconds=TIMEOUT))
    async def reserve(ctx: ActionCtx, parcel: Parcel) -> str:
        await provider.do(ctx, "reserve", "do", parcel)
        return f"shelf for {parcel.order}"

    @reserve.update
    async def swap(ctx: ActionCtx, receipt: str, parcel: Parcel) -> str:
        await provider.do(ctx, "reserve", "update", parcel, receipt)
        return f"shelf for {parcel.order}"

    @reserve.undo
    async def give_back(ctx: ActionCtx, receipt: str) -> None:
        await provider.do(ctx, "reserve", "undo", receipt=receipt)

    @app.workflow(over=orders, uses=[total, fee], maintain=[room, reserve], commit=[ship, mail])
    async def fulfil(ctx: Ctx, order: Order) -> str:
        match provider.mood("fulfil", order.id, code):
            case "raise":
                raise KeyError(order.id)
            case "crash":
                provider.crash(number)
                raise KeyError(order.id)
        parcel = Parcel(order=order.id, sku=order.sku, units=order.units)
        try:
            match order.kind:
                case "price":
                    return str(await ctx.call(total, order.sku, order.units))
                case "fee":
                    return str(await ctx.call(fee, order.sku) + await ctx.call(total, order.sku, order.units))
                case "ship":
                    return await ctx.commit(ship, parcel)
                case "mail":
                    return await ctx.commit(mail, parcel)
                case "hold":
                    await ctx.maintain(room, parcel)
                    await ctx.maintain(reserve, parcel)
                    return "held"
        except EffectFailed:
            return "short" if order.kind == "hold" else "refused"
        except ObservationFailed:
            return "no fee"
        return "unknown kind"

    actions = [charge, ship]
    if provider.workload == "tour":

        @app.action(key="self", timeout=timedelta(milliseconds=TIMEOUT))
        async def pack(ctx: ActionCtx, trip: str) -> str:
            await provider.do(ctx, "pack", "do")
            return f"box for {trip}"

        @pack.compensate
        async def unpack(ctx: ActionCtx, receipt: str) -> None:
            await provider.do(ctx, "pack", "undo", receipt=receipt)

        actions.append(pack)

        # An independent consumer may win either commit. Both readers get the
        # receipt, but only the acquirer earns the right to compensate it.
        @app.workflow(over=app.view("app.advances", "id", Advance), commit=[charge, pack])
        async def advance(ctx: Ctx, row: Advance) -> str:
            try:
                return await ctx.commit(charge if row.action == "charge" else pack, row.id)
            except EffectFailed:
                return "refused"

    @app.saga(over=trips, actions=actions)
    async def travel(saga: Saga, trip: Trip) -> str:
        if provider.mood("travel", trip.id, code) == "raise":
            raise KeyError(trip.id)
        await saga.commit(charge, trip.id)
        if provider.workload == "tour":
            await saga.commit(pack, trip.id)
        return await saga.commit(ship, Parcel(order=trip.id, sku="trip", units=1))

    def seat(request: Request):
        yield seats.take("all", 1)

    @app.decision(over=requests, rules=seat)
    def claim(ctx: ReadCtx, request: Request) -> Proposal[str]:
        if provider.mood("claim", request.id, code) == "raise":
            raise KeyError(request.id)
        return Proposal(f"won {code}", otherwise=f"lost {code}")

    if provider.workload != "shop":
        from .workloads import extend

        extend(app, provider, build)
    return app


def expected(
    tables: dict[str, dict[str, dict[str, Any]]], moods: tuple[Mood, ...], code: int, told: set[str], rate: int
) -> dict[str, set[str | None]]:
    """The right answers of each order for these rows. None stands for a failure, because its code still fails.

    A refusal stands, however short the reason for it was. Each order asks for itself, so if the provider refuses
    a few times, that hits some of them. A fee that the provider has told stands as well, unless the reply was
    lost, even if the code that is active now could not ask for it. The prices come from the version rate.
    """
    answers: dict[str, set[str | None]] = {}
    for key, order in tables.get("app.orders", {}).items():
        sku, kind = order["sku"], order["kind"]
        price = tables.get("app.prices", {}).get(sku)
        cents = price["cents"] if price else 0
        mine = [m for m in moods if (m.site, m.key) in ((kind, key), (kind, sku) if kind == "fee" else None)]
        refused = any(m.how == "refuse" for m in mine)
        always = {m.how for m in mine if not m.times and m.code in (0, code)}
        if ("fulfil", key, 0) in {(m.site, m.key, m.times) for m in moods if m.code in (0, code)}:
            answers[key] = {None}
        elif kind in ("price", "fee"):
            answers[key] = {None if cents < 0 else str(cents * order["units"] * rate + (FEE if kind == "fee" else 0))}
            if kind == "fee" and always - {"refuse"}:
                answers[key] = answers[key] | {None} if sku in told else {None}
            if refused:
                answers[key].add("no fee")
        elif kind == "hold":
            answers[key] = {"held", "short"}
        elif kind in ("ship", "mail"):
            answers[key] = {f"{THINGS[kind]} for {key}"}
            if "retry" in always:
                answers[key] = {None}
            if refused:
                answers[key].add("refused")
    return answers
