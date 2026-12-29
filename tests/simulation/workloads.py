"""Small extensions of the shop. Each one runs beside the ordinary orders on the same workers."""

from datetime import timedelta

from pydantic import BaseModel

from mz_workflows import (
    ActionCtx,
    App,
    Continue,
    Ctx,
    EffectFailed,
    EffectUnknown,
    Iteration,
    Page,
    Proposal,
    ReadCtx,
    Review,
    Stop,
    wait_for,
)

from .clock import sleep
from .shop import TIMEOUT, Provider, Request

REVIEW_MS = 500
TTL = 5000


class Cart(BaseModel):
    id: str
    items: list[str]


class Bundle(BaseModel):
    id: str
    items: list[Request]


class Payload(BaseModel):
    id: str
    data: str


class Vote(BaseModel):
    id: str
    outcome: str


def extend(app: App, provider: Provider, build: int):
    match provider.workload:
        case "booking" | "lookup" | "market":
            bookings(app, provider)
        case "agents":
            from . import agents

            agents.register(app, provider)
        case "warehouse":
            from . import warehouse

            warehouse.register(app, provider)
        case "accounting":
            from . import accounting

            accounting.register(app, provider)
        case "timers":
            from . import timers

            timers.register(app, provider)
        case "copies":
            from . import copies

            copies.register(app)
        case "programs":
            from . import programs

            programs.register(app)
        case "needs":
            from . import needs

            needs.register(app, provider)
        case "supplies":
            from . import supplies

            supplies.register(app, provider)
        case "keys":
            from . import keys

            keys.register(app, provider)
        case "graph":
            baskets(app, provider, build)
        case "packets":

            @app.workflow(over=app.view("app.payloads", "id", Payload))
            async def echo(ctx: Ctx, row: Payload) -> str:
                return row.data
        case "decisions":
            decisions(app)


def bookings(app: App, provider: Provider):
    orders = app.view("app.bookings", "id", Request)
    supply = app.views["app.stock"]
    booked = app.counter("booked")
    # A conditional count posts at settlement. The reusable permit covers
    # the interval before either the count or the refusal exists.
    permit = app.pool("permit", limit=1, reusable=True)
    places = app.pool("places", over=supply, limit="units")

    def rules(key: str):
        if provider.workload == "market":
            yield places.take("all", 1)
        else:
            yield permit.take("all", 1)
            yield wait_for(booked.count("all") < supply.live("all").units)
            yield booked.add("all", when="done")

    @app.action(key="self", rules=rules, timeout=timedelta(milliseconds=TIMEOUT))
    async def book(ctx: ActionCtx, key: str) -> str:
        await provider.do(ctx, "book", "do")
        return f"ticket for {key}"

    if provider.workload == "lookup":

        @book.lookup(every=timedelta(milliseconds=150))
        async def find(ctx: ActionCtx, key: str) -> str:
            provider.reached("a lookup started")
            await sleep(provider.jitter.ms("lookup", 1, 120))
            if provider.flying(ctx.id):
                provider.reached("a lookup found an outstanding call")
                raise EffectUnknown("still on the way")
            if not provider.happened(ctx.id):
                raise EffectFailed("never booked")
            return f"ticket for {key}"

    @app.workflow(over=orders, commit=[book])
    async def ride(ctx: Ctx, row: Request) -> str:
        try:
            return await ctx.commit(book, row.id)
        except EffectFailed:
            return "refused"

    if provider.workload == "market":

        @app.allocation(key="self", wait=True)
        def place(key: str):
            yield places.take("all", 1)

        @app.workflow(over=app.view("app.holds", "id", Request), maintain=[place], commit=[place])
        async def park(ctx: Ctx, row: Request) -> str:
            return await ctx.maintain(place, row.id, promote_after=timedelta(milliseconds=500))

        def buy(row: Request):
            yield places.take("all", 1)

        @app.decision(over=app.view("app.sales", "id", Request), rules=buy, wait=True)
        def sale(ctx: ReadCtx, row: Request) -> Proposal[str]:
            return Proposal(row.id, otherwise="refused")


def baskets(app: App, provider: Provider, build: int):
    carts = app.view("app.carts", "id", Cart)
    prices = app.views["app.prices"]

    @app.loop()
    async def add(ctx: Ctx, index: int, state: int, items: list[int]) -> Iteration[int]:
        amount = state + (index + 1) * items[index]
        return Stop(amount) if index + 1 == len(items) else Continue(amount)

    @app.observable(version=str(build), ttl=timedelta(milliseconds=TTL))
    async def weight(sku: str) -> int:
        provider.reached("a basket member ran")
        await sleep(provider.jitter.ms("weight", 1, 50))
        return build * ord(sku[0])

    @app.compute(uses=[prices])
    async def initial(ctx: Ctx, sku: str) -> int:
        row = ctx.rows(prices).get(sku)
        return row.cents if row else 0

    @app.workflow(over=carts, uses=[add, weight, initial, prices])
    async def basket(ctx: Ctx, cart: Cart) -> str:
        frozen = await ctx.freeze(initial, cart.items[0])
        amounts = [row.cents if (row := ctx.rows(prices).get(sku)) else 0 for sku in cart.items]
        total = await ctx.loop(add, init=0, inputs=amounts)
        group = [ctx.call(weight, sku) for sku in cart.items]
        weights = await ctx.all(*group)
        return f"{total}/{frozen}/" + ",".join(map(str, weights))

    @app.workflow(over=carts, uses=[basket])
    async def report(ctx: Ctx, cart: Cart) -> str:
        value = ctx.rows(basket).get(cart.id)
        assert value is not None
        return value


def decisions(app: App):
    pages = app.view("app.pages", "id", Bundle)
    votes = app.view("app.votes", "id", Vote)

    @app.decision(over=pages, page=Page(items="items", key="id", limit=8))
    def bundle(ctx: ReadCtx, page: Bundle) -> list[str]:
        return [f"{page.id}/{item.id}" for item in page.items]

    @app.decision(over=app.view("app.reviews", "id", Request), uses=[votes])
    def review(ctx: ReadCtx, row: Request) -> Proposal[str]:
        terms = Review(
            votes,
            accept="yes",
            release={"no": "declined", "expired": "expired"},
            timeout=timedelta(milliseconds=REVIEW_MS),
        )
        return Proposal("approved", review=terms)
