"""Count stock outside the ledger and race delayed snapshots against purchases."""

from datetime import timedelta
from random import Random
from typing import TYPE_CHECKING

from pydantic import BaseModel

from mz_workflows import ActionCtx, App, Ctx, EffectFailed

from .clock import sleep
from .schedule import Edit
from .shop import TIMEOUT, Parcel, Provider

if TYPE_CHECKING:
    from .run import World

STOCK = 8


class Order(BaseModel):
    id: str
    sku: str
    units: int


def edits(rng: Random):
    for sku in "ab":
        for i in range(rng.randint(3, 5)):
            yield Edit(
                rng.choice([0, rng.randrange(150, 1800)]),
                "app.requests_stock",
                f"{sku}{i}",
                dict(sku=sku, units=rng.randint(1, 4)),
            )


def left(provider: Provider, sku: str):
    return STOCK - sum(
        c.units for c in provider.calls if c.acted is not None and c.action == "purchase" and c.sku == sku
    )


def register(app: App, provider: Provider):
    @app.observable(ttl=timedelta(milliseconds=600))
    async def available(sku: str) -> int:
        snapshot = left(provider, sku)
        await sleep(provider.jitter.ms("sample", 10, 160))
        provider.reached("a warehouse count returned")
        if snapshot != left(provider, sku):
            provider.reached("a warehouse count overlapped a sale")
        return snapshot

    inventory = app.pool("inventory", over=available)

    @app.action(key="order", timeout=timedelta(milliseconds=TIMEOUT))
    async def purchase(ctx: ActionCtx, parcel: Parcel) -> str:
        await provider.do(ctx, "purchase", "do", parcel)
        return f"item for {parcel.order}"

    @app.allocation(applied_by=purchase)
    def debit(parcel: Parcel):
        yield inventory.take(parcel.sku, parcel.units)

    @app.workflow(over=app.view("app.requests_stock", "id", Order), commit=[debit, purchase])
    async def buy(ctx: Ctx, row: Order) -> str:
        p = Parcel(order=row.id, sku=row.sku, units=row.units)
        try:
            await ctx.commit(debit, p)
            return await ctx.commit(purchase, p)
        except EffectFailed:
            return "declined"


def check(world: "World"):
    db = world.db
    for key, row in db.tables.get("app.requests_stock", {}).items():
        calls = [c for c in world.provider.calls if c.action == "purchase" and c.key == key and c.acted is not None]
        if len(calls) > 1 or any((c.sku, c.units) != (row["sku"], row["units"]) for c in calls):
            world.result.broke("inventory", f"incorrect shipment for {key}")
        receipt = next((r for r in reversed(db.log) if r["action"] == "purchase" and r["subkey"] == key), None)
        grant = next((r for r in db.log if r["action"] == "debit" and r["subkey"] == key), None)
        if not grant or (grant["status"] == "result") != bool(receipt):
            world.result.broke("inventory", f"unpaired debit and purchase for {key}")
        elif receipt and (grant["settled_at"] > receipt["started_ms"] or grant["target"] != receipt["target"]):
            world.result.broke("inventory", f"purchase without matching prior grant for {key}")
        want = None if receipt and receipt["status"] == "unknown" else f"item for {key}" if calls else "declined"
        actual = db.outputs().get(("buy", key))
        if actual != want:
            world.result.broke("inventory", f"{key} returned {actual!r}, expected {want!r}")
    for sku in "ab":
        remaining = left(world.provider, sku)
        current = db.heads.get(("balances", "limit", f"inventory/{sku}"))
        if current and current[14] is not None and current[14] != remaining and not db.unknown():
            world.result.broke("inventory", f"latest count for {sku} is {current[14]}, expected {remaining}")
        if remaining < 0:
            world.result.broke("inventory", f"oversold {sku} by {-remaining}")
        if not db.unknown() and (used := db.balance("used", f"inventory/{sku}")):
            world.result.broke("inventory", f"{sku} still reserves {used} after reconciliation")
