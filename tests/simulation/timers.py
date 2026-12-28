"""Alarms depend on a source which can go from complete to incomplete and back."""

from datetime import UTC, datetime
from random import Random
from typing import TYPE_CHECKING

from pydantic import BaseModel

from mz_workflows import App, Ctx

from .clock import START
from .schedule import Edit
from .shop import Provider

if TYPE_CHECKING:
    from .run import World


class Alarm(BaseModel):
    id: str
    due: int


class Signal(BaseModel):
    id: str
    value: int


def edits(rng: Random):
    due = rng.randrange(400, 1000)
    yield Edit(0, "app.coverage", "gate", dict(ready=rng.choice([True, False])))
    yield Edit(0, "app.signals", "bell", dict(value=1))
    for key in "abc":
        yield Edit(0, "app.alarms", key, dict(due=due + rng.choice([-1, 0, 1])))
    yield Edit(rng.randrange(100, due), "app.coverage", "gate", dict(ready=True))
    yield Edit(due + rng.choice([-1, 0, 1]), "app.alarms", "b", dict(due=due + rng.randrange(200, 1200)))
    yield Edit(due + rng.choice([-1, 0, 1]), "app.alarms", "c")
    yield Edit(due + 100, "app.coverage", "gate", rng.choice([None, dict(ready=False)]))
    yield Edit(due + 200, "app.signals", "bell", rng.choice([None, dict(value=rng.randrange(2, 10))]))
    yield Edit(due + 400, "app.coverage", "gate", dict(ready=True))
    yield Edit(due + 450, "app.alarms", "d", dict(due=due + rng.randrange(1600, 3200)))


def register(app: App, provider: Provider):
    signals = app.view("app.signals", "id", Signal, readiness="app.coverage")

    @app.workflow(over=app.view("app.alarms", "id", Alarm), uses=[signals])
    async def wake(ctx: Ctx, row: Alarm) -> str:
        signal = ctx.rows(signals).get("bell")
        if ctx.read_at < START + row.due:
            provider.reached("a timer waited")
        await ctx.sleep_until(datetime.fromtimestamp((START + row.due) / 1000, UTC))
        provider.reached("a deadline passed")
        return f"{row.due}/{signal.value if signal else 0}/{ctx.read_at}"


def judge(world: "World", key: str, epoch: int, value: str, tables: dict):
    # Each result carries its own read time so a late publication cannot
    # hide a premature wakeup.
    alarm = tables.get("app.alarms", {}).get(key)
    gate = list(tables.get("app.coverage", {}).values())
    bell = tables.get("app.signals", {}).get("bell", {}).get("value", 0)
    read = value.rsplit("/", 1)[-1]
    if (
        not alarm
        or len(gate) != 1
        or not gate[0]["ready"]
        or not read.isdecimal()
        or not START + alarm["due"] <= int(read) <= epoch
        or value != f"{alarm['due']}/{bell}/{read}"
    ):
        world.result.broke("timer", f"invalid wakeup {key} at {epoch} with {value}")


def check(world: "World"):
    db = world.db
    for (name, key), value in db.outputs().items():
        if name == "wake":
            judge(world, key, db.oracle, value, db.tables)
    live = {key for name, key in db.outputs() if name == "wake"}
    expected = (
        set(db.tables.get("app.alarms", {}))
        if db.tables.get("app.coverage", {}).get("gate", {}).get("ready")
        else set()
    )
    if live != expected:
        world.result.broke("timer", f"live alarms {sorted(live)}, expected {sorted(expected)}")
