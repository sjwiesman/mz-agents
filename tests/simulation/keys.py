"""Keys that are easy to confuse: they differ in one character that somebody could drop, fold or replace.

The rows carry the key of an account, so different rows can compete for one account or use two that look alike.
An older worker does not know that U+0000 is forbidden. Its SDK is that of today, which refuses such a key, so the
application writes MARK and the frame gets the real character on its way out.
"""

from collections import Counter
from random import Random
from typing import TYPE_CHECKING

from google.protobuf.message import Message
from pydantic import BaseModel

from mz_workflows import ActionCtx, App, Ctx, EffectFailed, Proposal, ReadCtx
from mz_workflows_contracts.protocol import runtime_pb2 as pb

from .schedule import Edit
from .shop import Provider

if TYPE_CHECKING:
    from .run import World

LIMIT = 3
# A private character that stands for U+0000 until the frame leaves.
MARK = "\ue000"
# What the ends of two similar keys can be. Repeated prefixes and normalization forms are pairs of their own.
ENDS = (MARK, "\ufffd", "\x01", "\x1f", "\x7f", "\x80", "\n", "\r", "/", "//", ":", "|", " ", "\u200b", "%", "~1")
PAIRS = (("é", "e\u0301"), ("a", "aa"), ("a/a", "a/a/a"), ("", "\ufffd"), ("K", "\u212a"), (MARK, "\ufffd"))


class Ticket(BaseModel):
    id: str
    key: str
    units: int


class Lease(BaseModel):
    order: str
    key: str
    units: int


def names(rng: Random) -> list[str]:
    """Two or three keys that differ in one place."""
    base = rng.choice(["sku", "x", "app.orders"])
    # A third of the runs have the pair that a replacement would merge.
    ends = PAIRS[-1] if not rng.randrange(3) else rng.choice(PAIRS) if rng.randrange(2) else rng.sample(ENDS, 2)
    keys = [base + end for end in ends]
    if rng.randrange(2):
        keys.append(rng.choice(ENDS) + base)
    rng.shuffle(keys)
    return keys


def edits(rng: Random):
    keys = names(rng)
    at = rng.choice([0, 200])
    for i in range(rng.randint(3, 7)):
        row = {"key": rng.choice(keys), "units": rng.randint(1, 2)}
        yield Edit(rng.choice([at, rng.randrange(600)]), "app.tickets", f"t{i}", row)
    for i in range(rng.randint(2, 4)):
        first = rng.choice([at, rng.randrange(400)])
        yield Edit(first, "app.leases", f"l{i}", {"key": rng.choice(keys), "units": rng.randint(1, 2)})
        for later in range(rng.randrange(3)):
            # Move the lease to another account, change its size, or give it back.
            row = {"key": rng.choice(keys), "units": rng.randint(1, 3)} if rng.randrange(3) else None
            yield Edit(first + 250 * (later + 1), "app.leases", f"l{i}", row)
    for i, key in enumerate(keys):
        yield Edit(rng.randrange(500), "app.marks", f"m{i}", {"key": key, "units": 1})


def register(app: App, provider: Provider):
    desks = app.pool("desks", limit=LIMIT)
    shelves = app.pool("shelves", limit=LIMIT)
    granted = app.counter("granted")

    def desk(row: Ticket):
        yield desks.take(row.key, row.units)
        yield granted.add(row.key)

    @app.decision(over=app.view("app.tickets", "id", Ticket), rules=desk)
    def grab(ctx: ReadCtx, row: Ticket) -> Proposal[str]:
        return Proposal("kept", otherwise="short")

    @app.allocation(key="order")
    def shelf(lease: Lease):
        yield shelves.take(lease.key, lease.units)

    @app.workflow(over=app.view("app.leases", "id", Ticket), maintain=[shelf])
    async def rent(ctx: Ctx, row: Ticket) -> str:
        try:
            await ctx.maintain(shelf, Lease(order=row.id, key=row.key, units=row.units))
        except EffectFailed:
            return "short"
        return "held"

    @app.action(key="self")
    async def stamp(ctx: ActionCtx, key: str) -> str:
        await provider.do(ctx, "stamp", "do")
        return f"seal for {key.split('/')[-1]}"

    @app.workflow(over=app.view("app.marks", "id", Ticket), commit=[stamp])
    async def mark(ctx: Ctx, row: Ticket) -> str:
        try:
            return await ctx.commit(stamp, row.key)
        except EffectFailed:
            return "refused"


def old_worker(data: bytes) -> bytes:
    """What a worker without the check sends. Text has the character itself, and JSON has its escape."""

    def change(message: Message):
        for field, value in message.ListFields():
            if field.message_type:
                for item in value if field.is_repeated else (value,):
                    if isinstance(item, Message):
                        change(item)
            elif isinstance(value, str) and MARK in value:
                json = value[0] in '"{['
                setattr(message, field.name, value.replace(MARK, "\\u0000" if json else "\0"))

    if MARK.encode() not in data:
        return data
    frame = pb.Frame.FromString(data)
    change(frame)
    return frame.SerializeToString()


def check(world: "World", blocked: set[str]):
    """Add up what each row was given, and find it under the exact key of the row."""
    db, broke = world.db, world.result.broke
    tables, answers = db.tables, db.outputs()
    failed = {tuple(failure["owner"]) for failure in db.failures()}
    accounts: Counter[str] = Counter()
    # A refused change leaves the lease as it was, and so does one that nobody could evaluate.
    leases = {}
    for row in db.log:
        if row["action"] == "shelf" and row["status"] == "result":
            leases[row["subkey"]] = Lease.model_validate_json(row["target"]) if row["target"] else None
    for lease in filter(None, leases.values()):
        accounts[f"shelves/{lease.key}"] += lease.units
    for workflow, table in (("grab", "app.tickets"), ("rent", "app.leases"), ("mark", "app.marks")):
        for key, row in tables.get(table, {}).items():
            owner = workflow, key
            answer = world.decided.get(owner) if workflow == "grab" else answers.get(owner)
            if f"{workflow}:{key}" in blocked:
                continue
            if MARK in row["key"]:
                # Nothing of it may count, and somebody has to see why.
                world.reach("a key with NUL was refused")
                if owner not in failed or answer is not None:
                    broke("progress", f"{owner} asked for {row['key']!a}, got {answer!r} and no failure")
            elif owner in failed or answer is None:
                broke("progress", f"{owner} asked for {row['key']!a} and got {answer!r}")
            elif workflow == "grab" and answer == "kept":
                accounts[f"desks/{row['key']}"] += row["units"]
                accounts[f"granted/{row['key']}"] += 1
            elif workflow == "rent":
                if (answer == "held") != (leases.get(key) == Lease(order=key, key=row["key"], units=row["units"])):
                    broke("balanced", f"{key} says {answer}, wants {row}, has {leases.get(key)}")
            elif workflow == "mark":
                want = f"seal for {row['key'].split('/')[-1]}" if row["key"] in world.kept("stamp") else "refused"
                if answer != want:
                    broke("balanced", f"{key} has the receipt {answer!r} for {row['key']!a}, expected {want!r}")
    public = {
        name: row[14] or 0
        for (kind, measure, name), row in db.heads.items()
        if kind == "balances" and measure == "used" and name.split("/")[0] in ("desks", "shelves", "granted")
    }
    for name in sorted(public.keys() | accounts.keys()):
        if public.get(name, 0) != accounts[name]:
            broke("balanced", f"{name!a} is {public.get(name, 0)}, and its rows were given {accounts[name]}")
        if not name.startswith("granted") and public.get(name, 0) > LIMIT:
            broke("capacity", f"{name!a} has {public[name]} of {LIMIT}")
    if any(sum(name.startswith(pool) for name in public) > 1 for pool in ("desks/", "shelves/")):
        world.reach("similar keys had accounts of their own")
