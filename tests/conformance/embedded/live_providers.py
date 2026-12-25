"""Run the providers application of both SDKs against a real runtime.

One request is priced, booked and allocated, then edited, then deleted. The relay switches languages after
every assignment, and a second run starts with the other language. It needs the setup of `mixed`.
MZ_SECOND_SDK chooses the second SDK as in `paired`.

    uv run --locked python -m tests.conformance.embedded.live_providers
"""

import asyncio
import sys
from typing import Any, LiteralString

import psycopg

from tests.conformance.embedded.check import STEP, scratch
from tests.conformance.embedded.live_plans import live
from tests.conformance.embedded.mixed import until
from tests.conformance.embedded.paired import HOSTS
from tests.conformance.embedded.providers import MORE, WEST

PYTHON = (sys.executable, "-m", "tests.conformance.embedded.providers")

OUTPUTS = "SELECT workflow, row_key, value FROM mw.workflow_outputs ORDER BY workflow"
BUDGET = "SELECT pool_key, pool_limit, price, used, held FROM mw.pool_balances WHERE pool = 'budget'"
TOKENS = "SELECT pool_key, used, held FROM mw.pool_balances WHERE pool = 'tokens' ORDER BY pool_key"
UNDO_TOKENS = "SELECT pool_key, undo_used FROM mw.pool_balances WHERE pool = 'tokens' AND undo_used > 0"
COUNTERS = "SELECT counter, counter_key, n FROM mw.counter_values"
HISTORY = "SELECT action, owner, kind, target, previous, status FROM mw.operation_history ORDER BY action, epoch"

# The target and the previous target of each change to a hold.
CHANGES = [(WEST, None), (MORE, WEST), (None, MORE)]

type State = dict[LiteralString, list[tuple[Any, ...]]]


def history(changes: int) -> list[tuple[Any, ...]]:
    """The first changes of the booking and of the allocation, which the engine carries out itself."""
    return [
        (action, owner, "maintain", target, previous, "result")
        for action, owner in (("book", "invoice:A"), ("reserve", "stow:A"))
        for target, previous in CHANGES[:changes]
    ]


# Three units at a price of 4. Every provider reports one token for each unit, which is half of its estimate.
CREATED: State = {
    OUTPUTS: [("invoice", "A", "A/3=12"), ("price", "A", 12), ("stow", "A", "west/3")],
    BUDGET: [("west", 100, 4, 12, 0)],
    TOKENS: [("book", 3, 0), ("west", 3, 0)],
    COUNTERS: [("booked", "west", 1)],
    HISTORY: history(1),
}
# The hold is resized. The tokens of both quotes and of both calls to the carrier add up.
EDITED: State = {
    OUTPUTS: [("invoice", "A", "A/3>A/5=20"), ("price", "A", 20), ("stow", "A", "west/5")],
    BUDGET: [("west", 100, 4, 20, 0)],
    TOKENS: [("book", 8, 0), ("west", 8, 0)],
    COUNTERS: [("booked", "west", 2)],
    HISTORY: history(2),
}
# The budget comes back. An undo reports no usage, so its estimate stands, on the balance for undoing.
DELETED: State = {
    OUTPUTS: [],
    BUDGET: [("west", 100, 4, 0, 0)],
    UNDO_TOKENS: [("book", 10)],
    COUNTERS: [("booked", "west", 2)],
    HISTORY: history(3),
}


async def reach(db: psycopg.Connection, runtime: asyncio.subprocess.Process, what: str, expected: State) -> None:
    """Wait for all these rows at once, and show the last ones if they never come."""
    actual: State = {}

    def ready() -> bool:
        actual.update({query: db.execute(query).fetchall() for query in expected})
        return actual == expected

    try:
        await until(ready, {"runtime": runtime}, STEP, what)
    except AssertionError as error:
        raise AssertionError(f"{error}: expected {expected}, got {actual}") from None


async def check(*, python_first: bool) -> None:
    with scratch() as (db, url):
        db.execute("CREATE TABLE app.requests (id text, zone text, units int)")
        db.execute("CREATE TABLE app.sites (zone text, cents int, price int)")
        db.execute("INSERT INTO app.sites VALUES ('west', 100, 4)")
        db.execute("INSERT INTO app.requests VALUES ('A', 'west', 3)")
        async with live(PYTHON, "Providers", url, python_first=python_first) as (runtime, jobs):
            # Tokens expire, quotes go stale and the allocation becomes permanent after one minute.
            # The three steps normally take a few seconds.
            await reach(db, runtime, "created request", CREATED)
            db.execute("UPDATE app.requests SET units = 5 WHERE id = 'A'")
            await reach(db, runtime, "edited request", EDITED)
            db.execute("DELETE FROM app.requests WHERE id = 'A'")
            await reach(db, runtime, "deleted request", DELETED)

    trace = [(job.host, job.work, job.outcome) for job in jobs]
    print(f"Providers assignments {trace}", flush=True)
    assert {job.host for job in jobs} == set(HOSTS), trace
    quotes = [job.request.observe.query.args for job in jobs if job.request.HasField("observe")]
    assert quotes == ['["west",3]', '["west",5]'], quotes
    # No worker sees the allocation. Each later call gets the receipt that the one before returned.
    acts = [job.request.act for job in jobs if job.request.HasField("act")]
    calls = [(act.action, act.key, act.target, act.previous, act.receipt) for act in acts]
    assert calls == [
        ("book", "A", WEST, "", ""),
        ("book", "A", MORE, WEST, '"A/3"'),
        ("book", "A", "", MORE, '"A/3>A/5"'),
    ], calls
    assert all(job.outcome == "result" for job in jobs if not job.request.HasField("invoke")), trace


async def main() -> None:
    for python_first in (True, False):
        await check(python_first=python_first)


if __name__ == "__main__":
    asyncio.run(main())
