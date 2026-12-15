"""Drive the SQL transaction reference with concurrent clients and a slow relay."""

import asyncio
import os
from time import perf_counter

from psycopg.conninfo import make_conninfo

from mz_workflows.cli import DEFAULT_URL
from mz_workflows.runtime.install import SQL
from mz_workflows.runtime.prefix import Proposal, connect, feed, maintain, relay, submit
from tests.reference.db import scratch, snapshot

quota = ("business", "last-unit")
permission = ("permission", "can-send")


async def prepare(db, ticket, owner, resource):
    """One workflow output, shared commit identity, budget unit and provider request."""
    claim = ("commit", resource)
    seen, values = await snapshot(db, {quota, permission, claim})
    if claim in values or quota in values or permission in values:
        return None
    return Proposal(
        ticket,
        seen,
        {("output", owner): "admitted", claim: ticket, quota: ticket, ("send", resource): owner},
        frozenset({permission}),
    )


async def run(url):
    async with (
        asyncio.timeout(30),
        await connect(url) as a,
        await connect(url) as b,
        await connect(url) as clock,
        feed(url) as stream,
    ):
        # Close neither submission until both clients have returned. A stalled
        # relay must not backpressure either proposer at the protocol level.
        left, right = await asyncio.gather(prepare(a, "b", "first", "mail"), prepare(b, "c", "second", "mail"))
        assert left and right
        start = perf_counter()
        await asyncio.gather(submit(a, left), submit(b, right))
        elapsed = perf_counter() - start
        assert await (await clock.execute("SELECT count(*) FROM pending_tickets")).fetchone() == (2,)
        assert not await (await clock.execute("SELECT * FROM outbox")).fetchone()
        assert not await (await clock.execute("SELECT * FROM heads")).fetchone()
        print(f"Both clients returned in {elapsed:.3f}s with the relay paused. No output or send is visible.")

        # Subscribe before closure. This consumer records provider calls in
        # memory. It has no authority over the SQL admission decision.
        listener = await connect(url)
        try:
            delivery = listener.cursor().stream("SUBSCRIBE outbox WITH (SNAPSHOT=false, PROGRESS)")
            assert (await anext(delivery))[1]
            async with asyncio.TaskGroup() as tasks:
                pump = tasks.create_task(relay(clock, stream))
                async for _, progress, diff, *request in delivery:
                    if not progress:
                        assert diff == 1
                        operation, resource, owner = request
                        break
                else:
                    raise ConnectionError("delivery subscription ended")
                assert (await snapshot(a, {quota}))[1] == {quota: operation}
                print(f"One provider request for {resource} from {owner}, operation {operation}.")

                # A lower ticket pinned before either submission now arrives.
                # The different resource shares the same last budget unit.
                late = Proposal("a", left.seen, {quota: "a", ("send", "other"): "late"})
                await submit(b, late)
                verdict = await connect(url)
                try:
                    # The initial snapshot includes the decision if it already arrived.
                    changes = verdict.cursor().stream("SUBSCRIBE (SELECT accepted FROM decisions WHERE ticket='a')")
                    _, diff, accepted = await anext(changes)
                    assert diff == 1 and not accepted
                finally:
                    await verdict.close()
                assert await prepare(a, "retry", "third", "other") is None
                assert await (await a.execute("SELECT count(*) FROM losers")).fetchone() == (2,)
                print("A delayed smaller ticket lost. A fresh client sees the spent budget.")
                while await maintain(a, limit=1):
                    pass
                assert await (await a.execute("SELECT ticket FROM submitted")).fetchall() == [(operation,)]
                assert await (await a.execute("SELECT operation FROM outbox")).fetchall() == [(operation,)]
                assert await (await a.execute("SELECT k FROM heads WHERE scope='output'")).fetchall() == [(owner,)]
                print("Both losers were deleted. The committed output and provider request survived.")
                pump.cancel()
        finally:
            await listener.close()


def main():
    url = os.getenv("MZ_URL", DEFAULT_URL)
    with scratch(url, str(SQL / "prefix.sql"), "outbox.sql") as db:
        asyncio.run(run(make_conninfo(url, dbname=db.info.dbname)))


if __name__ == "__main__":
    main()
