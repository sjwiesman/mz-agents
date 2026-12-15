"""One live reservation stream and independent workflow evaluators over the prefix resolver."""

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

from psycopg import AsyncConnection, Connection

from mz_workflows import App
from mz_workflows.runtime.cycle import (
    checkpoint as checkpoint,
    deliver as deliver,
    evaluate as evaluate,
    reserve as reserve,
    sample as sample,
    settle as settle,
)
from mz_workflows.runtime.engine import listen
from mz_workflows.runtime.install import SCRIPTS, SQL
from mz_workflows.runtime.prefix import Proposal, connect, submit
from mz_workflows.sdk.worker import serve
from tests.reference.db import insert

SCHEMA = ("events.sql", *(str(SQL / script) for script in SCRIPTS))


def install(db: Connection, app: App):
    insert(db, "deployment", [(app.manifest,)])
    insert(db, "capacities", [(c.prefix, c.over.name, c.limit, c.price) for c in app.capacities.values()])
    insert(db, "applications", app.applications())
    insert(db, "finalizers", app.finalizers())
    insert(db, "guarded_sources", [(source,) for source in app.guarded_sources()])
    insert(db, "drivers", [(fn.name, fn.driver.name) for fn in app.functions.values() if fn.driver])
    insert(db, "limits", app.limits())
    insert(db, "observation_limits", [(q.name, q.ttl_ms) for q in app.observables.values()])


async def apply(db: AsyncConnection, url: str, proposal: Proposal) -> bool | None:
    """Append blindly. A forgotten verdict requires a fresh eligibility read."""
    await submit(db, proposal)
    return await verdict(url, proposal.ticket)


async def verdict(url: str, ticket: str) -> bool | None:
    # Maintenance can remove the decision before this subscription starts.
    # A submitted ticket is pending, decided or forgotten. Compaction
    # forgets the decision even before physical cleanup removes the log.
    # The operation loop can only retry settlement with its original reply.
    listener = await connect(url)
    try:
        changes = listener.cursor().stream(
            "SUBSCRIBE (SELECT accepted FROM decisions WHERE ticket=%s "
            "UNION ALL SELECT NULL::bool WHERE NOT EXISTS (SELECT 1 FROM pending_tickets WHERE ticket=%s) "
            "AND NOT EXISTS (SELECT 1 FROM decisions WHERE ticket=%s))",
            (ticket, ticket, ticket),
        )
        _, diff, accepted = await anext(changes)
        if diff != 1:
            raise RuntimeError("expected a closed proposal")
        return accepted
    finally:
        await listener.close()


@asynccontextmanager
async def running(url: str, app: App, workers: int = 1) -> AsyncGenerator[None]:
    """Run the deployed ordering and work subscriptions over a trace input."""
    async with listen(app, url, workers=workers) as address, asyncio.TaskGroup() as tasks:
        clients = [tasks.create_task(serve(app, address)) for _ in range(workers)]
        try:
            yield
        finally:
            for client in clients:
                client.cancel()
