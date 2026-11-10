"""Sealing cases.

A body that returns ends its case only once the case seal is written, and only while that run still holds.
The `sealing` subscription can be stale, so sealing is reserve-then-recheck, as admission is. Write a `reserved` seal row, which takes the case out of `sealing`. Then read `sealable`, which under strict
serializability sees every invalidation committed before the reservation. If the run is still the latest done
run of its case and still valid, write `sealed` with its output, which finishes the case. Otherwise write
`released`, and the case runs on. A case of a workflow derived from a step gets a step seal (scope `step`)
instead of a case seal (scope ''): the views keep it only while some case declares the child.

Several runtimes may try to seal one case at once. A `sealed` row is final: a later `released` from another
runtime does not reopen the case.
"""

from __future__ import annotations

import logging

import psycopg

from mz_agents.runtime.db import Pool, logical_now

log = logging.getLogger("mz_agents.runtime")


async def _seal(conn: psycopg.AsyncConnection, workflow: str, case_id: str, scope: str, run_id: str,
                output: str | None, input: str | None, state: str, owner: str) -> None:
    at = await logical_now(conn)
    await conn.execute(
        "INSERT INTO seals (workflow, case_id, scope, run_id, output, input, state, owner, at) "
        "VALUES (%s, %s, %s, %s, %s::jsonb, %s::jsonb, %s, %s, %s::text::mz_timestamp)",
        [workflow, case_id, scope, run_id, output, input, state, owner, str(at)])


class Sealer:
    """Seals cases whose finishing run passes its recheck, and recovers reservations. `owner` names this
    runtime on the rows it writes."""

    def __init__(self, pool: Pool, owner: str) -> None:
        self.pool = pool
        self.owner = owner

    async def handle(self, row: tuple) -> None:
        """Seals or releases one `sealing` row `(workflow, case_id, run_id, output, input, scope)`, where
        `output` is the run's output and `input` the case's input, as JSON text, and `scope` the seal to
        write: '' for a case seal, `step` for a step seal.

        Raises when the database fails. A reservation left behind keeps the case out of `sealing` until
        `recover` rechecks it on the next start."""
        workflow, case_id, run_id, output, input, scope = row
        async with self.pool.connection() as conn:
            await _seal(conn, workflow, case_id, scope, run_id, output, input, "reserved", self.owner)
            await self._settle(conn, workflow, case_id, scope, run_id, output, input)

    async def _settle(self, conn: psycopg.AsyncConnection, workflow: str, case_id: str, scope: str, run_id: str,
                      output: str | None, input: str | None) -> None:
        if await self._sealable(conn, workflow, case_id, run_id):
            await _seal(conn, workflow, case_id, scope, run_id, output, input, "sealed", self.owner)
            log.info("%s/%s sealed by run %s", workflow, case_id, run_id)
        else:
            await _seal(conn, workflow, case_id, scope, run_id, None, None, "released", self.owner)
            log.info("%s/%s seal released: run %s no longer holds", workflow, case_id, run_id)

    async def _sealable(self, conn: psycopg.AsyncConnection, workflow: str, case_id: str, run_id: str) -> bool:
        # Strictly after the reservation, so it sees every invalidation committed before it.
        cur = await conn.execute("SELECT 1 FROM sealable WHERE run_id = %s AND workflow = %s AND case_id = %s",
                                 [run_id, workflow, case_id])
        return await cur.fetchone() is not None

    async def recover(self) -> None:
        """Rechecks every reserved case and step seal, whichever runtime reserved it, and seals or releases
        it. Call once at start, before sealing. A failure on one case is logged and does not stop the
        others."""
        async with self.pool.connection() as conn:
            cur = await conn.execute("SELECT workflow, case_id, scope, run_id, output::text, input::text "
                                     "FROM seal_state WHERE scope IN ('', 'step') AND state = 'reserved'")
            rows = await cur.fetchall()
            for workflow, case_id, scope, run_id, output, input in rows:
                try:
                    await self._settle(conn, workflow, case_id, scope, run_id, output, input)
                except Exception:  # noqa: BLE001 - one case must not stop the runtime starting
                    log.exception("could not recover the seal of %s/%s", workflow, case_id)
