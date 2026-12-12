"""Sealing cases.

A body that returns ends its case only once the case seal is written, and only while that run still holds.
The `sealing` subscription can be stale, so sealing is reserve-then-recheck, as admission is. Write a
`reserved` seal row, which takes the case out of `sealing`. Then read `sealable`, which under strict
serializability sees every invalidation committed before the reservation. If the run is still the latest done
run of its case and still valid, write `sealed` with its output, which finishes the case. Otherwise write
`released`, and the case runs on. A step or iteration that ended in a run is sealed under its scope once a
recheck finds the reads made in it still current, with no reservation: the window between the recheck and
the seal is the same either way, and two runtimes that both seal it write the same output and input. The
views keep its seal while some run of the case reaches it. The iterations after a sealed one that the same
run ended and the same recheck passes are sealed in the same write, in order, so a run that ended several
iterations costs one seal write.

Several runtimes may try to seal one case at once. A `sealed` row is final: a later `released` from another
runtime does not reopen the case.

A child that every recorded declaration of it declares with `retain=` gets a case seal with `expires_at`, the
seal's time plus the longest retention, after which its result expires.

A timed wait (a pending run with `sleeps_until`) is accepted as its case's decision the same way, under the
`sealable` scope `wait`: a recheck strictly after the run's record finds it still sealable, and the `accepted`
row is inserted. The verdict is kept in memory between the two, the write reads nothing, and a restart offers
the row again. No reservation is written.

The rows of one case are handled by one handler, one after the other (`handle_case`): its step and iteration
seals, then the acceptance of a timed wait, then the case seal.
"""

from __future__ import annotations

import logging

import psycopg

from mz_workflows.runtime.db import Pool, logical_now
from mz_workflows.tracing import annotate, span

log = logging.getLogger("mz_workflows.runtime")


async def _seal(
    conn: psycopg.AsyncConnection,
    workflow: str,
    case_id: str,
    scope: str,
    run_id: str,
    output: str | None,
    input: str | None,
    state: str,
    owner: str,
    retain_ms: int | None = None,
) -> None:
    await _seal_all(conn, workflow, case_id, [(scope, run_id, output, input)], state, owner, retain_ms)


async def _seal_all(
    conn: psycopg.AsyncConnection,
    workflow: str,
    case_id: str,
    seals: list[tuple[str, str, str | None, str | None]],
    state: str,
    owner: str,
    retain_ms: int | None = None,
) -> None:
    """Writes one seal row in `state` per `(scope, run_id, output, input)`, in one statement, each expiring
    `retain_ms` after it is written when that is set."""
    at = await logical_now(conn)
    expires_at = None if retain_ms is None else str(at + retain_ms)
    params: list = []
    for scope, run_id, output, input in seals:
        params += [workflow, case_id, scope, run_id, output, input, state, owner, str(at), expires_at]
    values = ", ".join(
        ["(%s, %s, %s, %s, %s::jsonb, %s::jsonb, %s, %s, %s::text::mz_timestamp, %s::text::mz_timestamp)"] * len(seals)
    )
    await conn.execute(
        "INSERT INTO seals (workflow, case_id, scope, run_id, output, input, state, owner, at, expires_at) "
        f"VALUES {values}",
        params,
    )


async def retained_for(conn: psycopg.AsyncConnection, workflow: str, case_id: str) -> int | None:
    """How long the result of the case stays after its case seal, in milliseconds: the longest `retain_ms`
    of the recorded declarations of it as a child, None when there are none or one has no `retain_ms`."""
    cur = await conn.execute(
        "SELECT val -> 'retain_ms' FROM intents WHERE key = %s AND kind = 'child'", [f"child:{workflow}/{case_id}"]
    )
    retains = [r[0] for r in await cur.fetchall()]
    if not retains or any(r is None for r in retains):
        return None
    return max(int(r) for r in retains)


class Sealer:
    """Seals cases whose finishing run passes its recheck, and recovers reservations. `owner` names this
    runtime on the rows it writes."""

    def __init__(self, pool: Pool, owner: str) -> None:
        self.pool = pool
        self.owner = owner

    async def handle_case(self, case: tuple) -> None:
        """Handles every `sealing` row of the case `(workflow, case_id)`, one at a time, with `handle`: step and
        iteration seals first, then the acceptance of a timed wait, then the case seal. Raises as `handle`."""
        workflow, case_id = case
        async with self.pool.connection() as conn:
            cur = await conn.execute(
                "SELECT workflow, case_id, run_id, output, input, scope FROM sealing "
                "WHERE workflow = %s AND case_id = %s",
                [workflow, case_id],
            )
            rows = await cur.fetchall()
        order = {"wait": 1, "": 2}
        for row in sorted(rows, key=lambda r: (order.get(r[5], 0), r[5])):
            await self.handle(row)

    async def handle(self, row: tuple) -> None:
        """Seals or releases one `sealing` row `(workflow, case_id, run_id, output, input, scope)`, where
        `output` is the run's output and `input` the case's input, as JSON text, and `scope` the seal to
        write: '' for a case seal, `wait` for the acceptance of a timed wait, else the step or iteration's
        scope. A timed wait is accepted on its recheck alone (`_accept`). A step or iteration is sealed on its
        recheck alone, with no reservation, and a failed recheck writes nothing. The iterations that follow
        it, each naming the one before as `prev`, are sealed with it while the recheck finds them sealable.

        Raises when the database fails. A reservation left behind keeps the case out of `sealing` until
        `recover` rechecks it on the next start.

        Each row is one `seal` span. Its `reserved` attribute is false for a step or iteration, and
        `outcome` is `sealed`, `released`, `accepted`, or `skipped` when the recheck of a step, an iteration or a
        timed wait failed."""
        workflow, case_id, run_id, output, input, scope = row
        async with self.pool.connection() as conn:
            if scope == "wait":
                with span("seal", workflow=workflow, case_id=case_id, scope=scope, reserved=False) as s:
                    accepted = await self._accept(conn, workflow, case_id, run_id)
                    s.set_attribute("mz_workflows.outcome", "accepted" if accepted else "skipped")
                return
            if scope != "":
                with span("seal", workflow=workflow, case_id=case_id, scope=scope, reserved=False) as s:
                    chain = await self._chain(conn, workflow, case_id, scope, run_id, output, input)
                    s.set_attribute("mz_workflows.outcome", "sealed" if chain else "skipped")
                    s.set_attribute("mz_workflows.sealed", len(chain))
                    if chain:
                        await _seal_all(conn, workflow, case_id, chain, "sealed", self.owner)
                        log.debug(
                            "%s/%s %s sealed by run %s", workflow, case_id, ", ".join(c[0] for c in chain), chain[0][1]
                        )
                return
            with span("seal", workflow=workflow, case_id=case_id, scope=scope, reserved=True):
                await _seal(conn, workflow, case_id, scope, run_id, output, input, "reserved", self.owner)
                await self._settle(conn, workflow, case_id, scope, run_id, output, input)

    async def _accept(self, conn: psycopg.AsyncConnection, workflow: str, case_id: str, run_id: str) -> bool:
        """Accepts the timed wait `run_id` as its case's decision when a recheck finds it still sealable under
        scope `wait`: inserts its `accepted` row, which reads nothing. Returns whether it did."""
        # Strictly after the run's record, so it sees every invalidation committed before it.
        cur = await conn.execute(
            "SELECT run_id FROM sealable WHERE run_id = %s AND workflow = %s AND case_id = %s AND scope = 'wait'",
            [run_id, workflow, case_id],
        )
        if await cur.fetchone() is None:
            return False
        at = await logical_now(conn)
        await conn.execute(
            "INSERT INTO accepted (run_id, scope, at) VALUES (%s, '', %s::text::mz_timestamp)", [run_id, str(at)]
        )
        log.info("%s/%s accepted run %s as a timed wait", workflow, case_id, run_id)
        return True

    async def _settle(
        self,
        conn: psycopg.AsyncConnection,
        workflow: str,
        case_id: str,
        scope: str,
        run_id: str,
        output: str | None,
        input: str | None,
    ) -> None:
        """Rechecks a reserved seal and writes `sealed` or `released`, recording which as the `outcome` of the
        current `seal` span."""
        sealer = await self._sealable(conn, workflow, case_id, scope, run_id, output, input)
        if sealer is not None:
            retain = await retained_for(conn, workflow, case_id) if scope == "" else None
            await _seal(conn, workflow, case_id, scope, sealer, output, input, "sealed", self.owner, retain)
            annotate(outcome="sealed")
            log.info("%s/%s %ssealed by run %s", workflow, case_id, f"{scope} " if scope else "", run_id)
        else:
            await _seal(conn, workflow, case_id, scope, run_id, None, None, "released", self.owner)
            annotate(outcome="released")
            log.info(
                "%s/%s %sseal released: run %s no longer holds", workflow, case_id, f"{scope} " if scope else "", run_id
            )

    async def _sealable(
        self,
        conn: psycopg.AsyncConnection,
        workflow: str,
        case_id: str,
        scope: str,
        run_id: str,
        output: str | None,
        input: str | None,
    ) -> str | None:
        """The run to seal with, or None when the seal no longer holds. A case seal holds while `run_id` is
        sealable. A step or iteration's seal also holds when a newer run ended the scope with the same output
        and input, as a run that re-ran it before the seal landed does: the seal then names that run."""
        # Strictly after the reservation, so it sees every invalidation committed before it.
        if scope == "":
            cur = await conn.execute(
                "SELECT run_id FROM sealable WHERE run_id = %s AND workflow = %s AND case_id = %s AND scope = ''",
                [run_id, workflow, case_id],
            )
        else:
            cur = await conn.execute(
                "SELECT run_id FROM sealable WHERE workflow = %s AND case_id = %s AND scope = %s "
                "AND output IS NOT DISTINCT FROM %s::jsonb AND input IS NOT DISTINCT FROM %s::jsonb "
                "ORDER BY run_id = %s DESC, at DESC LIMIT 1",
                [workflow, case_id, scope, output, input, run_id],
            )
        row = await cur.fetchone()
        return None if row is None else row[0]

    async def _chain(
        self,
        conn: psycopg.AsyncConnection,
        workflow: str,
        case_id: str,
        scope: str,
        run_id: str,
        output: str | None,
        input: str | None,
    ) -> list[tuple[str, str, str | None, str | None]]:
        """The seals to write for step or iteration `scope`, as `(scope, run_id, output, input)`: `scope`
        when its recheck holds, then each sealable iteration whose `prev` is the one before it in the list.
        Empty when the recheck of `scope` fails. As in `_sealable`, the seal of `scope` names `run_id` when
        that run is sealable, else the newest run that ended it with the same output and input. Each link is one
        indexed lookup: `scope` by `(workflow, case_id, scope)`, and each successor by `(workflow, case_id, prev)`,
        all in one transaction."""
        async with conn.transaction():
            # Strictly after the `sealing` row was read, so it sees every invalidation committed before it.
            cur = await conn.execute(
                "SELECT scope, run_id, output::text, input::text FROM sealable "
                "WHERE workflow = %s AND case_id = %s AND scope = %s "
                "AND output IS NOT DISTINCT FROM %s::jsonb AND input IS NOT DISTINCT FROM %s::jsonb "
                "ORDER BY run_id = %s DESC, at DESC LIMIT 1",
                [workflow, case_id, scope, output, input, run_id],
            )
            first = await cur.fetchone()
            if first is None:
                return []
            chain = [first]
            seen = {first[0]}
            while True:
                cur = await conn.execute(
                    "SELECT scope, run_id, output::text, input::text FROM sealable "
                    "WHERE workflow = %s AND case_id = %s AND prev = %s ORDER BY run_id = %s DESC, at DESC LIMIT 1",
                    [workflow, case_id, chain[-1][0], run_id],
                )
                after = await cur.fetchone()
                if after is None or after[0] in seen:
                    return chain
                chain.append(after)
                seen.add(after[0])

    async def recover(self) -> None:
        """Rechecks every reserved case, step and iteration seal, whichever runtime reserved it, and seals or
        releases it, each in a `seal` span. Call once at start, before sealing. A failure on one case is logged
        and does not stop the others."""
        async with self.pool.connection() as conn:
            cur = await conn.execute(
                "SELECT workflow, case_id, scope, run_id, output::text, input::text "
                "FROM seal_state WHERE scope NOT LIKE 'timer:%' AND state = 'reserved'"
            )
            rows = await cur.fetchall()
            for workflow, case_id, scope, run_id, output, input in rows:
                try:
                    with span("seal", workflow=workflow, case_id=case_id, scope=scope, reserved=True, recovered=True):
                        await self._settle(conn, workflow, case_id, scope, run_id, output, input)
                except Exception:  # one case must not stop the runtime starting
                    log.exception("could not recover the seal of %s/%s", workflow, case_id)
