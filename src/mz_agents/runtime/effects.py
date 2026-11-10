"""Admitting and executing effects.

The `eligible` subscription can be stale, so admission is reserve-then-recheck. Write the outbox `admitted`
row, owned by this runtime, which claims (action, key) so `eligible` stops offering it. Then, strictly later,
read `admissible` and `key_holders`, which under strict serializability see every invalidation and every
reservation committed before the reservation. The reservation stands only when the effect is still admissible
and no other effect, and no other runtime, reserves or holds its key. Otherwise write `released` and run
nothing, which ends this runtime's reservation. Of two runtimes that reserve one key, the later one to commit
sees the other's reservation, so at most one goes on, and both may release and retry. A reservation that
stands calls the action, writing `attempting` before every attempt and a final state after. The window
between the recheck and the `/act` call is the point of no return. An effect that compensates another
confirms in one transaction with the other's `compensated` row, which frees the other's key.
"""

from __future__ import annotations

import asyncio
import logging
import random
import time
from typing import Any

import httpx
import psycopg

from mz_agents.protocol import wire
from mz_agents.protocol import ActRequest, Ok
from mz_agents.protocol.canonical import PROTOCOL_VERSION
from mz_agents.protocol.models import Idempotent
from mz_agents.runtime.db import Pool
from mz_agents.runtime.endpoints import Registry

log = logging.getLogger("mz_agents.runtime")


class _NoLock:
    async def __aenter__(self) -> None: ...

    async def __aexit__(self, *exc: Any) -> None: ...


_NO_LOCK = _NoLock()


async def _outbox(conn: psycopg.AsyncConnection, eff: dict, state: str, owner: str, error: str | None = None,
                  result: Any = None) -> None:
    await conn.execute(
        "INSERT INTO outbox (workflow, effect_id, action, key, args, state, error, result, compensates, owner, at) "
        "VALUES (%s, %s, %s, %s, %s::jsonb, %s, %s, %s::jsonb, %s, %s, now())",
        [eff["workflow"], eff["effect_id"], eff["action"], eff["key"], wire.dumps(eff["args"]), state, error,
         None if result is None else wire.dumps(result), eff.get("compensates"), owner],
    )


async def _confirm(conn: psycopg.AsyncConnection, eff: dict, result: Any, owner: str) -> None:
    """Writes `confirmed` for `eff`, and, when it compensates an effect past the gate, that effect's
    `compensated` row with its recorded result, in one transaction. Both rows carry `owner`."""
    target = None
    if eff.get("compensates"):
        cur = await conn.execute(
            "SELECT workflow, effect_id, action, key, args::text, result::text FROM effect_state "
            "WHERE effect_id = %s AND state NOT IN ('released', 'compensated')", [eff["compensates"]])
        target = await cur.fetchone()
    async with conn.transaction():
        await _outbox(conn, eff, "confirmed", owner, result=result)
        if target is not None:
            workflow, effect_id, action, key, args, original = target
            await _outbox(conn, {"workflow": workflow, "effect_id": effect_id, "action": action, "key": key,
                                 "args": wire.loads(args)},
                          "compensated", owner, result=None if original is None else wire.loads(original))


# The longest a runtime waits, after releasing a reservation another runtime contended, before the key can be
# offered to it again. Random, so two runtimes that keep reserving one key at once stop colliding.
CONTENTION_JITTER = 0.2

_RECHECK_SQL = (
    "SELECT EXISTS (SELECT FROM admissible WHERE effect_id = %(eid)s), "
    "EXISTS (SELECT FROM key_holders WHERE action = %(action)s AND key = %(key)s "
    "AND (effect_id <> %(eid)s OR owner IS DISTINCT FROM %(owner)s))"
)

_ELIGIBLE_SQL = (
    "SELECT effect_id, action, key, args::text, workflow, compensates FROM eligible "
    "WHERE action = %s AND key = %s ORDER BY effect_id LIMIT 1"
)


def _effect(row: tuple) -> dict:
    effect_id, action, key, args_text, workflow, compensates = row
    return {"effect_id": effect_id, "action": action, "key": key, "args": wire.loads(args_text),
            "workflow": workflow, "compensates": compensates}


class Effects:
    """Admits, executes and recovers effects. `owner` names this runtime on every outbox row it writes."""

    def __init__(self, pool: Pool, registry: Registry, owner: str) -> None:
        self.pool = pool
        self.registry = registry
        self.owner = owner
        self._budget_locks: dict[str, asyncio.Lock] = {}

    async def handle(self, row: tuple) -> None:
        """Admits and executes the effect `eligible` now offers for the (action, key) of `row`, a row
        `(effect_id, action, key, args, workflow, compensates)` of `eligible`.

        The row is read again from `eligible` first, so a row that waited for a slot runs the version the
        gate offers now, or nothing. Returns once the effect is released or has reached a final outbox
        state. Raises when the action is not in the registry or the database fails. The outbox then shows
        how far it got, and recovery picks up an `admitted` or `attempting` effect."""
        _, action, key, *_ = row
        async with self.pool.connection() as conn:
            cur = await conn.execute(_ELIGIBLE_SQL, [action, key])
            fresh = await cur.fetchone()
            if fresh is None:
                return
            await self._admit(conn, _effect(fresh))

    async def _admit(self, conn: psycopg.AsyncConnection, eff: dict) -> None:
        """Reserves `eff`, rechecks it, and executes it or releases the reservation."""
        decl, _ = self.registry.action(eff["action"])
        # Admissions under one budget are serialized: concurrent rechecks would each
        # count the other's reservation, both release, and retry without end.
        lock = self._budget_locks.setdefault(eff["action"], asyncio.Lock()) if decl.budget else _NO_LOCK
        async with lock:
            await _outbox(conn, eff, "admitted", self.owner)  # Reserve: claims (action, key).
            admissible, contended = await self._recheck(conn, eff)
            if not admissible or contended:
                await _outbox(conn, eff, "released", self.owner)
                why = "another reservation or holder of its key" if admissible else "invalidated before admission"
                log.info("effect %s %s released: %s", eff["action"], eff["key"], why)
        if not admissible or contended:
            if contended:
                await asyncio.sleep(random.uniform(0, CONTENTION_JITTER))
            return
        log.info("effect %s %s admitted", eff["action"], eff["key"])
        await self.execute(conn, eff)

    async def _recheck(self, conn: psycopg.AsyncConnection, eff: dict) -> tuple[bool, bool]:
        """Whether `eff` is admissible, and whether anything other than this runtime's reservation of it
        reserves or holds its key. Read strictly after the reservation, so it sees every invalidation and
        reservation committed before it."""
        cur = await conn.execute(_RECHECK_SQL, {"eid": eff["effect_id"], "action": eff["action"],
                                                "key": eff["key"], "owner": self.owner})
        admissible, contended = await cur.fetchone()
        return admissible, contended

    async def execute(self, conn: psycopg.AsyncConnection, eff: dict) -> None:
        """Calls the action for an admitted effect until it reaches a final outbox state.

        `ok` becomes `confirmed`, recording the body's result, and marks the effect it compensates, if any,
        `compensated`. `retryable` is retried
        up to `retry.max_attempts`, then `failed`. `permanent` is `failed` at once. An endpoint refusal (4xx)
        records nothing past `attempting` and raises EndpointError: the body did not run, and a restart
        recovers the effect like any other `attempting` one.
        `unknown` and transport errors are retried only for an idempotent action, within `ttl_ms` of this
        call's first attempt and `max_attempts`, and are otherwise final `unknown`."""
        decl, client = self.registry.action(eff["action"])
        idempotent = isinstance(decl.idempotency, Idempotent)
        first = time.monotonic()
        attempt = 0
        while True:
            attempt += 1
            await _outbox(conn, eff, "attempting", self.owner)
            try:
                res = await client.act(ActRequest(protocol=PROTOCOL_VERSION, workflow=eff["workflow"],
                                                  action=eff["action"], effect_id=eff["effect_id"],
                                                  idempotency_key=eff["effect_id"], args=eff["args"],
                                                  attempt=attempt))
                if isinstance(res, Ok):
                    await _confirm(conn, eff, res.result, self.owner)
                    log.info("effect %s %s confirmed", eff["action"], eff["key"])
                    return
                cls, error = res.error_class, f"{res.error.type}: {res.error.message}"
            except httpx.HTTPError as e:
                cls, error = "unknown", f"{type(e).__name__}: {e}"  # Sent or not: we cannot tell.

            retry = attempt < decl.retry.max_attempts
            if cls == "unknown":
                within_ttl = idempotent and time.monotonic() - first < decl.idempotency.ttl_ms / 1000
                retry = retry and within_ttl
            elif cls == "permanent":
                retry = False
            if not retry:
                final = "unknown" if cls == "unknown" else "failed"
                await _outbox(conn, eff, final, self.owner, error)
                log.warning("effect %s %s %s: %s", eff["action"], eff["key"], final, error)
                return
            await asyncio.sleep(decl.retry.backoff_ms / 1000 * 2 ** (attempt - 1))

    async def recover(self) -> None:
        """Finishes effects a previous runtime left mid-flight. Call once at start, before admitting.

        Every `admitted` or `attempting` effect is adopted, whichever runtime wrote it: a starting runtime
        assumes the runtimes before it have stopped. An `admitted` reservation is released in its owner's
        name and the effect reserved and rechecked afresh. An `attempting` effect may have run: an idempotent
        one is retried with the same idempotency key, any other goes to `unknown` for an operator. A failure
        on one effect is logged and does not stop the others."""
        async with self.pool.connection() as conn:
            cur = await conn.execute(
                "SELECT effect_id, action, key, args::text, workflow, compensates, state, owner FROM effect_state "
                "WHERE state IN ('admitted', 'attempting')")
            rows = await cur.fetchall()
            for *row, state, owner in rows:
                eff = _effect(tuple(row))
                try:
                    await self._recover_one(conn, eff, state, owner)
                except Exception:  # noqa: BLE001 - one effect must not stop the runtime starting
                    log.exception("could not recover effect %s %s; stuck_effects will show it",
                                  eff["action"], eff["key"])

    async def _recover_one(self, conn: psycopg.AsyncConnection, eff: dict, state: str, owner: str | None) -> None:
        action, key = eff["action"], eff["key"]
        if state == "admitted":
            await _outbox(conn, eff, "released", owner)
            await self._admit(conn, eff)
            return
        decl, _ = self.registry.action(action)
        if isinstance(decl.idempotency, Idempotent):
            log.info("recovering %s %s: retrying with the same idempotency key", action, key)
            await self.execute(conn, eff)
        else:
            await _outbox(conn, eff, "unknown", self.owner, "runtime restarted mid-attempt")
            log.warning("effect %s %s unknown: runtime restarted mid-attempt", action, key)
