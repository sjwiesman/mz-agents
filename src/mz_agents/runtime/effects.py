"""Admitting and executing effects.

The `eligible` subscription can be stale, so admission is reserve-then-recheck. Write the outbox `admitted`
row, which claims (action, key) so `eligible` stops offering it. Then read `admissible`, which under strict
serializability sees every invalidation committed before the reservation. If the effect no longer holds,
write `released` and run nothing, which frees the key. Otherwise call the action, writing `attempting` before
every attempt and a final state after. The window between the recheck and the `/act` call is the point of no
return. An effect that compensates another confirms in one transaction with the other's `compensated` row,
which frees the other's key.

This assumes one runtime per engine schema. Concurrent admitters could both win a recheck.
"""

from __future__ import annotations

import asyncio
import logging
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


async def _outbox(conn: psycopg.AsyncConnection, eff: dict, state: str, error: str | None = None,
                  result: Any = None) -> None:
    await conn.execute(
        "INSERT INTO outbox (workflow, effect_id, action, key, args, state, error, result, compensates, at) "
        "VALUES (%s, %s, %s, %s, %s::jsonb, %s, %s, %s::jsonb, %s, now())",
        [eff["workflow"], eff["effect_id"], eff["action"], eff["key"], wire.dumps(eff["args"]), state, error,
         None if result is None else wire.dumps(result), eff.get("compensates")],
    )


async def _confirm(conn: psycopg.AsyncConnection, eff: dict, result: Any) -> None:
    """Writes `confirmed` for `eff`, and, when it compensates an effect past the gate, that effect's
    `compensated` row with its recorded result, in one transaction."""
    target = None
    if eff.get("compensates"):
        cur = await conn.execute(
            "SELECT workflow, effect_id, action, key, args::text, result::text FROM effect_state "
            "WHERE effect_id = %s AND state NOT IN ('released', 'compensated')", [eff["compensates"]])
        target = await cur.fetchone()
    async with conn.transaction():
        await _outbox(conn, eff, "confirmed", result=result)
        if target is not None:
            workflow, effect_id, action, key, args, original = target
            await _outbox(conn, {"workflow": workflow, "effect_id": effect_id, "action": action, "key": key,
                                 "args": wire.loads(args)},
                          "compensated", result=None if original is None else wire.loads(original))


class Effects:
    """Admits, executes and recovers effects."""

    def __init__(self, pool: Pool, registry: Registry) -> None:
        self.pool = pool
        self.registry = registry
        self._budget_locks: dict[str, asyncio.Lock] = {}

    async def handle(self, row: tuple) -> None:
        """Admits and executes one `eligible` row `(effect_id, action, key, args, workflow, compensates)`.

        Returns once the effect is released or has reached a final outbox state. Raises when the action is
        not in the registry or the database fails. The outbox then shows how far it got, and recover picks
        up an `admitted` or `attempting` effect on the next start."""
        effect_id, action, key, args_text, workflow, compensates = row
        eff = {"effect_id": effect_id, "action": action, "key": key, "args": wire.loads(args_text),
               "workflow": workflow, "compensates": compensates}
        decl, _ = self.registry.action(action)
        # Admissions under one budget are serialized: concurrent rechecks would each
        # count the other's reservation, both release, and retry without end.
        lock = self._budget_locks.setdefault(action, asyncio.Lock()) if decl.budget else _NO_LOCK
        async with self.pool.connection() as conn:
            async with lock:
                await _outbox(conn, eff, "admitted")  # Reserve: claims (action, key).
                if not await self._admissible(conn, effect_id):
                    await _outbox(conn, eff, "released")
                    log.info("effect %s %s released: invalidated before admission", action, key)
                    return
            log.info("effect %s %s admitted", action, key)
            await self.execute(conn, eff)

    async def _admissible(self, conn: psycopg.AsyncConnection, effect_id: str) -> bool:
        # Strictly after the reservation, so it sees every invalidation committed before it.
        cur = await conn.execute("SELECT 1 FROM admissible WHERE effect_id = %s", [effect_id])
        return await cur.fetchone() is not None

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
            await _outbox(conn, eff, "attempting")
            try:
                res = await client.act(ActRequest(protocol=PROTOCOL_VERSION, workflow=eff["workflow"],
                                                  action=eff["action"], effect_id=eff["effect_id"],
                                                  idempotency_key=eff["effect_id"], args=eff["args"],
                                                  attempt=attempt))
                if isinstance(res, Ok):
                    await _confirm(conn, eff, res.result)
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
                await _outbox(conn, eff, final, error)
                log.warning("effect %s %s %s: %s", eff["action"], eff["key"], final, error)
                return
            await asyncio.sleep(decl.retry.backoff_ms / 1000 * 2 ** (attempt - 1))

    async def recover(self) -> None:
        """Finishes effects a previous runtime left mid-flight. Call once at start, before admitting.

        An `admitted` reservation is rechecked and then executed or released. An `attempting` effect may have
        run: an idempotent one is retried with the same idempotency key, any other goes to `unknown` for an
        operator. A failure on one effect is logged and does not stop the others."""
        async with self.pool.connection() as conn:
            cur = await conn.execute(
                "SELECT effect_id, action, key, args::text, workflow, state, compensates FROM effect_state "
                "WHERE state IN ('admitted', 'attempting')")
            rows = await cur.fetchall()
            for effect_id, action, key, args_text, workflow, state, compensates in rows:
                eff: dict[str, Any] = {"effect_id": effect_id, "action": action, "key": key,
                                       "args": wire.loads(args_text), "workflow": workflow,
                                       "compensates": compensates}
                try:
                    await self._recover_one(conn, eff, state)
                except Exception:  # noqa: BLE001 - one effect must not stop the runtime starting
                    log.exception("could not recover effect %s %s; stuck_effects will show it", action, key)

    async def _recover_one(self, conn: psycopg.AsyncConnection, eff: dict, state: str) -> None:
        effect_id, action, key = eff["effect_id"], eff["action"], eff["key"]
        if state == "admitted":
            if await self._admissible(conn, effect_id):
                await self.execute(conn, eff)
            else:
                await _outbox(conn, eff, "released")
            return
        decl, _ = self.registry.action(action)
        if isinstance(decl.idempotency, Idempotent):
            log.info("recovering %s %s: retrying with the same idempotency key", action, key)
            await self.execute(conn, eff)
        else:
            await _outbox(conn, eff, "unknown", "runtime restarted mid-attempt")
            log.warning("effect %s %s unknown: runtime restarted mid-attempt", action, key)
