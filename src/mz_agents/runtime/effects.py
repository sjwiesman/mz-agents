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
from typing import Any

import httpx
import psycopg

from mz_agents.protocol import ActRequest, Ok, wire
from mz_agents.protocol.canonical import PROTOCOL_VERSION
from mz_agents.protocol.models import Idempotent
from mz_agents.runtime.db import Pool, logical_now
from mz_agents.runtime.endpoints import Registry
from mz_agents.runtime.tracing import span

log = logging.getLogger("mz_agents.runtime")


class _NoLock:
    async def __aenter__(self) -> None: ...

    async def __aexit__(self, *exc: Any) -> None: ...


_NO_LOCK = _NoLock()


async def _outbox(
    conn: psycopg.AsyncConnection,
    eff: dict,
    state: str,
    owner: str | None,
    *,
    error: str | None = None,
    result: Any = None,
    at: int | None = None,
) -> int:
    """Writes one outbox row stamped `at`, by default the logical time now, and returns the stamp. Pass `at`
    inside a write transaction, which cannot read the time."""
    if at is None:
        at = await logical_now(conn)
    await conn.execute(
        "INSERT INTO outbox (workflow, effect_id, action, key, args, state, error, result, compensates, owner, at) "
        "VALUES (%s, %s, %s, %s, %s::jsonb, %s, %s, %s::jsonb, %s, %s, %s::text::mz_timestamp)",
        [
            eff["workflow"],
            eff["effect_id"],
            eff["action"],
            eff["key"],
            wire.dumps(eff["args"]),
            state,
            error,
            None if result is None else wire.dumps(result),
            eff.get("compensates"),
            owner,
            str(at),
        ],
    )
    return at


async def _confirm(conn: psycopg.AsyncConnection, eff: dict, result: Any, owner: str) -> None:
    """Writes `confirmed` for `eff`, and, when it compensates an effect past the gate or updates one
    (`replaces`), that effect's `compensated` row with its recorded result, in one transaction. Both rows
    carry `owner`. An updated effect's row names `update:<action>` as its workflow, which marks it as
    replaced by the engine, so a run that declares its args again does it again."""
    target = None
    if eff.get("compensates") or eff.get("replaces"):
        cur = await conn.execute(
            "SELECT workflow, effect_id, action, key, args::text, result::text FROM effect_state "
            "WHERE effect_id = %s AND state NOT IN ('released', 'compensated')",
            [eff.get("compensates") or eff["replaces"]],
        )
        target = await cur.fetchone()
        if target is not None and eff.get("replaces"):
            target = (f"update:{eff['action']}", *target[1:])
    at = await logical_now(conn)
    async with conn.transaction():
        await _outbox(conn, eff, "confirmed", owner, result=result, at=at)
        if target is not None:
            workflow, effect_id, action, key, args, original = target
            await _outbox(
                conn,
                {"workflow": workflow, "effect_id": effect_id, "action": action, "key": key, "args": wire.loads(args)},
                "compensated",
                owner,
                result=None if original is None else wire.loads(original),
                at=at,
            )


# After releasing a reservation that another runtime's reservation contended, a runtime waits before its key
# can be offered to it again. The runtime with the smallest owner among the contenders retries at once. The
# others wait a random time up to CONTENTION_BACKOFF seconds, doubling with each consecutive contention on the
# key, capped at CONTENTION_CAP. So two runtimes that reserve one key at once soon stop colliding.
CONTENTION_BACKOFF = 0.5
CONTENTION_CAP = 8.0

# Each query is a lookup in one index, which Materialize answers without building a dataflow.
_ADMISSIBLE_SQL = "SELECT 1 FROM admissible WHERE effect_id = %s"
_HOLDERS_SQL = "SELECT effect_id, owner, state FROM key_holders WHERE action = %s AND key = %s"
_ELIGIBLE_SQL = (
    "SELECT effect_id, action, key, args::text, workflow, compensates FROM eligible WHERE action = %s AND key = %s"
)
_ATTEMPTS_SQL = "SELECT at::text FROM outbox WHERE effect_id = %s AND state = 'attempting'"
_UPDATES_SQL = "SELECT replaces, update FROM updates WHERE effect_id = %s ORDER BY replaces LIMIT 1"


def _effect(row: tuple) -> dict:
    effect_id, action, key, args_text, workflow, compensates = row
    return {
        "effect_id": effect_id,
        "action": action,
        "key": key,
        "args": wire.loads(args_text),
        "workflow": workflow,
        "compensates": compensates,
    }


class Effects:
    """Admits, executes and recovers effects. `owner` names this runtime on every outbox row it writes.
    Recovery and the sweep work on at most `concurrency` effects at once."""

    def __init__(self, pool: Pool, registry: Registry, owner: str, *, concurrency: int = 32) -> None:
        self.pool = pool
        self.concurrency = concurrency
        self.registry = registry
        self.owner = owner
        self._budget_locks: dict[str, asyncio.Lock] = {}
        self._live: set[str] = set()  # Effects a task of this runtime is admitting or executing.
        self._contended: dict[tuple[str, str], int] = {}  # Consecutive contended reservations per key.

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
            fresh = min(await cur.fetchall(), default=None)
        if fresh is None or fresh[0] in self._live:
            return
        self._live.add(fresh[0])
        try:
            await self._admit(_effect(fresh))
        finally:
            self._live.discard(fresh[0])

    async def _admit(self, eff: dict) -> None:
        """Reserves `eff`, rechecks it on the same connection, and executes it or releases the reservation."""
        async with self.pool.connection() as conn:
            admissible, others = await self._reserve(conn, eff)
        k = (eff["action"], eff["key"])
        rivals = [owner or "" for state, owner in others if state == "admitted"]
        if rivals:
            n = self._contended[k] = self._contended.get(k, 0) + 1
            if self.owner > min(rivals):
                await asyncio.sleep(random.uniform(0, min(CONTENTION_BACKOFF * 2 ** (n - 1), CONTENTION_CAP)))
            return
        self._contended.pop(k, None)
        if not admissible or others:
            return
        log.info("effect %s %s admitted", eff["action"], eff["key"])
        await self.execute(eff)

    async def _reserve(self, conn: psycopg.AsyncConnection, eff: dict) -> tuple[bool, set[tuple[str, str | None]]]:
        """Writes the `admitted` reservation of `eff` and rechecks it, releasing it when it does not stand.
        Returns the recheck."""
        decl, _ = self.registry.action(eff["action"])
        # Admissions under one budget are serialized: concurrent rechecks would each
        # count the other's reservation, both release, and retry without end.
        lock = self._budget_locks.setdefault(eff["action"], asyncio.Lock()) if decl.budget else _NO_LOCK
        async with lock:
            with span("admit", action=eff["action"], key=eff["key"], effect_id=eff["effect_id"]) as s:
                await _outbox(conn, eff, "admitted", self.owner)  # Reserve: claims (action, key).
                admissible, others = await self._recheck(conn, eff)
                s.set_attribute("mz_agents.admitted", admissible and not others)
                if not admissible or others:
                    await _outbox(conn, eff, "released", self.owner)
                    why = "another reservation or holder of its key" if admissible else "invalidated before admission"
                    log.info("effect %s %s released: %s", eff["action"], eff["key"], why)
        return admissible, others

    async def _recheck(self, conn: psycopg.AsyncConnection, eff: dict) -> tuple[bool, set[tuple[str, str | None]]]:
        """Whether `eff` is admissible, and the (state, owner) of everything other than this runtime's
        reservation of it that reserves or holds its key. Read strictly after the reservation, so it sees every
        invalidation and reservation committed before it."""
        cur = await conn.execute(_ADMISSIBLE_SQL, [eff["effect_id"]])
        admissible = await cur.fetchone() is not None
        cur = await conn.execute(_HOLDERS_SQL, [eff["action"], eff["key"]])
        others = {
            (state, owner)
            for effect_id, owner, state in await cur.fetchall()
            if (effect_id, owner) != (eff["effect_id"], self.owner)
        }
        return admissible, others

    async def execute(self, eff: dict) -> None:
        """Calls the action for an admitted effect until it reaches a final outbox state.

        `ok` becomes `confirmed`, recording the body's result, and marks the effect it compensates, if any,
        `compensated`. `retryable` is retried, `permanent` is not. An outcome that is `unknown`, a transport
        error, or an `attempting` row already in the outbox, means the body may have run: from then on the
        effect is sent again only when the action is idempotent and the logical time is within `ttl_ms` of
        the effect's first `attempting` row. Attempts count every `attempting` row of the effect, so neither
        the window nor `retry.max_attempts` restarts when another runtime or a restart resumes the effect.
        The final state is `unknown` once the body may have run, else `failed`. An endpoint refusal (4xx)
        records nothing past `attempting` and raises EndpointError: the body did not run, and recovery
        resumes the effect like any other `attempting` one. Each outbox write takes a connection of its own,
        so none is held while the action runs; `attempting` is committed before the request is sent.

        An effect that replaces a confirmed effect of its action under its key (`updates`) calls the
        action's update with its args instead, and its confirmation compensates the replaced one."""
        decl, client = self.registry.action(eff["action"])
        idempotent = isinstance(decl.idempotency, Idempotent)
        async with self.pool.connection() as conn:
            cur = await conn.execute(_ATTEMPTS_SQL, [eff["effect_id"]])
            made = [int(at) for (at,) in await cur.fetchall()]
            cur = await conn.execute(_UPDATES_SQL, [eff["effect_id"]])
            update = await cur.fetchone()
        called = eff["action"]
        if update is not None:
            eff = {**eff, "replaces": update[0]}
            called = update[1]
            _, client = self.registry.action(called)
        first, attempt = min(made, default=None), len(made)
        uncertain = attempt > 0
        last, error = ("unknown", "runtime restarted mid-attempt") if attempt else (None, None)
        while True:
            if last is not None:
                retry = last != "permanent" and attempt < decl.retry.max_attempts
                if retry and uncertain:
                    async with self.pool.connection() as conn:
                        retry = idempotent and await logical_now(conn) - first < decl.idempotency.ttl_ms
                if not retry:
                    final = "unknown" if uncertain else "failed"
                    async with self.pool.connection() as conn:
                        await _outbox(conn, eff, final, self.owner, error=error)
                    log.warning("effect %s %s %s: %s", eff["action"], eff["key"], final, error)
                    return
            attempt += 1
            async with self.pool.connection() as conn:
                at = await _outbox(conn, eff, "attempting", self.owner)
            first = at if first is None else first
            with span("act", action=eff["action"], key=eff["key"], effect_id=eff["effect_id"], attempt=attempt) as s:
                try:
                    res = await client.act(
                        ActRequest(
                            protocol=PROTOCOL_VERSION,
                            workflow=eff["workflow"],
                            action=called,
                            effect_id=eff["effect_id"],
                            idempotency_key=eff["effect_id"],
                            args=eff["args"],
                            attempt=attempt,
                        )
                    )
                    if isinstance(res, Ok):
                        s.set_attribute("mz_agents.outcome", "ok")
                        async with self.pool.connection() as conn:
                            await _confirm(conn, eff, res.result, self.owner)
                        log.info("effect %s %s confirmed", eff["action"], eff["key"])
                        return
                    last, error = res.error_class, f"{res.error.type}: {res.error.message}"
                except httpx.HTTPError as e:
                    last, error = "unknown", f"{type(e).__name__}: {e}"  # Sent or not: we cannot tell.
                s.set_attribute("mz_agents.outcome", last)
            uncertain = uncertain or last == "unknown"
            if last != "permanent" and attempt < decl.retry.max_attempts:
                await asyncio.sleep(decl.retry.backoff_ms / 1000 * 2 ** (attempt - 1))

    async def recover(self) -> None:
        """Finishes effects a previous runtime left mid-flight. Call once at start, before admitting.

        Every `admitted` or `attempting` effect is adopted, whichever runtime wrote it: a starting runtime
        assumes the runtimes before it have stopped. A failure on one effect is logged and does not stop the
        others."""
        await self._adopt(
            "SELECT effect_id, action, key, args::text, workflow, compensates, state, owner "
            "FROM effect_state WHERE state IN ('admitted', 'attempting')"
        )

    async def sweep(self) -> None:
        """Adopts the effects in `stuck_effects` that no task of this runtime is working on, as `recover`
        does. Call it periodically: it finishes an effect whose task failed after reserving or attempting,
        and one whose runtime stopped, without waiting for a restart."""
        await self._adopt(
            "SELECT effect_id, action, key, args::text, workflow, compensates, state, owner FROM stuck_effects"
        )

    async def _adopt(self, query: str) -> None:
        """Recovers the effects `query` returns, at most `concurrency` at once."""
        async with self.pool.connection() as conn:
            cur = await conn.execute(query)
            rows = await cur.fetchall()
        gate = asyncio.Semaphore(self.concurrency)

        async def one(eff: dict, state: str, owner: str | None) -> None:
            async with gate:
                try:
                    await self._recover_one(eff, state, owner)
                except Exception:  # one effect must not stop the others
                    log.exception(
                        "could not recover effect %s %s; stuck_effects will show it", eff["action"], eff["key"]
                    )
                finally:
                    self._live.discard(eff["effect_id"])

        adopted = []
        for *row, state, owner in rows:
            eff = _effect(tuple(row))
            if eff["effect_id"] in self._live:
                continue
            self._live.add(eff["effect_id"])
            adopted.append(one(eff, state, owner))
        await asyncio.gather(*adopted)

    async def _recover_one(self, eff: dict, state: str, owner: str | None) -> None:
        """An `admitted` reservation is released in its owner's name and the effect reserved and rechecked
        afresh. An `attempting` effect may have run: an idempotent one is resumed with the same idempotency
        key, within its window, and any other goes to `unknown` for an operator."""
        action, key = eff["action"], eff["key"]
        if state == "admitted":
            async with self.pool.connection() as conn:
                await _outbox(conn, eff, "released", owner)
            await self._admit(eff)
            return
        decl, _ = self.registry.action(action)
        if isinstance(decl.idempotency, Idempotent):
            log.info("recovering %s %s: retrying with the same idempotency key", action, key)
            await self.execute(eff)
        else:
            async with self.pool.connection() as conn:
                await _outbox(conn, eff, "unknown", self.owner, error="runtime restarted mid-attempt")
            log.warning("effect %s %s unknown: runtime restarted mid-attempt", action, key)
