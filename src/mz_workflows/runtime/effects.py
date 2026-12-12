"""Admitting and executing effects.

The `eligible` subscription can be stale, so admission is reserve-then-recheck. Write the outbox `admitted`
row, owned by this runtime, which claims (action, key) so `eligible` stops offering it. Then, strictly later,
read `admissible` and `key_holders`, which under strict serializability see every invalidation and every
reservation committed before the reservation. The reservation stands only when the effect is still admissible
and no other effect, and no other runtime, reserves or holds its key. Otherwise write `released` and run
nothing, which ends this runtime's reservation. Of two runtimes that reserve one key, the later one to commit
sees the other's reservation, so at most one goes on, and both may release and retry. A reservation that
stands calls the action, writing `attempting` before every attempt and a final state after. The window
between the recheck and handing the act to a worker is the point of no return. An effect that compensates
another confirms in one transaction with the other's `compensated` row, which frees the other's key.

An act runs on a worker of the code version of the newest valid run that declared it, which the first
`attempting` row records. Admission takes a lease on such a worker before it reserves anything: with none
free the effect waits, holding no outbox row and no lock. An effect with no `attempting` row therefore
never becomes `unknown` for want of a worker.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import random
from collections.abc import AsyncGenerator
from dataclasses import dataclass, field
from typing import Any, LiteralString

import psycopg

from mz_workflows.protocol import Replaced, budget_part, wire
from mz_workflows.protocol.identity import commit_effect_id
from mz_workflows.protocol.models import BUDGET_EXCEEDED, ActionDecl
from mz_workflows.runtime.db import Pool, logical_now
from mz_workflows.runtime.dispatch import Dispatcher, Kind, Lease
from mz_workflows.runtime.execution import Attempt, Executions
from mz_workflows.runtime.registry import Registry
from mz_workflows.runtime.watch import Waiting
from mz_workflows.tracing import span

log = logging.getLogger("mz_workflows.runtime")


class KeyLocks:
    """One lock per business key (action, key) in this runtime. An undo's first `attempting` row, an update's
    first `attempting` row and a `commitments` row each read the others absent, so each is written under the
    lock of the key it takes back or commits."""

    def __init__(self) -> None:
        self._locks: dict[tuple[str, str], asyncio.Lock] = {}

    @contextlib.asynccontextmanager
    async def hold(self, *keys: tuple[str, str]) -> AsyncGenerator[None]:
        """Holds the locks of `keys`, taken in sorted order so two holders never wait on each other."""
        async with contextlib.AsyncExitStack() as stack:
            for k in sorted(set(keys)):
                await stack.enter_async_context(self._locks.setdefault(k, asyncio.Lock()))
            yield


COMMITMENT_SQL = (
    "INSERT INTO commitments (effect_id, obligation, issue, effect_issue, at) "
    "VALUES (%s, %s, %s, %s, %s::text::mz_timestamp)"
)


def commitment(
    effect_id: str, obligation: str | None, issue: int | None
) -> tuple[str, str | None, int | None, int | None]:
    """The `commitments` row of a commit intent: its effect, its obligation, the issue it is for the
    obligation, and the effect's own issue. A commit that converts a maintained effect, or declares one
    recorded under another ID, is issue 0 of its obligation unless the ID is the obligation's own."""
    if obligation is None:
        return effect_id, None, None, issue
    own = issue is not None and commit_effect_id(obligation, issue) == effect_id
    return effect_id, obligation, issue if own else 0, issue


@dataclass
class Admission:
    """What the recheck read at one timestamp, which the admission writes and never reads again."""

    admissible: bool
    others: set[tuple[str, str | None]]
    update: tuple[str, str] | None = None  # (replaced effect, update action), from `updates`
    ended: list[str] = field(default_factory=list)  # the ended effects of its (action, key), from `ended_now`
    commits: bool = False  # a valid intent declares it with mode commit
    # The `commitments` row of that commit: (effect, obligation, obligation issue, effect issue).
    commitment: tuple[str, str | None, int | None, int | None] | None = None

    @property
    def stands(self) -> bool:
        return self.admissible and not self.others


async def _outbox(
    conn: psycopg.AsyncConnection,
    eff: dict,
    state: str,
    owner: str | None,
    *,
    error: str | None = None,
    result: Any = None,
    at: int | None = None,
    replaces: str | None = None,
    ended: list[str] | None = None,
    code_version: str | None = None,
) -> int:
    """Writes one outbox row stamped `at`, by default the logical time now, and returns the stamp. Pass `at`
    inside a write transaction, which cannot read the time. `replaces` and `ended` go on the first
    `attempting` row of an admission only. `code_version`, on an `attempting` row, is the version whose
    workers the attempt is sent to."""
    if at is None:
        at = await logical_now(conn)
    await conn.execute(
        "INSERT INTO outbox (workflow, effect_id, action, key, args, state, error, result, compensates, owner, at, "
        "replaces, ended, code_version) "
        "VALUES (%s, %s, %s, %s, %s::jsonb, %s, %s, %s::jsonb, %s, %s, %s::text::mz_timestamp, %s, %s::jsonb, %s)",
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
            replaces,
            None if not ended else wire.dumps(ended),
            code_version,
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
_REFUSABLE_SQL = "SELECT budget FROM refusable WHERE effect_id = %s"
_HOLDERS_SQL = "SELECT effect_id, owner, state FROM key_holders WHERE action = %s AND key = %s"
_ELIGIBLE_SQL = (
    "SELECT effect_id, action, key, args::text, workflow, compensates, refuse, code_version FROM eligible "
    "WHERE action = %s AND key = %s"
)
_ATTEMPTS_SQL = "SELECT at::text, replaces, code_version FROM outbox WHERE effect_id = %s AND state = 'attempting'"
_UPDATES_SQL = "SELECT replaces, update FROM updates WHERE effect_id = %s ORDER BY replaces LIMIT 1"
_PRIOR_RESULT_SQL = "SELECT result::text FROM effect_state WHERE effect_id = %s AND state = 'confirmed'"
_ENDED_SQL = "SELECT effect_id FROM ended_now WHERE action = %s AND key = %s"
_COMMITS_SQL = (
    "SELECT val ->> 'obligation', (val ->> 'issue')::int FROM valid_intents "
    "WHERE kind = 'effect' AND ref = %s AND val ->> 'mode' = 'commit' ORDER BY 1 LIMIT 1"
)
_TARGET_KEY_SQL = "SELECT action, key FROM effect_state WHERE effect_id = %s"
_YIELDS_SQL = "SELECT holder FROM reissue_yields WHERE effect_id = %s"


_STATE_SQL = "SELECT state FROM effect_state WHERE effect_id = %s"
FINAL_STATES = ("confirmed", "failed", "unknown", "compensated")


async def _is_final(conn: psycopg.AsyncConnection, effect_id: str) -> bool:
    """Whether the effect's state is final, so no attempt of it may start again."""
    cur = await conn.execute(_STATE_SQL, [effect_id])
    row = await cur.fetchone()
    return row is not None and row[0] in FINAL_STATES


def _effect(row: tuple) -> dict:
    """An effect from a row `(effect_id, action, key, args, workflow, compensates[, refuse[, code_version]])`."""
    effect_id, action, key, args_text, workflow, compensates, *more = row
    return {
        "effect_id": effect_id,
        "action": action,
        "key": key,
        "args": wire.loads(args_text),
        "workflow": workflow,
        "compensates": compensates,
        "refuse": more[0] if more else None,
        "code_version": more[1] if len(more) > 1 else None,
    }


def _partitions(decl: ActionDecl, args: Any) -> list[tuple[str, str, str]]:
    """The budget partitions an effect of `decl` with JSON `args` spends in, as (action, budget, part), sorted
    so locks on them are always taken in one order. A budget whose `per` field the args lack is skipped: the
    effect's declaration failed verification, so no row of it reaches the gate."""
    parts = set()
    for b in decl.budgets:
        try:
            parts.add((decl.name, b.name, budget_part(b.per, args)))
        except (KeyError, TypeError):
            continue
    return sorted(parts)


class Effects:
    """Admits, executes and recovers effects. `owner` names this runtime on every outbox row it writes.
    Recovery and the sweep work on at most `concurrency` effects at once."""

    def __init__(
        self, pool: Pool, registry: Registry, dispatcher: Dispatcher, owner: str, *, concurrency: int = 32
    ) -> None:
        self.pool = pool
        self.concurrency = concurrency
        self.registry = registry
        self.dispatcher = dispatcher
        self.owner = owner
        self._budget_locks: dict[tuple[str, str, str], asyncio.Lock] = {}
        self.executions = Executions(dispatcher, self)
        self._contended: dict[tuple[str, str], int] = {}  # Consecutive contended reservations per key.
        self.keys = KeyLocks()

    def busy(self) -> bool:
        return self.executions.busy()

    async def close(self) -> None:
        await self.executions.close()

    async def handle(self, row: tuple, lease: Lease | None = None) -> None:
        """Admits and executes, or refuses, the effect `eligible` now offers for the (action, key) of `row`, a
        row `(effect_id, action, key, args, workflow, compensates, refuse, code_version)` of `eligible`.

        The row is read again from `eligible` first, so a row that waited for a slot runs the version the
        gate offers now, or nothing. Returns once the effect is refused or released, has reached a final
        outbox state, or its first attempt had no final answer: its later attempts go on in a task of
        this runtime. Raises Waiting, with nothing reserved, when no worker of the effect's code version has
        a free act credit, and raises when the action is not deployed or the database fails. The outbox
        then shows how far it got, and recovery picks up an `admitted` or `attempting` effect."""
        _, action, key, *_ = row
        async with self.pool.connection() as conn:
            cur = await conn.execute(_ELIGIBLE_SQL, [action, key])
            fresh = min(await cur.fetchall(), default=None)
        if fresh is None or fresh[0] in self.executions.live:
            return
        eff = _effect(fresh)
        if eff["refuse"] is not None:
            self.executions.live.add(fresh[0])
            try:
                await self._refuse(eff)
            finally:
                self.executions.live.discard(fresh[0])
            return
        _, pool = self.registry.action(eff["action"], eff["code_version"])
        if lease is not None and (lease.pool != pool or not lease.alive):
            lease.release()
            lease = None
        if lease is None:
            lease = self.dispatcher.try_lease(pool, Kind.ACT, target=action)
        if lease is None:
            raise Waiting(pool, Kind.ACT, target=action)
        self.executions.live.add(fresh[0])
        attempt = None
        try:
            first = await self._admit(eff, lease)
            if first is not None:
                attempt = await self._load(eff)
        finally:
            if attempt is None:
                self.executions.live.discard(fresh[0])
                lease.release()
        if attempt is not None:
            await self.executions.admit(attempt, lease)

    @contextlib.asynccontextmanager
    async def _budget_lock(self, decl: ActionDecl, eff: dict) -> AsyncGenerator[None]:
        """Holds the locks of every budget partition `eff` spends in, taken in one order. Admissions and
        refusals in one partition are serialized: concurrent rechecks would each count the other's
        reservation, both release, and retry without end."""
        async with contextlib.AsyncExitStack() as stack:
            for p in _partitions(decl, eff["args"]):
                await stack.enter_async_context(self._budget_locks.setdefault(p, asyncio.Lock()))
            yield

    async def _refuse(self, eff: dict) -> None:
        """Refuses `eff` for the budget `refusable` names: reserves its key, rechecks that the gate still
        refuses it and that nothing else reserves or holds its key, and records `failed` with the budget in
        the error. Nothing was sent, so `failed` is the truth. Otherwise releases the reservation."""
        decl, _ = self.registry.action(eff["action"])
        async with self.pool.connection() as conn, self._budget_lock(decl, eff):
            with span("refuse", action=eff["action"], key=eff["key"], effect_id=eff["effect_id"]):
                await _outbox(conn, eff, "admitted", self.owner)
                cur = await conn.execute(_REFUSABLE_SQL, [eff["effect_id"]])
                row = await cur.fetchone()
                adm = await self._recheck(conn, eff)
                if row is None or adm.others:
                    await _outbox(conn, eff, "released", self.owner)
                    return
                budget = row[0]
                await _outbox(conn, eff, "failed", self.owner, error=f"{BUDGET_EXCEEDED}{budget}")
        log.info("effect %s %s refused: over budget %s", eff["action"], eff["key"], budget)

    async def _admit(self, eff: dict, lease: Lease) -> int | None:
        """Reserves `eff`, rechecks it on the same connection, and writes its first `attempting` row or
        releases the reservation. Returns that row's stamp, or None when the reservation did not stand.
        From the reservation to the first `attempting` row it holds the lock of its key and, for an undo, of
        its target's key. When a valid run declares it with mode commit it is recorded in `commitments`
        before the first `attempting` row. Just before that row, a `lease` whose connection closed releases
        the reservation and raises Waiting: nothing was sent, and the effect waits for a worker again."""
        keys = [(eff["action"], eff["key"])]
        if eff.get("compensates"):
            async with self.pool.connection() as conn:
                cur = await conn.execute(_TARGET_KEY_SQL, [eff["compensates"]])
                target = await cur.fetchone()
            if target is not None:
                keys.append(tuple(target))
        backoff = 0.0
        async with self.keys.hold(*keys), self.pool.connection() as conn:
            adm = await self._reserve(conn, eff)
            k = (eff["action"], eff["key"])
            rivals = [owner or "" for state, owner in adm.others if state == "admitted"]
            if rivals:
                n = self._contended[k] = self._contended.get(k, 0) + 1
                if self.owner > min(rivals):
                    backoff = min(CONTENTION_BACKOFF * 2 ** (n - 1), CONTENTION_CAP)
            else:
                self._contended.pop(k, None)
            if adm.stands and not lease.alive:
                await _outbox(conn, eff, "released", self.owner)
                raise Waiting(lease.pool, Kind.ACT, target=eff["action"])
            if adm.stands:
                log.info("effect %s %s admitted", eff["action"], eff["key"])
                if adm.commits:
                    at = await logical_now(conn)
                    await conn.execute(
                        COMMITMENT_SQL, [*(adm.commitment or (eff["effect_id"], None, None, None)), str(at)]
                    )
                if adm.update is not None:
                    eff["replaces"] = adm.update[0]
                return await _outbox(
                    conn,
                    eff,
                    "attempting",
                    self.owner,
                    replaces=eff.get("replaces"),
                    ended=adm.ended,
                    code_version=lease.pool,
                )
        if backoff:
            await asyncio.sleep(random.uniform(0, backoff))
        return None

    async def _reserve(self, conn: psycopg.AsyncConnection, eff: dict) -> Admission:
        """Writes the `admitted` reservation of `eff` and rechecks it, releasing it when it does not stand.
        Returns the recheck."""
        decl, _ = self.registry.action(eff["action"])
        async with self._budget_lock(decl, eff):
            with span("admit", action=eff["action"], key=eff["key"], effect_id=eff["effect_id"]) as s:
                await _outbox(conn, eff, "admitted", self.owner)  # Reserve: claims (action, key).
                adm = await self._recheck(conn, eff)
                s.set_attribute("mz_workflows.admitted", adm.stands)
                if not adm.stands:
                    await _outbox(conn, eff, "released", self.owner)
                    why = "another reservation or holder of its key" if adm.admissible else "invalidated"
                    log.info("effect %s %s released: %s", eff["action"], eff["key"], why)
        return adm

    async def _recheck(self, conn: psycopg.AsyncConnection, eff: dict) -> Admission:
        """Whether `eff` is admissible, the (state, owner) of everything other than this runtime's reservation
        of it, and other than an `unknown` effect that yields its key to it as its reissue, that reserves or
        holds its key, the effect it updates, the ended effects of its key, and whether
        a valid run commits it. Read in one transaction strictly after the reservation, so at one timestamp
        that sees every invalidation and reservation committed before it."""
        async with conn.transaction():
            cur = await conn.execute(_ADMISSIBLE_SQL, [eff["effect_id"]])
            admissible = await cur.fetchone() is not None
            cur = await conn.execute(_HOLDERS_SQL, [eff["action"], eff["key"]])
            holders = await cur.fetchall()
            cur = await conn.execute(_UPDATES_SQL, [eff["effect_id"]])
            update = await cur.fetchone()
            cur = await conn.execute(_ENDED_SQL, [eff["action"], eff["key"]])
            ended = sorted(e for (e,) in await cur.fetchall() if e != eff["effect_id"])
            cur = await conn.execute(_COMMITS_SQL, [eff["effect_id"]])
            commit = await cur.fetchone()
            cur = await conn.execute(_YIELDS_SQL, [eff["effect_id"]])
            yielding = {h for (h,) in await cur.fetchall()}
        mine = (eff["effect_id"], self.owner)
        others = {
            (state, owner)
            for effect_id, owner, state in holders
            if (effect_id, owner) != mine and effect_id not in yielding
        }
        return Admission(
            admissible,
            others,
            None if update is None else tuple(update),
            ended,
            commit is not None,
            None if commit is None else commitment(eff["effect_id"], commit[0], commit[1]),
        )

    async def attempting_at(self, eff: dict) -> int | None:
        async with self.pool.connection() as conn:
            cur = await conn.execute(
                "SELECT mz_now()::text::bigint FROM effect_state WHERE effect_id = %s AND state = 'attempting'",
                [eff["effect_id"]],
            )
            row = await cur.fetchone()
            return int(row[0]) if row else None

    async def record(self, eff: dict, state: str, *, result: Any = None, error: str | None = None) -> None:
        async with self.pool.connection() as conn:
            if state == "confirmed":
                await _confirm(conn, eff, result, self.owner)
            else:
                version = eff["code_version"] if state == "attempting" else None
                await _outbox(conn, eff, state, self.owner, error=error, code_version=version)

    async def _load(self, eff: dict) -> Attempt | None:
        """Reconstruct the same request for admission, recovery and the sweep."""
        async with self.pool.connection() as conn:
            if await _is_final(conn, eff["effect_id"]):
                return None
            cur = await conn.execute(_ATTEMPTS_SQL, [eff["effect_id"]])
            rows = sorted(await cur.fetchall(), key=lambda r: int(r[0]))
            if not rows:
                return None
            stamp, replaces, _ = rows[0]
            version = next((v for _, _, v in rows if v is not None), eff.get("code_version"))
            decl, pool = self.registry.action(eff["action"], version)
            eff = {**eff, "code_version": pool}
            replaced = None
            if replaces is not None:
                if decl.update is None:
                    raise LookupError(f"missing update action for {decl.name} at {pool}")
                cur = await conn.execute(_PRIOR_RESULT_SQL, [replaces])
                prior = await cur.fetchone()
                result = None if prior is None or prior[0] is None else wire.loads(prior[0])
                replaced = Replaced(action=decl.name, effect_id=replaces, result=result)
                eff.update(replaces=replaces, via=decl.update)
            return Attempt(eff, decl, int(stamp), len(rows), replaced)

    async def recover(self) -> None:
        """Finishes effects a previous runtime left mid-flight. Call once at start; it may run beside
        admission, as the sweep does.

        Every `admitted` or `attempting` effect is adopted, whichever runtime wrote it: a starting runtime
        assumes the runtimes before it have stopped. A failure on one effect is logged and does not stop the
        others."""
        await self._adopt(
            "SELECT effect_id, action, key, args::text, workflow, compensates, state, owner "
            "FROM effect_state WHERE state IN ('admitted', 'attempting')"
        )

    async def sweep(self) -> None:
        """Adopts the effects in `resumable_effects` that no task of this runtime is working on, as `recover`
        does. Call it periodically: it finishes an effect whose task failed after reserving or attempting,
        and one whose runtime stopped, without waiting for a restart. It never adopts an `unknown` effect:
        only an operator's decision moves one."""
        await self._adopt(
            "SELECT effect_id, action, key, args::text, workflow, compensates, state, owner FROM resumable_effects"
        )

    async def _adopt(self, query: LiteralString) -> None:
        """Recovers the effects `query` returns, at most `concurrency` at once. An effect that waits for a
        worker does so outside that limit, so effects no worker serves do not hold back the others."""
        async with self.pool.connection() as conn:
            cur = await conn.execute(query)
            rows = await cur.fetchall()
        gate = asyncio.Semaphore(self.concurrency)

        async def one(eff: dict, state: str, owner: str | None) -> None:
            try:
                async with gate:
                    attempt = await self._recover_one(eff, state, owner)
                if attempt is not None:
                    await self.executions.run(attempt)
            except Exception:  # one effect must not stop the others
                log.exception(
                    "could not recover effect %s %s; resumable_effects will show it", eff["action"], eff["key"]
                )
            finally:
                self.executions.live.discard(eff["effect_id"])

        adopted = []
        for *row, state, owner in rows:
            eff = _effect(tuple(row))
            if eff["effect_id"] in self.executions.live:
                continue
            self.executions.live.add(eff["effect_id"])
            adopted.append(one(eff, state, owner))
        await asyncio.gather(*adopted)

    async def _recover_one(self, eff: dict, state: str, owner: str | None) -> Attempt | None:
        """Release an abandoned reservation or resume the recorded attempt as uncertain."""
        if state == "admitted":
            async with self.pool.connection() as conn:
                if not await _is_final(conn, eff["effect_id"]):
                    await _outbox(conn, eff, "released", owner)
            return None
        return await self._load(eff)
