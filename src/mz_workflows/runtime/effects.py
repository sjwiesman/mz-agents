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
from google.protobuf.message import Message

from mz_workflows.protocol import ActRequest, Ok, Replaced, budget_part, wire
from mz_workflows.protocol.identity import commit_effect_id
from mz_workflows.protocol.models import BUDGET_EXCEEDED, ActionDecl, Idempotent
from mz_workflows.protocol.v2.codec import act_message, act_response
from mz_workflows.runtime.db import Pool, logical_now
from mz_workflows.runtime.dispatch import Dispatcher, Kind, Lease, Lost, NotSent, Refused, Throttled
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

# After a lost response an effect is sent again no sooner than LOST_BACKOFF seconds (or its Retry backoff, if
# longer), doubling with each lost response in a row up to LOST_BACKOFF_CAP, so a worker that fails is not
# called in a tight loop for the whole idempotency window.
LOST_BACKOFF = 0.5
LOST_BACKOFF_CAP = 30.0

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
_UPDATE_ACTION_SQL = "SELECT update FROM update_actions WHERE action = %s"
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
        self._live: set[str] = set()  # Effects a task of this runtime is admitting or executing.
        self._blocked: dict[str, str] = {}  # Effects waiting for a lease, with the pool they wait on.
        self._tasks: set[asyncio.Task] = set()  # Executions that outlive the handler that started them.
        self._contended: dict[tuple[str, str], int] = {}  # Consecutive contended reservations per key.
        self.keys = KeyLocks()

    def busy(self) -> bool:
        """Whether an effect is being admitted, executed or recovered that is not waiting for a worker of
        a pool none is connected to."""
        return any(e not in self._blocked or self.dispatcher.connected(self._blocked[e]) for e in self._live)

    async def close(self) -> None:
        """Cancels the executions still running. Their effects stay as the outbox shows them."""
        running = list(self._tasks)
        for t in running:
            t.cancel()
        await asyncio.gather(*running, return_exceptions=True)

    async def handle(self, row: tuple) -> None:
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
        if fresh is None or fresh[0] in self._live:
            return
        eff = _effect(fresh)
        if eff["refuse"] is not None:
            self._live.add(fresh[0])
            try:
                await self._refuse(eff)
            finally:
                self._live.discard(fresh[0])
            return
        _, pool = self.registry.action(eff["action"], eff["code_version"])
        lease = self.dispatcher.try_lease(pool, Kind.ACT, target=eff["action"])
        if lease is None:
            raise Waiting(pool, self.dispatcher.waits_for(Kind.ACT, eff["action"]))
        self._live.add(fresh[0])
        try:
            first = await self._admit(eff, lease)
        except BaseException:
            self._live.discard(fresh[0])
            lease.release()
            raise
        if first is None:
            self._live.discard(fresh[0])
            lease.release()
            return
        await self._run(eff, first=first, lease=lease)

    async def _run(self, eff: dict, *, first: int | None = None, lease: Lease | None = None) -> None:
        """Executes `eff`, which is in `_live`, in a task of its own, and returns when the task ends or its
        first attempt had no final answer, whichever is first. The task takes the effect out of `_live`
        when it ends. An error the task raises after this returned is logged; `resumable_effects` then
        shows the effect."""
        retrying = asyncio.Event()
        task = asyncio.create_task(self.execute(eff, first=first, lease=lease, retrying=retrying), name="act")
        self._tasks.add(task)
        returned = False

        def done(t: asyncio.Task) -> None:
            self._tasks.discard(t)
            self._live.discard(eff["effect_id"])
            if returned and not t.cancelled() and (exc := t.exception()) is not None:
                log.error("effect %s %s stopped: %r; resumable_effects will show it", eff["action"], eff["key"], exc)

        task.add_done_callback(done)
        waiter = asyncio.create_task(retrying.wait())
        try:
            await asyncio.wait({task, waiter}, return_when=asyncio.FIRST_COMPLETED)
        finally:
            waiter.cancel()
        if task.done():
            task.result()
        returned = True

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
                raise Waiting(lease.pool, self.dispatcher.waits_for(Kind.ACT, eff["action"]))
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

    async def _lease(self, eff: dict, pool: str, timeout: float | None) -> Lease | None:
        """An act lease in `pool`, waited for at most `timeout` seconds, for ever when None."""
        lease = self.dispatcher.try_lease(pool, Kind.ACT, target=eff["action"])
        if lease is not None:
            return lease
        self._blocked[eff["effect_id"]] = pool
        try:
            return await self.dispatcher.lease(pool, Kind.ACT, timeout=timeout, target=eff["action"])
        finally:
            self._blocked.pop(eff["effect_id"], None)

    async def _late(self, eff: dict, answer: Message) -> None:
        """Records the `ok` of an attempt that answered after its deadline, when the effect is still
        `attempting`. Any other late answer is ignored."""
        res = act_response(answer)  # ty: ignore[invalid-argument-type]
        if not isinstance(res, Ok):
            return
        async with self.pool.connection() as conn:
            cur = await conn.execute(_STATE_SQL, [eff["effect_id"]])
            row = await cur.fetchone()
            if row is None or row[0] != "attempting":
                return
            await _confirm(conn, eff, res.result, self.owner)
        log.info("effect %s %s confirmed by a late answer", eff["action"], eff["key"])

    def _late_answer(self, eff: dict, answer: Message) -> None:
        task = asyncio.create_task(self._late(eff, answer), name="late-act")
        self._tasks.add(task)

        def done(t: asyncio.Task) -> None:
            self._tasks.discard(t)
            if not t.cancelled() and t.exception() is not None:
                log.error("effect %s %s: recording a late answer failed: %r", eff["action"], eff["key"], t.exception())

        task.add_done_callback(done)

    async def execute(
        self,
        eff: dict,
        *,
        first: int | None = None,
        lease: Lease | None = None,
        retrying: asyncio.Event | None = None,
    ) -> None:
        """Calls the action for an admitted effect until it reaches a final outbox state.

        `ok` becomes `confirmed`, recording the body's result, and marks the effect it compensates, if any,
        `compensated`. `retryable` is retried, `permanent` is not. An outcome that is `unknown`, a lost
        response, or an `attempting` row already in the outbox, means the body may have run: from then on
        the effect is sent again only when the action is idempotent and the logical time is within `ttl_ms`
        of the effect's first `attempting` row. An answer (`retryable` or `unknown`) is sent again only
        while the effect has fewer `attempting` rows than `retry.max_attempts`. A lost response (an act
        handed to a worker whose answer never came: its connection closed, it passed its deadline, the
        worker failed it, or a restart left its `attempting` row) is no answer, so it does not read
        `retry.max_attempts`: only the window bounds sending it again, at least LOST_BACKOFF seconds apart.
        Attempts count every `attempting` row of the effect, so neither the window nor `retry.max_attempts`
        restarts when another runtime or a restart resumes the effect. The final state is `unknown` once
        the body may have run, else `failed`.

        Every attempt is sent on a lease of a worker of the effect's code version. An attempt whose lease's
        connection closed before the act was handed to it was not sent: the same attempt, with no new
        `attempting` row, goes out on another lease. While the body may have run, a lease is waited for
        only until the window closes, and then the effect ends `unknown`. Otherwise it is waited for with
        no deadline. An `ok` that arrives after its attempt was given up as lost confirms the effect if it
        is still `attempting`.

        A worker's refusal of the item records nothing past `attempting` and raises Refused: the body did
        not run, and recovery resumes the effect like any other `attempting` one. An act too large for one
        message is never sent, and counts as a `permanent` answer. Each outbox write takes a connection of
        its own, so none is held while the action runs; `attempting` is committed before the act is sent.

        An effect whose admission replaced another (`replaces` on its first `attempting` row) calls the
        action's update with its args and the replaced effect's confirmed result instead, and its
        confirmation compensates the replaced one. `first` is the stamp of the first `attempting` row when
        the admission just wrote it, and that attempt is the one this call makes first, on `lease`.
        `retrying` is set when the first attempt this call makes ended without a final state."""
        try:
            await self._execute(eff, first, lease, retrying)
        finally:
            if retrying is not None:
                retrying.set()

    async def _execute(self, eff: dict, first: int | None, lease: Lease | None, retrying: asyncio.Event | None) -> None:
        try:
            async with self.pool.connection() as conn:
                if await _is_final(conn, eff["effect_id"]):
                    return  # Nothing moves a final effect but an operator's decision, and that declares another.
                cur = await conn.execute(_ATTEMPTS_SQL, [eff["effect_id"]])
                rows = sorted((int(at), replaces, version) for at, replaces, version in await cur.fetchall())
                update = prior = None
                replaces = rows[0][1] if rows else None
                if replaces is not None:
                    cur = await conn.execute(_UPDATE_ACTION_SQL, [eff["action"]])
                    update = await cur.fetchone()
                    cur = await conn.execute(_PRIOR_RESULT_SQL, [replaces])
                    prior = await cur.fetchone()
            recorded = next((v for _, _, v in rows if v is not None), eff.get("code_version"))
            decl, pool = self.registry.action(eff["action"], recorded)
        except BaseException:
            if lease is not None:
                lease.release()
            raise
        idempotent = isinstance(decl.idempotency, Idempotent)
        called = eff["action"]
        replaced = None
        if replaces is not None and update is not None:
            eff = {**eff, "replaces": replaces}
            called = update[0]
            _, pool = self.registry.action(called, recorded)
            result = None if prior is None or prior[0] is None else wire.loads(prior[0])
            replaced = Replaced(action=eff["action"], effect_id=replaces, result=result)
        fresh = first is not None
        made = [at for at, _, _ in rows]
        if fresh:
            made = [at for at in made if at != first]
            first = min([first, *made])
        else:
            first = min(made, default=None)
        attempt = len(made)
        uncertain = attempt > 0
        lost = attempt > 0  # The last attempt's answer never reached the runtime.
        lost_in_a_row = 0
        unsent = False  # The attempt has its `attempting` row and was not handed to a worker.
        last, error = ("unknown", "runtime restarted mid-attempt") if attempt else (None, None)
        try:
            while True:
                if last is not None and not unsent:
                    retry = lost or (last != "permanent" and attempt < decl.retry.max_attempts)
                    if retry and uncertain:
                        assert first is not None  # An earlier attempt was made, so `made` was not empty.
                        async with self.pool.connection() as conn:
                            if await _is_final(conn, eff["effect_id"]):
                                return  # A late answer confirmed it.
                            retry = idempotent and await logical_now(conn) - first < decl.idempotency.ttl_ms
                    if not retry:
                        final = "unknown" if uncertain else "failed"
                        async with self.pool.connection() as conn:
                            if await _is_final(conn, eff["effect_id"]):
                                return
                            await _outbox(conn, eff, final, self.owner, error=error)
                        log.warning("effect %s %s %s: %s", eff["action"], eff["key"], final, error)
                        return
                if lease is None or not lease.alive:
                    if lease is not None:
                        lease.release()
                    timeout = None
                    if uncertain:
                        assert first is not None and idempotent  # Only an idempotent effect is sent again.
                        async with self.pool.connection() as conn:
                            left = decl.idempotency.ttl_ms - (await logical_now(conn) - first)
                        timeout = max(left, 0) / 1000
                    if retrying is not None:
                        retrying.set()  # Waiting for a worker is no work for a queue slot.
                    lease = await self._lease(eff, pool, timeout)
                    if lease is None:
                        assert first is not None and idempotent  # Only a wait with a window ends.
                        async with self.pool.connection() as conn:
                            if await _is_final(conn, eff["effect_id"]):
                                return
                            if await logical_now(conn) - first >= decl.idempotency.ttl_ms:
                                error = f"{error}; no worker before its window closed"
                                await _outbox(conn, eff, "unknown", self.owner, error=error)
                                log.warning("effect %s %s unknown: %s", eff["action"], eff["key"], error)
                                return
                        continue
                if unsent:
                    unsent = False
                elif fresh:
                    attempt += 1
                    fresh = False  # The admission wrote this attempt's row.
                else:
                    attempt += 1
                    async with self.pool.connection() as conn:
                        at = await _outbox(conn, eff, "attempting", self.owner, code_version=pool)
                    first = at if first is None else first
                message = act_message(
                    ActRequest(
                        workflow=eff["workflow"],
                        action=called,
                        effect_id=eff["effect_id"],
                        idempotency_key=eff["effect_id"],
                        args=eff["args"],
                        attempt=attempt,
                        replaces=replaced,
                    ),
                    code_version=pool,
                    deadline_ms=int(self.dispatcher.deadline * 1000),
                )
                with span(
                    "act", action=eff["action"], key=eff["key"], effect_id=eff["effect_id"], attempt=attempt
                ) as s:
                    sending, lease = lease, None
                    try:
                        answer = await self.dispatcher.send(
                            sending, message, late=lambda late, eff=eff: self._late_answer(eff, late)
                        )
                    except NotSent:
                        unsent = True  # Nothing reached a worker: the same attempt goes out again.
                        s.set_attribute("mz_workflows.outcome", "not sent")
                        continue
                    except Throttled as t:
                        unsent = True
                        s.set_attribute("mz_workflows.outcome", "throttled")
                        if retrying is not None:
                            retrying.set()
                        await asyncio.sleep(t.retry_after)
                        continue
                    except Lost as e:
                        last, error, lost = "unknown", f"{type(e).__name__}: {e}", True
                    except Refused as e:
                        if e.type != "too_large":
                            raise
                        last, error, lost = "permanent", f"TooLarge: {e}", False
                    else:
                        res = act_response(answer)
                        if isinstance(res, Ok):
                            s.set_attribute("mz_workflows.outcome", "ok")
                            async with self.pool.connection() as conn:
                                await _confirm(conn, eff, res.result, self.owner)
                            if answer.warning:
                                log.warning("effect %s %s: %s", eff["action"], eff["key"], answer.warning)
                            log.info("effect %s %s confirmed", eff["action"], eff["key"])
                            return
                        last, error, lost = res.error_class, f"{res.error.type}: {res.error.message}", False
                    s.set_attribute("mz_workflows.outcome", "lost" if lost else last)
                if retrying is not None:
                    retrying.set()
                uncertain = uncertain or last == "unknown"
                if lost:
                    lost_in_a_row += 1
                    floor = max(decl.retry.backoff_ms / 1000, LOST_BACKOFF)
                    await asyncio.sleep(min(floor * 2 ** (lost_in_a_row - 1), LOST_BACKOFF_CAP))
                    continue
                lost_in_a_row = 0
                if last != "permanent" and attempt < decl.retry.max_attempts:
                    await asyncio.sleep(decl.retry.backoff_ms / 1000 * 2 ** (attempt - 1))
        finally:
            if lease is not None:
                lease.release()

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
                    resume = await self._recover_one(eff, state, owner)
                if resume:
                    await self.execute(eff)
            except Exception:  # one effect must not stop the others
                log.exception(
                    "could not recover effect %s %s; resumable_effects will show it", eff["action"], eff["key"]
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

    async def _recover_one(self, eff: dict, state: str, owner: str | None) -> bool:
        """An `admitted` reservation is released in its owner's name, and `eligible` offers the effect
        afresh. An `attempting` effect may have run: an idempotent one is to be resumed with the same
        idempotency key, within its window, which this returns True for, and any other goes to `unknown`
        for an operator. An effect whose state is final (`confirmed`, `failed`, `unknown`, `compensated`)
        is left as it is, whoever passes it."""
        action, key = eff["action"], eff["key"]
        async with self.pool.connection() as conn:
            if await _is_final(conn, eff["effect_id"]):
                return False
            if state == "admitted":
                await _outbox(conn, eff, "released", owner)
                return False
        decl, _ = self.registry.action(action)
        if isinstance(decl.idempotency, Idempotent):
            log.info("recovering %s %s: retrying with the same idempotency key", action, key)
            return True
        async with self.pool.connection() as conn:
            await _outbox(conn, eff, "unknown", self.owner, error="runtime restarted mid-attempt")
        log.warning("effect %s %s unknown: runtime restarted mid-attempt", action, key)
        return False
