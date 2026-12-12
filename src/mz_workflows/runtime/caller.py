"""Answering open calls: observables on workers.

A call stays in `open_calls` until a result lands, so a crash between making the
call and recording its answer makes the call again. Observables must be safe to repeat.

A call with no worker of its code version free waits (`Waiting`) without using an
attempt, and nothing is recorded for it.

The Invoker may answer a call inline, as soon as it records the run that made it
(`answer_inline`). The `open_calls` row such a call may briefly show is then
dispatched to a `handle` that waits for the inline answer instead of calling
again.
"""

from __future__ import annotations

import asyncio
import logging
from collections import OrderedDict
from datetime import timedelta
from typing import Any

import psycopg

from mz_workflows.protocol import ObserveCall, ObserveRequest, Ok, wire
from mz_workflows.protocol.objects import closure, expand, refs
from mz_workflows.protocol.v2.codec import observe_message, observe_response
from mz_workflows.runtime.db import Pool, logical_now
from mz_workflows.runtime.dispatch import POISON_LOSSES, Dispatcher, Kind, Lease, Lost, NotSent, Refused, Throttled
from mz_workflows.runtime.objects import read_objects
from mz_workflows.runtime.registry import Registry
from mz_workflows.runtime.watch import Waiting

log = logging.getLogger("mz_workflows.runtime")

INLINE_MEMORY = 4096  # Inline answers remembered, so a stale `open_calls` row does not call again.
ATTEMPT_MEMORY = 4096  # Calls whose used attempts are remembered while they wait for a worker.


class Caller:
    """Answers one open call per `handle` and records the result in `results`, on a connection of
    `pool`. A subclass that records results elsewhere overrides `_answer` and passes no pool."""

    def __init__(
        self,
        pool: Pool | None,
        registry: Registry,
        dispatcher: Dispatcher,
        *,
        error_retry: timedelta = timedelta(minutes=5),
    ) -> None:
        self.pool = pool
        self.registry = registry
        self.dispatcher = dispatcher
        # Per fingerprint: the attempts used and the last error, kept while the call waits for a worker.
        self._attempts: OrderedDict[str, tuple[int, str]] = OrderedDict()
        self.error_retry_ms = round(error_retry / timedelta(milliseconds=1))
        # Per reserved fingerprint: True once its inline answer is recorded, False if there is none, or the
        # exception the inline answer raised.
        self._inline: OrderedDict[str, asyncio.Future[bool]] = OrderedDict()
        self._tasks: set[asyncio.Task] = set()

    def reserve(self, fingerprint: str) -> None:
        """Claims a call for an inline answer before the run that requests it commits, since `open_calls`
        may list the call before that commit returns. A `handle` of the call then waits for
        `answer_inline` or `release`."""
        self._inline[fingerprint] = asyncio.get_running_loop().create_future()
        self._inline.move_to_end(fingerprint)
        while len(self._inline) > INLINE_MEMORY and next(iter(self._inline.values())).done():
            self._inline.popitem(last=False)

    def release(self, fingerprint: str) -> None:
        """Gives up a reservation without an inline answer: a waiting `handle` answers the call itself."""
        claim = self._inline.pop(fingerprint, None)
        if claim is not None and not claim.done():
            claim.set_result(False)

    def answer_inline(self, row: tuple) -> asyncio.Task:
        """Starts answering `row`, shaped as `handle` takes it and reserved first, as a task of its own,
        and returns the task. It records exactly what `handle` would and raises what `handle` would. A
        `handle` of the same fingerprint, while the task runs or once after it ended, waits for it instead
        of calling again: it re-raises the task's exception, so a refused call parks as through `handle`,
        and answers the call itself when the task was cancelled."""
        fingerprint = row[1]
        claim = self._inline.get(fingerprint)
        if claim is None or claim.done():
            self.reserve(fingerprint)
            claim = self._inline[fingerprint]
        task = asyncio.create_task(self._answer(row), name=f"inline:{fingerprint}")
        self._tasks.add(task)

        def settle(t: asyncio.Task) -> None:
            self._tasks.discard(t)
            if claim.done():
                return
            if t.cancelled():
                claim.set_result(False)
            elif (exc := t.exception()) is not None:  # Retrieved here: the Invoker logs it, and `handle` re-raises it.
                claim.set_exception(exc)
                claim.add_done_callback(lambda c: c.exception())
            else:
                claim.set_result(True)

        task.add_done_callback(settle)
        return task

    async def close(self) -> None:
        """Cancels the inline answers still running and drops every reservation. Their calls stay open."""
        running = list(self._tasks)
        for t in running:
            t.cancel()
        await asyncio.gather(*running, return_exceptions=True)
        for fingerprint in list(self._inline):
            self.release(fingerprint)

    async def handle(self, row: tuple, lease: Lease | None = None) -> None:
        """Answers an `open_calls` row `(workflow, fingerprint, kind, request, code_version)`.

        A failed observation is recorded as the call's error, which expires after `error_retry`, so the call
        opens again while a run still awaits it. Nothing is recorded, and the call stays open, when no
        worker of its code version has a free observe credit (Waiting), when the worker refuses the item
        (Refused, which parks the call), and on registry lookup and database errors."""
        claim = self._inline.get(row[1])
        if claim is not None:
            try:
                answered = await asyncio.shield(claim)
            finally:
                if self._inline.get(row[1]) is claim:
                    del self._inline[row[1]]
            if answered:
                return
        await self._answer(row, lease)

    async def _answer(self, row: tuple, lease: Lease | None = None) -> None:
        workflow, fingerprint, _kind, request_text, code_version = row
        request = wire.loads(request_text)
        for field in ("case", "scope"):
            request.pop(field, None)
        result, error, expires = await self._observe(
            workflow, fingerprint, ObserveCall.model_validate(request), code_version, lease
        )
        if error is not None:
            expires = self.error_retry_ms
        if self.pool is None:
            raise RuntimeError("a Caller without a pool must override _answer")
        async with self.pool.connection() as conn:
            await record_result(conn, fingerprint, result, error, expires)

    async def read_objects(self, oids: list[str]) -> dict[str, Any]:
        """The stored objects of `oids`, in wire form, by ID. An ID with no object is left out."""
        assert self.pool is not None
        async with self.pool.connection() as conn:
            return await read_objects(conn, oids)

    async def _expanded(self, args: Any) -> Any:
        """`args` with every History reference in it as the list of the history's values: an observable
        is given values, never references."""
        if not refs(args):
            return args
        objects = await closure(args, self.read_objects)
        return expand(args, objects.__getitem__)

    def _used(self, fingerprint: str, attempts: int, error: str) -> None:
        self._attempts[fingerprint] = (attempts, error)
        self._attempts.move_to_end(fingerprint)
        while len(self._attempts) > ATTEMPT_MEMORY:
            self._attempts.popitem(last=False)

    async def _observe(
        self,
        workflow: str,
        fingerprint: str,
        req: ObserveCall,
        code_version: str | None = None,
        lease: Lease | None = None,
    ) -> tuple[Any, str | None, int | None]:
        """Answers (result, error, ms until the answer expires or None), on a worker of the request's code
        version when that is deployed and declares the observable, else of the newest version that does.

        An answer lost after it was sent uses one of the observable's attempts, as a failure the body
        reports does. A call lost with its worker `POISON_LOSSES` times in a row ends as an error. Raises
        Waiting, using no attempt, when no worker has a free credit."""
        decl, pool = self.registry.observable(req.observable, req.version, code_version)
        key = ("observe", fingerprint)
        while True:
            used, error = self._attempts.get(fingerprint, (0, "no attempt made"))
            if self.dispatcher.poisoned(key):
                self.dispatcher.forget(key)
                error = f"its worker was lost {POISON_LOSSES} times in a row while it ran"
                used = decl.retry.max_attempts
            if used >= decl.retry.max_attempts:
                self._attempts.pop(fingerprint, None)
                return None, error, None
            lease = lease or self.dispatcher.try_lease(pool, Kind.OBSERVE, key=key, target=req.observable)
            if lease is None:
                raise Waiting(pool, Kind.OBSERVE, key=key, target=req.observable)
            args = await self._expanded(req.args)
            message = observe_message(
                ObserveRequest(
                    workflow=workflow,
                    observable=req.observable,
                    version=req.version,
                    args=args,
                    fingerprint=fingerprint,
                    attempt=used + 1,
                ),
                code_version=pool,
                deadline_ms=int(self.dispatcher.deadline * 1000),
            )
            try:
                sending, lease = lease, None
                answer = await self.dispatcher.send(sending, message)
            except NotSent:
                continue
            except Throttled as t:
                await asyncio.sleep(t.retry_after)
                continue
            except Lost as e:
                error = f"{type(e).__name__}: {e}"
            except Refused as e:
                if e.type != "too_large":
                    raise
                self._attempts.pop(fingerprint, None)
                return None, f"TooLarge: {e}", None
            else:
                res = observe_response(answer)
                if isinstance(res, Ok):
                    self._attempts.pop(fingerprint, None)
                    return res.result, None, req.expire_after_ms
                error = f"{res.error.type}: {res.error.message}"
                if res.error_class == "permanent":
                    self._attempts.pop(fingerprint, None)
                    return None, error, None
            used += 1
            self._used(fingerprint, used, error)
            if used < decl.retry.max_attempts:
                await asyncio.sleep(decl.retry.backoff_ms / 1000 * 2 ** (used - 1))


async def record_result(
    conn: psycopg.AsyncConnection, fingerprint: str, result: Any, error: str | None, expires_in: int | None
) -> None:
    """Inserts the answer for call `fingerprint`, stamped with the logical time now. With an `error`, `result`
    is ignored and stored as NULL. The answer expires `expires_in` ms after its stamp, and never when None."""
    at = await logical_now(conn)
    await conn.execute(
        "INSERT INTO results (fingerprint, result, error, at, expires_at) "
        "VALUES (%s, %s::jsonb, %s, %s::text::mz_timestamp, %s::text::mz_timestamp)",
        [
            fingerprint,
            None if error else wire.dumps(result),
            error,
            str(at),
            None if expires_in is None else str(at + expires_in),
        ],
    )
