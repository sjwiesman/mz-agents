"""Executing an admitted effect. One task owns its outbox writes, including late successes."""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass
from typing import Any, Protocol

from google.protobuf.message import Message

from mz_workflows.protocol import ActFailure, ActRequest, Ok, Replaced
from mz_workflows.protocol.models import ActionDecl, Idempotent
from mz_workflows.protocol.v2 import pb
from mz_workflows.protocol.v2.codec import act_message, act_response
from mz_workflows.runtime.dispatch import Dispatcher, Kind, Lease, Lost, NotSent, Refused, Throttled
from mz_workflows.tracing import span

log = logging.getLogger("mz_workflows.runtime")

LOST_BACKOFF = 0.5
LOST_BACKOFF_CAP = 30.0


class Outbox(Protocol):
    async def attempting_at(self, eff: dict) -> int | None:
        """Current engine time, or None if the effect is no longer attempting."""
        ...

    async def record(self, eff: dict, state: str, *, result: Any = None, error: str | None = None) -> None:
        """Append an attempt or a final outcome, compensating atomically on confirmation."""
        ...


@dataclass
class Attempt:
    """A durable attempt. Only the task that just admitted it knows it is still unsent."""

    eff: dict
    decl: ActionDecl
    first: int
    number: int
    replaced: Replaced | None = None

    def message(self, deadline: float) -> pb.Act:
        e = self.eff
        return act_message(
            ActRequest(
                workflow=e["workflow"],
                action=e.get("via") or e["action"],
                effect_id=e["effect_id"],
                idempotency_key=e["effect_id"],
                args=e["args"],
                attempt=self.number,
                replaces=self.replaced,
            ),
            code_version=e["code_version"],
            deadline_ms=int(deadline * 1000),
        )

    def retry_delay(self, outcome: str, losses: int) -> float | None:
        """Seconds until the next attempt, or None when this answer ends retries."""
        policy = self.decl.retry
        backoff = policy.backoff_ms / 1000
        if outcome == "lost":
            return min(max(backoff, LOST_BACKOFF) * 2 ** min(losses - 1, 6), LOST_BACKOFF_CAP)
        if outcome == "permanent" or self.number >= policy.max_attempts:
            return None
        return backoff * 2 ** (self.number - 1)


class Executions:
    """The live effects of one runtime, from admission or adoption through the last write."""

    def __init__(self, dispatcher: Dispatcher, outbox: Outbox):
        self.dispatcher = dispatcher
        self.outbox = outbox
        self.live: set[str] = set()
        self.blocked: dict[str, str] = {}
        self.tasks: set[asyncio.Task] = set()

    def busy(self) -> bool:
        return any(e not in self.blocked or self.dispatcher.connected(self.blocked[e]) for e in self.live)

    async def close(self) -> None:
        running = list(self.tasks)
        for task in running:
            task.cancel()
        await asyncio.gather(*running, return_exceptions=True)

    def start(
        self, attempt: Attempt, lease: Lease | None = None, retrying: asyncio.Event | None = None
    ) -> asyncio.Task:
        """Keep the execution alive after its queue slot is returned."""
        eff = attempt.eff
        self.live.add(eff["effect_id"])
        task = asyncio.create_task(self.run(attempt, lease, retrying), name="act")
        self.tasks.add(task)

        def done(t: asyncio.Task) -> None:
            self.tasks.discard(t)
            self.live.discard(eff["effect_id"])
            if not t.cancelled() and (exc := t.exception()) is not None:
                log.error("effect %s %s stopped: %r", eff["action"], eff["key"], exc)

        task.add_done_callback(done)
        return task

    async def admit(self, attempt: Attempt, lease: Lease) -> None:
        """Return the handler slot as soon as a retry or another lease is needed."""
        retrying = asyncio.Event()
        task = self.start(attempt, lease, retrying)
        task.add_done_callback(lambda _: retrying.set())
        await retrying.wait()
        if task.done():
            task.result()

    async def _send(
        self, lease: Lease, attempt: Attempt, success: asyncio.Future[Ok], *, uncertain: bool
    ) -> Ok | ActFailure:
        """A late success from an earlier attempt wins over a retry's answer."""

        def answer(message: Message) -> None:
            if not success.done() and isinstance(message, pb.ActResult) and message.HasField("result"):
                res = act_response(message)
                if isinstance(res, Ok):
                    success.set_result(res)

        try:
            reply = self.dispatcher.send(lease, attempt.message(self.dispatcher.deadline), late=answer)
        except BaseException:
            lease.release()
            raise
        if uncertain:
            try:
                await asyncio.wait({success, reply}, return_when=asyncio.FIRST_COMPLETED)
                if success.done():
                    return success.result()
            finally:
                # Stop listening without returning in-flight credit. Consume a
                # simultaneous exception even when the earlier success wins.
                if not reply.done():
                    reply.cancel()
                elif not reply.cancelled():
                    reply.exception()
        message = await reply
        if message.warning:
            log.warning("effect %s: %s", attempt.eff["effect_id"], message.warning)
        return act_response(message)

    async def run(self, attempt: Attempt, lease: Lease | None = None, retrying: asyncio.Event | None = None) -> None:
        """With a lease the admission logged this attempt. Without one, recovery assumes it ran.

        A late success wakes the writer even during backoff, a lease wait or another send. Only
        the writer can finalize the effect. The dispatcher owns credit for every handed-off item.
        """
        eff = attempt.eff
        key, pool = eff["effect_id"], eff["code_version"]
        success: asyncio.Future[Ok] = asyncio.get_running_loop().create_future()
        # Only a fresh admission can prove its last logged attempt has not run.
        # Any earlier attempts still count against the original retry window.
        logged = lease is not None
        uncertain = not logged or attempt.number > 1
        if lease is not None and lease.pool != pool:
            lease.release()
            lease = None
        idem = attempt.decl.idempotency
        cutoff = attempt.first + (idem.ttl_ms if isinstance(idem, Idempotent) else 0)
        error = "runtime restarted mid-attempt"
        delay: float | None = 0
        losses = 0
        try:
            while True:
                # A fresh admission already checked the gate and owns a lease. All later
                # sends must still be due, even when reusing a throttled attempt.
                remaining = None
                if uncertain or not logged or lease is None:
                    now = await self.outbox.attempting_at(eff)
                    if now is None:
                        return
                    if uncertain:
                        remaining = (cutoff - now) / 1000
                        if remaining <= 0 or not isinstance(idem, Idempotent):
                            delay = None
                if success.done() or delay is None:
                    break
                if delay:
                    await asyncio.wait({success}, timeout=delay if remaining is None else min(delay, remaining))
                    delay = 0
                    continue
                if lease is None or not lease.alive:
                    if lease is not None:
                        lease.release()
                    if retrying is not None:
                        retrying.set()
                    self.blocked[key] = pool
                    try:
                        lease = await self.dispatcher.lease(
                            pool, Kind.ACT, target=eff["action"], timeout=remaining, stop=success
                        )
                    finally:
                        self.blocked.pop(key, None)
                    continue
                if not logged:
                    await self.outbox.record(eff, "attempting")
                    attempt.number += 1
                    logged = True
                    continue

                with span("act", action=eff["action"], key=eff["key"], effect_id=key, attempt=attempt.number) as s:
                    sending, lease = lease, None
                    try:
                        res = await self._send(sending, attempt, success, uncertain=uncertain)
                    except (NotSent, Throttled) as e:
                        delay = e.retry_after if isinstance(e, Throttled) else 0
                        s.set_attribute("mz_workflows.outcome", "throttled" if isinstance(e, Throttled) else "not sent")
                        if retrying is not None:
                            retrying.set()
                        continue
                    except Lost as e:
                        outcome, error = "lost", f"Lost: {e}"
                    except Refused as e:
                        if e.type != "too_large":
                            raise
                        outcome, error = "permanent", f"TooLarge: {e}"
                    else:
                        if isinstance(res, Ok):
                            s.set_attribute("mz_workflows.outcome", "ok")
                            if not success.done():
                                success.set_result(res)
                            break
                        outcome, error = res.error_class, f"{res.error.type}: {res.error.message}"
                    s.set_attribute("mz_workflows.outcome", outcome)
                if retrying is not None:
                    retrying.set()
                logged = False
                uncertain |= outcome in ("lost", "unknown")
                losses = losses + 1 if outcome == "lost" else 0
                delay = attempt.retry_delay(outcome, losses)

            if success.done():
                await self.outbox.record(eff, "confirmed", result=success.result().result)
                log.info("effect %s %s confirmed", eff["action"], eff["key"])
            else:
                final = "unknown" if uncertain else "failed"
                await self.outbox.record(eff, final, error=error)
                log.warning("effect %s %s %s: %s", eff["action"], eff["key"], final, error)
        finally:
            success.cancel()
            if lease is not None:
                lease.release()
