"""Scope identities and synchronous coroutine execution used during replay."""

from __future__ import annotations

from collections.abc import Coroutine, Sequence
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any

from mz_agents.protocol.identity import step_args_hash
from mz_agents.protocol.keys import (
    escape,
    row_id_text,
)
from mz_agents.sdk.errors import UsageError
from mz_agents.sdk.jsonable import to_identity_json

if TYPE_CHECKING:
    from mz_agents.sdk.declarations import StepFn


_ABSENT = object()
# What Ctx._await_key returns when the awaited key's timeout passed first.
TIMED_OUT = object()
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def ms_of(t: datetime) -> int:
    """Unix milliseconds of an aware datetime. A naive one is refused: it would be
    read in the host's timezone, so the same request would get different
    deadlines on different hosts."""
    if t.tzinfo is None or t.utcoffset() is None:
        raise UsageError(f"sleep_until needs a timezone-aware datetime, not {t!r} (for example, tzinfo=UTC)")
    return (t - _EPOCH) // timedelta(milliseconds=1)


def step_scope(step: StepFn[Any], args: Sequence[Any], key: Any = None, generation: int = 0) -> str:
    """The scope segment of `ctx.step(step, *args, key=key)`: `step:<fn>:<key>`, or with no key
    `step:<fn>:<hash of args>`. A step reached again after an automatic undo voided its seal
    `generation` times is `step:<fn>~<generation>:<label>`. Called inside another step, the scope is
    that step's scope, `/`, and this segment."""
    label = step_args_hash(to_identity_json(list(args))) if key is None else row_id_text(key)
    return f"step:{step.name}{'' if generation == 0 else f'~{generation}'}:{escape(label)}"


def each_scope(name: str, index: int, generation: int = 0) -> str:
    """The scope of iteration `index` of the loop `ctx.each(name, ...)`: `each:<name>:<index>`, or
    `each:<name>~<generation>:<index>` once an automatic undo voided it `generation` times."""
    return f"each:{escape(name)}{'' if generation == 0 else f'~{generation}'}:{index}"


def first_scope(name: str, generation: int = 0) -> str:
    """The scope segment of `ctx.first(..., name=name)`: `first:<name>`, or `first:<name>~<generation>` once
    an automatic undo voided its seal `generation` times."""
    return f"first:{escape(name)}{'' if generation == 0 else f'~{generation}'}"


def _common_scope(a: str | None, b: str | None) -> str | None:
    """The innermost scope that contains both `a` and `b`, None for the body itself."""
    if a is None or b is None:
        return None
    pa, pb = a.split("/"), b.split("/")
    n = 0
    while n < min(len(pa), len(pb)) and pa[n] == pb[n]:
        n += 1
    return "/".join(pa[:n]) or None


def _drive(coro: Coroutine[Any, Any, Any]) -> Any:
    """Runs a body or step coroutine to completion without an event loop. Every ctx await
    resolves synchronously, so the coroutine never yields. If it yields, it awaited
    something other than ctx, which is a UsageError."""
    try:
        coro.send(None)
    except StopIteration as stop:
        return stop.value
    finally:
        coro.close()
    raise UsageError("a body awaited something other than ctx (bodies may not do their own I/O)")
