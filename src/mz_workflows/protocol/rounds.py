"""The `needs` rounds of one invocation, for callers that answer from something other than the engine.

An invocation starts from a snapshot of known keys. Each round sends it, and a `needs` response names
keys to look up before the next round, at the same `read_at`. `invoke_rounds` runs that loop against
any `invoke` and `fetch`, sync or async:

    req, res = await invoke_rounds(endpoint.invoke, fetch_from_current, workflow="refund", case_id="c1",
                                   code_version="v2", reason="rollout plan", read_at=t, values=known)

With a sync `invoke` and `fetch` the coroutine never suspends, and `run_sync` runs it without an event loop.
"""

from __future__ import annotations

import inspect
import uuid
from collections.abc import Callable, Coroutine, Iterable, Mapping, Sequence
from typing import Any

from mz_workflows.protocol.canonical import PROTOCOL_VERSION
from mz_workflows.protocol.models import Held, InvokeRequest, InvokeResponse, Snapshot


async def _maybe(value: Any) -> Any:
    return await value if inspect.isawaitable(value) else value


async def invoke_rounds(
    invoke: Callable[[InvokeRequest], Any],
    fetch: Callable[[list[str]], Any],
    *,
    workflow: str,
    case_id: str,
    code_version: str,
    reason: str,
    read_at: int,
    values: Mapping[str, Any] = {},
    absent: Iterable[str] = (),
    timers: Mapping[str, int] = {},
    held: Sequence[Held] = (),
    max_rounds: int = 16,
) -> tuple[InvokeRequest, InvokeResponse]:
    """Invokes one case until it answers with something other than `needs`, and returns the last request
    and its response. `fetch(keys)` returns the present values of the keys it is given, and every key it
    leaves out is absent. `values` and `absent` are the keys known before the first round, and are not
    changed. `held` are the peeks of the run this one continues (`protocol.held`). Raises RuntimeError
    after `max_rounds` `needs` answers, and lets errors of `invoke` and `fetch` propagate."""
    known, gone = dict(values), set(absent)
    invocation = str(uuid.uuid4())
    for rnd in range(1, max_rounds + 1):
        req = InvokeRequest(
            protocol=PROTOCOL_VERSION,
            invocation_id=invocation,
            round=rnd,
            code_version=code_version,
            workflow=workflow,
            case_id=case_id,
            reason=reason,
            read_at=read_at,
            snapshot=Snapshot(values=known, absent=sorted(gone)),
            timers=dict(timers),
            held=list(held),
        )
        res: InvokeResponse = await _maybe(invoke(req))
        if res.status != "needs":
            return req, res
        missing = [k for k in res.missing if k not in known and k not in gone]
        found = await _maybe(fetch(missing)) if missing else {}
        known.update((k, v) for k, v in found.items() if k in missing)
        gone.update(k for k in missing if k not in found)
    raise RuntimeError(f"{workflow}/{case_id}: read more than {max_rounds} rounds of keys")


def run_sync(coro: Coroutine[Any, Any, Any]) -> Any:
    """Runs a coroutine that never suspends, such as `invoke_rounds` with a sync `invoke` and `fetch`,
    and returns its value. Raises RuntimeError when it suspends."""
    try:
        coro.send(None)
    except StopIteration as stop:
        return stop.value
    finally:
        coro.close()
    raise RuntimeError("invoke_rounds suspended: pass a sync invoke and fetch to run it without an event loop")
