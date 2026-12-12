"""A cold reference for a workflow body: one invocation, every key fetched from a fixed world.

`cold_trace` runs one invocation of a body against a world of key values, fetching what it misses from
the same world, and returns the response normalized for comparison. Two executions that must decide the
same, for example a cold run and one that reuses recorded work, must give equal traces on equal worlds.
`answer_calls` grows a world by answering the calls a body asks for, until it asks for none.
"""

from __future__ import annotations

import uuid
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

from mz_workflows.protocol.keys import events_since_source, input_key, result_key
from mz_workflows.protocol.models import Call, Held, InvokeRequest, InvokeResponse, Snapshot
from mz_workflows.protocol.verify import verify_invoke
from mz_workflows.sdk.app import App
from mz_workflows.sdk.invoke import Invocation, Miss

T0 = 1_700_000_000_000
_ABSENT = object()


@dataclass
class World:
    """Key values at one instant. A key not in `values` is absent, except that an `events_since:` key is
    derived from its `events:` key as the engine derives it: the tail, absent when empty."""

    values: dict[str, Any] = field(default_factory=dict)

    def get(self, key: str) -> Any:
        if key.startswith("events_since:"):
            source, start = events_since_source(key)
            tail = list(self.values.get(source) or [])[start:]
            return tail or _ABSENT
        return self.values.get(key, _ABSENT)

    def fetch(self, keys: Sequence[str]) -> dict[str, Any]:
        return {k: v for k in keys if (v := self.get(k)) is not _ABSENT}


@dataclass
class Trace:
    """One invocation's response, normalized, and how many attempts it took."""

    response: InvokeResponse
    normalized: dict[str, Any]
    attempts: int


def _sorted(items: list[dict[str, Any]], *by: str) -> list[dict[str, Any]]:
    return sorted(items, key=lambda d: tuple(str(d.get(k)) for k in by))


def normalize(res: InvokeResponse) -> dict[str, Any]:
    """`res` with the order of reads, calls, approvals and children made irrelevant. Effects and logs keep
    their order: a later declaration of a key replaces an earlier one, and logs are a sequence. Compare two
    with `protocol.framed.same`, which tells `True` from `1` and keeps the order of object fields."""
    doc = res.model_dump(mode="python")
    doc["reads"] = _sorted(doc["reads"], "key", "scope", "premise")
    doc["calls"] = _sorted(doc["calls"], "fingerprint")
    doc["approvals"] = _sorted(doc["approvals"], "fingerprint")
    doc["children"] = _sorted(doc["children"], "workflow", "case_id")
    doc["scopes_done"] = _sorted(doc["scopes_done"], "scope")
    doc["suspended_on"] = sorted(doc["suspended_on"])
    return doc


def request(
    app: App,
    workflow: str,
    case_id: str,
    world: World,
    *,
    prefill: bool = False,
    read_at: int = T0,
    timers: Mapping[str, int] | None = None,
    held: Sequence[Held] = (),
) -> InvokeRequest:
    """An invocation of `workflow` for `case_id`. Its snapshot holds the case input from `world`, or with
    `prefill` every key of `world`, and absent keys are learned by fetching."""
    values = dict(world.values) if prefill else {}
    key = input_key(workflow, case_id)
    if key in world.values:
        values[key] = world.values[key]
    return InvokeRequest(
        invocation_id=str(uuid.uuid4()),
        code_version=app.code_version,
        workflow=workflow,
        case_id=case_id,
        reason="oracle",
        read_at=read_at,
        snapshot=Snapshot(values=values, absent=[]),
        timers=dict(timers or {}),
        held=list(held),
    )


def cold_trace(
    app: App,
    workflow: str,
    case_id: str,
    world: World,
    *,
    prefill: bool = False,
    read_at: int = T0,
    timers: Mapping[str, int] | None = None,
    held: Sequence[Held] = (),
    max_fetches: int = 64,
) -> Trace:
    """Runs one invocation to its answer against `world` and checks it with the runtime's `verify_invoke`."""
    first = request(app, workflow, case_id, world, prefill=prefill, read_at=read_at, timers=timers, held=held)
    inv = Invocation(app, first)
    for _ in range(max_fetches + 1):
        res = inv.attempt()
        if not isinstance(res, Miss):
            problems = verify_invoke(app.manifest(), inv.request, res)
            assert problems == [], problems
            return Trace(res, normalize(res), inv.attempts)
        found = world.fetch(res.keys)
        inv.add(found, [k for k in res.keys if k not in found])
    raise AssertionError(f"{workflow}/{case_id}: more than {max_fetches} fetches")


def answer_calls(
    app: App,
    workflow: str,
    case_id: str,
    world: World,
    answer: Callable[[Call], Any],
    *,
    max_rounds: int = 1_000,
) -> Trace:
    """Runs the body, answers every call it asks for with `answer(call)` as a result, and runs it again,
    until a run asks for no call. Returns the last trace."""
    for _ in range(max_rounds):
        trace = cold_trace(app, workflow, case_id, world)
        if not trace.response.calls:
            return trace
        for call in trace.response.calls:
            world.values[result_key(call.fingerprint)] = {"result": answer(call), "error": None}
    raise AssertionError(f"{workflow}/{case_id}: still calling after {max_rounds} rounds")
