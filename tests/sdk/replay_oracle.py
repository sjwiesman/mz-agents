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

from mz_workflows.protocol.keys import (
    EVENT_PAGE,
    event_count_key,
    event_page_key,
    input_key,
    object_key,
    result_key,
)
from mz_workflows.protocol.models import Call, Held, InvokeRequest, InvokeResponse, Snapshot
from mz_workflows.protocol.objects import expand
from mz_workflows.protocol.verify import verify_invoke
from mz_workflows.sdk.app import App
from mz_workflows.sdk.invoke import Invocation, Miss

T0 = 1_700_000_000_000
_ABSENT = object()


@dataclass
class World:
    """Key values at one instant. A key not in `values` is absent. `events` maps a stream (workflow,
    case_id, name) to its published payloads, which are its `event_count:` and `event_page:` keys as the
    engine pages them."""

    values: dict[str, Any] = field(default_factory=dict)
    events: dict[tuple[str, str, str], list[Any]] = field(default_factory=dict)
    objects: dict[str, Any] = field(default_factory=dict)  # Stored objects by ID, served as `object:` keys.

    def all(self) -> dict[str, Any]:
        """Every present key, the event and object keys included."""
        out = dict(self.values)
        out.update({object_key(oid): obj for oid, obj in self.objects.items()})
        for (wf, case, name), payloads in self.events.items():
            if payloads:
                out[event_count_key(wf, case, name)] = len(payloads)
            for page in range(0, len(payloads), EVENT_PAGE):
                out[event_page_key(wf, case, name, page // EVENT_PAGE)] = payloads[page : page + EVENT_PAGE]
        return out

    def get(self, key: str) -> Any:
        return self.all().get(key, _ABSENT)

    def fetch(self, keys: Sequence[str]) -> dict[str, Any]:
        present = self.all()
        return {k: present[k] for k in keys if k in present}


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
    their order: a later declaration of a key replaces an earlier one, and logs are a sequence. Fold
    records are left out, with the objects only they reach: they are what the next run may reuse, and no
    rule of the engine reads them."""
    doc = res.model_dump(mode="json")
    del doc["folds"], doc["objects"]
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
    folds: Mapping[str, Any] | None = None,
) -> InvokeRequest:
    """An invocation of `workflow` for `case_id`. Its snapshot holds the case input from `world`, or with
    `prefill` every key of `world`, and absent keys are learned by fetching."""
    values = world.all() if prefill else {}
    key = input_key(workflow, case_id)
    if (v := world.get(key)) is not _ABSENT:
        values[key] = v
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
        folds=dict(folds or {}),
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
    folds: Mapping[str, Any] | None = None,
    max_fetches: int = 64,
) -> Trace:
    """Runs one invocation to its answer against `world` and checks it with the runtime's `verify_invoke`.
    With `folds`, the fold records of an earlier run, whose objects `world` must hold, the run may reuse
    them."""
    first = request(
        app, workflow, case_id, world, prefill=prefill, read_at=read_at, timers=timers, held=held, folds=folds
    )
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
    until a run asks for no call. Returns the last trace. The objects each run stores join `world`, and
    `answer` is given a call's arguments with every object reference expanded, as an observable is."""
    for _ in range(max_rounds):
        trace = cold_trace(app, workflow, case_id, world)
        world.objects.update(trace.response.objects)
        if not trace.response.calls:
            return trace
        for call in trace.response.calls:
            args = expand(call.request.args, world.objects.__getitem__)
            given = call.model_copy(update={"request": call.request.model_copy(update={"args": args})})
            world.values[result_key(call.fingerprint)] = {"result": answer(given), "error": None}
    raise AssertionError(f"{workflow}/{case_id}: still calling after {max_rounds} rounds")
