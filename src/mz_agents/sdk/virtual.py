"""The virtual workflows an Endpoint derives from its declarations, and the
merged views they read.

A check (`@action.confirm_when`, `@action.hold_while`) runs as a workflow named
`confirm:<action>` or `hold:<action>` whose cases are effects. A handler
(`@wf.revisit`, `@wf.on_effect_failed`) runs as `revisit:<wf>:<step>` or
`failed:<wf>:<action>`. Each has a single step wrapping the user's function.
"""

from __future__ import annotations

import inspect
from collections.abc import Callable, Mapping, Sequence
from typing import Any, Literal

from mz_agents.protocol.models import CHECK_STEP, HANDLER_STEP, CheckDecl, FailureDecl, RevisitDecl
from mz_agents.sdk.declarations import (
    Action,
    Attempt,
    CommittedEffect,
    FailedEffect,
    Revisit,
    View,
    Workflow,
)
from mz_agents.sdk.errors import UsageError


async def _maybe_await(result: Any) -> Any:
    return await result if inspect.isawaitable(result) else result


def merge_views(views: Sequence[View]) -> list[View]:
    """One view per relation, with the union of every declaration's columns.
    Workflows may declare different columns of a shared relation, but a relation
    has one key: declaring it with two is an error."""
    merged: dict[str, View] = {}
    for v in views:
        prior = merged.get(v.relation)
        if prior is None:
            merged[v.relation] = v
            continue
        if prior.key != v.key:
            raise UsageError(f"{v.relation} is declared with key {prior.key!r} and with key {v.key!r}; "
                             f"a relation has one key")
        merged[v.relation] = View(v.relation, v.key,
                                  prior.columns + tuple(c for c in v.columns if c not in prior.columns))
    return list(merged.values())


def world_views(workflows: Sequence[Workflow]) -> list[View]:
    """Every relation `workflows` read, views and case relations, merged
    (merge_views). Raises if two of them key a relation differently."""
    return merge_views([v for w in workflows for v in w.views]
                       + [cv for w in workflows if (cv := w.case_view()) is not None])


def check_workflows(action: Action[Any], views: Sequence[View]) -> list[Workflow]:
    """The virtual workflows that evaluate an action's checks. Their cases are
    effects, their input is {effect_id, args}, and their one step returns a
    bool. They read `views`, the endpoint's world_views, since a check may read
    any relation the endpoint declares."""
    out = []
    checks: tuple[tuple[Literal["confirm", "hold"], Callable[..., Any] | None, str], ...] = (
        ("confirm", action._confirm_when, "confirm_when"), ("hold", action._hold_while, "hold_while"))
    for kind, fn, label in checks:
        if fn is None:
            continue
        wf = Workflow(f"{kind}:{action.name}", children=())
        wf._check = CheckDecl(kind=kind, action=action.name)
        wf.views = list(views)

        async def check(ctx: Any, inp: Any, kind: str = kind, fn: Callable[..., Any] = fn,
                        label: str = label) -> bool:
            extra = (Attempt(inp["effect_id"], inp["effect_id"]),) if kind == "confirm" else ()
            result = await _maybe_await(fn(ctx, action.decode_args(inp["args"]), *extra))
            if not isinstance(result, bool):
                raise UsageError(f"{action.name}.{label} must return a bool")
            return result

        check.__name__ = CHECK_STEP
        wf.step(check)
        out.append(wf)
    return out


def _handler(wf: Workflow, name: str, fn: Callable[..., Any], make_input: Callable[[Any], Any]) -> Workflow:
    h = Workflow(name, children=wf._children)
    h.views = list(wf.views)

    async def handle(ctx: Any, inp: Any) -> Any:
        return await _maybe_await(fn(ctx, make_input(inp)))

    handle.__name__ = HANDLER_STEP
    h.step(handle)
    return h


def handler_workflows(wf: Workflow, actions: Mapping[str, Action[Any]]) -> list[Workflow]:
    """The virtual workflows for `wf`'s revisit and on_effect_failed handlers. They
    read `wf`'s views and may start `wf`'s children. `actions` are the served
    actions, by name, for decoding effect args."""

    def committed(e: Any) -> CommittedEffect[Any]:
        a = actions.get(e["action"])
        return CommittedEffect(effect_id=e["effect_id"], action=e["action"], state=e["state"],
                               args=e["args"] if a is None else a.decode_args(e["args"]))

    out = []
    for step, fn in wf._revisit_handlers.items():
        h = _handler(wf, f"revisit:{wf.name}:{step}", fn,
                     lambda inp: Revisit(effects=[committed(e) for e in inp["effects"]]))
        h._revisit_of = RevisitDecl(workflow=wf.name, step=step)
        out.append(h)
    for action_name, (action, fn) in wf._failure_handlers.items():
        def failed(inp: Any, action: Action[Any] = action) -> FailedEffect[Any]:
            return FailedEffect(effect_id=inp["effect_id"], action=inp["action"],
                                args=action.decode_args(inp["args"]), error=inp.get("error"),
                                issue=int(inp.get("issue") or 0))

        h = _handler(wf, f"failed:{wf.name}:{action_name}", fn, failed)
        h._failure_of = FailureDecl(workflow=wf.name, action=action_name)
        out.append(h)
    return out
