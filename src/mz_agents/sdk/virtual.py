"""The virtual workflows an Endpoint derives from its declarations, and the
merged relations it reads.

A check (`@action.hold_while`) runs as a workflow named `hold:<action>` whose
cases are effects. A revisit handler (`@wf.revisit`) runs as
`revisit:<wf>:<step>`. Each has a single step wrapping the user's function.
"""

from __future__ import annotations

import inspect
from collections.abc import Callable, Mapping, Sequence
from typing import Any

from mz_agents.protocol.models import CHECK_STEP, HANDLER_STEP, CheckDecl, RevisitDecl, ViewDecl
from mz_agents.sdk.declarations import (
    Action,
    CommittedEffect,
    Revisit,
    View,
    Workflow,
)
from mz_agents.sdk.errors import UsageError


async def _maybe_await(result: Any) -> Any:
    return await result if inspect.isawaitable(result) else result


def merge_views(views: Sequence[ViewDecl]) -> list[ViewDecl]:
    """One declaration per relation, with the union of every declaration's
    columns. Views may read different columns of a shared relation, but a
    relation has one key: declaring it with two is an error."""
    merged: dict[str, ViewDecl] = {}
    for v in views:
        prior = merged.get(v.relation)
        if prior is None:
            merged[v.relation] = v
            continue
        if prior.key != v.key:
            raise UsageError(f"{v.relation} is declared with key {prior.key!r} and with key {v.key!r}; "
                             f"a relation has one key")
        merged[v.relation] = ViewDecl(relation=v.relation, key=v.key,
                                      columns=prior.columns + [c for c in v.columns if c not in prior.columns])
    return list(merged.values())


def world_views(views: Sequence[View], workflows: Sequence[Workflow]) -> list[ViewDecl]:
    """Every relation an endpoint reads, its registered `views` and its
    workflows' case relations, merged (merge_views). Raises if two of them key a
    relation differently."""
    return merge_views([v.decl() for v in views] + [cv for w in workflows if (cv := w.case_view()) is not None])


def check_workflows(action: Action[Any, Any]) -> list[Workflow]:
    """The virtual workflows that evaluate an action's check. Their cases are
    effects, their input is {effect_id, args}, and their one step returns a
    bool. A check may read any view the endpoint registers."""
    fn = action._hold_while
    if fn is None:
        return []
    wf = Workflow(f"hold:{action.name}", children=())
    wf._check = CheckDecl(kind="hold", action=action.name)

    async def check(ctx: Any, inp: Any) -> bool:
        result = await _maybe_await(fn(ctx, action.decode_args(inp["args"])))
        if not isinstance(result, bool):
            raise UsageError(f"{action.name}.hold_while must return a bool")
        return result

    check.__name__ = CHECK_STEP
    wf.step(check)
    return [wf]


def _handler(wf: Workflow, name: str, fn: Callable[..., Any], make_input: Callable[[Any], Any]) -> Workflow:
    h = Workflow(name, children=wf._children)

    async def handle(ctx: Any, inp: Any) -> Any:
        return await _maybe_await(fn(ctx, make_input(inp)))

    handle.__name__ = HANDLER_STEP
    h.step(handle)
    return h


def handler_workflows(wf: Workflow, actions: Mapping[str, Action[Any, Any]]) -> list[Workflow]:
    """The virtual workflows for `wf`'s revisit handlers. They may start `wf`'s
    children. `actions` are the served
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
    return out
