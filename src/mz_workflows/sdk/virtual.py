"""Workflows the endpoint builds by itself from your declarations. One of them undoes an action.

The virtual workflows an Endpoint derives from its declarations, and the
merged relations it reads.

A check (`@action.hold_while`) runs as a workflow named `hold:<action>` whose
cases are effects. The undo of an action (`undo=`) runs as `undo:<action>`,
whose cases are orphaned effects. Each has a body wrapping the user's function.
"""

from __future__ import annotations

import inspect
from collections.abc import Sequence
from typing import Any

from mz_workflows.protocol.models import CheckDecl, UndoDecl, ViewDecl
from mz_workflows.sdk.declarations import Action, View, Workflow
from mz_workflows.sdk.errors import UsageError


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
            raise UsageError(
                f"{v.relation} is declared with key {prior.key!r} and with key {v.key!r}; a relation has one key"
            )
        merged[v.relation] = ViewDecl(
            relation=v.relation, key=v.key, columns=prior.columns + [c for c in v.columns if c not in prior.columns]
        )
    return list(merged.values())


def world_views(views: Sequence[View], workflows: Sequence[Workflow]) -> list[ViewDecl]:
    """Every relation an endpoint reads, its registered `views` and its
    workflows' case relations, merged (merge_views). Raises if two of them key a
    relation differently."""
    return merge_views([v.decl() for v in views] + [cv for w in workflows if (cv := w.case_view()) is not None])


def check_workflows(action: Action[Any, Any]) -> list[Workflow]:
    """The virtual workflow that evaluates an action's check. Its cases are
    effects, its input is {effect_id, args}, and its body returns a bool. A
    check may read any view the endpoint registers."""
    fn = action._hold_while
    if fn is None:
        return []
    wf = Workflow(f"hold:{action.name}", children=())
    wf._check = CheckDecl(kind="hold", action=action.name)

    @wf.run
    async def check(ctx: Any, inp: Any) -> bool:
        result = await _maybe_await(fn(ctx, action.decode_args(inp["args"])))
        if not isinstance(result, bool):
            raise UsageError(f"{action.name}.hold_while must return a bool")
        return result

    return [wf]


def undo_workflows(actions: Sequence[Action[Any, Any]]) -> list[Workflow]:
    """The virtual workflow `undo:<action>` of each action with an undo. Its
    cases are the action's confirmed effects that no case declares anymore,
    keyed by effect ID, with input {effect_id, args, result}. Its body declares
    the undo with `compensates=` set, and returns once it confirms. The case
    ends once its effect is compensated."""
    out = []
    for a in dict.fromkeys(actions):
        if a.undo is None:
            continue
        wf = Workflow(f"undo:{a.name}", children=())
        wf._undo_of = UndoDecl(action=a.name)

        def body(a: Action[Any, Any]) -> Any:
            async def undo(ctx: Any, inp: Any) -> None:
                assert a.undo is not None
                await ctx._declare(a.undo, a.undo_of(inp["args"], inp["result"]), compensates=inp["effect_id"])

            return undo

        wf.run(body(a))
        out.append(wf)
    return out
