"""Extra workflows the endpoint makes by itself. It builds them from what you declared. One example
undoes an action.

The virtual workflows an Endpoint derives from its declarations, and the
merged relations it reads.

A check (`@action.hold_while`) runs as a workflow named `hold:<action>` whose
cases are effects. The undo of an action (`undo=`) runs as `undo:<action>`,
whose cases are orphaned effects. A revisit handler (`@wf.revisit`) runs as
`revisit:<wf>`. Each has a body wrapping the user's function.
"""

from __future__ import annotations

import inspect
from collections.abc import Mapping, Sequence
from typing import Any

from mz_agents.protocol.models import CheckDecl, RevisitDecl, UndoDecl, ViewDecl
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
                await ctx.act(a.undo, a.undo_of(inp["args"], inp["result"]), compensates=inp["effect_id"])

            return undo

        wf.run(body(a))
        out.append(wf)
    return out


def handler_workflows(wf: Workflow, actions: Mapping[str, Action[Any, Any]]) -> list[Workflow]:
    """The virtual workflow `revisit:<wf>` for `wf`'s revisit handler. It may
    start `wf`'s children. `actions` are the served actions, by name, for
    decoding effect args."""
    fn = wf._revisit
    if fn is None:
        return []

    def committed(e: Any) -> CommittedEffect[Any]:
        a = actions.get(e["action"])
        return CommittedEffect(
            effect_id=e["effect_id"],
            action=e["action"],
            state=e["state"],
            args=e["args"] if a is None else a.decode_args(e["args"]),
        )

    h = Workflow(f"revisit:{wf.name}", children=wf._children)
    h._revisit_of = RevisitDecl(workflow=wf.name)

    @h.run
    async def handle(ctx: Any, inp: Any) -> Any:
        return await _maybe_await(fn(ctx, Revisit(effects=[committed(e) for e in inp["effects"]])))

    return [h]
