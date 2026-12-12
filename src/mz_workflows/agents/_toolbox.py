"""A toolbox: the tool specs of a list of entries, and the running of the calls a model makes."""

from __future__ import annotations

import json
from collections.abc import Sequence
from typing import TYPE_CHECKING, Any

from mz_workflows.agents._entries import Approval, Entry, Maintain, ModelError, Request, _Effect, entry_of
from mz_workflows.agents._policy import Guarded
from mz_workflows.protocol import wire
from mz_workflows.sdk._pending import EffectHandle
from mz_workflows.sdk.errors import NeedKeys, Suspend, UsageError
from mz_workflows.sdk.jsonable import to_json

if TYPE_CHECKING:
    from mz_workflows.sdk._fold import ReplayCtx
    from mz_workflows.sdk.ctx import Ctx


def _sorted(value: Any) -> Any:
    if isinstance(value, dict):
        return {k: _sorted(value[k]) for k in sorted(value)}
    if isinstance(value, (list, tuple)):
        return [_sorted(v) for v in value]
    return value


def as_text(content: Any) -> str:
    """What a tool told the model, as the text of a tool result: text as it is, anything else as
    JSON with sorted keys. A number the engine holds exactly, such as 0.4 read from a `numeric`
    column or recorded in a tool's answer, is written as that number, not as a string."""
    return content if isinstance(content, str) else wire.dumps(_sorted(content))


def tool_result(tool_use_id: Any, result: dict[str, Any]) -> dict[str, Any]:
    """The `tool_result` block for one call, from what `Toolbox.call` returned for it. It carries
    the grant the content was read under, if any, so a later turn can withdraw it."""
    block = {"type": "tool_result", "tool_use_id": tool_use_id, "content": as_text(result["content"])}
    if result.get("is_error"):
        block["is_error"] = True
    if "permit" in result:
        block["permit"] = result["permit"]
    return block


class Toolbox:
    """The entries one run of a body offers a model.

        kit = Toolbox([Read(orders, key=ctx.key, fields=("status",)), track,
                       Maintain(hold, bind={"order_id": ctx.key})])
        kit.specs()                               # what to show the model
        result = await kit.call(ctx, name, args)  # one tool call the model made
        await kit.declare(ctx)                    # once the model is done

    Build one per run of the body. It holds the effects the model asked for in this run: `Maintain`
    and `Commit` calls are recorded, and `declare` declares them, the last request for each
    business key. Nothing is declared while the model is still deciding, so a run that waits for
    a model turn holds what earlier runs declared and sends nothing new.

    Raises UsageError for a bare view or action, an entry with no description, or two entries
    with one name."""

    def __init__(self, entries: Sequence[Any]) -> None:
        self.entries: dict[str, Entry] = {}
        for item in entries:
            entry = entry_of(item)
            if entry.name in self.entries:
                raise UsageError(f"two entries are named {entry.name!r}: pass name= to one of them")
            self.entries[entry.name] = entry
        self._requests: dict[tuple[str, str], Request] = {}
        self._refused: dict[str, int] = {}  # Approval name -> how often a person turned it down this invocation.
        self.states: dict[str, Any] = {}  # Function entry name -> the state its last call returned, as JSON.

    def describe(self) -> Any:
        """What the entries are, as JSON, in order. Raises Opaque when one cannot be described."""
        return [e.describe() for e in self.entries.values()]

    def state(self) -> dict[str, Any]:
        """What the toolbox has gathered, as JSON: the requests, the approvals turned down and the
        function entries' states. `load` restores it."""
        return {
            "requests": [[r.entry.name, to_json(r.args), r.key] for r in self._requests.values()],
            "refused": dict(self._refused),
            "states": dict(self.states),
        }

    def load(self, state: dict[str, Any]) -> None:
        """Restores what `state` says the toolbox had gathered, in place of what it holds."""
        self._requests = {}
        for name, args, key in state.get("requests") or []:
            entry = self.entries[name]
            assert isinstance(entry, _Effect)
            self._requests[(entry.action.name, key)] = Request(entry, entry._args_type.model_validate(args), key)
        self._refused = dict(state.get("refused") or {})
        self.states = dict(state.get("states") or {})

    def specs(self) -> list[dict[str, Any]]:
        """The tool specs, `{"name", "description", "input_schema"}` each, in entry order, with each
        tool's arguments in the order they were declared. The same entries give the same specs on
        every run: they are part of each model turn's request."""
        return json.loads(json.dumps([e.spec() for e in self.entries.values()]))

    @property
    def requests(self) -> list[Request]:
        """The effects the model has asked for so far, in the order `declare` declares them."""
        return list(self._requests.values())

    async def call(self, ctx: Ctx | ReplayCtx, name: str, arguments: Any) -> dict[str, Any]:
        """Runs one tool call a model made. Returns `{"content": ..., "is_error": bool}`, with
        `"permit"` when the content was read under a `Policy` grant.

        Everything a model can cause is an error result it can read and correct: an unknown name,
        arguments that do not validate, a key that is not one, a failed `@observable` call, a call a
        reviewer did not approve. Raises UsageError for the author's mistakes only."""
        entry = self.entries.get(name)
        if entry is None:
            return {"content": f"There is no tool named {name!r}.", "is_error": True}
        try:
            told = await entry.run(self, ctx, arguments)
            if isinstance(told, Guarded):  # Read under a grant: the result carries which, to withdraw it later.
                return {"content": told.content, "is_error": False, "permit": told.permit.tag()}
            return {"content": told, "is_error": False}
        except ModelError as e:
            return {"content": str(e), "is_error": True}

    async def call_all(self, ctx: Ctx | ReplayCtx, calls: Sequence[tuple[str, Any]]) -> list[dict[str, Any]]:
        """Runs the calls of one model turn, `(name, arguments)` each, and returns their results in
        order. Every call is looked up even after one waits, so the reads, `@observable` calls and
        approvals of a turn are asked for together, in one pass through the engine."""
        results: list[dict[str, Any]] = []
        missing: list[str] = []
        waiting: list[str] = []
        for name, arguments in calls:
            try:
                results.append(await self.call(ctx, name, arguments))
            except NeedKeys as e:
                missing += [k for k in e.keys if k not in missing]
            except Suspend as e:
                waiting += [k for k in e.keys if k not in waiting]
        if missing:
            raise NeedKeys(missing)
        if waiting:
            raise Suspend(waiting)
        return results

    def discard(self) -> None:
        """Forgets the effects the model asked for, for a model that did not finish. A `declare`
        after it declares none of them, and still guards what that takes back."""
        self._requests.clear()

    async def declare(self, ctx: Ctx) -> list[EffectHandle[Any]]:
        """Declares the effects the model asked for, with `ctx.maintain` or `ctx.commit`, and returns
        their handles. Await it once the model is done. A body that acts on an effect's outcome
        reads `confirmed` on its handle and returns. Awaiting a handle keeps
        the run pending, which holds what earlier runs declared: an effect that replaces another
        would then never be sent.

        Then it guards what the model no longer asks for. A `Maintain(retract=...)` entry whose
        effect happened and is not among the requests is kept unless its guard lets it go: a rule
        decides at once, and an approval is asked and holds the run while a person decides.

        A `Maintain` entry's effect is declared with `ctx.maintain`, which raises UsageError in a
        step: a step decides once, so its effect could not follow the model's later decisions."""
        guards = [e for e in self.entries.values() if isinstance(e, Maintain) and e.retract is not None]
        if not self._requests and not guards:
            return []  # Nothing to declare: a toolbox of reads may end in a `ctx.fold` transition.
        handles = [r.entry.declare(ctx, r.args) for r in self._requests.values()]
        if not guards:
            return handles
        asked: list[tuple[Any, Any]] = []
        keep: list[Any] = []
        for dropped in ctx.retracting():
            entry = next((g for g in guards if g.owns(dropped)), None)
            if entry is None or not dropped.happened:
                continue  # Not sent yet: withdrawing it takes nothing back.
            guard = entry.retract
            if guard is None:
                continue  # `guards` holds only entries with a `retract=`.
            if not isinstance(guard, Approval):
                if not guard(dropped.args):
                    keep.append(dropped)
            elif guard.when is None or guard.when(dropped.args):
                shown = {"tool": entry.name, "release": to_json(dropped.args)}
                label = "/".join(str(shown["release"][k]) for k in entry.action.key)
                name = f"{entry.name}:release:{label}"
                asked.append((dropped, ctx.approval(name, show=shown, queue=guard.queue, timeout=guard.timeout)))
        if asked:
            decisions = await ctx.all(*(request for _, request in asked))
            keep += [d for (d, _), answer in zip(asked, decisions, strict=True) if answer.outcome != "approved"]
        if keep:
            ctx.keep(keep)
        return handles

    def _record(self, request: Request) -> bool:
        """Records a request, in place of an earlier one for the same business key. Returns whether
        it replaced one: the engine has one version of a key per run, so the last call wins."""
        ident = (request.entry.action.name, request.key)
        replaced = self._requests.pop(ident, None) is not None
        self._requests[ident] = request
        return replaced
