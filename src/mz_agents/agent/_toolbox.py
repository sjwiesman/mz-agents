"""A toolbox: the tool specs of a list of entries, and the running of the calls a model makes."""

from __future__ import annotations

import json
from collections.abc import Sequence
from typing import TYPE_CHECKING, Any

from mz_agents.agent._entries import Entry, Maintain, ModelError, Request, entry_of
from mz_agents.sdk._pending import EffectHandle
from mz_agents.sdk.errors import NeedKeys, Suspend, UsageError

if TYPE_CHECKING:
    from mz_agents.sdk.ctx import Ctx


class Toolbox:
    """The entries one run of a body offers a model.

        kit = Toolbox([Read(orders, key=ctx.key), track, Maintain(hold, bind={"order_id": ctx.key})])
        kit.specs()                               # what to show the model
        result = await kit.call(ctx, name, args)  # one tool call the model made
        kit.declare(ctx)                          # once the model is done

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
        self._asked: dict[tuple[str, str], int] = {}

    def specs(self) -> list[dict[str, Any]]:
        """The tool specs, `{"name", "description", "input_schema"}` each, in entry order. The same
        entries give the same specs on every run: they are part of each model turn's request."""
        return json.loads(json.dumps([e.spec() for e in self.entries.values()], sort_keys=True))

    @property
    def requests(self) -> list[Request]:
        """The effects the model has asked for so far, in the order `declare` declares them."""
        return list(self._requests.values())

    async def call(self, ctx: Ctx, name: str, arguments: Any) -> dict[str, Any]:
        """Runs one tool call a model made. Returns `{"content": ..., "is_error": bool}`.

        Everything a model can cause is an error result it can read and correct: an unknown name,
        arguments that do not validate, a key that is not one, a failed `@tool` call, a call a
        reviewer did not approve. Raises UsageError for the author's mistakes only."""
        entry = self.entries.get(name)
        if entry is None:
            return {"content": f"There is no tool named {name!r}.", "is_error": True}
        if isinstance(entry, Maintain) and ctx._round.scope is not None:
            raise UsageError(
                f"Maintain({entry.action.name}) inside a step or an iteration: it is decided once and never "
                f"run again, so its effect could not follow the model's later decisions. Use Commit there, "
                f"or return a plan from the step and maintain from the body"
            )
        try:
            return {"content": await entry.run(self, ctx, arguments), "is_error": False}
        except ModelError as e:
            return {"content": str(e), "is_error": True}

    async def call_all(self, ctx: Ctx, calls: Sequence[tuple[str, Any]]) -> list[dict[str, Any]]:
        """Runs the calls of one model turn, `(name, arguments)` each, and returns their results in
        order. Every call is looked up even after one waits, so the reads, `@tool` calls and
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

    def declare(self, ctx: Ctx) -> list[EffectHandle[Any]]:
        """Declares the effects the model asked for, with `ctx.maintain` or `ctx.commit`, and returns
        their handles. Call it once the model is done. A body that needs an effect's outcome awaits
        its handle."""
        return [r.entry.declare(ctx, r.args) for r in self._requests.values()]

    def _record(self, request: Request) -> bool:
        """Records a request, in place of an earlier one for the same business key. Returns whether
        it replaced one: the engine has one version of a key per run, so the last call wins."""
        ident = (request.entry.action.name, request.key)
        replaced = self._requests.pop(ident, None) is not None
        self._requests[ident] = request
        return replaced

    def _ask(self, name: str, key: str) -> int:
        n = self._asked.get((name, key), 0) + 1
        self._asked[(name, key)] = n
        return n
