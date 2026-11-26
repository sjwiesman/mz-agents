"""The entries of a model's tool list: `Read`, `Call`, `Maintain`, `Commit` and plain functions."""

from __future__ import annotations

import copy
import inspect
import json
import re
import typing
from collections.abc import Callable, Mapping, Sequence
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any

from pydantic import BaseModel, ConfigDict, TypeAdapter, ValidationError, create_model

from mz_agents.agent._policy import Guarded, Permit
from mz_agents.protocol.identity import commit_effect_id, effect_key
from mz_agents.protocol.keys import outcome_key
from mz_agents.sdk._round import ABSENT
from mz_agents.sdk.declarations import Action, Tool, View
from mz_agents.sdk.errors import Suspend, ToolError, UsageError
from mz_agents.sdk.jsonable import json_schema, to_json

if TYPE_CHECKING:
    from mz_agents.agent._toolbox import Toolbox
    from mz_agents.sdk.ctx import Ctx

_UNSET: Any = object()
NESTED: ContextVar[bool] = ContextVar("mz_agents_nested_agent", default=False)
_NAME = re.compile(r"[A-Za-z0-9_-]{1,64}")

MAINTAINED = "Call once. It is undone automatically if the facts change and you would no longer choose it."
COMMITTED = "Happens once and is not taken back. A later call with other content changes nothing once it is sent."


class ModelError(Exception):
    """Something the model did that it can correct: the toolbox answers it with an error result."""


class Refused(Exception):
    """Raise from a function entry, or return its message from a `check=`, to refuse a call the
    model made. The model is told the message as an error result and may try something else."""


@dataclass(frozen=True)
class Approval:
    """Ask a person before an effect entry's request is recorded.

    queue    the approval queue (`Client.approvals(queue)`).
    timeout  how long to wait. A request that times out is treated as not approved.
    when     `(args) -> bool`: ask only when it returns True, for the full args the effect would have.
    """

    queue: str = "default"
    timeout: timedelta | None = None
    when: Callable[[Any], bool] | None = None


def model_name(declared: str) -> str:
    """A declared name as a model sees it: every character a tool name may not hold becomes `_`."""
    return re.sub(r"[^A-Za-z0-9_-]", "_", declared)


def _function_name(decl: Any) -> str:
    """The name of the function a `@tool` or `@action` decorates: the name its author reads in the
    tool list. The declared name, such as `payments.hold`, names it to the engine."""
    return getattr(inspect.unwrap(decl), "__name__", decl.name)


def _errors(e: ValidationError) -> str:
    return "; ".join(f"{'.'.join(str(p) for p in err['loc']) or 'arguments'}: {err['msg']}" for err in e.errors())


def _object_schema(model: type[BaseModel]) -> dict[str, Any]:
    schema = dict(model.model_json_schema())
    schema.pop("title", None)
    schema.setdefault("properties", {})
    return schema


def _args_model(name: str, fields: Mapping[str, tuple[Any, Any]]) -> type[BaseModel]:
    """A pydantic model of the arguments a model supplies. Unknown arguments are refused."""
    return create_model(name, __config__=ConfigDict(extra="forbid"), **fields)  # type: ignore[call-overload]


class Entry:
    """One item of a model's tool list. Build entries in the body, per run: what they bind comes
    from the case."""

    name: str
    description: str

    def _named(self, name: str | None, default: str, description: str | None, what: str) -> None:
        self.name = model_name(default) if name is None else name
        if _NAME.fullmatch(self.name) is None:
            raise UsageError(f"{what}: {self.name!r} is not a tool name (letters, digits, _ and -, at most 64)")
        if not description or not description.strip():
            raise UsageError(
                f"{what}: no description. A model cannot use a tool it has no description of: "
                f"pass description= to the entry or to the declaration"
            )
        self.description = description.strip()

    def input_schema(self) -> dict[str, Any]:
        raise NotImplementedError

    async def run(self, kit: Toolbox, ctx: Ctx, arguments: Any) -> Any:
        """What the model is told. Raises ModelError for what the model can correct."""
        raise NotImplementedError

    def spec(self) -> dict[str, Any]:
        return {"name": self.name, "description": self.description, "input_schema": self.input_schema()}


class Read(Entry):
    """Offers a view to a model: the model supplies a row's key and is told the row.

        Read(orders, where={"customer_id": ticket.customer_id}, fields=("status", "total_cents"))
        Read(shipments, key=ctx.key)

    key          binds the key: the model supplies nothing. A single-row view takes no key either.
    where        field values a row must have. A row that does not match reads as absent.
    fields       the fields the model is told. Default: every field of the row model. Only these
                 and the `where` fields are read, so only they re-run the body.
    missing      what the model is told for an absent or refused row.
    result       `(row) -> value`: shapes what the model is told. With `fields`, the row holds
                 only those and the `where` fields.
    permit       `(key) -> Permit`: the grant of a `Policy` that reading the row with this key
                 needs. Without the grant the model is told `missing`, as for an absent row, and
                 the row is not read. A policy change re-runs the body, and in a conversation
                 what was read under a grant that has gone is withdrawn from later turns.
    key_type     the type of the key the model supplies. A view's key is not in its row model.
    name         the tool's name to the model. Default: the relation's last part, `orders` for
                 `support.orders`.
    description  what a row is. Default: the view's `description=`.
    """

    def __init__(
        self,
        view: View[Any],
        *,
        key: Any = _UNSET,
        where: Mapping[str, Any] | None = None,
        fields: Sequence[str] | None = None,
        missing: Any = "no such row",
        result: Callable[[Any], Any] | None = None,
        permit: Callable[[Any], Permit] | None = None,
        key_type: Any = str,
        name: str | None = None,
        description: str | None = None,
    ) -> None:
        if not isinstance(view, View):
            raise UsageError(f"Read takes a view, not {view!r}")
        what = f"Read({view.relation})"
        self.view, self.where, self.missing, self.result = view, dict(where or {}), missing, result
        self._named(name, view.relation.rsplit(".", 1)[-1], description or view.description, what)
        columns = view.columns
        self.fields = columns if fields is None else tuple(fields)
        unknown = [f for f in (*self.fields, *self.where) if f not in columns]
        if unknown:
            raise UsageError(f"{what}: {unknown} are not fields of {view.row.__name__} {list(columns)}")
        self._read = tuple(dict.fromkeys([*self.fields, *self.where]))
        if view.key is None and key is not _UNSET:
            raise UsageError(f"{what}: a single-row view takes no key")
        self.key = key
        self._bound = view.key is None or key is not _UNSET
        self._key_type: TypeAdapter[Any] = TypeAdapter(key_type)
        self._key_schema = json_schema(key_type)
        self.permit = permit

    def input_schema(self) -> dict[str, Any]:
        if self._bound:
            return {"type": "object", "properties": {}, "additionalProperties": False}
        column = typing.cast(str, self.view.key)
        return {
            "type": "object",
            "properties": {column: dict(self._key_schema)},
            "required": [column],
            "additionalProperties": False,
        }

    async def run(self, kit: Toolbox, ctx: Ctx, arguments: Any) -> Any:
        key = None if self.view.key is None else self.key
        if not self._bound:
            column = typing.cast(str, self.view.key)
            if not isinstance(arguments, dict) or set(arguments) != {column}:
                raise ModelError(f"pass exactly one argument, {column}")
            try:
                key = self._key_type.validate_python(arguments[column])
            except ValidationError as e:
                raise ModelError(f"{column}: {_errors(e)}") from e
            if key is None or str(key) == "":
                raise ModelError(f"{column} must not be empty")
        permit = None if self.permit is None else self.permit(key)
        if permit is not None and not permit.granted(ctx):
            return self.missing  # Before the row is read: a row the model may not see is no dependency.
        row = ctx.read(self.view, key, fields=self._read)
        if row is None or any(getattr(row, f) != v for f, v in self.where.items()):
            return self.missing
        if self.result is not None:
            told = to_json(self.result(row), allow_sets=True)
        else:
            # Every field, also one at its default: the model must see `open_chargeback: false`.
            told = to_json({f: getattr(row, f) for f in self.fields})
        return told if permit is None else Guarded(told, permit)


class Call(Entry):
    """Offers a `@tool` to a model. A bare `@tool` in a tool list is `Call(tool)`.

        Call(track_parcel, bind={"carrier": shipment.carrier}, expire_after=timedelta(minutes=10))

    bind          fixes parameters by name. The model does not see them.
    expire_after  and `timeout`: as for `ctx.tool`.
    show_errors   tell the model the tool's own error text. By default it is told only that the
                  call failed, and the text is logged: an error may hold what a model should not see.
    name          the tool's name to the model. Default: the name of the function `@tool` decorates.
    description   what the tool looks up. Default: the tool's `description=`.

    A tool from `McpServer.read_tools()` takes the server's arguments object, and its schema and
    description come from the server's listing. `bind` fixes top-level arguments of that object.
    """

    def __init__(
        self,
        tool: Tool[..., Any],
        *,
        bind: Mapping[str, Any] | None = None,
        expire_after: timedelta | None = None,
        timeout: timedelta | None = None,
        show_errors: bool = False,
        name: str | None = None,
        description: str | None = None,
    ) -> None:
        if not isinstance(tool, Tool):
            raise UsageError(f"Call takes a @tool, not {tool!r}")
        what = f"Call({tool.name})"
        self.tool, self.bind = tool, dict(bind or {})
        self.expire_after, self.timeout, self.show_errors = expire_after, timeout, show_errors
        # An MCP tool carries the server's listing: its schema is the server's, not a signature's.
        self._mcp = getattr(tool, "spec", None)
        default = _function_name(tool) if self._mcp is None else self._mcp.name
        self._named(name, default, description or tool.description, what)
        if self._mcp is not None:
            # The server's arguments object, less the properties the case binds.
            schema = copy.deepcopy(dict(self._mcp.input_schema))
            properties = schema.get("properties") or {}
            unknown = [b for b in self.bind if b not in properties]
            if unknown:
                raise UsageError(f"{what}: {unknown} are not arguments of the MCP tool {list(properties)}")
            for b in self.bind:
                del properties[b]
            if "required" in schema:
                schema["required"] = [r for r in schema["required"] if r not in self.bind]
            self._schema = schema
            return
        # `with_body` swaps the body for a test script: the parameters are the declared body's.
        params = list(inspect.signature(inspect.unwrap(tool)).parameters.values())
        types = tool.param_types
        self._params = [p.name for p in params]
        self._defaults = {p.name: p.default for p in params if p.default is not inspect.Parameter.empty}
        unknown = [b for b in self.bind if b not in self._params]
        if unknown:
            raise UsageError(f"{what}: {unknown} are not parameters of the tool {self._params}")
        fields = {
            p.name: (Any if t is inspect.Parameter.empty else t, self._defaults.get(p.name, ...))
            for p, t in zip(params, types, strict=True)
            if p.name not in self.bind
        }
        self._model = _args_model(f"{self.name}_args", fields)
        self._chosen = list(fields)

    def input_schema(self) -> dict[str, Any]:
        if self._mcp is not None:
            return self._schema
        return _object_schema(self._model)

    async def run(self, kit: Toolbox, ctx: Ctx, arguments: Any) -> Any:
        if self._mcp is not None:
            if not isinstance(arguments, dict):
                raise ModelError("arguments must be an object")
            fixed = [b for b in self.bind if b in arguments]
            if fixed:
                raise ModelError(f"{fixed} are not arguments of this tool")
            args: list[Any] = [{**arguments, **self.bind}]
        else:
            try:
                chosen = self._model.model_validate(arguments)
            except ValidationError as e:
                raise ModelError(_errors(e)) from e
            values = {**{f: getattr(chosen, f) for f in self._chosen}, **self.bind}
            args = [values[p] for p in self._params]
        try:
            answer = await ctx.tool(self.tool, *args, expire_after=self.expire_after, timeout=self.timeout)
        except ToolError as e:
            if self.show_errors:
                raise ModelError(str(e)) from e
            ctx.log(f"{self.name} failed", level="warning", error=str(e))
            raise ModelError("the call failed") from e
        return to_json(answer, allow_sets=True)


@dataclass
class Request:
    """An effect a model asked for, recorded until the loop ends and `Toolbox.declare` declares it."""

    entry: _Effect
    args: Any
    key: str


class _Effect(Entry):
    mode: str
    sentence: str
    told: str

    def __init__(
        self,
        action: Action[Any, Any],
        *,
        bind: Mapping[str, Any] | None,
        model_chooses_key: Sequence[str],
        approval: Approval | str | None,
        check: Callable[[Any], str | None] | None,
        permit: Callable[[Any], Permit] | None,
        name: str | None,
        description: str | None,
    ) -> None:
        self.permit = permit
        kind = type(self).__name__
        if not isinstance(action, Action):
            raise UsageError(f"{kind} takes an action, not {action!r}")
        what = f"{kind}({action.name})"
        self.action, self.bind, self.check = action, dict(bind or {}), check
        self.approval = Approval(approval) if isinstance(approval, str) else approval
        args_type = action.args_type
        if not (isinstance(args_type, type) and issubclass(args_type, BaseModel)):
            raise UsageError(f"{what}: the action's args must be a pydantic model to be offered to a model")
        self._args_type = args_type
        fields = args_type.model_fields
        unknown = [b for b in self.bind if b not in fields]
        if unknown:
            raise UsageError(f"{what}: {unknown} are not fields of {args_type.__name__} {list(fields)}")
        aliased = [b for b in self.bind if fields[b].alias is not None]
        if aliased:
            raise UsageError(f"{what}: {aliased} have an alias and cannot be bound")
        self.chosen = [f for f in fields if f not in self.bind]
        free = [k for k in action.key if k not in self.bind]
        stray = [k for k in model_chooses_key if k not in free]
        if stray:
            raise UsageError(f"{what}: model_chooses_key={stray} are not unbound fields of the key {list(action.key)}")
        unstated = [k for k in free if k not in model_chooses_key]
        if unstated:
            raise UsageError(
                f"{what}: the key fields {unstated} are not bound. The business key says which object the effect "
                f"acts on, and the case fixes it: bind them, or list them in model_chooses_key= to let the model "
                f"choose which objects to act on"
            )
        if model_chooses_key and not action.budgets:
            raise UsageError(
                f"{what}: model_chooses_key= lets the model make as many effects as it can name keys, so the "
                f"action must declare a budget="
            )
        base = description or action.description
        self._named(name, _function_name(action), base, what)
        self.description = f"{self.description} {self.sentence}"
        self._model = _args_model(
            f"{self.name}_args", {f: (fields[f].annotation, copy.copy(fields[f])) for f in self.chosen}
        )

    def input_schema(self) -> dict[str, Any]:
        return _object_schema(self._model)

    def _full(self, values: Mapping[str, Any]) -> Any:
        """The action's args: what the model chose with the bound values over it."""
        try:
            return self._args_type.model_validate({**values, **self.bind})
        except ValidationError as e:
            if any(err["loc"] and err["loc"][0] in self.bind for err in e.errors()):
                raise UsageError(f"{type(self).__name__}({self.action.name}): a bound value is invalid: {e}") from e
            raise ModelError(_errors(e)) from e

    async def run(self, kit: Toolbox, ctx: Ctx, arguments: Any) -> Any:
        try:
            chosen = self._model.model_validate(arguments)
        except ValidationError as e:
            raise ModelError(_errors(e)) from e
        args = self._full({f: getattr(chosen, f) for f in self.chosen})
        if self.check is not None and (refusal := self.check(args)):
            raise ModelError(refusal)
        if self.permit is not None and not self.permit(args).granted(ctx):
            raise ModelError("You are not permitted to do that.")
        dumped = to_json(args)
        key = json.dumps([dumped[k] for k in self.action.key], sort_keys=True, default=str)
        used: Any = None
        ask = self.approval
        if ask is not None and (ask.when is None or ask.when(args)):
            args, used = await self._approved(kit, ctx, ask, args, dumped, key)
        replaced = kit._record(Request(self, args, key))
        # What the model is told never depends on whether the effect has happened: a result that
        # changed when it did would ask the model again for every turn after this one.
        told = {"status": "queued", "note": self.told}
        if replaced:
            told["replaced"] = "This replaces your earlier request for the same thing."
        if used is not None:
            told["edited_by_reviewer"] = used
        return told

    async def _approved(
        self, kit: Toolbox, ctx: Ctx, ask: Approval, args: Any, dumped: dict[str, Any], key: str
    ) -> tuple[Any, Any]:
        """Asks a person. Returns the args to use, and what a reviewer's edit changed them to."""
        # The ordinal tells a revised call after a rejection from the call that was rejected: one
        # run may not ask one name with different material. It is the same on every replay.
        n = kit._ask(self.name, key)
        label = "/".join(str(dumped[k]) for k in self.action.key)
        name = f"{self.name}:{label}:{n}"
        settled = self._settled(ctx, args)
        request = ctx.approval(
            name,
            show={"tool": self.name, "args": dumped, "chosen_by_model": sorted(self.chosen)},
            material=("tool", "args"),
            queue=ask.queue,
            timeout=ask.timeout,
        )
        try:
            decision = await request
        except Suspend:
            if not settled:
                raise
            # The effect already happened for this case, so the engine sends nothing for other args.
            # An answer already given is read as always. A new question would ask a person to
            # approve something that will never be sent, so it is not asked.
            ctx._round.approvals.pop((ctx._round.scope, name), None)
            return args, None
        if decision.outcome == "approved":
            return args, None
        note = f" The reviewer wrote: {decision.note}" if decision.note else ""
        if decision.outcome != "edited":
            raise ModelError(f"The call was not made: a reviewer answered {decision.outcome}.{note}")
        # An edit replaces all of what was shown. Only what the model chose may differ: an edit to a
        # bound field would move the effect to another object.
        edited = decision.edited.get("args", decision.edited) if isinstance(decision.edited, dict) else None
        moved = None if edited is None else [b for b in self.bind if edited.get(b) != dumped.get(b)]
        try:
            if edited is None or moved:
                raise ModelError("the edit changed a field the case fixes")
            revised = self._full({f: edited[f] for f in self.chosen if f in edited})
        except ModelError as e:
            ctx.log(f"{self.name}: a reviewer's edit was refused", level="warning", reason=str(e), fields=moved)
            raise ModelError(f"The call was not made: a reviewer's edit could not be used.{note}") from e
        return revised, {f: to_json(revised)[f] for f in self.chosen}

    def declare(self, ctx: Ctx, args: Any) -> Any:
        raise NotImplementedError

    def _settled(self, ctx: Ctx, args: Any) -> bool:
        """Whether the effect these args ask for can no longer be sent for this case."""
        return False


class Maintain(_Effect):
    """Offers an action to a model as a maintained effect: it stands while the model keeps choosing
    it across runs, and is undone when a later run's model no longer does.

        Maintain(hold, bind={"invoice_id": ctx.key})

    bind               fixes fields of the action's args. The model does not see them. Every field of
                       the action's `key=` must be bound, or listed in `model_chooses_key`.
    model_chooses_key  key fields the model supplies. The action must declare a `budget=`.
    approval           an Approval, or a queue name: ask a person before the request is recorded.
    check              `(args) -> str | None`: a message refuses the call, and the model is told it.
    permit             `(args) -> Permit`: the grant of a `Policy` the request needs. Without it the
                       model is told it is not permitted. This is asked when the model asks:
                       `Policy.guard` on the action asks again when the effect would be sent.
    retract            guards taking the effect back. Without it, an effect that happened is undone
                       as soon as a run's model no longer asks for it. An Approval, or a queue name,
                       asks a person first: the effect stands while they decide, and unless they
                       approve. A function `(args) -> bool` decides by rule: True lets it go, False
                       keeps it.
    redo_on_change     needed when the model supplies a field that is part of the effect's identity
                       and the action has no `update=`: a model asked again that sets it
                       differently makes another version of the effect, and the engine undoes the
                       old one before it sends the new. Wording, such as a reason, belongs in the
                       action's `detail=`, and then needs none of this.
    commit_after       and `commit_at`: as for `ctx.maintain`.
    name               the tool's name to the model. Default: the name of the function `@action`
                       decorates.
    description        what the effect does. Default: the action's `description=`.

    The request is recorded, not declared: `Toolbox.declare` (which `run_agent` calls when the loop
    ends) declares the last request for each business key.
    """

    mode = "maintain"
    sentence = MAINTAINED
    told = "Not confirmed: it is sent after this conversation ends."

    def __init__(
        self,
        action: Action[Any, Any],
        *,
        bind: Mapping[str, Any] | None = None,
        model_chooses_key: Sequence[str] = (),
        approval: Approval | str | None = None,
        check: Callable[[Any], str | None] | None = None,
        permit: Callable[[Any], Permit] | None = None,
        retract: Approval | str | Callable[[Any], bool] | None = None,
        redo_on_change: bool = False,
        commit_after: timedelta | None = None,
        commit_at: datetime | None = None,
        name: str | None = None,
        description: str | None = None,
    ) -> None:
        super().__init__(
            action,
            bind=bind,
            model_chooses_key=model_chooses_key,
            approval=approval,
            check=check,
            permit=permit,
            name=name,
            description=description,
        )
        self.commit_after, self.commit_at = commit_after, commit_at
        self.retract = Approval(retract) if isinstance(retract, str) else retract
        what = f"Maintain({action.name})"
        if action.undo is None:
            raise UsageError(f"{what}: the action declares no undo=; use Commit")
        free = [f for f in self.chosen if f not in action.detail]
        if free and action.update is None and not redo_on_change:
            raise UsageError(
                f"{what}: the model supplies {free}, which are part of the effect's identity, and the action "
                f"has no update=. A model that words such an argument differently when asked again makes the "
                f"engine undo the effect and send it again. List wording such as a reason in the action's "
                f"detail=, give the action an update=, bind the fields, or pass redo_on_change=True to accept the "
                f"undo and redo"
            )

    def declare(self, ctx: Ctx, args: Any) -> Any:
        return ctx.maintain(self.action, args, commit_after=self.commit_after, commit_at=self.commit_at)

    def owns(self, standing: Any) -> bool:
        """Whether a standing effect is one this entry asked for: its action, with the entry's bound values."""
        if standing.action != self.action.name:
            return False
        was = standing._declared.get("args") or {}
        return all(was.get(f) == v for f, v in to_json(self.bind).items())


class Commit(_Effect):
    """Offers an action to a model as a committed effect: it happens once for the case and is never
    taken back. Arguments as for `Maintain`, without `redo_on_change` and the commit times.

        Commit(email, bind={"invoice_id": ctx.key, "vendor_id": inv.vendor_id}, approval="ap")
    """

    mode = "commit"
    sentence = COMMITTED
    told = "Not confirmed: it is sent once, after this conversation ends. If one was already sent, nothing changes."

    def __init__(
        self,
        action: Action[Any, Any],
        *,
        bind: Mapping[str, Any] | None = None,
        model_chooses_key: Sequence[str] = (),
        approval: Approval | str | None = None,
        check: Callable[[Any], str | None] | None = None,
        permit: Callable[[Any], Permit] | None = None,
        name: str | None = None,
        description: str | None = None,
    ) -> None:
        super().__init__(
            action,
            bind=bind,
            model_chooses_key=model_chooses_key,
            approval=approval,
            check=check,
            permit=permit,
            name=name,
            description=description,
        )

    def declare(self, ctx: Ctx, args: Any) -> Any:
        return ctx.commit(self.action, args)

    def _settled(self, ctx: Ctx, args: Any) -> bool:
        # A committed effect has one ID per case and business key, whatever its args, and once it has
        # an outcome it is never sent again. Reading the outcome re-runs the body when the effect
        # confirms: a replay that asks the model nothing.
        _, args_json = ctx._effect_args(self.action, args)
        eid = commit_effect_id(self.action.name, effect_key(self.action.key, args_json), ctx.workflow.name, ctx.case_id)
        return ctx._round.probe([outcome_key(eid)])[0] is not ABSENT


class Function(Entry):
    """A plain function over `ctx` as an entry: `async def f(ctx, *, po_id: str) -> str`.

    Its name is the function's, its description the docstring, its arguments the parameters after
    `ctx`. It is the escape hatch for what the other entries cannot say: two reads merged into one
    answer, a result shaped by code. It gets the real `ctx`, so an effect it declares is declared
    at once, not when the loop ends. Raise `Refused` to tell the model the call was not made."""

    def __init__(self, fn: Callable[..., Any], *, name: str | None = None, description: str | None = None) -> None:
        what = f"function entry {getattr(fn, '__qualname__', fn)!r}"
        params = list(inspect.signature(fn).parameters.values())
        if not params:
            raise UsageError(f"{what}: its first parameter must be the ctx")
        try:
            hints = typing.get_type_hints(fn)
        except Exception as e:
            raise UsageError(f"{what}: cannot resolve its annotations ({e})") from e
        self.fn = fn
        self._named(name, fn.__name__, description or inspect.getdoc(fn), what)
        fields = {
            p.name: (hints.get(p.name, Any), ... if p.default is inspect.Parameter.empty else p.default)
            for p in params[1:]
        }
        self._model = _args_model(f"{self.name}_args", fields)
        self._chosen = list(fields)

    def input_schema(self) -> dict[str, Any]:
        return _object_schema(self._model)

    async def run(self, kit: Toolbox, ctx: Ctx, arguments: Any) -> Any:
        try:
            chosen = self._model.model_validate(arguments)
        except ValidationError as e:
            raise ModelError(_errors(e)) from e
        nested = NESTED.set(True)  # A run_agent the function calls is one agent inside another.
        try:
            out = self.fn(ctx, **{f: getattr(chosen, f) for f in self._chosen})
            if inspect.isawaitable(out):
                out = await out
        except Refused as e:
            raise ModelError(str(e)) from e
        except ToolError as e:
            ctx.log(f"{self.name} failed", level="warning", error=str(e))
            raise ModelError("the call failed") from e
        finally:
            NESTED.reset(nested)
        return to_json(out, allow_sets=True)


def entry_of(item: Any) -> Entry:
    """An item of a tool list as an entry. A bare `@tool` is a `Call`, a function a `Function`."""
    if isinstance(item, Entry):
        return item
    if isinstance(item, Tool):
        return Call(item)
    if isinstance(item, View):
        raise UsageError(
            f"{item.relation}: a bare view is not an entry. Write Read({item.relation}, ...) and say which "
            f"rows and fields the model may read: where=, key= and fields="
        )
    if isinstance(item, Action):
        raise UsageError(
            f"{item.name}: a bare action is not an entry. Write Maintain(...) if the effect should be taken "
            f"back when the reason for it goes away, or Commit(...) if it should not"
        )
    if callable(item):
        return Function(item)
    raise UsageError(f"{item!r} is not an entry: pass Read, Call, Maintain, Commit, a @tool or a function over ctx")
