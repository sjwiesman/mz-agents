"""The entries of a model's tool list: `Read`, `Observe`, `Maintain`, `Commit` and functions."""

from __future__ import annotations

import copy
import hashlib
import inspect
import json
import re
import typing
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any, Literal

from pydantic import BaseModel, ConfigDict, TypeAdapter, ValidationError, create_model

from mz_workflows.agents._describe import describe
from mz_workflows.agents._policy import Guarded, Permit
from mz_workflows.sdk._fold import ReplayCtx
from mz_workflows.sdk.declarations import Action, Observable, View
from mz_workflows.sdk.errors import ObservableError, UsageError
from mz_workflows.sdk.jsonable import json_schema, to_json

if TYPE_CHECKING:
    from mz_workflows.agents._toolbox import Toolbox
    from mz_workflows.sdk.ctx import Ctx

_UNSET: Any = object()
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


def approval_name(tool: str, material: Any, label: str | None = None) -> str:
    """The name of the approval a tool call asks: the tool, the business key's `label` when there is
    one, and a digest of the material the answer binds to. Equal material is one request, asked once
    however often the model makes the call. Other material is another request."""
    digest = hashlib.sha256(json.dumps(to_json(material), sort_keys=True, default=str).encode()).hexdigest()[:16]
    return f"{tool}:{digest}" if label is None else f"{tool}:{label}:{digest}"


def model_name(declared: str) -> str:
    """A declared name as a model sees it: every character a tool name may not hold becomes `_`."""
    return re.sub(r"[^A-Za-z0-9_-]", "_", declared)


def _function_name(decl: Any) -> str:
    """The name of the function a `@observable` or `@action` decorates: the name its author reads in the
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
    definitions: dict[str, Any] = dict(fields)
    return create_model(name, __config__=ConfigDict(extra="forbid"), **definitions)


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

    async def run(self, kit: Toolbox, ctx: Any, arguments: Any) -> Any:
        """What the model is told. Raises ModelError for what the model can correct."""
        raise NotImplementedError

    def spec(self) -> dict[str, Any]:
        return {"name": self.name, "description": self.description, "input_schema": self.input_schema()}

    def describe(self) -> Any:
        """What the entry is, as JSON: its kind and every setting it was built with, functions included
        with the values they capture. Raises Opaque when a setting cannot be described."""
        settings = {k: {"unset": True} if v is _UNSET else v for k, v in vars(self).items() if not k.startswith("_")}
        return {"kind": type(self).__qualname__, "settings": describe(settings)}


class _RowEntry(Entry):
    """What `Read` and `Peek` share: the model supplies a row's key and is told the row. `_peek` says which
    read it makes, `Rows.get` (a premise) or `Rows.peek` (no premise)."""

    _peek = False
    _kind = "Read"

    def __init__(
        self,
        view: View[Any],
        *,
        fields: Sequence[str],
        key: Any = _UNSET,
        where: Mapping[str, Any] | None = None,
        missing: Any = "no such row",
        result: Callable[[Any], Any] | None = None,
        permit: Callable[[Any], Permit] | None = None,
        name: str | None = None,
        description: str | None = None,
    ) -> None:
        if not isinstance(view, View):
            raise UsageError(f"{self._kind} takes a view, not {view!r}")
        what = f"{self._kind}({view.relation})"
        if isinstance(fields, str) or not fields:
            raise UsageError(f"{what}: fields= names the fields the model is told, as a sequence of at least one")
        self.view, self.where, self.missing, self.result = view, dict(where or {}), missing, result
        described = description or view.description
        if self._peek and described:
            described = (
                f"{described.strip()} The row may be out of date: it is read when the case runs for another "
                f"reason, and a change to it alone does not run the case again."
            )
        self._named(name, view.relation.rsplit(".", 1)[-1], described, what)
        columns = view.columns
        self.fields = tuple(fields)
        unknown = [f for f in (*self.fields, *self.where) if f not in columns]
        if unknown:
            raise UsageError(f"{what}: {unknown} are not fields of {view.row.__name__} {list(columns)}")
        self._read = tuple(dict.fromkeys([*self.fields, *self.where]))
        self.key = key
        self._bound = key is not _UNSET
        self._key_type: TypeAdapter[Any] = TypeAdapter(view.key_type)
        self._key_schema = json_schema(view.key_type)
        self.permit = permit

    def input_schema(self) -> dict[str, Any]:
        if self._bound:
            return {"type": "object", "properties": {}, "additionalProperties": False}
        column = self.view.key
        return {
            "type": "object",
            "properties": {column: dict(self._key_schema)},
            "required": [column],
            "additionalProperties": False,
        }

    async def run(self, kit: Toolbox, ctx: Any, arguments: Any) -> Any:
        key = self.key
        if not self._bound:
            column = self.view.key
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
        rows = ctx.rows(self.view, fields=self._read)
        row = rows.peek(key) if self._peek else rows.get(key)
        if row is None or any(getattr(row, f) != v for f, v in self.where.items()):
            return self.missing
        if self.result is not None:
            told = to_json(self.result(row), allow_sets=True)
        else:
            # Every field, also one at its default: the model must see `open_chargeback: false`.
            told = to_json({f: getattr(row, f) for f in self.fields})
        return told if permit is None else Guarded(told, permit)


class Read(_RowEntry):
    """Offers a view to a model: the model supplies a row's key and is told the row, read with
    `Rows.get`, so a change to it runs the case again and the model is asked again.

        Read(orders, where={"customer_id": ticket.customer_id}, fields=("status", "total_cents"))
        Read(shipments, key=ctx.key, fields=("status",))

    fields       the fields the model is told, required: more reach for a model is written at the entry.
                 Only these and the `where` fields are read, so only they run the body again. To keep a
                 noisy field from asking again, bucket it in `result`.
    key          binds the key: the model supplies nothing.
    where        field values a row must have. A row that does not match reads as absent.
    missing      what the model is told for an absent or refused row.
    result       `(row) -> value`: shapes what the model is told. The row holds only the `fields` and
                 the `where` fields.
    permit       `(key) -> Permit`: the grant of a `Policy` that reading the row with this key
                 needs. Without the grant the model is told `missing`, as for an absent row, and
                 the row is not read. A policy change re-runs the body, and in a conversation
                 what was read under a grant that has gone is withdrawn from later turns.
    name         the tool's name to the model. Default: the relation's last part, `orders` for
                 `support.orders`.
    description  what a row is. Default: the view's `description=`.

    One view may be offered as a `Read` for the fields the case follows and a `Peek` for those it does
    not, under two names.
    """


class Peek(_RowEntry):
    """Offers a view to a model as `Read` does, with the same arguments, but reads the row with
    `Rows.peek`: the model is told the row, and a change to it does not run the case again. The next run
    for another reason sends the changed row, and the model is asked again then. The description the
    model is given says the row may be out of date.

        Peek(customers, key=ctx.key, fields=("last_seen",), name="last_seen")

    Use it for a field the decision may lag on, such as a memory the case writes itself or a noisy
    timestamp, never for one it must follow (`Rows.peek`).
    """

    _peek = True
    _kind = "Peek"


class Observe(Entry):
    """Offers an `@observable` to a model. A bare `@observable` in a tool list is `Observe(observable)`.

        Observe(track_parcel, bind={"carrier": shipment.carrier}, expire_after=timedelta(minutes=10))

    bind          fixes parameters by name. The model does not see them.
    expire_after  and `timeout`: as for `ctx.observe`.
    show_errors   tell the model the observable's own error text. By default it is told only that the
                  call failed, and the text is logged: an error may hold what a model should not see.
    name          the tool's name to the model. Default: the name of the function `@observable` decorates.
    description   what the observable looks up. Default: its `description=`.

    An observable from `McpServer.observables()` takes the server's arguments object, and its schema and
    description come from the server's listing. `bind` fixes top-level arguments of that object.
    """

    def __init__(
        self,
        observable: Observable[..., Any],
        *,
        bind: Mapping[str, Any] | None = None,
        expire_after: timedelta | None = None,
        timeout: timedelta | None = None,
        show_errors: bool = False,
        name: str | None = None,
        description: str | None = None,
    ) -> None:
        if not isinstance(observable, Observable):
            raise UsageError(f"Observe takes an @observable, not {observable!r}")
        what = f"Observe({observable.name})"
        self.observable, self.bind = observable, dict(bind or {})
        self.expire_after, self.timeout, self.show_errors = expire_after, timeout, show_errors
        # An MCP tool carries the server's listing: its schema is the server's, not a signature's.
        self._mcp = getattr(observable, "spec", None)
        default = _function_name(observable) if self._mcp is None else self._mcp.name
        self._named(name, default, description or observable.description, what)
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
        params = list(inspect.signature(inspect.unwrap(observable)).parameters.values())
        types = observable.param_types
        self._params = [p.name for p in params]
        self._defaults = {p.name: p.default for p in params if p.default is not inspect.Parameter.empty}
        unknown = [b for b in self.bind if b not in self._params]
        if unknown:
            raise UsageError(f"{what}: {unknown} are not parameters of the observable {self._params}")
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

    async def run(self, kit: Toolbox, ctx: Any, arguments: Any) -> Any:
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
            answer = await ctx.observe(self.observable, *args, expire_after=self.expire_after, timeout=self.timeout)
        except ObservableError as e:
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
        check: Callable[..., str | None] | None,
        name: str | None,
        description: str | None,
    ) -> None:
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

    def _key(self, args: Any) -> str:
        dumped = to_json(args)
        return json.dumps([dumped[k] for k in self.action.key], sort_keys=True, default=str)

    async def run(self, kit: Toolbox, ctx: Any, arguments: Any) -> Any:
        try:
            chosen = self._model.model_validate(arguments)
        except ValidationError as e:
            raise ModelError(_errors(e)) from e
        args = self._full({f: getattr(chosen, f) for f in self.chosen})
        if refusal := self._refusal(kit, ctx, args):
            raise ModelError(refusal)
        used: Any = None
        ask = self.approval
        if ask is not None and (ask.when is None or ask.when(args)):
            args, used = await self._approved(kit, ctx, ask, args)
        replaced = kit._record(Request(self, args, self._key(args)))
        # What the model is told never depends on whether the effect has happened: a result that
        # changed when it did would ask the model again for every turn after this one.
        told = {"status": "queued", "note": self.told}
        if replaced:
            told["replaced"] = "This replaces your earlier request for the same thing."
        if used is not None:
            told["edited_by_reviewer"] = used
        return told

    def _show(self, args: Any) -> dict[str, Any]:
        """What a reviewer is shown: the args the effect is identified by under `args`, its `detail=`
        fields under `detail`, and which fields the model chose. The answer binds to the tool and
        `args`, so a reworded detail field reuses an answer already given."""
        dumped = to_json(args)
        show: dict[str, Any] = {"tool": self.name, "args": self.action.identity(dumped)}
        detail = {f: dumped[f] for f in self.action.detail if f in dumped}
        if detail:
            show["detail"] = detail
        show["chosen_by_model"] = sorted(self.chosen)
        return show

    async def _approved(self, kit: Toolbox, ctx: Any, ask: Approval, args: Any) -> tuple[Any, Any]:
        """Asks a person. Returns the args to use, and what a reviewer's edit changed them to. An edit
        is validated as the model's request is: its fields, then `check=`.

        A call after a person turned down equal material in this invocation is a new request: the
        model was told why and revised, perhaps only a `detail=` field, and a person reads the
        revision. Every replay turns down the same calls, so it names them the same."""
        show = self._show(args)
        dumped = to_json(args)
        label = "/".join(str(dumped[k]) for k in self.action.key)
        base = approval_name(self.name, {"tool": show["tool"], "args": show["args"]}, label)
        refused = kit._refused.get(base, 0)
        request = ctx.approval(
            base if refused == 0 else f"{base}:{refused + 1}",
            show=show,
            material=("tool", "args"),
            queue=ask.queue,
            timeout=ask.timeout,
        )
        if not request.answered and self._settled(ctx, args):
            # The effect already happened for this case, so the engine sends nothing for other args.
            # An answer already given is read as always. A new question would ask a person to
            # approve something that will never be sent, so it is not asked.
            return args, None
        decision = await request
        if decision.outcome == "approved":
            return args, None
        note = f" The reviewer wrote: {decision.note}" if decision.note else ""
        kit._refused[base] = refused + 1  # Undone below for an edit that is used.
        if decision.outcome != "edited":
            raise ModelError(f"The call was not made: a reviewer answered {decision.outcome}.{note}")
        # An edit replaces all of what was shown. Only what the model chose may differ: an edit to a
        # bound field would move the effect to another object.
        edited = None
        if isinstance(decision.edited, dict):
            shown = decision.edited.get("args", decision.edited)
            if isinstance(shown, dict):
                edited = {**shown, **(decision.edited.get("detail") or {})}
        moved = None if edited is None else [b for b in self.bind if b in edited and edited[b] != dumped.get(b)]
        try:
            if edited is None or moved:
                raise ModelError("the edit changed a field the case fixes")
            revised = self._full({f: edited.get(f, dumped.get(f)) for f in self.chosen})
            if refusal := self._refusal(kit, ctx, revised):
                raise ModelError(refusal)
        except ModelError as e:
            ctx.log(f"{self.name}: a reviewer's edit was refused", level="warning", reason=str(e), fields=moved)
            raise ModelError(f"The call was not made: a reviewer's edit could not be used.{note}") from e
        kit._refused[base] = refused
        return revised, {f: to_json(revised)[f] for f in self.chosen}

    def _refusal(self, kit: Toolbox, ctx: Any, args: Any) -> str | None:
        """What `check=` says of `args`: `check(ctx, args)`, or `check(ctx, args, states)` for a check
        that takes the state of every function entry, by name."""
        if self.check is None:
            return None
        if len(inspect.signature(self.check).parameters) >= 3:
            return self.check(ctx, args, dict(kit.states))
        return self.check(ctx, args)

    def declare(self, ctx: Ctx, args: Any) -> Any:
        raise NotImplementedError

    def _settled(self, ctx: Any, args: Any) -> bool:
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
    check              `(ctx, args) -> str | None`: a message refuses the call, and the model is
                       told it. It gets the ctx, so it may read: `Policy.check` makes one that
                       needs a grant. It is asked when the model asks: `Policy.guard` on the
                       action asks again when the effect would be sent.
    retract            guards taking the effect back. Without it, an effect that happened is undone
                       as soon as a run's model no longer asks for it. An Approval, or a queue name,
                       asks a person first: the effect stands while they decide, and unless they
                       approve. A function `(args) -> bool` decides by rule: True lets it go, False
                       keeps it.
    commit_after       and `commit_at`: as for `ctx.maintain`.
    name               the tool's name to the model. Default: the name of the function `@action`
                       decorates.
    description        what the effect does. Default: the action's `description=`.

    The request is recorded, not declared: `Toolbox.declare` (which `run_agent` calls when the loop
    ends) declares the last request for each business key.
    """

    mode = "maintain"
    sentence = MAINTAINED
    told = "Not confirmed: it is sent once you are done deciding."

    def __init__(
        self,
        action: Action[Any, Any],
        *,
        bind: Mapping[str, Any] | None = None,
        model_chooses_key: Sequence[str] = (),
        approval: Approval | str | None = None,
        check: Callable[..., str | None] | None = None,
        retract: Approval | str | Callable[[Any], bool] | None = None,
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
            name=name,
            description=description,
        )
        self.commit_after, self.commit_at = commit_after, commit_at
        self.retract = Approval(retract) if isinstance(retract, str) else retract
        what = f"Maintain({action.name})"
        if action.undo is None:
            raise UsageError(f"{what}: the action declares no undo=; use Commit")

    def declare(self, ctx: Ctx, args: Any) -> Any:
        return ctx.maintain(self.action, args, commit_after=self.commit_after, commit_at=self.commit_at)

    def owns(self, standing: Any) -> bool:
        """Whether a standing effect is one this entry asked for: its action, with the entry's bound values."""
        if standing.action != self.action.name:
            return False
        was = to_json(standing.args)
        return isinstance(was, dict) and all(was.get(f) == v for f, v in to_json(self.bind).items())


class Commit(_Effect):
    """Offers an action to a model as a committed effect: it happens once for its obligation and is
    never taken back. Arguments as for `Maintain`, without the commit times, and `once_per`, the scope
    of the obligation as `ctx.commit` takes it ("row" by default).

        Commit(email, bind={"invoice_id": ctx.key, "vendor_id": inv.vendor_id}, approval="ap")
    """

    mode = "commit"
    sentence = COMMITTED
    told = "Not confirmed: it is sent once, when you are done deciding. If one was already sent, nothing changes."

    def __init__(
        self,
        action: Action[Any, Any],
        *,
        bind: Mapping[str, Any] | None = None,
        model_chooses_key: Sequence[str] = (),
        approval: Approval | str | None = None,
        check: Callable[..., str | None] | None = None,
        name: str | None = None,
        description: str | None = None,
        once_per: Literal["row", "case", "key"] = "row",
    ) -> None:
        super().__init__(
            action,
            bind=bind,
            model_chooses_key=model_chooses_key,
            approval=approval,
            check=check,
            name=name,
            description=description,
        )
        if once_per not in ("row", "case", "key"):
            raise UsageError(f"Commit({action.name}): once_per= is 'row', 'case' or 'key', not {once_per!r}")
        self.once_per = once_per

    def declare(self, ctx: Ctx, args: Any) -> Any:
        return ctx.commit(self.action, args, once_per=self.once_per)

    def _settled(self, ctx: Any, args: Any) -> bool:
        # A committed effect is sent once for its obligation, whatever its args. Reading this re-runs
        # the body when the effect confirms: a replay that asks the model nothing. A `ctx.fold`
        # transition, such as a `run_agent` turn, cannot read an outcome, and asks.
        if isinstance(ctx, ReplayCtx):
            return False
        return ctx.outcome(self.action, args, once_per=self.once_per) is not None


class Function(Entry):
    """A function as an entry, with explicit state:

        async def quote(r: ReplayCtx, bound: dict, state: Any, *, warehouse: str) -> tuple[str, Any]:
            '''Quote shipping from one of our warehouses to this order's address.'''
            order = r.rows(orders, fields=("ship_zip",))[bound["order_id"]]
            return f"service={(await r.observe(quote_shipping, warehouse, order.ship_zip))['service']}", state

        Function(quote, bind={"order_id": order_id})

    It is called as `fn(r, bound, state, **arguments)` and returns `(result, state)`. `r` is the
    `ReplayCtx` of the `run_agent` turn (the body's `Ctx` in a hand-written loop over a `Toolbox`): it
    reads, observes and asks for approval, and declares nothing. `bound` is `bind`, and `state` what
    the last call returned, `state=` for the first. The model supplies the keyword-only parameters, and
    is told the result. A turn whose reads, model answer and tool states are those it recorded is not
    run again, so pass what the function depends on in `bind` and keep what it learns in `state`, both
    JSON-able: never a value it changes by reference. A `check=` that takes three arguments is given
    every function entry's state, by name.

    Its name is the function's, its description the docstring. Raise `Refused` to tell the model the
    call was not made. A bare function in a tool list is `Function(fn)`."""

    def __init__(
        self,
        fn: Callable[..., Any],
        *,
        bind: Mapping[str, Any] | None = None,
        state: Any = None,
        name: str | None = None,
        description: str | None = None,
    ) -> None:
        what = f"function entry {getattr(fn, '__qualname__', fn)!r}"
        params = list(inspect.signature(fn).parameters.values())
        positional = [p for p in params if p.kind in (p.POSITIONAL_ONLY, p.POSITIONAL_OR_KEYWORD)]
        if len(positional) != 3 or any(p.kind is p.VAR_POSITIONAL for p in params):
            raise UsageError(
                f"{what}: a function entry is `fn(r, bound, state, *, ...)`, with the model's arguments "
                f"keyword-only after the three positional ones, and returns (result, state)"
            )
        try:
            hints = typing.get_type_hints(fn, include_extras=True)
        except Exception as e:
            raise UsageError(f"{what}: cannot resolve its annotations ({e})") from e
        self.fn, self.bind, self.state = fn, dict(bind or {}), to_json(state)
        self._named(name, getattr(fn, "__name__", type(fn).__name__), description or inspect.getdoc(fn), what)
        fields = {
            p.name: (hints.get(p.name, Any), ... if p.default is inspect.Parameter.empty else p.default)
            for p in params[3:]
        }
        self._model = _args_model(f"{self.name}_args", fields)
        self._chosen = list(fields)

    def input_schema(self) -> dict[str, Any]:
        return _object_schema(self._model)

    async def run(self, kit: Toolbox, ctx: Any, arguments: Any) -> Any:
        try:
            chosen = self._model.model_validate(arguments)
        except ValidationError as e:
            raise ModelError(_errors(e)) from e
        state = kit.states.get(self.name, self.state)
        try:
            out = self.fn(ctx, dict(self.bind), state, **{f: getattr(chosen, f) for f in self._chosen})
            if inspect.isawaitable(out):
                out = await out
        except Refused as e:
            raise ModelError(str(e)) from e
        except ObservableError as e:
            ctx.log(f"{self.name} failed", level="warning", error=str(e))
            raise ModelError("the call failed") from e
        if not (isinstance(out, tuple) and len(out) == 2):
            raise UsageError(f"function entry {self.name!r} returned {type(out).__name__}; it returns (result, state)")
        result, kit.states[self.name] = out[0], to_json(out[1])
        return to_json(result, allow_sets=True)


def entry_of(item: Any) -> Entry:
    """An item of a tool list as an entry. A bare `@observable` is an `Observe`, a function a `Function`."""
    if isinstance(item, Entry):
        return item
    if isinstance(item, Observable):
        return Observe(item)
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
    raise UsageError(
        f"{item!r} is not an entry: pass Read, Observe, Maintain, Commit, an @observable or a function entry"
    )
