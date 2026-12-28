"""Check an application, and give it one encoding and one ID.

These checks cover what each declaration says and names, and what each function can depend on through
the functions it calls.
"""

import hashlib
import re
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from typing import Any

from google.protobuf.message import DecodeError

from mz_workflows_contracts import application_pb2 as pb, schema_pb2
from mz_workflows_contracts.values import (
    ContractError,
    Types,
    check_identity,
    check_schema,
    definitions,
    loads,
    only,
    ordered,
)

VERSION = 1
# The engine multiplies and adds in 64 bits.
MAX_NUMBER = 10**15
# The engine joins names and keys with these characters.
NAME = re.compile(r"[^@/:\0][^/:\0]*")
RELATION = re.compile(r"[^.\0]+\.[^.\0]+")
# A live value is addressed as view.field/key.
LIVE_FIELD = re.compile(r"[^./\0]+")
# The fields of a function that list what it can change, and everything that it can use.
ACTS = ("maintain", "commit")
GRANTS = ("views", "outputs", "calls", "observes", *ACTS)


@dataclass(frozen=True)
class Names:
    """The declarations of an application by name."""

    views: dict[str, pb.View]
    functions: dict[str, pb.Function]
    actions: dict[str, pb.Action]
    observables: dict[str, pb.Observable]
    pools: dict[str, pb.Pool]
    counters: dict[str, pb.Counter]

    @classmethod
    def of(cls, app: pb.Application) -> "Names":
        return cls(
            views={view.name: view for view in app.views},
            functions={fn.name: fn for fn in app.functions},
            actions={action.name: action for action in app.actions},
            observables={observable.name: observable for observable in app.observables},
            pools={pool.name: pool for pool in app.pools},
            counters={counter.name: counter for counter in app.counters},
        )

    def local(self, action: pb.Action) -> bool:
        """The engine carries out an allocation itself, and so its inverse."""
        return action.HasField("allocation") or (
            action.HasField("inverse") and self.actions[action.inverse.action].HasField("allocation")
        )


def encode_application(app: pb.Application) -> bytes:
    check_application(app)
    return app.SerializeToString(deterministic=True)


def decode_application(raw: bytes) -> pb.Application:
    try:
        app = pb.Application.FromString(raw)
    except DecodeError as exc:
        raise ContractError("invalid application") from exc
    check_application(app)
    # A field from a newer contract could change what the application means.
    app.DiscardUnknownFields()
    if app.SerializeToString(deterministic=True) != raw:
        raise ContractError("expected the canonical encoding without unknown fields")
    return app


def application_id(raw: bytes) -> str:
    """The ID of an encoded application. The runtime and its workers compare it."""
    return hashlib.sha256(raw).hexdigest()


def check_application(app: pb.Application):
    if app.version != VERSION:
        raise ContractError(f"unsupported contract version: {app.version}")
    if not app.build:
        raise ContractError("a build is required")
    names = Names.of(app)
    checks: list[tuple[str, Iterable[Any], Callable[[Any, Names], None]]] = [
        ("view", app.views, _view),
        ("observable", app.observables, _observable),
        ("action", app.actions, _action),
        ("pool", app.pools, _pool),
        ("counter", app.counters, _counter),
        ("function", app.functions, _function),
    ]
    for kind, items, check in checks:
        ordered(f"{kind} names", (item.name for item in items))
        for item in items:
            try:
                if not NAME.fullmatch(item.name):
                    raise ContractError("invalid name")
                check(item, names)
            except ContractError as exc:
                raise ContractError(f"{kind} {item.name}: {exc}") from exc
    if shared := names.pools.keys() & names.counters.keys():
        raise ContractError(f"both a pool and a counter: {min(shared)}")
    applied = [action.allocation.applied_by for action in app.actions if action.allocation.applied_by]
    if len(set(applied)) != len(applied):
        raise ContractError("a provider can apply only one allocation")
    reversed_by = [action.inverse.action for action in app.actions if action.HasField("inverse")]
    if len(set(reversed_by)) != len(reversed_by):
        raise ContractError("an action can have only one inverse")
    tracked_views(names)


def missing(needs: pb.Function, has: pb.Function, kinds: Iterable[str] = GRANTS) -> list[str]:
    """What the first function lists under these fields and the second does not."""
    return [name for kind in kinds for name in sorted(set(getattr(needs, kind)) - set(getattr(has, kind)))]


def tracked_views(names: Names) -> set[str]:
    """Every view that can authorize a decision or an allocation, through any number of calls.

    The engine settles those without asking a worker again, so it has to notice each change to what
    they depend on. It cannot do that for the result of a workflow or an answer that expires. The
    names of every declaration must be known already.
    """
    found = set()
    for root in names.functions.values():
        # The caller of a compute lists its allocations, so the workflow covers them.
        if root.HasField("compute"):
            continue
        acts = any(names.local(names.actions[name]) for name in (*root.maintain, *root.commit))
        if not (acts or root.HasField("decision")):
            continue
        found.add(root.workflow.over or root.decision.over)
        pending, seen = [root.name], set()
        while pending:
            name = pending.pop()
            if name in seen:
                continue
            seen.add(name)
            fn = names.functions[name]
            if any(not names.functions[output].HasField("decision") for output in fn.outputs):
                raise ContractError(
                    f"function {root.name}: allocations require direct views or final outputs, including in {name}"
                )
            if any(names.observables[observed].ttl_ms for observed in fn.observes):
                raise ContractError(
                    f"function {root.name}: allocations cannot depend on expiring observations, including in {name}"
                )
            found.update(fn.views)
            pending.extend(fn.calls)
    return found


def _number(value: int, minimum: int = 0):
    if not minimum <= value <= MAX_NUMBER:
        raise ContractError(f"expected a whole number from {minimum} to 10**15")


def _known(what: str, used: Iterable[str], known: Iterable[str]):
    used = list(used)
    ordered(what, used)
    if missing := set(used) - set(known):
        raise ContractError(f"unknown {what}: {min(missing)}")


def _fields(of: schema_pb2.Type, known: Types) -> Types:
    return {field.name: field.type for field in only(of, known, "record").fields}


def _tuple(schema: schema_pb2.Schema) -> list[schema_pb2.Type]:
    check_schema(schema)
    return list(only(schema.root, definitions(schema), "tuple").items)


def _rules(holder: pb.Decision | pb.Provider | pb.Allocation | pb.Observable, *, call: bool = False):
    settings = holder.rules
    if call and settings.wait:
        raise ContractError("a provider call always waits")
    _number(settings.defer_ms)
    _number(settings.reserve_after_ms)


def _view(view: pb.View, names: Names):
    for relation in (view.name, view.readiness):
        if relation and not RELATION.fullmatch(relation):
            raise ContractError("use schema.relation")
    if not view.key_column:
        raise ContractError("a key column is required")
    check_schema(view.row)
    known = definitions(view.row)
    fields = _fields(view.row.root, known)
    if not fields:
        raise ContractError("a row needs a field")
    _known("live fields", view.live_fields, fields)
    for name in view.live_fields:
        if not LIVE_FIELD.fullmatch(name):
            raise ContractError(f"a live field cannot contain a dot, a slash or NUL: {name!r}")
        only(fields[name], known, "integer")


def _observable(observable: pb.Observable, names: Names):
    if not observable.version:
        raise ContractError("a version is required")
    _tuple(observable.args)
    check_schema(observable.result)
    _number(observable.timeout_ms, 1)
    _number(observable.ttl_ms)
    _rules(observable, call=True)


def _action(action: pb.Action, names: Names):
    check_schema(action.target)
    if not action.HasField("identity"):
        raise ContractError("an identity is required")
    check_identity(action.identity, action.target)
    match action.WhichOneof("kind"):
        case "provider":
            check_schema(action.provider.receipt)
            _number(action.provider.timeout_ms, 1)
            _number(action.provider.lookup_ms)
            if action.provider.idempotent and action.provider.lookup_ms:
                raise ContractError("an idempotent action is sent again, so it needs no lookup")
            _rules(action.provider, call=True)
        case "allocation":
            if not action.allocation.HasField("rules"):
                raise ContractError("an allocation needs rules")
            _rules(action.allocation)
            if name := action.allocation.applied_by:
                _applied(action, names.actions.get(name))
        case "inverse":
            original = names.actions.get(action.inverse.action)
            # A provider that applies an allocation uses it up, so nothing is left to return.
            if original is None or not (
                (original.HasField("allocation") and not original.allocation.applied_by)
                or original.provider.undo
                or original.provider.compensate
            ):
                raise ContractError("an inverse needs an action that can be reversed")
            fields = _fields(action.target.root, definitions(action.target))
            if fields.keys() != {"operation", "receipt", "target"} or action.identity.fields != ["operation"]:
                raise ContractError("an inverse is identified by the operation it reverses")
            for of in fields.values():
                only(of, definitions(action.target), "text")
        case _:
            raise ContractError("an action needs a kind")


def _applied(allocation: pb.Action, action: pb.Action | None):
    if action is None or not action.HasField("provider"):
        raise ContractError("applied_by needs a provider")
    provider = action.provider
    if provider.update or provider.undo or provider.compensate:
        raise ContractError("applied_by needs a commit-only provider")
    if (action.target, action.identity) != (allocation.target, allocation.identity):
        raise ContractError("an allocation and its provider need the same target and identity")


def _pool(pool: pb.Pool, names: Names):
    _number(pool.window_ms)
    if pool.reusable and pool.window_ms:
        raise ContractError("a pool is reusable or has a window")
    match pool.WhichOneof("supply"):
        case "fixed":
            _number(pool.fixed)
        case "live":
            live = pool.live
            if live.view not in names.views:
                raise ContractError(f"unknown view: {live.view}")
            limit = live.WhichOneof("limit")
            if limit is None:
                raise ContractError("a limit is required")
            if limit == "fixed":
                _number(live.fixed)
            elif not live.field:
                raise ContractError("a limit field cannot be empty")
            used = {name for name in (live.field, live.price_field) if name}
            if not used:
                raise ContractError("a pool over a view needs a limit or price field")
            _known("live fields", sorted(used), names.views[live.view].live_fields)
        case "sampled_by":
            _sampled(pool, names.observables.get(pool.sampled_by))
        case _:
            raise ContractError("a supply is required")


def _sampled(pool: pb.Pool, by: pb.Observable | None):
    if pool.window_ms or pool.reusable:
        raise ContractError("a sampled pool has no window and is not reusable")
    if by is None or not by.ttl_ms or by.HasField("rules"):
        raise ContractError("a sampled pool needs an observable with a TTL and no rules")
    args = _tuple(by.args)
    if len(args) != 1:
        raise ContractError("a sampled pool needs an observable with one key")
    only(args[0], definitions(by.args), "text")
    only(by.result.root, definitions(by.result), "integer")


def _counter(counter: pb.Counter, names: Names):
    _number(counter.window_ms)


def _function(fn: pb.Function, names: Names):
    check_schema(fn.result)
    computes = {name for name, other in names.functions.items() if other.HasField("compute")}
    _known("views", fn.views, names.views)
    _known("outputs", fn.outputs, names.functions.keys() - computes)
    _known("calls", fn.calls, computes)
    _known("observables", fn.observes, names.observables)
    _known("maintained actions", fn.maintain, names.actions)
    _known("committed actions", fn.commit, names.actions)
    if fn.settings:
        loads(fn.settings)
    for name in fn.maintain:
        action = names.actions[name]
        if not (action.HasField("allocation") or action.provider.undo):
            raise ContractError(f"maintain needs an undo handler: {name}")
    # Each header names every change that its calls can make.
    for name in fn.calls:
        if missing(names.functions[name], fn, ACTS):
            raise ContractError(f"list the actions of {name}")
    match fn.WhichOneof("kind"):
        case "compute":
            _tuple(fn.compute.args)
        case "workflow":
            _known("driver", [fn.workflow.over], names.views)
        case "decision":
            _known("driver", [fn.decision.over], names.views)
            _decision(fn, names)
        case _:
            raise ContractError("a function needs a kind")


def _decision(fn: pb.Function, names: Names):
    if (
        fn.calls
        or fn.observes
        or fn.maintain
        or fn.commit
        or any(not names.functions[name].HasField("decision") for name in fn.outputs)
    ):
        raise ContractError("a decision can only read views and other decisions")
    _rules(fn.decision)
    if not fn.decision.HasField("page"):
        return
    page = fn.decision.page
    if fn.decision.HasField("rules"):
        raise ContractError("a decision with a page has no rules")
    _number(page.limit, 1)
    row = names.views[fn.decision.over].row
    known = definitions(row)
    items = _fields(row.root, known).get(page.items, schema_pb2.Type())
    record = _fields(only(items, known, "list").item, known)
    only(record.get(page.key, schema_pb2.Type()), known, "text")
    only(fn.result.root, definitions(fn.result), "list")
