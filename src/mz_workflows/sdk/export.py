"""Split an app into what the runtime reads and what a worker runs.

The declarations name everything in the app and describe its values. They have no code and no reference
to any. The Rust core writes the functions, actions and observables that models, loops, sagas and
agents stand for. It checks everything and gives it one spelling, which is the artifact. The bindings
resolve the names in the artifact to functions, handlers and native types, and stay in the SDK.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import TYPE_CHECKING

from pydantic import TypeAdapter

from mz_workflows.sdk.app import Action, Function, Page, View
from mz_workflows.sdk.policy import Observable, RuleSet
from mz_workflows.sdk.rules import Counter, Pool
from mz_workflows.sdk.schemas import wire
from mz_workflows_contracts import ContractError, application_pb2 as pb
from mz_workflows_contracts.application import VERSION, Names
from mz_workflows_host import _native, expansion_pb2, host_pb2

if TYPE_CHECKING:
    from mz_workflows.sdk.app import App
    from mz_workflows.sdk.loops import Loop
    from mz_workflows_contracts.rules_pb2 import Rules


@dataclass(frozen=True)
class Artifact:
    """The canonical application, and the ID that the runtime and its workers compare."""

    data: bytes
    fingerprint: str

    @property
    def specification(self) -> pb.Application:
        return pb.Application.FromString(self.data)


@dataclass(frozen=True)
class Bindings:
    """What a worker runs for each name in this artifact."""

    # The bytes that are deployed, and their ID. A session of the core opens the same bytes.
    artifact: bytes
    fingerprint: str
    # The declarations of the artifact by name.
    names: Names
    views: Mapping[str, View]
    functions: Mapping[str, Function]
    actions: Mapping[str, Action]
    observables: Mapping[str, Observable]
    # Evaluates the policy of one request.
    request_rules: Callable[..., Rules | None]


def build(app: App) -> Artifact:
    """Build the artifact of what is registered now. A declaration that breaks the contract raises ContractError."""
    built = _native.expand(_describe(app).SerializeToString(deterministic=True))
    result = host_pb2.BuildResult.FromString(built)
    if result.error:
        raise ContractError(result.error)
    return Artifact(result.artifact, result.fingerprint)


def bindings(app: App) -> Bindings:
    built = build(app)
    return Bindings(
        built.data,
        built.fingerprint,
        Names.of(built.specification),
        MappingProxyType(dict(app.views)),
        MappingProxyType(dict(app.functions)),
        MappingProxyType(dict(app.actions)),
        MappingProxyType(dict(app.observables)),
        app.request_rules,
    )


def _describe(app: App) -> expansion_pb2.Expansion:
    """Describe every declaration once, in the order of the source. The core sorts them.

    An app also registers what a worker runs for a model, a loop, a saga or an agent. The core writes
    the declarations of those, so they are left out here. It also writes the loop of an agent.
    """
    loops = {name: loop for name, loop in app.loops.items() if name not in app.agents}
    steps = [part.name for loop in app.loops.values() for part in (loop.step, loop.split)]
    written = {*app.sagas, *app.agents, *steps}
    functions = {name: fn for name, fn in app.functions.items() if name not in written}
    actions = {name: action for name, action in app.actions.items() if not action.inverse_of}
    observables = {name: observable for name, observable in app.observables.items() if name not in app.models}
    return expansion_pb2.Expansion(
        application=pb.Application(
            version=VERSION,
            build=app.build,
            views=_each(app.views, _view),
            functions=_each(functions, _function),
            actions=_each(actions, _action),
            observables=_each(observables, _observable),
            pools=_each(app.pools, lambda pool: _pool(pool, app.samplers.get(pool.name))),
            counters=_each(app.counters, _counter),
        ),
        models=_each(app.models, _model),
        loops=_each(loops, _loop),
        sagas=_each(app.sagas, lambda describe: describe()),
        agents=_each(app.agents, lambda describe: describe()),
    )


def _each[T, M](declared: dict[str, T], convert: Callable[[T], M]) -> list[M]:
    found = []
    for name, item in declared.items():
        try:
            found.append(convert(item))
        except ValueError as exc:
            raise ContractError(f"{name}: {exc}") from exc
    return found


def _names(used: Iterable[View | Function | Action | Observable]) -> list[str]:
    """Listing something twice grants it once. The core refuses duplicates."""
    return list(dict.fromkeys(item.name for item in used))


def _view(view: View) -> pb.View:
    return pb.View(
        name=view.name,
        key_column=view.key,
        # The SDK only reads rows, so a computed field is not a column.
        row=wire(TypeAdapter(view.model), "validation"),
        live_fields=view.fields,
        readiness=view.readiness,
    )


def _function(fn: Function) -> pb.Function:
    compute = workflow = decision = None
    if fn.driver is None:
        compute = pb.Compute(args=wire(fn.args))
    elif fn.final:
        page = fn.final if isinstance(fn.final, Page) else None
        decision = pb.Decision(
            over=fn.driver.name,
            page=pb.Page(items=page.items, key=page.key, limit=page.limit) if page else None,
            rules=_rules(fn.rules),
        )
    else:
        workflow = pb.Workflow(over=fn.driver.name)
    grants = _grants(fn)
    return pb.Function(
        name=fn.name,
        compute=compute,
        workflow=workflow,
        decision=decision,
        result=wire(fn.result),
        views=grants.views,
        outputs=grants.outputs,
        calls=grants.calls,
        observes=grants.observes,
        maintain=grants.maintain,
        commit=grants.commit,
    )


def _loop(loop: Loop) -> expansion_pb2.Loop:
    """The grants are those of one step. The core derives the grants of a range from them."""
    return expansion_pb2.Loop(
        name=loop.name, state=wire(loop.state), inputs=wire(loop.inputs), grants=_grants(loop.step)
    )


def _grants(fn: Function) -> expansion_pb2.Grants:
    return expansion_pb2.Grants(
        views=_names(source for source in fn.reads if isinstance(source, View)),
        outputs=_names(source for source in fn.reads if isinstance(source, Function)),
        calls=_names(fn.calls),
        observes=_names(fn.observes),
        maintain=_names(fn.maintained),
        commit=_names(fn.committed),
    )


def _action(action: Action) -> pb.Action:
    provider = allocation = None
    if action.local:
        applied_by = action.applied_by.name if action.applied_by else None
        allocation = pb.Allocation(applied_by=applied_by, rules=_rules(action.rules))
    else:
        provider = pb.Provider(
            receipt=wire(action.result),
            timeout_ms=action.timeout_ms,
            update=action.updater is not None,
            undo=action.remover is not None,
            compensate=action.compensator is not None,
            lookup_ms=action.lookup_ms,
            idempotent=action.idempotent,
            rules=_rules(action.rules),
        )
    return pb.Action(
        name=action.name,
        target=wire(action.payload),
        identity=action.identity,
        provider=provider,
        allocation=allocation,
    )


def _observable(observable: Observable) -> pb.Observable:
    return pb.Observable(
        name=observable.name,
        version=observable.version,
        args=wire(observable.args),
        result=wire(observable.result),
        timeout_ms=observable.timeout_ms,
        ttl_ms=observable.ttl_ms,
        rules=_rules(observable.rules),
    )


def _model(model: Observable) -> expansion_pb2.Model:
    return expansion_pb2.Model(
        name=model.name, version=model.version, timeout_ms=model.timeout_ms, rules=_rules(model.rules)
    )


def _rules(rules: RuleSet) -> pb.RuleSettings | None:
    if rules.policy is None:
        return None
    return pb.RuleSettings(wait=rules.wait, defer_ms=rules.defer_ms, reserve_after_ms=rules.reserve_after_ms)


def _pool(pool: Pool, sampler: Observable | None) -> pb.Pool:
    field, fixed = (pool.limit, None) if isinstance(pool.limit, str) else (None, pool.limit)
    live = None
    if pool.over:
        live = pb.LiveSupply(view=pool.over.name, field=field, fixed=fixed, price_field=pool.price)
    return pb.Pool(
        name=pool.name,
        fixed=None if live or sampler else fixed,
        live=live,
        sampled_by=sampler.name if sampler else None,
        window_ms=pool.window_ms,
        reusable=pool.reusable,
    )


def _counter(counter: Counter) -> pb.Counter:
    return pb.Counter(name=counter.name, window_ms=counter.window_ms)
