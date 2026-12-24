"""Split an app into what the runtime reads and what a worker runs.

The specification names every declaration and describes its values. It has no code and no reference to
any. The bindings resolve the same names to functions, handlers and native types, and stay in the SDK.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import TYPE_CHECKING

from google.protobuf.json_format import MessageToDict
from pydantic import TypeAdapter

from mz_workflows.sdk.app import Action, Function, Page, View
from mz_workflows.sdk.policy import Observable, RuleSet
from mz_workflows.sdk.rules import Counter, Pool
from mz_workflows.sdk.schemas import wire
from mz_workflows_contracts import (
    ContractError,
    application_id,
    application_pb2 as pb,
    dumps,
    encode_application,
)
from mz_workflows_contracts.application import VERSION, Names

if TYPE_CHECKING:
    from mz_workflows.sdk.app import App
    from mz_workflows.sdk.loops import Loop
    from mz_workflows_contracts.rules_pb2 import Rules


@dataclass(frozen=True)
class Bindings:
    """What a worker runs for each name in the specification with this fingerprint."""

    fingerprint: str
    # The specification by name, for the core.
    names: Names
    views: Mapping[str, View]
    functions: Mapping[str, Function]
    actions: Mapping[str, Action]
    observables: Mapping[str, Observable]
    # Evaluates the policy of one request.
    request_rules: Callable[..., Rules | None]


def bindings(app: App) -> Bindings:
    spec = app.specification
    return Bindings(
        application_id(encode_application(spec)),
        Names.of(spec),
        MappingProxyType(dict(app.views)),
        MappingProxyType(dict(app.functions)),
        MappingProxyType(dict(app.actions)),
        MappingProxyType(dict(app.observables)),
        app.request_rules,
    )


def specification(app: App) -> pb.Application:
    steps = {loop.step.name: loop for loop in app.loops.values()}
    return pb.Application(
        version=VERSION,
        build=app.build,
        views=_each(app.views, _view),
        functions=_each(app.functions, lambda fn: _function(fn, steps.get(fn.name))),
        actions=_each(app.actions, _action),
        observables=_each(app.observables, _observable),
        pools=_each(app.pools, lambda pool: _pool(pool, app.samplers.get(pool.name))),
        counters=_each(app.counters, _counter),
    )


def _each[T, M](declared: dict[str, T], convert: Callable[[T], M]) -> list[M]:
    found = []
    for name in sorted(declared):
        try:
            found.append(convert(declared[name]))
        except ValueError as exc:
            raise ContractError(f"{name}: {exc}") from exc
    return found


def _view(view: View) -> pb.View:
    return pb.View(
        name=view.name,
        key_column=view.key,
        # The SDK only reads rows, so a computed field is not a column.
        row=wire(TypeAdapter(view.model), "validation"),
        live_fields=sorted(view.fields),
        readiness=view.readiness,
    )


def _function(fn: Function, loop: Loop | None) -> pb.Function:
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
    return pb.Function(
        name=fn.name,
        compute=compute,
        workflow=workflow,
        decision=decision,
        result=wire(fn.result),
        views=sorted({source.name for source in fn.reads if isinstance(source, View)}),
        outputs=sorted({source.name for source in fn.reads if isinstance(source, Function)}),
        calls=sorted({used.name for used in fn.calls}),
        observes=sorted({used.name for used in fn.observes}),
        maintain=sorted({action.name for action in fn.maintained}),
        commit=sorted({action.name for action in fn.committed}),
        settings=_settings(loop) if loop else None,
    )


def _settings(loop: Loop) -> str:
    """A step takes its state and inputs as text, so its arguments do not say what the text holds."""
    state, inputs = (MessageToDict(wire(of), preserving_proto_field_name=True) for of in (loop.state, loop.inputs))
    return dumps({"state": state, "inputs": inputs, "body": getattr(loop.body, "signature", None)})


def _action(action: Action) -> pb.Action:
    provider = allocation = inverse = None
    if action.inverse_of:
        inverse = pb.Inverse(action=action.inverse_of.name)
    elif action.local:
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
            rules=_rules(action.rules),
        )
    return pb.Action(
        name=action.name,
        target=wire(action.payload),
        identity=action.identity,
        provider=provider,
        allocation=allocation,
        inverse=inverse,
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
