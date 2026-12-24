"""Take rules through both halves: what a worker sends, and what the runtime compiles from it."""

from collections.abc import Iterable
from typing import Any

from mz_workflows.runtime.rules import Compiled, Compiler
from mz_workflows.sdk import export
from mz_workflows.sdk.app import Action, App, Function, View
from mz_workflows.sdk.policy import Observable
from mz_workflows.sdk.rules import Counter, Pool, Rule, Take, logical, sources
from mz_workflows_contracts import application_pb2 as pb, rules_pb2


def request(app: App, item: Action | Observable | Function, *args: Any) -> rules_pb2.Rules:
    """What a worker sends for one action, observable or decision."""
    rules = app.request_rules(item.rules, *args)
    assert rules is not None
    # The runtime sees only bytes.
    return rules_pb2.Rules.FromString(rules.SerializeToString())


def policy(
    app: App, item: Action | Observable | Function, *args: Any, accept: str = "", release: Iterable[str] = ()
) -> Compiled | None:
    """What the runtime makes of the rules of one action, observable or decision."""
    rules, runtime = request(app, item, *args), Compiler(app.specification)
    if isinstance(item, Function):
        decision = runtime.names.functions[item.name].decision
        return runtime.decision(rules, decision.rules, accept=accept, release=release)
    if isinstance(item, Observable):
        return runtime.call(rules, runtime.names.observables[item.name].rules, firm=False)
    action = runtime.names.actions[item.name]
    if item.local:
        applied = item.applied_by is not None
        return runtime.allocation(rules, action.allocation.rules, applied=applied)
    return runtime.call(rules, action.provider.rules)


def settings(wait: bool = False, defer_ms: int = 0, reserve_after_ms: int | None = 0) -> pb.RuleSettings:
    return pb.RuleSettings(wait=wait, defer_ms=defer_ms, reserve_after_ms=reserve_after_ms)


def compiler(rules: list[Rule]) -> Compiler:
    """A compiler for an application with only what these rules use.

    A test can change a copy of a pool, for example to make it reusable. The copy in a take counts.
    """
    used = [*sources(rules), *(rule.pool for rule in rules if isinstance(rule, Take))]
    pools = {item.name: item for item in used if isinstance(item, Pool)}
    counters = {item.name: item for item in used if isinstance(item, Counter)}
    views = {item.name: item for item in (*used, *(p.over for p in pools.values())) if isinstance(item, View)}
    return Compiler(
        pb.Application(
            views=[pb.View(name=view.name, live_fields=view.fields) for view in views.values()],
            pools=[export._pool(pool, None) for pool in pools.values()],
            counters=[export._counter(counter) for counter in counters.values()],
        )
    )


def call_policy(rules: Iterable[Rule], *, release: bool = False, firm: bool = True, **line: Any) -> Compiled | None:
    rules = list(rules)
    named = logical(rules)
    return compiler(rules).call(named, settings(**line), release=release, firm=firm)


def decision_policy(
    rules: Iterable[Rule], *, accept: str = "", release: Iterable[str] = (), **line: Any
) -> Compiled | None:
    rules = list(rules)
    named = logical(rules)
    return compiler(rules).decision(named, settings(**line), accept=accept, release=release)


def allocation_policy(rules: Iterable[Rule], **line: Any) -> Compiled:
    rules = list(rules)
    named = logical(rules)
    return compiler(rules).allocation(named, settings(**line))
