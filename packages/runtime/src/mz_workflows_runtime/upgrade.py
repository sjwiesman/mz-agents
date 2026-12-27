"""Can this build take over from another one while work is under way?

New code is always fine. So are new functions, actions, observables, pools and counters, and other results of
workflows. What an earlier build has left behind must still mean the same.

    left behind                         so a new build cannot change
    the views in the database           the columns, key and readiness of a view
    a hold or a completed step          the target, receipt, identity and kind of its action
    a sealed result of a compute        the type that the compute returns
    a final decision                    the type that the decision returns
    the answer of an observable         the result, unless the observable declares another version

An activation can go back to an older build, so the check takes every build into account and not only the
newest.
"""

from collections.abc import Iterable

import psycopg

from mz_workflows_contracts.application_pb2 import Action, Function, View

from .registry import Deployed


def _view(view: View) -> View:
    # A live field is only a permission to use a column in rules.
    plain = View()
    plain.CopyFrom(view)
    plain.ClearField("live_fields")
    return plain


def _action(action: Action) -> Action:
    """What a past operation depends on. Timeouts, rules and the other handlers can change."""
    plain = Action(name=action.name, target=action.target, identity=action.identity)
    match action.WhichOneof("kind"):
        case "provider":
            plain.provider.receipt.CopyFrom(action.provider.receipt)
        case "allocation":
            plain.allocation.applied_by = action.allocation.applied_by
        case "inverse":
            plain.inverse.CopyFrom(action.inverse)
    return plain


def _kind(fn: Function) -> str:
    return fn.WhichOneof("kind") or ""


def _conflicts(old: Deployed, new: Deployed) -> Iterable[str]:
    for name in old.views.keys() & new.views.keys():
        if _view(old.views[name]) != _view(new.views[name]):
            yield f"view {name}: its key, columns or readiness changed"
    for name in old.actions.keys() & new.actions.keys():
        if _action(old.actions[name]) != _action(new.actions[name]):
            yield f"action {name}: its target, receipt, identity or kind changed, so use another name"
        elif old.local(old.actions[name]) != new.local(new.actions[name]):
            yield f"action {name}: another action applies it now, so use another name"
        elif new.resendable(name) and not old.resendable(name):
            # An earlier call may have reached the service without its ID.
            yield f"action {name}: it became idempotent, and calls from before may not be, so use another name"
    for name in old.functions.keys() & new.functions.keys():
        before, after = old.functions[name], new.functions[name]
        if _kind(before) != _kind(after):
            yield f"function {name}: it was a {_kind(before)} and is a {_kind(after)}, so use another name"
        elif before.result != after.result and not after.HasField("workflow"):
            yield f"function {name}: the type of its result changed, so use another name"
    for name in old.observables.keys() & new.observables.keys():
        before, after = old.observables[name], new.observables[name]
        if before.version == after.version and (before.args != after.args or before.result != after.result):
            yield f"observable {name}: its types changed, so it needs another version"


def conflicts(known: Iterable[Deployed], new: Deployed) -> list[str]:
    """Every reason why this build could misread what one of the others left behind."""
    known = [old for old in known if old.fingerprint != new.fingerprint]
    views = {name for old in known for name in old.views}
    reasons = {f"view {name}: only an installation can add a view" for name in new.views.keys() - views}
    return sorted(reasons.union(*(_conflicts(old, new) for old in known)))


# The handler that ends each kind of operation. Room in a pool needs none.
ENDS = {"maintain": "undo", "commit": "compensate"}


def orphans(conn: psycopg.Connection, active: Deployed, new: Deployed) -> list[str]:
    """Open operations of the active build that no code of the new one can undo or settle."""
    query = """
        SELECT action, kind, count(*) FROM (
            SELECT action, kind FROM mw.confirmed WHERE target IS NOT NULL AND kind <> 'promote'
            UNION ALL SELECT action, 'unknown' FROM mw.unknown_outcomes
        ) AS open GROUP BY action, kind
    """
    reasons = set()
    for name, kind, n in conn.execute(query).fetchall():
        old = active.actions.get(name)
        if old is None or (kind == "commit" and not old.provider.compensate):
            continue
        kept = name in new.actions
        if kept and kind in ENDS and not new.local(new.actions[name]):
            kept = getattr(new.actions[name].provider, ENDS[kind])
        if not kept:
            reasons.add(f"action {name}: {n} of its operations are open, and this build could not end them")
    return sorted(reasons)
