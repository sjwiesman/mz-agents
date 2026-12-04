"""Which peeks a run holds from the run before it (DD41).

The case's latest run `p` was pending. A premise of `p` has *moved* when its value now differs from the
value `p` recorded, it is not a key `p` waited on, it is not the `sealed:` or `checkpoint:` key of a scope
`p` ended, and it was not made in a scope that has been sealed since. A peek `p` made in scope `S` holds
when no moved premise was made in `S` or in a scope inside it: the next run's peek of that key in `S`
returns the value `p` saw (`InvokeRequest.held`). So a peek in the body holds only while no premise moved,
and a peek in an iteration holds while the iteration's own premises did not move, whatever arrived for a
later one. Every other peek is read at the run's own `read_at`.

Values are compared as the caller stores them: the runtimes compare `val::text`, the in-memory engine
JSON values. `None` is absent on both sides.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from typing import Any

from mz_workflows.protocol.keys import checkpoint_key, loop_of, sealed_key


def within(scope: str | None, sealed: Callable[[str], bool]) -> bool:
    """Whether `scope`, or a scope enclosing it, is sealed. The body itself (None) never is."""
    if scope is None:
        return False
    parts = scope.split("/")
    return any(sealed("/".join(parts[: i + 1])) for i in range(len(parts)))


def inside(scope: str | None, outer: str | None) -> bool:
    """Whether `scope` is `outer` or a scope inside it. Every scope is inside the body (None)."""
    return outer is None or (scope is not None and (scope == outer or scope.startswith(outer + "/")))


def moved(
    *,
    workflow: str,
    case_id: str,
    status: str | None,
    suspended_on: Iterable[str],
    ended: Iterable[str],
    premises: Iterable[tuple[str, str | None, Any]],
    now: Mapping[str, Any],
    sealed: Callable[[str], bool],
) -> list[str | None] | None:
    """The scopes of the premises of the run `p` described by the rest that moved, as the module says, or
    None when `p` was not pending and holds nothing. `status` is `p`'s status, `suspended_on` the keys it
    waited on, `ended` the scopes that ended in it, `premises` its premises as `(key, scope, value seen)`,
    `now` their values now, and `sealed(scope)` whether a scope is sealed now."""
    if status != "pending":
        return None
    progress = set(suspended_on)
    for scope in ended:
        progress.add(sealed_key(workflow, case_id, scope))
        if (loop := loop_of(scope)) is not None:
            progress.add(checkpoint_key(workflow, case_id, loop[0]))
    return [
        scope
        for key, scope, seen in premises
        if key not in progress and not within(scope, sealed) and now.get(key) != seen
    ]


def holds(scope: str | None, moves: list[str | None] | None) -> bool:
    """Whether a peek made in `scope` holds, given `moved`'s result."""
    return moves is not None and not any(inside(m, scope) for m in moves)
