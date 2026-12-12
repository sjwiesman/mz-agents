"""A scope reached both through a held run and through the newest run is reached not held, through the newest
run's root, whatever order the two roots' scopes sort in, and `reached` agrees with its former definition."""

from __future__ import annotations

import json
from typing import Any, LiteralString, cast

from mz_workflows.protocol.keys import sealed_key
from mz_workflows.runtime.schema import _ESC_CALL
from mz_workflows.runtime.sqltext import esc
from tests.engine.harness import Engine
from tests.runtime.test_view_rewrites import OLD

FIRST, SECOND = "loop:l:0", "loop:l:1"  # The second names the first as its `prev`.


def _reached(engine: Engine, case: str) -> list[tuple[Any, ...]]:
    """The case's reached scopes as (scope, held, via), after checking the former definition gives the same."""
    # The query has parameters, so a `%` the expansion adds is doubled as the definition's own are.
    former = cast(LiteralString, _ESC_CALL.sub(lambda m: esc(m.group(1)).replace("%", "%%"), OLD["reached"]))
    new = sorted(engine.query("SELECT scope, held, via FROM reached WHERE case_id = %s", [case]))
    old = sorted(engine.query(f"SELECT scope, held, via FROM ({former}) o WHERE case_id = %s", [case]))
    assert new == old
    return new


def _seal(engine: Engine, case: str, scope: str, run: str, prev: str | None) -> None:
    engine.execute(
        "INSERT INTO seals (workflow, case_id, scope, run_id, output, input, state, owner, at) "
        "VALUES ('price_check', %s, %s, %s, '1', %s::jsonb, 'sealed', 'test', now())",
        [case, scope, run, json.dumps({"prev": prev} if prev else {})],
    )


def test_a_scope_reached_held_and_not_is_reached_through_the_newest_run(engine: Engine, ns: str) -> None:
    case = f"{ns}-r"
    engine.execute(
        "INSERT INTO facts (workflow, case_id, kind, payload, at) VALUES ('price_check', %s, 'start', '{}', now())",
        [case],
    )
    engine.record_run(f"{ns}-s", case, workflow="price_check", version=1, status="done", output="x")
    _seal(engine, case, FIRST, f"{ns}-s", None)
    _seal(engine, case, SECOND, f"{ns}-s", FIRST)
    # An older pending run reads the first iteration's key; the newest pending run reads the second's, which
    # reaches the first through its `prev`. Only the newest is not held.
    engine.record_run(
        f"{ns}-p1", case, workflow="price_check", version=2, reads={sealed_key("price_check", case, FIRST): 1}
    )
    engine.record_run(
        f"{ns}-p2", case, workflow="price_check", version=3, reads={sealed_key("price_check", case, SECOND): 1}
    )
    assert _reached(engine, case) == [(FIRST, False, SECOND), (SECOND, False, SECOND)]

    # Once the newest run reads neither, both are reached only through held runs, the first through its own key.
    engine.record_run(f"{ns}-p3", case, workflow="price_check", version=4, reads={})
    assert _reached(engine, case) == [(FIRST, True, FIRST), (SECOND, True, SECOND)]
