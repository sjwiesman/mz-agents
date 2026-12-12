"""`sealable` lets a step be sealed only while the reads made in it, and in the steps under it not sealed, are
current, and it agrees with its former definition at each stage."""

from __future__ import annotations

from typing import Any

from mz_workflows.protocol.keys import row_key
from tests.engine.harness import TICKETS, Engine, ticket
from tests.engine.test_engine import body
from tests.runtime.test_view_rewrites import OLD

OUTER = "step:outer:k"
INNER = "step:outer:k/step:inner:k"


def _sealable(engine: Engine, case: str) -> list[tuple[Any, ...]]:
    """The case's sealable scopes and runs, after checking the former definition gives the same rows."""
    new = sorted(engine.query("SELECT scope, run_id FROM sealable WHERE case_id = %s", [case]))
    old = sorted(engine.query(f"SELECT scope, run_id FROM ({OLD['sealable']}) o WHERE case_id = %s", [case]))
    assert new == old
    return new


def test_a_stale_read_in_a_nested_step_holds_back_its_parent_until_the_nested_step_seals(
    engine: Engine, ns: str
) -> None:
    case, row = f"{ns}-n", f"{ns}-t"
    read = row_key(TICKETS, row, "body")
    ticket(engine, row, f"{ns}-o")
    engine.execute(
        "INSERT INTO facts (workflow, case_id, kind, payload, at) VALUES ('price_check', %s, 'start', '{}', now())",
        [case],
    )
    engine.record_run(
        f"{ns}-r1",
        case,
        workflow="price_check",
        reads={read: "broken"},
        scopes={read: INNER},
        scopes_done=[
            {"scope": INNER, "output": "in", "input": {"args": []}},
            {"scope": OUTER, "output": "out", "input": {"args": []}},
        ],
    )
    run = f"{ns}-r1"
    assert _sealable(engine, case) == [(OUTER, run), (INNER, run)]

    body(engine, row, "fixed")  # The read in the nested step is stale: neither step may seal.
    assert _sealable(engine, case) == []

    engine.execute(
        "INSERT INTO seals (workflow, case_id, scope, run_id, output, input, state, owner, at) "
        "VALUES ('price_check', %s, %s, %s, '\"in\"', '{\"args\": []}', 'sealed', 'test', now())",
        [case, INNER, run],
    )
    assert _sealable(engine, case) == [(OUTER, run)]  # A read in a sealed step no longer counts.
