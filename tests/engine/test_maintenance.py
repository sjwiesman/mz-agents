"""maintenance.sql deletes only rows nothing can observe: every arm leaves what the runtime, reviewers
and applications see unchanged."""

from __future__ import annotations

import json
from collections.abc import Callable

import pytest
from psycopg.types.json import Jsonb

from mz_agents.protocol.keys import outcome_key, result_key, row_key
from mz_agents.runtime.deploy import maintain
from mz_agents.runtime.schema import EngineSchema
from tests.engine.conftest import hexid
from tests.engine.harness import TICKETS, WF, Engine, manifest, outbox, refund, ticket

OLD = "now() - INTERVAL '8 days'"


def observed(e: Engine, ns: str) -> list[list[tuple]]:
    """What the runtime, reviewers and applications can see of `ns`'s cases. Events of a finished case
    are excluded: retention deletes them, and nothing reads them again."""
    like = f"%{ns}-%"
    views = [
        "SELECT key, val::text FROM current WHERE key LIKE %s AND key NOT LIKE 'events:%%'",
        "SELECT workflow, case_id, step, reason FROM due WHERE case_id LIKE %s",
        "SELECT workflow, case_id, fingerprint FROM approvals WHERE case_id LIKE %s",
        "SELECT workflow, case_id, status, output::text FROM case_results WHERE case_id LIKE %s",
        "SELECT workflow, case_id FROM cases WHERE case_id LIKE %s",
        "SELECT effect_id FROM orphans WHERE args::text LIKE %s",
    ]
    return [sorted(e.query(sql, [like])) for sql in views]


def triage(e: Engine, ns: str, version: int = 1, reads: dict | None = None, **kw) -> str:
    case = f"{ns}-c"
    if version == 1:
        ticket(e, case, f"{ns}-o")
    e.record_run(f"{ns}-t{version}", case, version=version, reads={row_key(TICKETS, case, "body"): "broken", **(reads or {})},
                 **kw)
    return case


def stale_runs(e: Engine, ns: str) -> str:
    # v2 is superseded by a pending run but stays: it is the latest done run, which supplies the output.
    for v, status in enumerate(["done", "done", "pending"], 1):
        triage(e, ns, v, status=status, output={"v": v})
    return f"SELECT 1 FROM runs WHERE run_id = '{ns}-t1'"


def call(e: Engine, case: str, fp: str, at: str = "now()") -> None:
    e.execute(f"INSERT INTO calls (workflow, fingerprint, kind, request, at) VALUES (%s, %s, 'model', %s, {at})",
              [WF, fp, Jsonb({"case": case})])
    e.execute(f"INSERT INTO results (fingerprint, result, at) VALUES (%s, %s, {at})", [fp, Jsonb({"at": at})])


def stale_results(e: Engine, ns: str) -> str:
    case, fp = f"{ns}-c", hexid(ns)
    call(e, case, fp, "now() - INTERVAL '1 hour'")
    call(e, case, fp)
    triage(e, ns, reads={result_key(fp): {"result": {"at": "now()"}, "error": None}})
    return f"SELECT 1 FROM results WHERE fingerprint = '{fp}' AND result ->> 'at' <> 'now()'"


def retired_runs(e: Engine, ns: str) -> str:
    eff = refund(f"{ns}-o", hexid(ns))
    triage(e, ns, status="done", finished=True, output={}, effects=[eff],
           reads={row_key("payments.payment_state", f"{ns}-o", "refunded_cents"): 0})
    outbox(e, eff, "confirmed")
    return f"SELECT 1 FROM intents WHERE run_id = '{ns}-t1' AND kind <> 'effect'"


def retention(e: Engine, ns: str) -> str:
    case = triage(e, ns, status="done", finished=True, output={}, at=OLD)
    call(e, case, hexid(ns), OLD)
    e.execute(f"INSERT INTO logs (run_id, workflow, case_id, step, level, msg, at) VALUES (%s, %s, %s, 'triage', 'info', 'x', {OLD})",
              [f"{ns}-t1", WF, case])
    e.execute(f"INSERT INTO events (workflow, case_id, name, payload, at) VALUES (%s, %s, 'note', '{{}}', {OLD})", [WF, case])
    return (f"SELECT 1 FROM calls WHERE fingerprint = '{hexid(ns)}' UNION ALL SELECT 1 FROM results WHERE fingerprint = '{hexid(ns)}'"
            f" UNION ALL SELECT 1 FROM logs WHERE case_id = '{case}' UNION ALL SELECT 1 FROM events WHERE case_id = '{case}'")


def admitted_writes(e: Engine, ns: str) -> str:
    eff = refund(f"{ns}-o", hexid(ns))
    triage(e, ns, status="done", output={}, effects=[eff], reads={outcome_key(eff["effect_id"]): "confirmed"})
    outbox(e, eff, "confirmed")
    e.execute("INSERT INTO admitted_writes VALUES (%s, %s, '0', '4000', now() - INTERVAL '3 days', now() - INTERVAL '2 days')",
              [eff["effect_id"], row_key("payments.payment_state", f"{ns}-o", "refunded_cents")])
    return f"SELECT 1 FROM admitted_writes WHERE effect_id = '{eff['effect_id']}'"


def leases(e: Engine, ns: str) -> str:
    case = triage(e, ns, status="done", output={})
    e.execute("INSERT INTO leases VALUES (%s, %s, 'resolve', 'gone', now() - INTERVAL '2 hours')", [WF, case])
    return f"SELECT 1 FROM leases WHERE case_id = '{case}'"


def revisit(e: Engine, ns: str, handled: bool) -> str:
    """notify dropped its admitted email and the case finished. The revisit handler has run when `handled`."""
    case = f"{ns}-p"
    e.execute("INSERT INTO started VALUES ('price_check', %s, '{}', now())", [case])
    eff = {"effect_id": hexid(ns), "action": "email.send", "key": json.dumps([case, "x"]), "args": {"case_id": case},
           "ready_at": 0}
    e.record_run(f"{ns}-n1", case, workflow="price_check", step="notify", status="done", output={}, effects=[eff])
    outbox(e, eff, "confirmed")
    e.record_run(f"{ns}-n2", case, workflow="price_check", step="notify", version=2, status="done", finished=True,
                 output={})
    e.record_run(f"{ns}-n3", case, workflow="price_check", step="notify", version=3, status="done", finished=True,
                 output={})
    assert e.due(case) == {(case, "handle"): "new case"}
    if handled:
        e.record_run(f"{ns}-h1", case, workflow="revisit:price_check:notify", step="handle", status="done",
                     finished=True, output={})
    return f"SELECT 1 FROM runs WHERE run_id = '{ns}-n2'"


def revisit_pending(e: Engine, ns: str) -> str:
    return revisit(e, ns, handled=False)


def revisit_handled(e: Engine, ns: str) -> str:
    return revisit(e, ns, handled=True)


ARMS = [
    stale_runs, stale_results, leases, admitted_writes, retention, revisit_pending, revisit_handled,
    retired_runs,
]


@pytest.mark.parametrize("arm", ARMS, ids=lambda f: f.__name__)
def test_maintenance_changes_nothing_observable(engine: Engine, ns: str, arm: Callable[[Engine, str], str]) -> None:
    gone = arm(engine, ns)
    assert engine.query(gone), "the arm's rows exist before maintenance"
    before = observed(engine, ns)
    maintain(engine.conn, EngineSchema.from_manifests([manifest()]), engine.schema)
    assert engine.query(gone) == []
    assert observed(engine, ns) == before
