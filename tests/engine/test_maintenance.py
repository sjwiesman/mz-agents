"""maintenance.sql deletes only rows nothing can observe: every delete arm leaves what the runtime,
reviewers and applications see unchanged. Archiving moves a settled case sealed over the retention period
ago to the archive tables, and leaves every case that might still run or be read as it was."""

from __future__ import annotations

import json
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from psycopg.types.json import Jsonb

from mz_workflows.cli import main
from mz_workflows.protocol.keys import child_result_key, input_key, outcome_key, result_key, row_key
from mz_workflows.runtime.deploy import maintain
from tests.engine.conftest import hexid
from tests.engine.harness import ABSENT, TICKETS, WF, Engine, admissible, outbox, refund, ticket

OLD = "now() - INTERVAL '8 days'"


def observed(e: Engine, ns: str) -> list[list[tuple]]:
    """What the runtime, reviewers and applications can see of `ns`'s cases. Events of a finished case
    are excluded: retention deletes them, and nothing reads them again."""
    like = f"%{ns}-%"
    views = [
        "SELECT key, val::text FROM current WHERE key LIKE %s AND key NOT LIKE 'event%%'",
        "SELECT workflow, case_id, reason FROM due WHERE case_id LIKE %s",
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
    e.record_run(
        f"{ns}-t{version}",
        case,
        version=version,
        reads={row_key(TICKETS, case, "body"): "broken", **(reads or {})},
        **kw,
    )
    return case


def stale_runs(e: Engine, ns: str) -> str:
    # v2 is superseded by a pending run but stays: it is the latest done run, which supplies the output.
    for v, status in enumerate(["done", "done", "pending"], 1):
        triage(e, ns, v, status=status, output={"v": v})
    return f"SELECT 1 FROM runs WHERE run_id = '{ns}-t1'"


def call(e: Engine, case: str, fp: str, at: str = "now()") -> None:
    e.execute(
        f"INSERT INTO requests (workflow, fingerprint, kind, request, at) VALUES (%s, %s, 'observe', %s, {at})",
        [WF, fp, Jsonb({"case": case})],
    )
    e.execute(f"INSERT INTO results (fingerprint, result, at) VALUES (%s, %s, {at})", [fp, Jsonb({"at": at})])


def stale_results(e: Engine, ns: str) -> str:
    case, fp = f"{ns}-c", hexid(ns)
    call(e, case, fp, "now() - INTERVAL '1 hour'")
    call(e, case, fp)
    triage(e, ns, reads={result_key(fp): {"result": {"at": "now()"}, "error": None}})
    return f"SELECT 1 FROM results WHERE fingerprint = '{fp}' AND result ->> 'at' <> 'now()'"


def retired_runs(e: Engine, ns: str) -> str:
    eff = refund(f"{ns}-o", hexid(ns))
    triage(
        e,
        ns,
        status="done",
        finished=True,
        sealed=True,
        output={},
        effects=[eff],
        reads={row_key("payments.payment_state", f"{ns}-o", "refunded_cents"): 0},
    )
    outbox(e, eff, "confirmed")
    return f"SELECT 1 FROM intents WHERE run_id = '{ns}-t1' AND kind <> 'effect'"


def dropped(e: Engine, ns: str) -> str:
    """The body dropped its confirmed email and the case finished: the email is an orphan with no undo."""
    case = f"{ns}-p"
    e.execute(
        "INSERT INTO facts (workflow, case_id, kind, payload, at) VALUES ('price_check', %s, 'start', '{}', now())",
        [case],
    )
    eff = {
        "effect_id": hexid(ns),
        "action": "email.send",
        "key": json.dumps([case, "x"]),
        "args": {"case_id": case},
        "ready_at": 0,
    }
    e.record_run(f"{ns}-n1", case, workflow="price_check", status="done", output={}, effects=[eff])
    outbox(e, eff, "confirmed")
    e.record_run(f"{ns}-n2", case, workflow="price_check", version=2, status="done", finished=True, output={})
    e.record_run(
        f"{ns}-n3", case, workflow="price_check", version=3, status="done", finished=True, sealed=True, output={}
    )
    return f"SELECT 1 FROM runs WHERE run_id = '{ns}-n2'"


ARMS = [
    stale_runs,
    stale_results,
    dropped,
    retired_runs,
]


@pytest.mark.parametrize("arm", ARMS, ids=lambda f: f.__name__)
def test_maintenance_changes_nothing_observable(engine: Engine, ns: str, arm: Callable[[Engine, str], str]) -> None:
    gone = arm(engine, ns)
    assert engine.query(gone), "the arm's rows exist before maintenance"
    before = observed(engine, ns)
    maintain(engine.conn, engine.schema)
    assert engine.query(gone) == []
    assert observed(engine, ns) == before


def test_maintenance_deletes_only_objects_no_kept_owner_reaches(engine: Engine, ns: str) -> None:
    """Run t1 is superseded and deleted; t3 is kept. An object only t1 roots goes, as does one nothing
    roots; one t3 roots stays, with what it reaches; one a request roots stays."""
    stale_runs(engine, ns)
    oid = {n: f"{ns}-{n}" for n in ("t1", "kept", "under", "loose", "asked")}
    for o in oid.values():
        engine.execute("INSERT INTO objects (oid, body) VALUES (%s, '[]')", [o])
    engine.execute("INSERT INTO object_edges (parent, child) VALUES (%s, %s)", [oid["kept"], oid["under"]])
    for owner, o in [(f"{ns}-t1", "t1"), (f"{ns}-t3", "kept")]:
        engine.execute("INSERT INTO object_roots (owner, oid) VALUES (%s, %s)", [owner, oid[o]])
    call(engine, f"{ns}-c", hexid(f"{ns}-asked"))
    engine.execute("INSERT INTO object_roots (owner, oid) VALUES (%s, %s)", [hexid(f"{ns}-asked"), oid["asked"]])
    before = observed(engine, ns)
    maintain(engine.conn, engine.schema)
    left = {o for (o,) in engine.query("SELECT oid FROM objects WHERE oid LIKE %s", [f"{ns}-%"])}
    assert left == {oid["kept"], oid["under"], oid["asked"]}
    assert observed(engine, ns) == before


PRICE = "price_check"


def maintained(e: Engine) -> None:
    maintain(e.conn, e.schema)


def email(case: str, eid: str) -> dict:
    return {
        "effect_id": eid,
        "action": "email.send",
        "key": json.dumps([case, "x"]),
        "args": {"case_id": case},
        "ready_at": 0,
    }


def started(e: Engine, case: str, at: str = OLD, workflow: str = PRICE) -> None:
    e.execute(
        f"INSERT INTO facts (workflow, case_id, kind, payload, at) VALUES (%s, %s, 'start', '{{}}', {at})",
        [workflow, case],
    )


def finished(e: Engine, ns: str, at: str = OLD, **kw) -> str:
    """A code-started price_check case whose one run finished and sealed it at `at`."""
    case = f"{ns}-p"
    started(e, case, at)
    e.record_run(
        f"{ns}-r1",
        case,
        workflow=PRICE,
        status="done",
        finished=True,
        sealed=True,
        output={"ok": 1},
        reads={input_key(PRICE, case): {}},
        at=at,
        **kw,
    )
    return case


def hot(e: Engine, case: str) -> list[int]:
    """The case's runs, intents and seals in the hot tables."""
    return [
        e.query(sql, [case])[0][0]
        for sql in (
            "SELECT count(*) FROM runs WHERE case_id = %s",
            "SELECT count(*) FROM intents i JOIN runs r USING (run_id) WHERE r.case_id = %s",
            "SELECT count(*) FROM seals WHERE case_id = %s",
        )
    ]


def test_archive_moves_a_settled_case(engine: Engine, ns: str) -> None:
    """A sealed case whose effects are settled moves to the archive once the retention period has passed:
    runs, intents and seals, with its calls, logs, facts and events deleted. Its reads were deleted before, once
    its effects were claimed. Its confirmed effect keeps its key as
    one retired outbox row, is no orphan, and its outcome stays readable."""
    e = engine
    case = f"{ns}-p"
    eff = email(case, hexid(ns))
    finished(e, ns, effects=[eff])
    outbox(e, eff, "admitted", at=OLD)
    outbox(e, eff, "confirmed", at=OLD, result={"sent": True})
    fp = hexid(ns, "call")
    e.execute(
        f"INSERT INTO requests (workflow, fingerprint, kind, request, at) VALUES (%s, %s, 'observe', %s, {OLD})",
        [PRICE, fp, Jsonb({"case": case})],
    )
    e.execute(f"INSERT INTO results (fingerprint, result, at) VALUES (%s, '{{}}', {OLD})", [fp])
    e.execute(
        f"INSERT INTO logs (run_id, workflow, case_id, level, msg, at) VALUES (%s, %s, %s, 'info', 'x', {OLD})",
        [f"{ns}-r1", PRICE, case],
    )
    e.execute(
        f"INSERT INTO event_inbox (workflow, case_id, name, producer, seq, payload, at) "
        f"VALUES (%s, %s, 'n', 'p', 1, '{{}}', {OLD})",
        [PRICE, case],
    )
    e.execute(
        f"INSERT INTO event_positions (workflow, case_id, name, producer, seq, n, at) "
        f"VALUES (%s, %s, 'n', 'p', 1, 1, {OLD})",
        [PRICE, case],
    )
    outcome = e.current(outcome_key(eff["effect_id"]))
    assert hot(e, case) == [1, 2, 1]

    maintained(e)
    assert hot(e, case) == [0, 0, 0]
    assert [
        e.query(f"SELECT count(*) FROM archive_{t} WHERE {c} = %s", [v])[0][0]
        for t, c, v in (
            ("runs", "case_id", case),
            ("intents", "run_id", f"{ns}-r1"),
            ("seals", "case_id", case),
            ("outbox", "effect_id", eff["effect_id"]),
        )
    ] == [1, 1, 1, 2]
    assert (
        e.query(
            "SELECT count(*) FROM facts WHERE case_id = %s UNION ALL "
            "SELECT count(*) FROM event_inbox WHERE case_id = %s UNION ALL "
            "SELECT count(*) FROM event_positions WHERE case_id = %s",
            [case, case, case],
        )
        == [(0,)] * 3
    )
    assert e.query(
        "SELECT count(*) FROM requests WHERE fingerprint = %s UNION ALL "
        "SELECT count(*) FROM results WHERE fingerprint = %s UNION ALL "
        "SELECT count(*) FROM logs WHERE case_id = %s",
        [fp, fp, case],
    ) == [(0,), (0,), (0,)]
    assert e.query("SELECT state, retired FROM outbox WHERE effect_id = %s", [eff["effect_id"]]) == [
        ("confirmed", True)
    ]
    # Its cases ended, so the retired effect frees its key.
    assert e.query("SELECT 1 FROM claims WHERE action = 'email.send' AND key = %s", [eff["key"]]) == []
    assert e.query("SELECT 1 FROM orphans WHERE effect_id = %s", [eff["effect_id"]]) == []
    assert e.query("SELECT workflow FROM cases WHERE case_id = %s", [case]) == []
    assert e.current(outcome_key(eff["effect_id"])) == outcome


def test_archived_stop_stays(engine: Engine, ns: str) -> None:
    """A stopped case is archived like any sealed case, and its `stop` fact stays: its ID never starts a
    case again. An archived case's ID that was not stopped starts a new case."""
    e = engine
    stopped = finished(e, ns)
    e.execute(f"INSERT INTO facts (workflow, case_id, kind, at) VALUES (%s, %s, 'stop', {OLD})", [PRICE, stopped])
    other = finished(e, f"{ns}b")
    maintained(e)
    assert hot(e, stopped) == hot(e, other) == [0, 0, 0]
    started(e, stopped, "now()")
    started(e, other, "now()")
    assert e.query("SELECT case_id FROM cases WHERE case_id = ANY(%s::text[])", [[stopped, other]]) == [(other,)]


def test_archive_waits_for_unsettled_cases(engine: Engine, ns: str) -> None:
    """A case stays hot while it sealed within the retention period, while an effect it declared is in
    flight, and while a child it declares has not finished. An orphan it declared whose action has no undo
    awaits nothing, so its case is archived."""
    e = engine
    recent = finished(e, f"{ns}a", at="now()")
    inflight = finished(e, f"{ns}b", effects=[eff := email(f"{ns}b-p", hexid(ns, "b"))])
    outbox(e, eff, "attempting")
    parent = finished(e, f"{ns}c", children=[{"workflow": "fraud_review", "case_id": f"{ns}-k", "input": None}])
    orphaned = f"{ns}d-p"
    started(e, orphaned)
    dropped = email(orphaned, hexid(ns, "d"))
    e.record_run(f"{ns}d-r1", orphaned, workflow=PRICE, status="done", output={}, effects=[dropped], at=OLD)
    outbox(e, dropped, "confirmed", at=OLD)
    e.record_run(
        f"{ns}d-r2", orphaned, workflow=PRICE, version=2, status="done", finished=True, sealed=True, output={}, at=OLD
    )
    cases = (recent, inflight, parent, orphaned)
    maintained(e)
    # Runs and seals stay. The delete arms may drop reads of a finished case.
    assert [hot(e, c)[0::2] for c in cases] == [[1, 1], [1, 1], [1, 1], [0, 0]]


def test_named_case_keeps_its_seal(engine: Engine, ns: str) -> None:
    """A case some other source still names keeps its case seal, so it stays finished with its result, and
    its runs and intents move: a case of a case relation whose row remains, and a child a live parent
    declares and reads."""
    e = engine
    ticketed = f"{ns}-t"
    ticket(e, ticketed, f"{ns}-o")
    e.record_run(
        f"{ns}-t1",
        ticketed,
        status="done",
        finished=True,
        sealed=True,
        output={},
        reads={row_key(TICKETS, ticketed, "body"): "broken"},
        at=OLD,
    )
    child = f"{ns}-k"
    e.record_run(
        f"{ns}-k1",
        child,
        workflow="fraud_review",
        status="done",
        finished=True,
        sealed=True,
        output={"fraud": False},
        at=OLD,
    )
    parent = f"{ns}-p"
    started(e, parent, "now()")
    e.record_run(
        f"{ns}-p1",
        parent,
        workflow=PRICE,
        status="pending",
        reads={child_result_key("fraud_review", child): ABSENT},
        children=[{"workflow": "fraud_review", "case_id": child, "input": None}],
    )
    result = e.current(child_result_key("fraud_review", child))
    assert result != ABSENT
    maintained(e)
    assert hot(e, ticketed) == hot(e, child) == [0, 0, 1]
    assert e.query(
        "SELECT case_id FROM finished WHERE case_id = ANY(%s::text[]) ORDER BY 1", [[ticketed, child]]
    ) == sorted([(child,), (ticketed,)])
    assert e.due(ticketed, child) == {}
    assert e.current(child_result_key("fraud_review", child)) == result


def test_freed_claims_move(engine: Engine, ns: str) -> None:
    """Every row of an effect whose reservations were all released moves to the archive, whatever its case,
    and so do the rows of a compensated effect of an archived case."""
    e = engine
    live = f"{ns}-l"
    started(e, live, "now()")
    released = email(live, hexid(ns, "r"))
    e.record_run(f"{ns}-l1", live, workflow=PRICE, status="pending", effects=[released])
    outbox(e, released, "admitted")
    outbox(e, released, "released")
    undone = email(f"{ns}-p", hexid(ns, "u"))
    finished(e, ns, effects=[undone])
    outbox(e, undone, "confirmed", at=OLD)
    outbox(e, undone, "compensated", at=OLD)
    eligible = admissible(e, released["effect_id"])
    maintained(e)
    for eff, rows in ((released, 2), (undone, 2)):
        assert e.query("SELECT count(*) FROM outbox WHERE effect_id = %s", [eff["effect_id"]]) == [(0,)]
        assert e.query("SELECT count(*) FROM archive_outbox WHERE effect_id = %s", [eff["effect_id"]]) == [(rows,)]
    assert admissible(e, released["effect_id"]) == eligible


RUN_COLUMNS = (
    "run_id, workflow, case_id, version, status, finished, output, error, reason, suspended_on, "
    "read_at, at, code_version, sleeps_until"
)


def exported(e: Engine, ns: str, since: str, tmp_path: Path) -> dict[str, list[dict]]:
    """`mz-workflows export --since <since>`, the lines about `ns`'s rows by table, each without its table."""
    out = tmp_path / f"audit-{since[:10]}.jsonl"
    main(["export", "--url", e.url, "--schema", e.schema, "--since", since, "--out", str(out)])
    lines: dict[str, list[dict]] = {}
    for text in out.read_text().splitlines():
        line = json.loads(text)
        row = line["row"]
        if str(row.get("run_id") or row.get("case_id") or "").startswith(ns) or row.get("effect_id") == hexid(ns):
            lines.setdefault(line.pop("table"), []).append(line)
    return lines


def test_export_roundtrip(engine: Engine, ns: str, tmp_path: Path) -> None:
    """`mz-workflows export` writes the runs, intents, outbox rows and seals at or after `--since`, from the hot
    and the archive tables, as JSON lines with timestamps in epoch milliseconds. A row two maintenance passes
    both archived is written once."""
    e = engine
    case = f"{ns}-p"
    eff = email(case, hexid(ns))
    finished(e, ns, effects=[eff])
    outbox(e, eff, "admitted", at=OLD)
    outbox(e, eff, "confirmed", at=OLD, result={"sent": True})
    live = f"{ns}-l"
    started(e, live, "now()")
    e.record_run(f"{ns}-l1", live, workflow=PRICE, status="pending", reads={input_key(PRICE, live): {}})
    maintained(e)
    e.execute(f"INSERT INTO archive_runs SELECT {RUN_COLUMNS}, now() FROM archive_runs WHERE run_id = %s", [f"{ns}-r1"])
    (sealed_at,) = e.query("SELECT at::text::bigint FROM archive_seals WHERE case_id = %s", [case])[0]

    week = (datetime.now(UTC) - timedelta(days=9)).isoformat()
    lines = exported(e, ns, week, tmp_path)
    runs = {(r["row"]["run_id"], r["archived_at"] is not None) for r in lines["runs"]}
    assert len(lines["runs"]) == 2 and runs == {(f"{ns}-r1", True), (f"{ns}-l1", False)}
    archived = next(r["row"] for r in lines["runs"] if r["row"]["run_id"] == f"{ns}-r1")
    assert archived["output"] == {"ok": 1} and archived["status"] == "done" and isinstance(archived["at"], int)
    # The finished case's read was deleted before it was archived: only its effect remains.
    assert sorted((i["row"]["run_id"], i["row"]["kind"], i["archived_at"] is not None) for i in lines["intents"]) == [
        (f"{ns}-l1", "read", False),
        (f"{ns}-r1", "effect", True),
    ]
    assert sorted(
        (o["row"]["state"], bool(o["row"]["retired"]), o["archived_at"] is not None) for o in lines["outbox"]
    ) == [("admitted", False, True), ("confirmed", False, True), ("confirmed", True, False)]
    assert [(s["row"]["scope"], s["row"]["state"], s["row"]["at"]) for s in lines["seals"]] == [
        ("", "sealed", sealed_at)
    ]

    lines = exported(e, ns, str(e.now() - 3_600_000), tmp_path)
    assert {t: [r["row"].get("run_id") or r["row"]["effect_id"] for r in rows] for t, rows in lines.items()} == {
        "runs": [f"{ns}-l1"],
        "intents": [f"{ns}-l1"],
    }
