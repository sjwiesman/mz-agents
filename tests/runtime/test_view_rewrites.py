"""The rewritten ownership and maintenance views hold exactly the rows of the definitions they replace.

A workload of iterations, peeks, timers, commits, failed runs and accepted timed waits runs on the engine, and
each view is compared, as a multiset, with its former definition evaluated on the same data. The comparison is
made again after maintenance deletes the stale runs."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import timedelta
from typing import LiteralString

import pytest

from mz_workflows import Ctx, Workflow
from mz_workflows.testing import Simulation
from tests.runtime.test_narrow_reads import Note, ask, chat, notes, send

pytestmark = pytest.mark.usefixtures("mz")

flaky = Workflow("rewrites.flaky")
NAP = timedelta(days=400)  # Long enough at the test's time scale that only `advance` fires it.


@flaky.run
async def wait_or_fail(ctx: Ctx, _: dict) -> str:
    note = ctx.rows(notes, fields=("text",)).get(ctx.key)
    if note is not None and note.text == "boom":
        raise RuntimeError("boom")
    await ctx.sleep(NAP, name="nap")
    return ctx.end("rested")


OLD: dict[LiteralString, LiteralString] = {
    "owning_runs": """
        SELECT n.workflow, n.case_id, r.run_id, r.version, NOT (r.run_id = n.run_id AND n.status <> 'failed') AS held
        FROM (SELECT DISTINCT ON (workflow, case_id) workflow, case_id, run_id, status, version
              FROM runs
              ORDER BY workflow, case_id, version DESC, run_id DESC) n
        JOIN runs r ON r.workflow = n.workflow AND r.case_id = n.case_id
        LEFT JOIN base_runs d ON d.workflow = n.workflow AND d.case_id = n.case_id
        WHERE r.run_id = n.run_id
           OR (n.status <> 'done' AND r.version >= coalesce(d.version, 0))""",
    "latest": """
        SELECT r.*
        FROM (SELECT DISTINCT ON (workflow, case_id) *
              FROM runs
              ORDER BY workflow, case_id, version DESC, run_id DESC) r
        JOIN cases c USING (workflow, case_id)""",
    "stale_runs": """
        SELECT r.run_id
        FROM runs r
        WHERE EXISTS (SELECT FROM runs n
                      WHERE n.workflow = r.workflow AND n.case_id = r.case_id AND n.version > r.version)
          AND (r.status <> 'done' OR EXISTS (
                  SELECT FROM runs n
                  WHERE n.workflow = r.workflow AND n.case_id = r.case_id
                    AND n.version > r.version AND n.status = 'done'))
          AND (EXISTS (SELECT FROM runs n
                       WHERE n.workflow = r.workflow AND n.case_id = r.case_id
                         AND n.version > r.version
                         AND (n.status = 'done' OR n.run_id IN (SELECT run_id FROM accepted WHERE scope = '')))
               OR (NOT EXISTS (
                      SELECT FROM intents i
                      WHERE i.run_id = r.run_id
                        AND (i.kind IN ('effect', 'child')
                             OR (i.kind = 'read' AND (i.key LIKE 'sealed:%%' OR i.key LIKE 'checkpoint:%%')))
                        AND NOT EXISTS (SELECT FROM runs n
                                        JOIN intents j ON j.run_id = n.run_id
                                        WHERE n.workflow = r.workflow AND n.case_id = r.case_id
                                          AND n.version > r.version AND j.kind = i.kind AND j.key = i.key))
                   AND NOT EXISTS (SELECT FROM base_runs b WHERE b.run_id = r.run_id)))
          AND NOT EXISTS (SELECT FROM seal_state s
                          WHERE s.run_id = r.run_id AND s.state = 'sealed' AND s.scope <> ''
                            AND s.scope NOT LIKE 'timer:%%')""",
}


# Histories the workload does not make on its own, written as rows: (run, case, version, status, what it supplies).
SYNTHETIC = [
    # Two pending runs of one version supply a key a newer pending run omits: both are its last suppliers.
    ("t-a", "tie", 1, "pending", [("effect", "effect:x")]),
    ("t-b", "tie", 1, "pending", [("effect", "effect:x")]),
    ("t-c", "tie", 2, "pending", []),
    # A strictly newer run supplies the key too: the older supplier is stale.
    ("n-a", "newer", 1, "pending", [("child", "child:w/c")]),
    ("n-b", "newer", 2, "pending", [("child", "child:w/c")]),
    ("n-c", "newer", 3, "pending", []),
    # The newest version is held by two runs of different status.
    ("h-a", "newest-tie", 1, "done", []),
    ("h-b", "newest-tie", 2, "pending", []),
    ("h-c", "newest-tie", 2, "failed", []),
    # The base version is held by two done runs.
    ("b-a", "base-tie", 1, "pending", [("read", "sealed:w/base-tie/step:s")]),
    ("b-b", "base-tie", 2, "done", []),
    ("b-c", "base-tie", 2, "done", []),
    ("b-d", "base-tie", 3, "pending", []),
    # A timed wait accepted as its case's decision is the base run.
    ("w-a", "accepted", 1, "pending", []),
    ("w-b", "accepted", 2, "pending", []),
]
SYNTHETIC_STALE = {"n-a", "b-a"}


@pytest.fixture(scope="module")
def sim() -> Iterator[Simulation]:
    with Simulation(chat, flaky, actions=[send], observables=[ask], views=[notes], time_scale=3600) as s:
        s.observable(ask).returns(lambda prompt: f"re: {prompt}")
        for case in ("a", "b"):
            s.start(chat, case, {})
            s.table(notes).insert(Note(id=case, text="first"))
        for case in ("f1", "f2", "f3"):
            s.table(notes).insert(Note(id=case, text="ok"))
            s.start(flaky, case, {})
        s.settle()
        s.table(notes).update("f1", text="boom")  # f1 fails on its next run.
        for i in range(3):
            for case in ("a", "b"):
                s.send(chat, case, "message", f"m{i}")
            s.settle()
        s.table(notes).update("f2", text="boom")
        s.settle()
        s.table(notes).update("f2", text="ok")  # f2 failed, then waits again.
        s.settle()
        for run_id, case, version, status, supplies in SYNTHETIC:
            s._sql(
                "INSERT INTO runs (run_id, workflow, case_id, version, status, finished, read_at, at) "
                "VALUES (%s, 'rewrites.synthetic', %s, %s, %s, false, 0, 0)",
                [run_id, case, version, status],
            )
            for kind, key in supplies:
                s._sql("INSERT INTO intents (run_id, kind, key) VALUES (%s, %s, %s)", [run_id, kind, key])
        s._sql("INSERT INTO accepted (run_id, scope, at) VALUES ('w-a', '', 0)")
        yield s


def _differences(sim: Simulation, view: LiteralString) -> tuple[list, list]:
    """The rows only the view holds and the rows only its former definition holds, with multiplicity."""
    new_only = sim._query(f"SELECT * FROM {view} EXCEPT ALL ({OLD[view]})")
    old_only = sim._query(f"({OLD[view]}) EXCEPT ALL SELECT * FROM {view}")
    return new_only, old_only


def test_the_workload_reaches_the_states_compared(sim: Simulation) -> None:
    failed = {
        c
        for (c,) in sim._query(
            "SELECT DISTINCT case_id FROM runs WHERE workflow = %s AND status = 'failed'", [flaky.name]
        )
    }
    assert failed == {"f1", "f2"}
    newest = dict(sim._query("SELECT case_id, status FROM newest_runs WHERE workflow = %s", [flaky.name]))
    assert newest == {"f1": "failed", "f2": "pending", "f3": "pending"}
    accepted = sim._query(
        "SELECT DISTINCT r.case_id FROM accepted a JOIN runs r USING (run_id) WHERE r.workflow = %s", [flaky.name]
    )
    assert {c for (c,) in accepted} >= {"f2", "f3"}


def test_synthetic_histories_go_stale_as_expected(sim: Simulation) -> None:
    stale = {r for (r,) in sim._query("SELECT run_id FROM stale_runs")}
    assert stale & {r for r, *_ in SYNTHETIC} == SYNTHETIC_STALE


@pytest.mark.parametrize("view", sorted(OLD))
def test_a_rewritten_view_keeps_its_rows(sim: Simulation, view: LiteralString) -> None:
    assert _differences(sim, view) == ([], [])
    assert sim._query(f"SELECT count(*) FROM {view}")[0][0] > 0, "the workload gives the view rows"


def test_the_rewritten_views_keep_their_rows_after_maintenance(sim: Simulation) -> None:
    sim.advance(timedelta(hours=2))  # The timed waits are accepted, then the naps fire.
    sim.settle()
    sim.maintain()
    sim.settle()
    for view in sorted(OLD):
        assert _differences(sim, view) == ([], []), view
