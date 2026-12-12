"""The rewritten ownership and maintenance views hold exactly the rows of the definitions they replace.

A workload of iterations, peeks, timers, commits, failed runs and accepted timed waits runs on the engine, and
each view is compared, as a multiset, with its former definition evaluated on the same data. The comparison is
made again after maintenance deletes the stale runs."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import timedelta
from typing import LiteralString, cast

import pytest

from mz_workflows import Ctx, Workflow
from mz_workflows.runtime.schema import _ESC_CALL
from mz_workflows.runtime.sqltext import esc
from mz_workflows.testing import Simulation
from tests.runtime.test_narrow_reads import Note, ask, chat, notes, send
from tests.sim.test_undo import Ship, items, looper, recall, ship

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


nest = Workflow("rewrites.nest")


@nest.step
async def ship_one(ctx: Ctx, order: str) -> int:
    await ctx.maintain(ship, Ship(order=order))
    return 1


@nest.run
async def nest_body(ctx: Ctx, inp: dict) -> int:
    loop = ctx.each("ship", ctx.rows(items)[inp["list"]].names, init=0)
    async for it in loop:
        it.state += await ctx.step(ship_one, it.item)
    return loop.state


holder = Workflow("rewrites.holder")


@holder.run
async def holder_body(ctx: Ctx, inp: dict) -> int:
    note = ctx.rows(notes, fields=("text",)).get(ctx.key)
    if note is not None and note.text == "wait":  # A wait on a person, which is never accepted as a timed wait.
        await ctx.approval("hold", show={"case": ctx.key})
    loop = ctx.each("ship", ctx.rows(items)[inp["list"]].names, init=0)
    async for it in loop:
        await ctx.maintain(ship, Ship(order=it.item))
        it.state += 1
    return loop.state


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
    "voided": """
        SELECT DISTINCT s.workflow, s.case_id, s.scope
        FROM seal_state s
        JOIN seal_state t ON t.workflow = s.workflow AND t.case_id = s.case_id AND t.state = 'sealed'
                         AND (t.scope = s.scope OR substr(t.scope, 1, length(s.scope) + 1) = s.scope || '/')
        JOIN intents i ON i.run_id = t.run_id AND i.kind = 'effect'
                      AND (i.scope = t.scope OR substr(i.scope, 1, length(t.scope) + 1) = t.scope || '/')
        JOIN effect_state c ON c.effect_id = i.ref AND c.state = 'compensated'
        JOIN effect_state u ON u.compensates = c.effect_id AND u.state = 'confirmed'
        WHERE s.state = 'sealed' AND s.scope <> '' AND s.scope NOT LIKE 'timer:%%'
          AND u.workflow LIKE 'undo:%%'""",
    "reached": """
        WITH MUTUALLY RECURSIVE
            seal (workflow text, case_id text, scope text, run_id text, prev text, key text) AS (
                SELECT s.workflow, s.case_id, s.scope, s.run_id, s.input ->> 'prev',
                       'sealed:' || ESC(s.workflow) || '/' || ESC(s.case_id) || '/' || ESC(s.scope)
                FROM seal_state s
                WHERE s.state = 'sealed' AND s.scope <> '' AND s.scope NOT LIKE 'timer:%%'
                  AND NOT EXISTS (SELECT FROM voided v
                                  WHERE v.workflow = s.workflow AND v.case_id = s.case_id AND v.scope = s.scope)
            ),
            reach (workflow text, case_id text, scope text, run_id text, held bool, via text, chained bool) AS (
                SELECT s.workflow, s.case_id, s.scope, s.run_id, o.held, s.scope, true
                FROM seal s
                JOIN owning_runs o ON o.workflow = s.workflow AND o.case_id = s.case_id
                JOIN intents i ON i.run_id = o.run_id AND i.kind = 'read' AND i.key LIKE 'sealed:%%' AND i.key = s.key
                UNION
                SELECT l.workflow, l.case_id, l.scope, l.run_id, c.held, l.scope, false
                FROM loop_seals l
                JOIN (SELECT DISTINCT o.workflow, o.case_id, o.held, i.key
                      FROM owning_runs o
                      JOIN intents i ON i.run_id = o.run_id AND i.kind = 'read' AND i.key LIKE 'checkpoint:%%') c
                  ON c.workflow = l.workflow AND c.case_id = l.case_id AND c.key = l.key
                WHERE NOT l.loop_voided
                UNION
                SELECT t.workflow, t.case_id, t.scope, t.run_id, r.held, r.via, true
                FROM reach r
                JOIN intents i ON i.run_id = r.run_id AND i.kind = 'read' AND i.key LIKE 'sealed:%%'
                              AND substr(i.scope, 1, length(r.scope) + 1) = r.scope || '/'
                JOIN seal t ON t.workflow = r.workflow AND t.case_id = r.case_id AND t.key = i.key
                UNION
                SELECT t.workflow, t.case_id, t.scope, t.run_id, r.held, r.via, true
                FROM reach r
                JOIN seal p ON p.workflow = r.workflow AND p.case_id = r.case_id AND p.scope = r.scope
                JOIN seal t ON t.workflow = r.workflow AND t.case_id = r.case_id AND t.scope = p.prev
                WHERE r.chained
            )
        SELECT DISTINCT ON (workflow, case_id, scope) workflow, case_id, scope, run_id, held, via
        FROM reach
        ORDER BY workflow, case_id, scope, held, via""",
    "declarations": """
        SELECT DISTINCT ON (workflow, case_id, kind, key) workflow, case_id, run_id, kind, key, ref, val, held, via
        FROM (
            SELECT o.workflow, o.case_id, i.run_id, i.kind, i.key, i.ref, i.val, o.held, NULL::text AS via, o.version
            FROM owning_runs o
            JOIN intents i ON i.run_id = o.run_id AND i.kind IN ('effect', 'child')
            WHERE NOT EXISTS (SELECT FROM seal_state s
                              WHERE s.workflow = o.workflow AND s.case_id = o.case_id AND s.state = 'sealed'
                                AND s.scope <> '' AND s.scope NOT LIKE 'timer:%%'
                                AND (i.scope = s.scope OR substr(i.scope, 1, length(s.scope) + 1) = s.scope || '/'))
            UNION ALL
            SELECT r.workflow, r.case_id, i.run_id, i.kind, i.key, i.ref, i.val, r.held, r.via, 0
            FROM reached r
            JOIN intents i ON i.run_id = r.run_id AND i.kind IN ('effect', 'child')
                          AND (i.scope = r.scope OR substr(i.scope, 1, length(r.scope) + 1) = r.scope || '/')
        ) x
        ORDER BY workflow, case_id, kind, key, held, version DESC, run_id DESC""",
    "live_intents": """
        SELECT i.*, l.workflow, l.case_id, l.version, false AS fixed
        FROM intents i
        JOIN latest l USING (run_id)
        WHERE ((i.kind = 'read'
                AND NOT EXISTS (SELECT FROM finished f WHERE f.workflow = l.workflow AND f.case_id = l.case_id))
               OR (i.kind <> 'read' AND l.status IN ('done', 'pending')))
          AND NOT EXISTS (SELECT FROM seal_state s
                          WHERE s.workflow = l.workflow AND s.case_id = l.case_id AND s.state = 'sealed'
                            AND s.scope <> '' AND s.scope NOT LIKE 'timer:%%'
                            AND (i.scope = s.scope OR substr(i.scope, 1, length(s.scope) + 1) = s.scope || '/'))
        UNION ALL
        SELECT i.*, r.workflow, r.case_id, 0, true
        FROM reached r
        JOIN cases c ON c.workflow = r.workflow AND c.case_id = r.case_id
        JOIN intents i ON i.run_id = r.run_id AND i.kind = 'effect'
                      AND (i.scope = r.scope OR substr(i.scope, 1, length(r.scope) + 1) = r.scope || '/')""",
    "sealable": """
        SELECT l.workflow, l.case_id, l.run_id, l.output, c.input, l.at, '' AS scope, NULL::text AS prev
        FROM latest l
        JOIN cases c ON c.workflow = l.workflow AND c.case_id = l.case_id
        WHERE l.status = 'done' AND l.finished
          AND NOT EXISTS (SELECT FROM finished f WHERE f.workflow = l.workflow AND f.case_id = l.case_id)
          AND NOT EXISTS (SELECT FROM rollback r WHERE r.run_id = l.run_id)
          AND NOT EXISTS (SELECT FROM unsettled u WHERE u.workflow = l.workflow AND u.case_id = l.case_id)
        UNION ALL
        SELECT l.workflow, l.case_id, l.run_id, d.val -> 'output', d.val -> 'input', l.at, d.scope,
               d.val -> 'input' ->> 'prev'
        FROM latest l
        JOIN intents d ON d.run_id = l.run_id AND d.kind = 'scope'
        WHERE l.status IN ('done', 'pending')
          AND NOT EXISTS (SELECT FROM finished f WHERE f.workflow = l.workflow AND f.case_id = l.case_id)
          AND NOT EXISTS (SELECT FROM unsettled u WHERE u.workflow = l.workflow AND u.case_id = l.case_id)
          AND NOT EXISTS (SELECT FROM seal_state x
                          WHERE x.workflow = l.workflow AND x.case_id = l.case_id AND x.scope = d.scope
                            AND x.state = 'sealed')
          AND NOT EXISTS (SELECT FROM intents rd
                          LEFT JOIN current cur ON cur.key = rd.key
                          WHERE rd.run_id = l.run_id AND rd.kind = 'read' AND rd.scope IS NOT NULL
                            AND (rd.scope = d.scope OR substr(rd.scope, 1, length(d.scope) + 1) = d.scope || '/')
                            AND cur.val IS DISTINCT FROM rd.val
                            AND NOT EXISTS (SELECT FROM seal_state s
                                            WHERE s.workflow = l.workflow AND s.case_id = l.case_id
                                              AND s.state = 'sealed'
                                              AND (rd.scope = s.scope
                                                   OR substr(rd.scope, 1, length(s.scope) + 1) = s.scope || '/')))
        UNION ALL
        SELECT l.workflow, l.case_id, l.run_id, NULL::jsonb, NULL::jsonb, l.at, 'wait', NULL::text
        FROM latest l
        WHERE l.status = 'pending' AND l.sleeps_until IS NOT NULL
          AND NOT EXISTS (SELECT FROM finished f WHERE f.workflow = l.workflow AND f.case_id = l.case_id)
          AND NOT EXISTS (SELECT FROM rollback r WHERE r.run_id = l.run_id)
          AND NOT EXISTS (SELECT FROM unsettled u WHERE u.workflow = l.workflow AND u.case_id = l.case_id)
          AND NOT EXISTS (SELECT FROM accepted a WHERE a.run_id = l.run_id AND a.scope = '')""",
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
# Views a settled workload leaves empty: their rows last only until the Sealer acts on them.
TRANSIENT = {"sealable"}
SYNTHETIC_STALE = {"n-a", "b-a"}


@pytest.fixture(scope="module")
def sim() -> Iterator[Simulation]:
    with Simulation(
        chat,
        flaky,
        looper,
        nest,
        holder,
        actions=[send, ship, recall],
        observables=[ask],
        views=[notes, items],
        time_scale=3600,
    ) as s:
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
        # Shrinking a list voids the iterations it drops, once their shipments are undone; the nested list's
        # iterations each sealed a step inside them.
        s.table(items).insert({"id": "flat", "names": ["a1", "b1", "c1"]})
        s.table(items).insert({"id": "nested", "names": ["n-a1", "n-b1", "n-c1"]})
        s.start(looper, "flat", {"list": "flat"})
        s.start(nest, "nested", {"list": "nested"})
        s.settle()
        s.table(items).update("flat", names=["a1", "b1"])
        s.table(items).update("nested", names=["n-a1"])
        s.settle()
        s.table(items).update("flat", names=["a1", "b1", "c1"])
        s.settle()
        # The holder's next run waits before its loop: only its held base run reaches the iterations.
        s.table(items).insert({"id": "held", "names": ["h-1", "h-2"]})
        s.table(notes).insert(Note(id="h", text="go"))
        s.start(holder, "h", {"list": "held"})
        s.settle()
        s.table(notes).update("h", text="wait")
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


def _former(view: LiteralString) -> LiteralString:
    """The former definition of `view`, with its `ESC()` markers expanded as deploy expands them."""
    return cast(LiteralString, _ESC_CALL.sub(lambda m: esc(m.group(1)), OLD[view]))


def _differences(sim: Simulation, view: LiteralString) -> tuple[list, list]:
    """The rows only the view holds and the rows only its former definition holds, with multiplicity."""
    new_only = sim._query(f"SELECT * FROM {view} EXCEPT ALL ({_former(view)})")
    old_only = sim._query(f"({_former(view)}) EXCEPT ALL SELECT * FROM {view}")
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


def test_the_workload_voids_and_nests_scopes(sim: Simulation) -> None:
    assert sim._query("SELECT count(*) FROM voided")[0][0] > 0
    nested = sim._query("SELECT count(*) FROM seal_state WHERE state = 'sealed' AND scope LIKE 'each:%%/%%'")
    assert nested[0][0] > 0


def test_the_workload_reaches_scopes_held_and_not(sim: Simulation) -> None:
    held = {h for (h,) in sim._query("SELECT DISTINCT held FROM reached")}
    assert held == {True, False}


def test_synthetic_histories_go_stale_as_expected(sim: Simulation) -> None:
    stale = {r for (r,) in sim._query("SELECT run_id FROM stale_runs")}
    assert stale & {r for r, *_ in SYNTHETIC} == SYNTHETIC_STALE


@pytest.mark.parametrize("view", sorted(OLD))
def test_a_rewritten_view_keeps_its_rows(sim: Simulation, view: LiteralString) -> None:
    assert _differences(sim, view) == ([], [])
    if view not in TRANSIENT:
        assert sim._query(f"SELECT count(*) FROM {view}")[0][0] > 0, "the workload gives the view rows"


def test_the_rewritten_views_keep_their_rows_after_maintenance(sim: Simulation) -> None:
    sim.advance(timedelta(hours=2))  # The timed waits are accepted, then the naps fire.
    sim.settle()
    sim.maintain()
    sim.settle()
    for view in sorted(OLD):
        assert _differences(sim, view) == ([], []), view
