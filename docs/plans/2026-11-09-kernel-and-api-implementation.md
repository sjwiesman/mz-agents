# Kernel and API Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Implement every change the reconciled review recommends: a validated, ownership-correct kernel with seals and compensation, and the one-body public API on top of it.

**Architecture:** The engine stays SQL views over insert-only tables on stock Materialize, with Python moving rows. Phases 7 to 11 fix the kernel: effect results, case seals, the withdraw-or-hold ownership rule, the `compensated` state and a hardened gate. Phase 12 replaces the step chain with one reactive body per workflow whose steps and loop iterations are derived child cases. Phases 13 to 17 add automatic undo, safe rollout, simplification, cost and retention. A developer track (D1, D2) runs beside them.

**Tech Stack:** Python 3.13, uv, pydantic 2, psycopg 3, Starlette, Materialize emulator in Docker (`mz-agents-dev`, port 16875), pytest and hypothesis.

**Spec:** `docs/reviews/2026-11-09-kernel-and-api/reconciled.md`. Background: `kernel-review.md` and `api-review.md` in the same folder. Executors read the spec section a task cites before starting it.

## Global Constraints

- No backwards compatibility. Remove old surfaces in the phase that replaces them. No deprecation shims, no overlap release.
- Wire protocol version becomes `1` in phase 7 and is the only supported version (`SUPPORTED_VERSIONS = (1,)`).
- Tables stay insert-only. Every view reads the newest row per identity. Maintenance deletes only rows no view can see.
- Settled decisions: stock Materialize, views decide, separate runtime and endpoint processes (a combined dev mode is fine), no RETAIN HISTORY or time-travel reads.
- Comments and docs follow `comment-style`: contracts not narration, no chronology, no em-dashes, avoid semicolons, no section banners or section-sign citations, docs teach usage.
- Every Materialize test uses the `mz` fixture (`pytestmark = pytest.mark.usefixtures("mz")`). Run the suite with `MZ_REQUIRED=1 uv run pytest -q` so a missing emulator fails instead of skipping.
- Commit at the end of every task. Messages end with:
  ```
  Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
  Claude-Session: https://claude.ai/code/session_01WFfCoUwoBv3DWXCci1ynes
  ```
- Never commit `.codex/` or the unrelated deletion of `sql/reference/durable-workflows.sql`. Stage files explicitly.
- When protocol models, keys or identity change, regenerate all three artifacts: `uv run python -m tests.protocol.fixtures`, `uv run python -m tests.protocol.vectors` (writes `docs/conformance/vectors.json`), and `uv run python -m mz_agents.protocol > docs/protocol.schema.json`. Keep `docs/protocol.md` and `docs/keys.abnf` in step.
- `Effect.issue` stays in the identity (0 unless re-issued). Task 10.3's `reissue=` bumps it. `keys.confirm_race_name` stays: the awaitable effect's `timeout=` races on it.
- Mark a phase done in `PLAN.md` (one line with the date) in its last task's commit.

## Decisions this plan fixes

The spec leaves these open. The plan settles them so tasks agree.

| Topic | Decision |
|---|---|
| Phase order | Predicted writes and dead code go first (phase 7), not in phase 8 of the spec. No user depends on them, and every later phase edits fewer views. Until phase 12, a step that reads a field its own effect changes sees the old value during CDC lag. No example or test does this. |
| Error names | Keep the codebase's `Error` suffix: `EffectFailedError`, `EffectUndoneError(EffectFailedError)`, `EffectUnknownError`, `ChildFailedError`, `ChildInputMismatchError`, `StepInputChangedError`. |
| Held declarations | Computed in views, not copied as rows. While a cell's latest run is not done, the latest done run's effects and children that it omits are held. Maintenance already keeps both runs. |
| Child result key | One key, `result:case:<wf>/<case>`, with value `{"status": "done" \| "failed", "output", "error", "input"}`. No separate `failed:case:` key. |
| Steps and iterations until phase 16 | Derived child workflows. A step is workflow `<wf>.<fn>`, case `<case>/<key or args hash>`. An `each` iteration runs the body in scope mode (Task 12.4). |
| Engine `step` column | Kept through phase 14 with the constant value `run` once phase 12 lands. Dropped in phase 15. |
| `ctx.keep_open` | `keep_open(duration=None, *, until=None, name="watch")`. `duration` counts from the first run that reached it, and re-runs do not move it. `until` moves with data, like `sleep_until`. |
| `ctx.each` end | Ends when `items` is exhausted. A case that waits for more items calls `ctx.keep_open`. |
| Views | Declared once, module level: `view(relation, *, key, row=Model)`. Registered with `Endpoint(..., views=[...])`. The manifest gains top-level `views` and `WorkflowUses.views` goes. |
| `revisit` | Kept as `@wf.revisit`, workflow level, for orphans whose action has no `undo=`. |
| Undo order | `ctx.undo()` compensates newest first by the effect's `confirmed` time. No `seq` column. |
| Error results | A model or tool error result expires after `RuntimeConfig.error_retry` (default 5 minutes), so the call reopens. |
| Runtime owner | `Runtime` generates `owner = uuid4().hex` at start. Outbox and seal reservations carry it. |

## Review Focus

Inputs the spec implies but no spec section tests. Each has a test in the owning task.

1. The runtime restarts between a seal reservation and its recheck. Expected: on start, the reservation is rechecked and becomes `sealed` or `released`. No case stays half-sealed. Test: `test_seal_recovered_after_restart` (Task 9.2).
2. A declared undo fails permanently. Expected: the original stays `confirmed`, keeps its claim, and appears in the `stuck_compensations` view. Nothing retries it in a loop. Test: `test_failed_undo_keeps_original` (Task 10.3).
3. A body calls the same step twice with equal args, or with `key=` and different args. Expected: one child case for equal args. `StepInputChangedError` for the keyed mismatch. Test: `test_step_identity` (Task 12.3).
4. A body raises after calling `ctx.keep_open`. Expected: the failed run holds, the case does not seal, and it re-runs when a read changes. Test: `test_keep_open_then_raise_holds` (Task 12.5).
5. `ctx.each` over an empty list, and over a list that shrinks. Expected: an empty list never enters the loop and leaves `state == init`. A completed run that drops an iteration withdraws its child, and after phase 13 its effects are undone. Tests: `test_each_empty` (Task 12.4), `test_each_shrink_undoes` (Task 13.1).

---

## Phase 7. Clean slate

Removes what the spec deletes outright, and moves the protocol to version 1. Spec: section 5.1 "Removed from today's engine", C7.

### Task 7.1: Commit the session's design material

**Files:**
- Add: `comparisons/`, `docs/essays/`, `docs/ideas/`, `docs/papers/`, `docs/plans/2026-11-0*.md`, `docs/reviews/`
- Check: `git status` shows `.codex/` untracked and unstaged

- [ ] **Step 1:** `git add comparisons docs` and confirm `git diff --cached --name-only | grep -c '^.codex'` prints `0`.
- [ ] **Step 2:** Commit: `Add framework comparisons, reviews and design notes`.

### Task 7.2: Delete predicted writes

**Files:**
- Modify: `src/mz_agents/runtime/sql/tables.sql` (drop `admitted_writes` and its indexes)
- Modify: `src/mz_agents/runtime/sql/views/03_current.sql` (delete `overlay`, `unobserved`, `own_admitted`, `tentative`, `visible`, `depends`. `current_base` reads `world` directly. `rollback` becomes one non-recursive select)
- Modify: `views/04_agenda.sql` (`due` read arm drops the `visible` and `own_admitted` joins), `views/05_gate.sql` (`admissible` and `held` drop `depends`), `views/06_operations.sql` (`approvals` drops `depends`), `sql/maintenance.sql`
- Modify: `src/mz_agents/runtime/effects.py` (delete `_record_writes`, `observe_window`)
- Modify: `src/mz_agents/sdk/declarations.py` (delete `Writes`, `Action.writes`), `sdk/ctx.py` (delete write prediction in `act`), `sdk/__init__.py`
- Modify: `src/mz_agents/protocol/models.py` (delete `Write`, `WriteDecl`, `InvokeResponse.writes`, `ActionDecl.writes`)
- Modify: tests that use `Writes` or predicted keys (`grep -rln "Writes\|admitted_writes\|overlay" tests examples comparisons`)

**Interfaces:**
- Produces: `rollback(run_id)` as
  ```sql
  SELECT DISTINCT rd.run_id FROM live_intents rd LEFT JOIN current cur ON cur.key = rd.key
  WHERE rd.kind = 'read' AND cur.val IS DISTINCT FROM rd.val
  ```

- [ ] **Step 1: Write the failing test** in `tests/engine/test_engine.py`:
  ```python
  def test_no_predicted_write_views(engine):
      views = {r[0] for r in engine.query("SELECT name FROM mz_views WHERE schema_id = "
                                         "(SELECT id FROM mz_schemas WHERE name = 'agents')")}
      assert not views & {"overlay", "unobserved", "own_admitted", "tentative", "visible", "depends"}
  ```
- [ ] **Step 2:** `MZ_REQUIRED=1 uv run pytest tests/engine/test_engine.py::test_no_predicted_write_views -q`. Expected: FAIL.
- [ ] **Step 3:** Make the deletions listed above. Delete tests whose only subject is predicted writes. Port tests that used `Writes` incidentally by removing the `writes=` argument.
- [ ] **Step 4:** `MZ_REQUIRED=1 uv run pytest -q`. Expected: PASS.
- [ ] **Step 5:** Commit: `Delete predicted writes and make rollback one join`.

### Task 7.3: Delete dead engine paths

Removes `leases`, `claimable`, `before:` keys, the `orphans:` key arm, `confirm_when` with the `executed` state, `proven` and the prove loop, and `on_effect_failed` with the `failed:` case arm and `supersedes` on the declaration (re-issue moves to `reissue=` in Task 10.3).

**Files:**
- Modify: `sql/tables.sql` (drop `leases`), `views/04_agenda.sql` (drop `claimable`, `proven`), `views/03_current.sql` (drop the `before:` and `orphans:` arms), `views/02_cases.sql` (drop the `failed:` arm), `views/01_generated.sql` (drop `failure_handlers`, `checked_actions` keeps only `hold`), `views/05_gate.sql` (`versions` drops the `supersedes` filter), `sql/maintenance.sql`
- Modify: `src/mz_agents/protocol/keys.py` (drop `before_key`, `orphans_key`, `confirm_race_name`, prefixes), `protocol/models.py` (drop `FailureDecl`, `Effect.supersedes`, `CheckDecl` kind `confirm`)
- Modify: `src/mz_agents/runtime/effects.py` (`Ok` always becomes `confirmed`, delete `prove`), `runtime/runtime.py` (drop the prove watcher), `runtime/schema.py` (drop `_failure_handlers`, confirm checks)
- Modify: `src/mz_agents/sdk/declarations.py` (delete `Action.confirm_when`, `Workflow.on_effect_failed`, `FailedEffect`), `sdk/virtual.py`, `sdk/ctx.py` (`act` loses `supersedes=`), `sdk/__init__.py`
- Modify: `src/mz_agents/protocol/models.py`, `sdk/invoke.py`, `runtime/invoker.py`: `SUPPORTED_VERSIONS = (1,)`, `Version = Literal[1]`, every `protocol=0` becomes `1`
- Modify: `tests/protocol/fixtures.py` and regenerate `tests/protocol/blender` vectors with `uv run python -m tests.protocol.fixtures`

- [ ] **Step 1: Write the failing tests:**
  ```python
  # tests/protocol/test_models.py
  def test_protocol_version_is_1():
      assert SUPPORTED_VERSIONS == (1,)
  # tests/sdk/test_declarations.py
  def test_removed_surface():
      assert not hasattr(Action, "confirm_when") and not hasattr(Workflow, "on_effect_failed")
  ```
- [ ] **Step 2:** Run both. Expected: FAIL.
- [ ] **Step 3:** Make the deletions. Delete tests whose subject is a removed feature (`grep -rln "confirm_when\|on_effect_failed\|before:\|orphans:\|leases\|executed" tests`).
- [ ] **Step 4:** `MZ_REQUIRED=1 uv run pytest -q`. Expected: PASS.
- [ ] **Step 5:** Commit: `Delete leases, before keys, confirm checks and failure handlers; protocol 1`.

---

## Phase 8. Effect results, and pin the counterexamples

Spec: section 7 phase 1, C2 step 1.

### Task 8.1: Pin T1 to T7 as expected failures

**Files:**
- Create: `tests/sim/test_counterexamples.py` from `docs/reviews/2026-11-09-kernel-and-api/counterexamples/*.py`, one module with one `Simulation` fixture
- Modify: the source files' header docstring to point at the new test

Each test asserts the correct behavior and carries `@pytest.mark.xfail(strict=True, reason="<phase that fixes it>")`. Strict means the phase that fixes it must remove the marker.

| Test | Assertion after the fix | Fixed in |
|---|---|---|
| `test_t1_redeclared_after_recall` | after ship, recall, ship: `applied(ship) == 2` or the output records `EffectUndoneError` | 10.3 |
| `test_t2_row_delete_after_finish` | after deleting the finished case's row: `applied(recall) == 0` | 9.1 |
| `test_t3_deadline_fixed` | `fire_at` of the `after:` read is equal across every run that reads it | 9.3 |
| `test_t4_cold_chain` | a `done` run exists and the output is `"30"` | 11.3 |
| `test_t5_child_input_mismatch` | the second parent run is `failed` with `ChildInputMismatchError` | 10.2 |
| `test_t6_suspended_parent_holds_child` | while the parent awaits approval: `applied(recall) == 0`. After approval: one ship, no recall | 10.1 |
| `test_t7_redecided_amount_replaced` | after 300 then 250: one pay of 300, one reversal of 300, one pay of 250 | 10.3 |

- [ ] **Step 1:** Write the module with the table's assertions and markers.
- [ ] **Step 2:** `MZ_REQUIRED=1 uv run pytest tests/sim/test_counterexamples.py -q`. Expected: 7 xfailed.
- [ ] **Step 3:** Commit: `Pin the kernel review's counterexamples as expected failures`.

### Task 8.2: Record action results

**Files:**
- Modify: `sql/tables.sql` (`outbox` adds `result jsonb`), `views/03_current.sql` (`outcome:` arm value), `runtime/effects.py` (`_outbox` takes `result`, `execute` records `res.result` with `confirmed`)
- Modify: `protocol/models.py` (`Ok.result` documented as recorded), `sdk/declarations.py:318` docstring, `sdk/invoke.py::run_act` returns the body's return value as `Ok.result`
- Modify: `sdk/ctx.py`: `EffectHandle` becomes awaitable, returning the result. Delete `ctx.confirmed` and `_Confirm`.
- Test: `tests/sim/test_effects.py`, `tests/sdk/test_ctx.py`

**Interfaces:**
- Produces: `outcome:<effect_id>` value `{"state": "confirmed" | "failed" | "unknown" | "superseded", "result": <json or null>, "error": <text or null>}`
- Produces: `ctx.act(action, args, *, timeout: timedelta | None = None) -> EffectHandle[R]`. `await handle` returns `R`, raises `EffectFailedError`, `EffectUnknownError`, `EffectSupersededError`, or `EffectTimeoutError`. An unawaited handle is fire and forget and is exempt from the never-awaited check.
- Produces: `@action(..., permanent: tuple[type[BaseException], ...] = ())`. A body raising one of these is `ActFailure(error_class="permanent")`.

- [ ] **Step 1: Write the failing tests:**
  ```python
  # tests/sim/test_effects.py
  def test_act_returns_result(sim):
      # action body returns "TRK-1"; step returns await ctx.act(reship, ...)
      ...
      assert sim.result(wf, "c1").output == "TRK-1"
  def test_result_survives_lost_act_response(sim):
      sim.fail_requests("/act", status=503, after_running=True)
      ...
      assert sim.result(wf, "c2").output == "TRK-1" and len(sim.action(reship).calls()) == 2
  # tests/sdk/test_ctx.py
  def test_permanent_exception_types():
      # body raises SoldOut, declared permanent=(SoldOut,)
      assert run_act(endpoint, req).error_class == "permanent"
  ```
- [ ] **Step 2:** Run them. Expected: FAIL.
- [ ] **Step 3:** Implement. Port every `await ctx.confirmed(ctx.act(...))` in `tests/`, `examples/` and `comparisons/mz_agents/` to `await ctx.act(...)`. Delete the replay tools in `comparisons/mz_agents/s3_*.py` and `s7_*.py` that recovered results.
- [ ] **Step 4:** `MZ_REQUIRED=1 uv run pytest -q`. Expected: PASS.
- [ ] **Step 5:** Commit: `Record action results and return them from ctx.act`.

### Task 8.3: Baseline measurements

**Files:**
- Create: `scripts/baseline.py`, output `docs/reviews/2026-11-09-kernel-and-api/baseline.json`

**Interfaces:**
- Produces: `uv run python scripts/baseline.py --out <path>` writing `{"seconds_per_hop": float, "s6_200_pages_seconds": float, "s6_intent_rows": int, "bytes_per_waiting_case": int, "view_count": int, "hydration_seconds": float}`. `seconds_per_hop` is the mean time from a tool call's `calls` row to the next run of its step, over 50 calls. `bytes_per_waiting_case` is total `mz_storage_usage` bytes for engine tables divided by 1,000 cases waiting on an approval.

- [ ] **Step 1:** Write the script against `Simulation` and the `comparisons/mz_agents` S1 and S6 workflows.
- [ ] **Step 2:** Run it. Expected: the JSON file exists with all six fields, and `s6_intent_rows` is within 10% of 20,705.
- [ ] **Step 3:** Commit: `Record a cost baseline`. Mark phases 7 and 8 done in `PLAN.md`.

---

## Phase 9. Validated seals at case grain, fixed deadlines

Spec: K7, C1 step 1, section 7 phase 2.

### Task 9.1: The seals table and `finished` from seals

**Files:**
- Modify: `sql/tables.sql`: new table
  ```sql
  CREATE TABLE IF NOT EXISTS seals (workflow text, case_id text, scope text, run_id text, output jsonb,
                                    state text, owner text, fire_at mz_timestamp, at mz_timestamp);
  ```
  `state` is `reserved | sealed | released`. `scope` is `''` for the case, `timer:<read key>` for a deadline.
- Modify: `views/02_cases.sql`: `seal_state` (newest row per `(workflow, case_id, scope)`), `finished` becomes `SELECT workflow, case_id FROM seal_state WHERE scope = '' AND state = 'sealed'`. `cases` keeps every case with a case seal whatever its source says (a `sealed_roots` arm in `found`). `live_intents` read arm keys off the new `finished`.
- Modify: `views/04_agenda.sql`: new `sealing` view, one row per case whose latest run of some step is `done`, has `finished`, is not in `rollback`, and has no `reserved` or `sealed` case seal.
- Modify: `views/03_current.sql` and `views/06_operations.sql`: `result:case:` and `case_results` read the seal's `output`.

**Interfaces:**
- Produces: `sealing(workflow, case_id, run_id, output text)` and `seal_state(workflow, case_id, scope, run_id, output, state, owner, fire_at, at)`.

- [ ] **Step 1: Write the failing test** in `tests/engine/test_engine.py`:
  ```python
  def test_finished_needs_a_seal(engine):
      # record a done run with finished=true for case f1
      assert engine.query("SELECT * FROM finished WHERE case_id = 'f1'") == []
      assert [r[1] for r in engine.query("SELECT workflow, case_id FROM sealing")] == ["f1"]
  ```
- [ ] **Step 2:** Run. Expected: FAIL.
- [ ] **Step 3:** Implement the table and views.
- [ ] **Step 4:** Run the test. Expected: PASS. The Simulation suite fails here until Task 9.2 adds the Sealer, so do not commit yet.
- [ ] **Step 5:** Continue to Task 9.2 and commit both tasks together.

### Task 9.2: The Sealer loop

**Files:**
- Create: `src/mz_agents/runtime/sealer.py`
- Modify: `runtime/runtime.py` (fifth watcher on `sealing`, recover on start), `runtime/watch.py` only if `WorkQueue` needs a new key shape
- Test: `tests/sim/test_lifecycle.py`

**Interfaces:**
- Produces:
  ```python
  class Sealer:
      def __init__(self, pool: Pool, owner: str) -> None: ...
      async def handle(self, row: tuple) -> None: ...   # (workflow, case_id, run_id, output)
      async def recover(self) -> None: ...
  ```
  `handle` writes `reserved`, then in a later statement checks that `run_id` is still the latest done run of its step and not in `rollback`. It writes `sealed` with the output, or `released`. `recover` rechecks every `reserved` row.

- [ ] **Step 1: Write the failing tests:**
  ```python
  def test_finish_over_stale_read_reruns(sim):
      # step reads flag, finishes. Flip the flag between the run's read_at and its recording
      # (sim.fail_requests('/invoke', delay=...)). Expect a second run and the result from it.
      assert sim.result(wf, "s1").output == {"flag": 2}
  def test_seal_recovered_after_restart(sim):
      # Sealer writes reserved, then the runtime is restarted before the recheck
      # (monkeypatch Sealer to raise after reserving once).
      sim.restart(); sim.settle()
      assert sim.result(wf, "s2") is not None
      assert sim._query("SELECT count(*) FROM seal_state WHERE state = 'reserved'") == [(0,)]
  ```
- [ ] **Step 2:** Run. Expected: FAIL.
- [ ] **Step 3:** Implement `Sealer` and wire it into `Runtime.run`.
- [ ] **Step 4:** `MZ_REQUIRED=1 uv run pytest -q`. Expected: PASS, and `test_t2_row_delete_after_finish` XPASS. Remove its marker. Add `client.cancel` documentation stating that deleting a sealed case's row does nothing (operator cancel arrives in Task 13.2).
- [ ] **Step 5:** Commit: `Seal cases through a validated recheck`.

### Task 9.3: Deadlines as seal rows

**Files:**
- Modify: `runtime/invoker.py`: `_record` writes a `sealed` row with scope `timer:<key>` and `fire_at` for each timed read whose key has no timer seal yet. `invoke` reads `timers` from `seal_state` for the case, not from the previous run.
- Modify: `sdk/ctx.py`: `sleep_until` keeps passing its own `fire_at`, which the invoker records as a new timer seal when it differs.

**Interfaces:**
- Consumes: `seal_state` from Task 9.1.
- Produces: `timers` in `InvokeRequest` built from `SELECT scope, fire_at FROM seal_state WHERE workflow = %s AND case_id = %s AND scope LIKE 'timer:%%'`.

- [ ] **Step 1:** Remove the xfail marker from `test_t3_deadline_fixed`.
- [ ] **Step 2:** Run it. Expected: FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** `MZ_REQUIRED=1 uv run pytest -q`. Expected: PASS.
- [ ] **Step 5:** Commit: `Keep deadlines as timer seals`. Mark phase 9 done.

---

## Phase 10. Ownership, hold, `compensated`

Spec: K3, K4, K6 (manual part), C3, C4, C8 for children, section 7 phase 3. Approvals become requests here because the queue must use the hold rule.

### Task 10.1: One ownership rule and one hold rule

**Files:**
- Modify: `views/02_cases.sql`:
  - `latest_run` in `cases` and `latest` stay. New `latest_done` (newest `done` run per cell).
  - New `owned`: declarations (effect and child intents) of the latest run when it is `done`, plus, when it is not, the latest run's declarations and the latest done run's declarations that the latest run omits, with `held = true` on those.
  - The `child` arm of `found` reads `owned`, so a suspended parent keeps its child.
  - New `unsettled(workflow, case_id, step)`: a cell whose latest run is not `done` or is in `rollback`, every downstream step of such a cell, and every cell of a descendant case of such a cell. Replaces `step_blocked` and `waiting_on_ancestor`.
  - `ancestors` gets `WHERE a.depth < 64`.
- Modify: `views/05_gate.sql`: `admissible` excludes effects all of whose owners are held or unsettled (one `held_effects` view). `held` reports `'held by a re-deciding owner'`.
- Modify: `views/02_cases.sql` revisit arm and `views/06_operations.sql` `orphans`: an effect is orphaned only when no row of `owned` in any case declares it.

**Interfaces:**
- Produces: `owned(workflow, case_id, step, run_id, kind, key, ref, val, held bool)`, `unsettled(workflow, case_id, step)`, `held_effects(effect_id)`.

- [ ] **Step 1: Write the failing tests** in `tests/sim/test_lifecycle.py`:
  ```python
  def test_shared_effect_not_orphaned_while_another_case_declares_it(sim): ...
      assert applied(sim, recall, "o9") == 0
  def test_child_effect_held_while_parent_redecides(sim): ...   # I15
      assert sim.effects(ship) == []   # until the parent is done again
  ```
  Remove the marker from `test_t6_suspended_parent_holds_child`.
- [ ] **Step 2:** Run. Expected: FAIL.
- [ ] **Step 3:** Implement the views. Delete `step_blocked` and `waiting_on_ancestor` and their uses in `due`, `admissible`, `held` and `approvals`.
- [ ] **Step 4:** `MZ_REQUIRED=1 uv run pytest -q`. Expected: PASS.
- [ ] **Step 5:** Commit: `A completed run withdraws, a suspended run holds`.

### Task 10.2: Child results, failure and input mismatch

**Files:**
- Modify: `views/03_current.sql`: the `result:case:` arm carries `{"status", "output", "error", "input"}` for sealed cases and for cases whose latest run failed.
- Modify: `sdk/ctx.py` `_Child._resolve`: raise `ChildFailedError(workflow, case_id, error)` on `failed`, `ChildInputMismatchError(workflow, case_id, expected, got)` when `input` differs from what this parent passes, else return the output. `ctx.child(..., timeout: timedelta | None = None)` races the key and raises `TimeoutError` subclass `ChildTimeoutError`.
- Modify: `sdk/errors.py`, `sdk/__init__.py`

- [ ] **Step 1:** Remove the marker from `test_t5_child_input_mismatch`. Add:
  ```python
  def test_child_failure_raises(sim): ...
      assert sim.result(parent, "p2").error.startswith("ChildFailedError")
  def test_child_timeout(sim): ...
      sim.advance(timedelta(hours=2))
      assert sim.result(parent, "p3").output == "timed out"
  ```
- [ ] **Step 2:** Run. Expected: FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** `MZ_REQUIRED=1 uv run pytest -q`. Expected: PASS.
- [ ] **Step 5:** Commit: `Raise on child failure, input mismatch and timeout`.

### Task 10.3: The `compensated` state, claim release and `reissue=`

**Files:**
- Modify: `sql/tables.sql` (`outbox` adds `compensates text`), `views/02_cases.sql` (`effect_state` orders `compensated` last), `views/03_current.sql`:
  - `claims` excludes `compensated`.
  - `effect_status` reports no `superseded` for a version whose key is held by an effect with a `compensates` effect in flight.
  - The `outcome:` arm includes `compensated` with the original result.
- Modify: `runtime/effects.py`: when an effect whose declaration carries `compensates` reaches `confirmed`, write an outbox row `compensated` for the effect it names, in the same transaction.
- Modify: `protocol/models.py` (`Effect.compensates: Fingerprint | None`), `sdk/ctx.py`:
  - `ctx.act(..., reissue: EffectFailedError | None = None)` bumps `issue` from the error's issue.
  - Awaiting an effect whose outcome is `compensated` raises `EffectUndoneError(result=...)`.
- Modify: `sdk/declarations.py` `Revisit`: each entry has `.effect_id`, and `ctx.act(undo_action, args, compensates=entry.effect_id)` is how a revisit handler names its target. `compensates` is keyword-only on `ctx.act` and takes the effect ID as a `str`.
- Modify: `views/06_operations.sql`: new `stuck_compensations`, compensating effects that ended `failed` or `unknown`.

**Interfaces:**
- Produces: `class EffectUndoneError(EffectFailedError)` with `.result`, `.effect_id`, `.issue`.
- Produces: `ctx.act(action, args, *, timeout=None, reissue: EffectFailedError | None = None, compensates: str | None = None) -> EffectHandle[R]`.

- [ ] **Step 1:** Remove the markers from `test_t1_redeclared_after_recall` and `test_t7_redecided_amount_replaced`. Add `test_failed_undo_keeps_original`:
  ```python
  sim.action(recall).fails(permanent=True)
  ...
  assert state_of(sim, ship_eid) == "confirmed"
  assert sim._query("SELECT action FROM stuck_compensations") == [("wh.recall",)]
  ```
- [ ] **Step 2:** Run. Expected: FAIL.
- [ ] **Step 3:** Implement. T1's step catches `EffectUndoneError` and calls `ctx.act(ship, ..., reissue=e)`.
- [ ] **Step 4:** `MZ_REQUIRED=1 uv run pytest -q`. Expected: PASS.
- [ ] **Step 5:** Commit: `Compensation releases the claim and surfaces as EffectUndoneError`.

### Task 10.4: Approvals and calls become requests

**Files:**
- Modify: `sql/tables.sql`: rename `calls` to `requests`, `kind` gains `person`. Drop `runs.approvals`.
- Modify: `runtime/invoker.py` `_record` writes approvals as `requests` rows with `request = {case, step, name, queue, show, material}`.
- Modify: `views/06_operations.sql`: `open_calls` reads `requests` where kind in (`model`, `tool`). `approvals` reads `requests` where kind is `person`, awaited by a live read of `result:<fp>` in a cell not in `unsettled` and not rolled back, with no answer.
- Modify: `runtime/caller.py`, `client.py`, `testing.py`, `sql/maintenance.sql`, and every query naming `calls`.

- [ ] **Step 1: Write the failing test:**
  ```python
  def test_approval_is_a_request(sim): ...
      assert sim._query("SELECT kind FROM requests WHERE fingerprint = %s", [req.fingerprint]) == [("person",)]
  ```
- [ ] **Step 2:** Run. Expected: FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** `MZ_REQUIRED=1 uv run pytest -q`. Expected: PASS.
- [ ] **Step 5:** Commit: `Approvals are requests of kind person`. Mark phase 10 done.

---

## Phase 11. Gate hardening and liveness

Spec: K5, K8, section 4 items 12 and 13, section 7 phase 4.

### Task 11.1: Owner token and other-holder recheck

**Files:**
- Modify: `sql/tables.sql` (`outbox` adds `owner text`), `runtime/runtime.py` (owner at start, passed to `Effects` and `Sealer`), `runtime/effects.py`
- Modify: `runtime/watch.py`: `WorkQueue` keys effect work by `(action, key)`, so one key has at most one task. A queued row is re-read from `eligible` before it runs.

**Interfaces:**
- Produces: `Effects(pool, registry, owner: str)`. The recheck after reserving is
  ```sql
  SELECT 1 FROM admissible a WHERE a.effect_id = %(eid)s
    AND NOT EXISTS (SELECT FROM effect_state s WHERE s.action = a.action AND s.key = a.key
                    AND s.effect_id <> a.effect_id AND s.state NOT IN ('released', 'compensated')
                    AND NOT (s.state = 'admitted' AND s.owner = %(owner)s AND s.at > %(reserved_at)s))
  ```
  An earlier reservation by another owner, or any other holder, releases this one.

- [ ] **Step 1: Write the failing test** in `tests/sim/test_effects.py`:
  ```python
  def test_two_runtimes_admit_once(mz):
      # two Simulation runtimes on one database (Simulation(..., runtimes=2))
      assert len(sim.action(ship).calls()) == 1
  ```
- [ ] **Step 2:** Run. Expected: FAIL.
- [ ] **Step 3:** Implement, including `Simulation(..., runtimes: int = 1)` in `testing.py`.
- [ ] **Step 4:** `MZ_REQUIRED=1 uv run pytest -q`. Expected: PASS.
- [ ] **Step 5:** Commit: `Reserve effects with an owner token and recheck other holders`.

### Task 11.2: Durable attempt window and recovery sweep

**Files:**
- Modify: `runtime/effects.py`: the idempotency window runs from the first `attempting` row's `at` in `outbox`, read once per `execute`. `_recover_one` keeps it. A timer calls `recover()` every `RuntimeConfig.sweep` (default 60 s) for rows in `stuck_effects` owned by no live task of this runtime.
- Modify: `runtime/runtime.py`, `RuntimeConfig.sweep: timedelta`

- [ ] **Step 1: Write the failing test:**
  ```python
  def test_restart_does_not_extend_window(sim):
      # idempotent ttl 10 min, body returns unknown each time; restart after 6 sim-minutes
      assert state_of(sim, eid) == "unknown" and attempts_after_ttl(sim, eid) == 0
  ```
- [ ] **Step 2:** Run. Expected: FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** `MZ_REQUIRED=1 uv run pytest -q`. Expected: PASS.
- [ ] **Step 5:** Commit: `Measure the idempotency window from the outbox and sweep stuck effects`.

### Task 11.3: Discovery, error expiry and logical timestamps

**Files:**
- Modify: `runtime/invoker.py`: replace the three-restart cap. Restart at a fresh `read_at` while the previous attempt learned at least one new key, and stop with `RuntimeError` after `max_keys` (default 10,000) distinct keys.
- Modify: `runtime/caller.py::record_result`: an error result gets `expires_at = at + error_retry`.
- Modify: every runtime `INSERT` that writes `at` uses the session's `mz_now()` read in the same transaction (`Database.now`), not `now()`. Start with a spike step that confirms an `INSERT ... VALUES (%s::text::mz_timestamp)` from `mz_now()` round-trips.

- [ ] **Step 1:** Remove the marker from `test_t4_cold_chain`. Add:
  ```python
  def test_tool_error_retries_after_expiry(sim):
      sim.tool(track).raises(ToolError("down"))
      ...; sim.tool(track).returns("ok"); sim.advance(timedelta(minutes=6)); sim.settle()
      assert sim.result(wf, "e1").output == "ok"
  ```
- [ ] **Step 2:** Run. Expected: FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** `MZ_REQUIRED=1 uv run pytest -q`. Expected: PASS, and no test in `test_counterexamples.py` carries a marker.
- [ ] **Step 5:** Commit: `Converge discovery, expire error results, stamp rows with logical time`.

### Task 11.4: One `blocked_commits` relation and `on_conflict`

**Files:**
- Modify: `views/05_gate.sql`: `blocked_commits(effect_id, why)` unions pauses, `hold_while` checks, budgets and unresolved conflicts. `admissible` is candidates past settle, not in `held_effects`, not in `blocked_commits`. `held` reads `why` from it.
- Modify: `sdk/declarations.py` `action(..., on_conflict: Literal["hold", "first"] = "hold")`, `protocol/models.py` `ActionDecl.on_conflict`, `views/05_gate.sql` `candidates`: with `first`, the version with the smallest `ready_at` is the candidate.

- [ ] **Step 1: Write the failing test:**
  ```python
  def test_on_conflict_first(sim):
      # two cases declare different amounts for one order, action on_conflict="first"
      assert [a.amount for a in sim.action(refund).applied()] == [300]
  ```
- [ ] **Step 2:** Run. Expected: FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** `MZ_REQUIRED=1 uv run pytest -q`. Expected: PASS.
- [ ] **Step 5:** Commit: `Gate predicates in one relation; on_conflict first`. Mark phase 11 done.

---

## Phase D1. Developer loop, first half

Can run any time after phase 8. Spec: section 7 developer track.

### Task D1.1: Case handles

**Files:**
- Modify: `src/mz_agents/client.py`, `src/mz_agents/testing.py`

**Interfaces:**
- Produces:
  ```python
  class CaseHandle:
      workflow: str; case_id: str
      def result(self, timeout: timedelta | None = None) -> CaseResult: ...   # polls case_results, raises TimeoutError
      def send(self, name: str, payload: Any = None) -> None: ...
      def cancel(self) -> None: ...
  Client.start(workflow, case_id, input=None) -> CaseHandle
  Client.case(workflow, case_id) -> CaseHandle
  ```
  `Simulation.start` returns the same type, and `result(timeout)` settles while it waits.

- [ ] **Step 1:** Test `test_handle_result_waits` (start, `h.result(timedelta(seconds=30)).output == ...`) and `test_handle_result_times_out`.
- [ ] **Step 2:** Run. Expected: FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** Run the suite. Expected: PASS.
- [ ] **Step 5:** Commit: `Return a handle from Client.start`.

### Task D1.2: Per-test time scale and `mz-agents dev`

**Files:**
- Modify: `src/mz_agents/testing.py` (`Simulation(..., time_scale: float = 600.0)`), `src/mz_agents/cli.py` (`dev` command)
- Create: `src/mz_agents/dev.py`

**Interfaces:**
- Produces: `mz-agents dev app:ENDPOINT [--url URL] [--schema S]`. It deploys, starts the endpoint on a free port and the runtime in one process, and prints the URL. It fails with a one-line message naming `docker run ... materialize/materialized` when Materialize is unreachable.
- Produces: `Simulation(time_scale=...)`. Document the measured floor in the docstring after Step 4.

- [ ] **Step 1:** Tests: `test_time_scale_parameter` (a 1-hour sleep with `time_scale=3600` settles under 5 s) and `tests/engine/test_cli.py::test_dev_starts` (subprocess, waits for the printed URL, `GET /healthz` is 200).
- [ ] **Step 2:** Run. Expected: FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** Run. Expected: PASS. Measure the smallest scale at which `tests/sim/test_waits.py` passes three times in a row, and record it in the docstring.
- [ ] **Step 5:** Commit: `Add mz-agents dev and a per-test time scale`.

---

## Phase 12. The new surface over child cases

Spec: section 5.2 (API), 5.3 (mechanism map), C5, C8, section 6 (S1 to S8). This phase removes `@wf.step(after=)`, `ctx.finish`, `ctx.case`, `Workflow.view` and `Workflow.cases(...)`.

### Task 12.1: Typed module-level views

**Files:**
- Modify: `sdk/declarations.py`: `view(relation: str, *, key: str | None, row: type[BaseModel]) -> View[T]`. Columns are `row`'s field names. Delete `Workflow.view`.
- Modify: `sdk/endpoint.py` `Endpoint(..., views: Sequence[View] = ())`, `protocol/models.py` `Manifest.views`, drop `WorkflowUses.views`, `runtime/schema.py` reads manifest views.
- Modify: `sdk/ctx.py`:
  - `ctx.read(view, key=None, *, fields=None) -> T | None` returns a `row` instance, partial when `fields` is set.
  - `ctx.get(view, key=None, *, fields=None) -> T` suspends while the row is absent.
  - `ctx.read` of a view not registered on the endpoint raises `UsageError`.

- [ ] **Step 1:** Tests in `tests/sdk/test_ctx.py`: `test_read_returns_model`, `test_get_suspends_when_absent` (response status `pending`, the row key read), `test_unregistered_view_raises`.
- [ ] **Step 2:** Run. Expected: FAIL.
- [ ] **Step 3:** Implement, and port all callers.
- [ ] **Step 4:** Run the suite. Expected: PASS.
- [ ] **Step 5:** Commit: `Declare typed views once per endpoint`.

### Task 12.2: One body per workflow, return seals the case

**Files:**
- Modify: `sdk/declarations.py`:
  - `Workflow(name, *, cases: View | None = None, children: Sequence[Workflow | str] | None = None)`.
  - `Workflow.run` as a decorator for `async def body(ctx: Ctx, input: In) -> Out`, exactly one per workflow, else `UsageError` at `Endpoint` construction.
  - Delete `Step`, `Workflow.step(after=)`, `step_named`, `root`, `Workflow.cases(...)`.
- Modify: `sdk/invoke.py`: invocations name step `run`. `finished` is true on every `done` response unless the body called `ctx.keep_open` and its timer has not fired. Delete `ctx.finish`, `ctx.case`.
- Modify: `protocol/models.py` (`WorkflowDecl.steps` becomes a single body), `runtime/schema.py` (`steps` has one row per workflow)
- Modify: `sdk/declarations.py` `Workflow.revisit`, now a plain decorator with no step argument, for orphans of this workflow whose action has no `undo=`.

**Interfaces:**
- Produces: the body is invoked as step `"run"`. Its input is the case input or the `cases` row as the view's model.

- [ ] **Step 1:** Tests: `test_return_seals_case` (Simulation, `h.result().output == "done"`, no further runs after a read changes) and `test_two_bodies_rejected`.
- [ ] **Step 2:** Run. Expected: FAIL.
- [ ] **Step 3:** Implement. Leave `examples/`, `comparisons/` and Simulation tests that use the old chain failing until Task 12.8. Mark them `pytest.mark.skip(reason="ported in 12.8")` in this commit.
- [ ] **Step 4:** `MZ_REQUIRED=1 uv run pytest tests/sdk tests/protocol tests/engine -q`. Expected: PASS.
- [ ] **Step 5:** Commit: `One body per workflow; returning seals the case`.

### Task 12.3: Steps as derived child workflows

**Files:**
- Modify: `sdk/declarations.py`: `Workflow.step` decorator for `async def fn(ctx: Ctx, *args) -> T` returns `StepFn[T]`.
- Modify: `sdk/virtual.py`: `step_workflows(wf) -> list[Workflow]`, one derived workflow `f"{wf.name}.{fn.__name__}"` per step, registered by `Endpoint`, whose body calls `fn(ctx, *input["args"])` and returns its value.
- Modify: `sdk/ctx.py`: `ctx.step(fn, *args, key: Any = None, timeout: timedelta | None = None) -> Pending[T]`.
  - Child case ID `f"{ctx.key}/{fn.__name__}/{key}"` when `key` is set, else `f"{ctx.key}/{fn.__name__}/{args_hash}"` (first 16 hex of the canonical args hash).
  - Input `{"args": [...]}`.
  - With `key`, a stored input that differs raises `StepInputChangedError`.
  - `ctx.model(prompt, *, output, key: str | None = None)`: with `key`, the call's fingerprint is `(workflow, case, key)` instead of the prompt. A recorded request whose prompt differs raises `StepInputChangedError`.
  - Children of the derived workflows are allowed implicitly.

- [ ] **Step 1:** Tests: `test_step_fixed_once_returned` (a read inside the step changes after it returned: the body is not re-asked, the step's model call count stays 1), `test_step_identity` (equal args give one child case. `key="k"` with new args raises `StepInputChangedError`. No `key` with new args gives a second case and the first is unreached).
- [ ] **Step 2:** Run. Expected: FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** Run. Expected: PASS.
- [ ] **Step 5:** Commit: `Steps are derived child workflows`.

### Task 12.4: `ctx.each` over children in scope mode

**Files:**
- Modify: `sdk/ctx.py`, `sdk/invoke.py`, `sdk/virtual.py`

**Interfaces:**
- Produces: `ctx.each(name: str, items: Sequence[T], *, init: S) -> AsyncIterator[Iteration[T, S]]`, where `Iteration` has `.item: T`, `.index: int` and `.state: S` (settable).
- Parent mode: for each index in order, declare child `(f"{wf}.each.{name}", f"{case}/{name}/{i}")` with input `{"input": <body input>, "item": item, "state": state, "index": i}`. Await its result as the next state and yield nothing. A pending child suspends the body. After the loop, the iterator's `.state` holds the final state. The `async for` body is never executed in parent mode.
- Scope mode, the derived each-workflow: run the parent body with `input["input"]`. Reads, calls and declarations made outside the target iteration are not recorded. `ctx.each(name, ...)` yields exactly one `Iteration` built from the child input. When the `async for` body ends, the SDK raises an internal `_ScopeDone(state)`, which `handle_invoke` turns into `done` with `output = state`.
- A body that reaches the same `ctx.each` name twice raises `UsageError`.

- [ ] **Step 1:** Tests:
  - `test_each_settles_iterations`: two events, an order changes after turn 1. Turn 1's model call count stays 1 and one mail per turn.
  - `test_each_empty`: no items. The loop body never runs and `.state == init`.
  - `test_each_outer_reads_not_recorded_in_iteration`: the iteration's intents contain no `events:` read.
- [ ] **Step 2:** Run. Expected: FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** Run. Expected: PASS.
- [ ] **Step 5:** Commit: `ctx.each runs each iteration as a settled child`.

### Task 12.5: `ctx.keep_open`, `ctx.until`, `ctx.signal` and timeouts

**Files:**
- Modify: `sdk/ctx.py`, `sdk/invoke.py`, `views/03_current.sql` (the `events:` arm gets `since = max(at)`)

**Interfaces:**
- Produces:
  ```python
  ctx.keep_open(duration: timedelta | None = None, *, until: datetime | None = None, name: str = "watch") -> None
  await ctx.until(view, key, predicate: Callable[[T], bool], *, timeout: timedelta, name: str) -> T | None
  await ctx.signal(name: str, *, timeout: timedelta | None = None) -> Any
  ctx.tool(tool, *args, fresh_for=None, timeout: timedelta | None = None)
  ```
- `keep_open` reads the timer `after:<wf>/<case>/run/keep_open:<name>`. While it has not fired, a `done` response has `finished = false`. Once it fires, the next `done` has `finished = true`. Calling it with neither `duration` nor `until` raises `UsageError`.
- `until` is a read plus a named sleep. It returns the row when `predicate(row)` holds, `None` once the sleep fires first.
- `signal` races `events:` (which now has `since`) and returns the first payload or raises `SignalTimeoutError`.

- [ ] **Step 1:** Tests:
  - `test_keep_open_withdraws_after_return`: S2 shape. A flag flips after the refund, the body returns `"chargeback"`, and the refund is orphaned (the undo comes in phase 13, so assert it appears in `orphans`).
  - `test_keep_open_seals_at_deadline`.
  - `test_keep_open_then_raise_holds`.
  - `test_until_returns_none_on_timeout`.
  - `test_signal_timeout`.
- [ ] **Step 2:** Run. Expected: FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** Run. Expected: PASS.
- [ ] **Step 5:** Commit: `keep_open, until, signal and timeouts`.

### Task 12.6: `undo=` and `ctx.undo()`

**Files:**
- Modify: `sdk/declarations.py` `action(..., undo: Action | None = None, undo_args: Callable[[A, R], Any] | None = None)`, `protocol/models.py` `ActionDecl.undo: str | None`
- Modify: `sdk/ctx.py`: `ctx.undo() -> Pending[None]`.
  - Reads `undoable:<wf>/<case>`, a new key whose value is this case's confirmed effects with a declared undo, not yet compensated, ordered by confirmed time.
  - Declares each undo newest first, one at a time, with `compensates=` set.
  - Resolves when every one is `confirmed`, and raises `EffectFailedError` if one fails.
  - `undo_args` defaults to the original args.
- Modify: `views/03_current.sql` (`undoable:` arm), `protocol/keys.py` (`undoable_key`)

- [ ] **Step 1:** Test `test_saga_undo`: S7 with the car sold out. Hotel then flight are cancelled in that order. On replay the saga's `except EffectFailedError` reaches `ctx.undo()` again and declares nothing new: `len(sim.action(cancel_flight).calls()) == 1`.
- [ ] **Step 2:** Run. Expected: FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** Run. Expected: PASS.
- [ ] **Step 5:** Commit: `Declared undo and ctx.undo`.

### Task 12.7: `changes=` lint

**Files:**
- Modify: `sdk/declarations.py`: `Changes(view: View, key_arg: str, field: str)`, `action(..., changes: Sequence[Changes] = ())`.
- Modify: `sdk/invoke.py`: after a body run, if any read made outside a step or iteration is of a `(view, field)` that an action declared in the same run changes for the same key, the run fails with `UsageError("reads <field> that <action> changes: decide inside a step")`.

- [ ] **Step 1:** Test `test_changes_lint` (body reads `payments.refunded_cents` and declares `refund`, whose `changes=` names that field: the result is failed with that message. The same read inside a step passes).
- [ ] **Step 2:** Run. Expected: FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** Run. Expected: PASS.
- [ ] **Step 5:** Commit: `Lint reads of fields a declared action changes`.

### Task 12.8: Port examples, tests and comparisons, then re-score

**Files:**
- Modify: `examples/refunds/app.py`, `examples/rebooking/app.py`, `examples/assistant/app.py`, `tests/sdk/blender_app.py`, `tests/protocol/fixtures.py` (regenerate vectors), every Simulation test skipped in 12.2
- Modify: `comparisons/mz_agents/s1_*.py` to `s7_*.py` per spec section 6. Use the S2 code in spec C5, and the S5 code with `ctx.keep_open` from `docs/reviews/2026-11-09-kernel-and-api/reconciled.md` plus the `closed` event.
- Create: `comparisons/mz_agents/s8_rollout.py` and the S8 entry in `comparisons/README.md`
- Modify: `comparisons/mz_agents/NOTES.md` (new scores and line counts), `comparisons/COMPARISON.md` (a new column)

- [ ] **Step 1:** Remove every `skip(reason="ported in 12.8")` marker.
- [ ] **Step 2:** Port. Each comparison scenario has a Simulation test in `tests/examples/test_comparisons.py` that asserts the scenario's spec outcome from `comparisons/README.md`.
- [ ] **Step 3:** `MZ_REQUIRED=1 uv run pytest -q`. Expected: PASS with no skips except those needing the Anthropic key.
- [ ] **Step 4:** Commit: `Port examples and comparisons to the one-body API`. Mark phase 12 done.

---

## Phase 13. Automatic undo and cancel

Spec: K6, C2 step 3, decision 10, section 7 phase 6.

### Task 13.1: Derived compensation for orphans

**Files:**
- Modify: `views/02_cases.sql`: new `found` arm, `undo:<action>` cases, one per orphaned effect whose action declares `undo`.
  - The case ID is the orphan's `effect_id`, the input `{effect_id, args, result}`.
  - It waits while any `owned` row (held included) names the effect, or its state is `admitted` or `attempting`.
- Modify: `sdk/virtual.py`: `undo_workflows(actions)` derives the body `ctx.act(undo, undo_args(args, result), compensates=effect_id)` and returns once it is confirmed.
- Modify: the revisit arm only covers orphans whose action has no `undo`.

- [ ] **Step 1:** Tests:
  - `test_s2_reversal_without_handler`: S2 after-refund chargeback with no `revisit` code. One reversal, and the case reports `"chargeback"`.
  - `test_each_shrink_undoes`.
  - A hypothesis property, `test_no_compensation_while_owned`: over random sequences of flag flips, approvals and restarts, no undo effect is ever admitted while `owned` names its target.
- [ ] **Step 2:** Run. Expected: FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** `MZ_REQUIRED=1 uv run pytest -q`. Expected: PASS.
- [ ] **Step 5:** Commit: `Undo orphaned effects that declare an undo`.

### Task 13.2: Operator cancel

**Files:**
- Modify: `sql/tables.sql` (`cancels(workflow, case_id, at)`), `views/02_cases.sql` (a cancelled case leaves `cases` whether sealed or not, so its effects orphan and undo), `client.py` (`CaseHandle.cancel`, `Client.cancel`), `cli.py` (`mz-agents cancel <wf> <case>`)

- [ ] **Step 1:** Test `test_cancel_unwinds_sealed_saga`: S7 completes, then cancel. All three cancels run, newest first.
- [ ] **Step 2:** Run. Expected: FAIL.
- [ ] **Step 3:** Implement. Delete the old `Client.cancel` semantics (row deletion).
- [ ] **Step 4:** Run. Expected: PASS.
- [ ] **Step 5:** Commit: `Cancel unwinds a case through its declared undos`. Mark phase 13 done.

---

## Phase 14. Safe rollout

Spec: C9, section 7 phase 7, S8.

### Task 14.1: Default-free identity and always reading `version:`

**Files:**
- Modify: `sdk/jsonable.py`: `to_identity_json` omits model fields equal to their declared default, recursively.
- Modify: `runtime/invoker.py`: always warm and record `version:`, even with one endpoint. A single-endpoint redeploy with a new `code_version` moves the rollout row, so waiting cases re-run.
- Modify: `tests/protocol/` vectors for identity.

- [ ] **Step 1:** Tests: `test_identity_ignores_defaults` (adding `note: str = ""` to an args model leaves `effect_id` unchanged) and `test_single_endpoint_redeploy_reruns` (1,000 cases waiting on approval re-run, and no effect ID changes).
- [ ] **Step 2:** Run. Expected: FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** Run. Expected: PASS.
- [ ] **Step 5:** Commit: `Identity ignores defaulted args; redeploys re-run waiting cases`.

### Task 14.2: Rollout plan and guarded apply

**Files:**
- Create: `src/mz_agents/runtime/rollout.py`
- Modify: `client.py`, `cli.py` (`rollout plan`, `rollout apply`)

**Interfaces:**
- Produces:
  ```python
  @dataclass
  class RolloutPlan:
      workflow: str; to: str; open_cases: int; unchanged: int
      requests_withdrawn: int; effects_declared: int; model_calls_reasked: int
      committed_effects_undone: int; conflicts: int; sealed_steps_kept: int
      cases: list[CaseDiff]
  Client.rollout(workflow, to: str, *, plan: bool = False, canary_percent: int = 0, force: bool = False) -> RolloutPlan | None
  ```
  The plan invokes the new endpoint for each waiting case with that case's recorded snapshot, and diffs the response against the recorded intents. Nothing is written. `apply` raises `RolloutRefused` when `committed_effects_undone > 0` and `force` is false.

- [ ] **Step 1:** Tests: `test_plan_counts` (S8 shape: 612 unchanged and 388 withdrawn, scaled to 20 cases) and `test_apply_refuses_undo`.
- [ ] **Step 2:** Run. Expected: FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** Run. Expected: PASS.
- [ ] **Step 5:** Commit: `Preview rollouts and refuse ones that undo committed work`. Mark phase 14 done.

---

## Phase D2. Developer loop, second half

After phase 12.

### Task D2.1: `run_step` and `check_stable`

**Files:**
- Create: `src/mz_agents/testing_local.py`, exported from `mz_agents.testing`

**Interfaces:**
- Produces:
  ```python
  def run_step(fn, *args, rows: Mapping[View, Sequence[BaseModel]] = {}, answers: Mapping[str, Any] = {},
               now: datetime | None = None) -> StepRun   # .status, .output, .effects, .requests, .reads
  def check_stable(wf: Workflow, input: Any, world: Mapping[View, Sequence[BaseModel]],
                   answers: Mapping[str, Any] = {}, apply: Mapping[str, Callable] = {}) -> None
  ```
  `run_step` runs one invocation in memory with no engine. `answers` maps a model prompt substring, tool name or approval name to its answer. `check_stable` runs the body, applies each declared effect's `apply` to the world, runs again, and raises `AssertionError` naming the first declaration that changed.

- [ ] **Step 1:** Tests: `test_run_step_returns_effects` and `test_check_stable_catches_own_write` (a body that refunds while reading `refunded_cents` outside a step fails `check_stable`).
- [ ] **Step 2:** Run. Expected: FAIL.
- [ ] **Step 3:** Implement on top of `handle_invoke`, filling `NeedKeys` from `rows` and `answers`.
- [ ] **Step 4:** Run. Expected: PASS. Add one `check_stable` test per example.
- [ ] **Step 5:** Commit: `Add run_step and check_stable`.

### Task D2.2: `describe` and `why`

**Files:**
- Modify: `client.py` (`CaseHandle.describe() -> CaseDescription`), `cli.py` (`mz-agents why <wf> <case>`)

**Interfaces:**
- Produces: `CaseDescription(status, sealed, latest_run, waiting_on: list[str], held_effects: list[tuple[str, str, str]], pending_requests: list[str], last_rerun_reason: str)`. `why` prints it as text.

- [ ] **Step 1:** Test `test_describe_waiting_on_approval` (`waiting_on == ["result:<fp>"]`, `pending_requests == ["refund"]`).
- [ ] **Step 2:** Run. Expected: FAIL.
- [ ] **Step 3:** Implement from `due`, `held`, `approvals`, `seal_state` and `runs.reason`.
- [ ] **Step 4:** Run. Expected: PASS.
- [ ] **Step 5:** Commit: `Describe a case and explain why it waits`.

---

## Phase 15. Engine simplification

Spec: section 7 phase 8 (the parts phase 7 did not do).

### Task 15.1: Drop the `step` column and the step graph

**Files:**
- Modify: `sql/tables.sql` (`runs` drops `step`), every view (cells are `(workflow, case_id)`), `views/01_generated.sql` (drop `steps`, `step_ancestors`), `protocol/keys.py` (`output:`, `after:` and `race:` keys lose the step component), `protocol/models.py` (`InvokeRequest.step` goes), `runtime/invoker.py`, `runtime/schema.py`, `sdk/invoke.py`, `testing.py` (`Simulation.output` goes)

- [ ] **Step 1:** Test `test_runs_have_no_step_column`.
- [ ] **Step 2:** Run. Expected: FAIL.
- [ ] **Step 3:** Implement. Regenerate protocol vectors.
- [ ] **Step 4:** `MZ_REQUIRED=1 uv run pytest -q`. Expected: PASS.
- [ ] **Step 5:** Commit: `One cell per case: drop the step column`.

### Task 15.2: Facts table

**Files:**
- Modify: `sql/tables.sql`: `facts(workflow, case_id, kind, name, payload, at)`, where `kind` is `start | event | cancel`. Delete `started`, `events`, `cancels`. Update `views/02_cases.sql`, `views/03_current.sql`, `client.py`, `testing.py` and maintenance.

- [ ] **Step 1:** Test `test_start_and_send_write_facts`.
- [ ] **Step 2:** Run. Expected: FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** Run the suite, then `scripts/baseline.py --out /tmp/after15.json`. Expected: PASS, with `view_count` and `hydration_seconds` below the phase 8 baseline.
- [ ] **Step 5:** Commit: `Client writes are facts`. Mark phase 15 done.

---

## Phase 16. Cost, done (2026-11-11)

Done. Task 16.3 missed its target: S6 at 200 pages took 95 s against 26.5 s (`docs/sql-deltas.md` D19), and `test_eager_calls_cut_hops` is a strict xfail.

Spec: section 7 phase 9, S5 and S6.

### Task 16.1: Scope seals in one cell

**Files:**
- Modify: `sql/tables.sql` (`intents.scope text`), `views/03_current.sql`:
  - a `sealed:<wf>/<case>/<scope>` arm from `seal_state`;
  - `rollback` ignores reads whose scope has a `sealed` row.
- Modify: `views/04_agenda.sql` (`sealing` also lists scopes: a done run whose declared scope ended, `Read.scope` and `InvokeResponse.scopes_done`).
- Modify: `runtime/sealer.py` (scope rows).
- Modify: `sdk/ctx.py`, `sdk/invoke.py`:
  - `ctx.step` and `ctx.each` run inline under scope `step:<fn>:<key>` and `each:<name>:<i>`, tag their reads, and return the sealed output from `sealed:` without executing when present.
  - Delete the derived step and each workflows from Task 12.3 and 12.4.
- Modify: `protocol/models.py` (`Read.scope`, `InvokeResponse.scopes_done: list[ScopeDone]`).

- [ ] **Step 1:** Re-run `tests/examples/test_comparisons.py`, unchanged, as the regression gate. Add `test_s5_rows_flat` (intent rows per message stay within 10% across 50 messages).
- [ ] **Step 2:** Run. Expected: `test_s5_rows_flat` FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** `MZ_REQUIRED=1 uv run pytest -q`. Expected: PASS.
- [ ] **Step 5:** Commit: `Steps and iterations are sealed scopes in one cell`.

### Task 16.2: `ctx.loop` and the events tail

**Files:**
- Modify: `sdk/ctx.py`: `ctx.loop(name: str, *, init: S) -> Loop[S]`, an async iterator of `Iteration[None, S]` with `.stop()`, and `Loop.state` after the loop. Each iteration is scope `loop:<name>:<i>`.
- Modify: `views/03_current.sql`: an `events_since:<wf>/<case>/<name>/<n>` arm, the events after index `n`, read by `ctx.each` over `ctx.events(...)` for unsealed items.

- [ ] **Step 1:** Test `test_s6_linear` (200 pages: runs `<= 205`, intent rows `<= 2,000`).
- [ ] **Step 2:** Run. Expected: FAIL.
- [ ] **Step 3:** Implement. Port `comparisons/mz_agents/s6_*.py` to `ctx.loop`.
- [ ] **Step 4:** Run. Expected: PASS.
- [ ] **Step 5:** Commit: `ctx.loop with checkpoint seals; events tail key`.

### Task 16.3: Answer calls inside the invoke loop

**Files:**
- Modify: `runtime/invoker.py`:
  - When a `pending` response's only unanswered reads are new tool or model calls, the invoker records the calls, runs them through `Caller` inline (bounded by `RuntimeConfig.eager_calls`, default 4 per invocation and 30 s), writes their results, and continues at a fresh `read_at` without waiting for the subscription.
  - Read `due` and `eligible` directly after the runtime's own writes.

- [ ] **Step 1:** Test `test_eager_calls_cut_hops`: S6 at 200 pages finishes in under 25% of the phase 8 baseline's `s6_200_pages_seconds`.
- [ ] **Step 2:** Run. Expected: FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** Run the suite and the baseline script. Expected: PASS.
- [ ] **Step 5:** Commit: `Answer tool and model calls inside the invoke loop`. Mark phase 16 done.

---

## Phase 17. Retention and operations

Spec: section 7 phase 10.

### Task 17.1: Cold storage, claim compaction, world keys for live reads

**Files:**
- Modify: `sql/tables.sql` (`archive_runs`, `archive_intents`, `archive_outbox`, `archive_seals`, never read by views), `sql/maintenance.sql`:
  - move a sealed case's rows to the archive once it has no unsettled effect and is `retention` old (default 7 days);
  - move claims of `released` and `compensated` effects.
- Modify: `runtime/schema.py`: world arms semi-join on keys some `live_intents` row reads.

- [ ] **Step 1:** Test `test_resident_bytes_flat` (resident engine bytes after 1,000 more finished cases grow under 5%).
- [ ] **Step 2:** Run. Expected: FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** Run. Expected: PASS.
- [ ] **Step 5:** Commit: `Archive sealed cases and keep only live world keys`.

### Task 17.2: Audit export, child retention, `ctx.first`

**Files:**
- Modify: `cli.py`: `mz-agents export --since <ts>` writes JSONL of runs, intents, outbox and seals from hot and archive tables.
- Modify: `sdk/ctx.py`: `ctx.child(..., retain: timedelta | None = None)`. The child's case seal gets `expires_at`, after which `result:case:` disappears and the next declarer re-runs the child.
- Modify: `sdk/ctx.py`: `await ctx.first(*waits) -> tuple[int, Any]`, sealed as scope `first:<name>` once one resolves, with `name=` required.
- Modify: `views/03_current.sql` for `expires_at` and the `first` seal.

- [ ] **Step 1:** Tests: `test_export_roundtrip`, `test_child_retain_expires`, and `test_first_is_sealed` (once the timer wins, a late approval does not change the result).
- [ ] **Step 2:** Run. Expected: FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** Run. Expected: PASS.
- [ ] **Step 5:** Commit: `Audit export, child retention and ctx.first`.

### Task 17.3: OpenTelemetry and failover

**Files:**
- Modify: `pyproject.toml` (optional extra `otel = ["opentelemetry-api>=1.27"]`), `runtime/invoker.py`, `runtime/effects.py`, `runtime/sealer.py` (spans named `invoke`, `admit`, `act`, `seal` when the API is importable)
- Modify: `sql/tables.sql` (`runtimes(owner, heartbeat_at)`), `runtime/runtime.py`: a standby takes over when the active owner's heartbeat is older than `RuntimeConfig.failover` (default 30 s). Takeover runs `recover()` for that owner's reservations.

- [ ] **Step 1:** Tests: `test_spans_emitted` (in-memory span exporter) and `test_standby_takes_over` (kill the active runtime, and the standby completes the case).
- [ ] **Step 2:** Run. Expected: FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** `MZ_REQUIRED=1 uv run pytest -q`. Expected: PASS.
- [ ] **Step 5:** Commit: `Tracing and runtime failover`. Mark phase 17 done.

---

## Phase 18. Paper, positioning and re-score

Spec: decisions 13 and 14, section 8.

### Task 18.1: Bring the docs to the code

**Files:**
- Modify: `docs/papers/mz-agents.md`: describe the built kernel (six primitives, rules K1 to K8, seals, ownership). Remove what this plan replaced (predicted writes, the step chain, `finishes`, `wants`, the own-writes freeze).
- Modify: `README.md` (or create it): the narrow claim from spec section 8, the conceded rows, a five-minute start with `mz-agents dev`.
- Create: `comparisons/temporal/s8_rollout.py`, `comparisons/restate/s8_rollout.py`, `comparisons/dbos/s8_rollout.py`, each the idiomatic way to move 1,000 waiting cases to the tier rule (Temporal `workflow.patched` plus a signal, Restate a new deployment plus a promise poke, DBOS `DBOS.patch` or `fork_workflow`), with a `NOTES.md` entry and score.
- Modify: `comparisons/COMPARISON.md`: final scores and line counts with the phase 16 measurements, and S8 for all four frameworks.
- Modify: `PLAN.md`: mark phase 18 done.

- [ ] **Step 1:** Grep check: `rg -n "ctx.finish|ctx.confirmed|after=|Writes|on_effect_failed|confirm_when|admitted_writes|finishes|wants" docs README.md examples` returns nothing outside `docs/reviews` and dated plans.
- [ ] **Step 2:** Check that the docs contain no em-dashes: `rg -n "—" docs/papers README.md comparisons/COMPARISON.md` returns nothing.
- [ ] **Step 3:** Commit: `Describe the built kernel and position on the narrow claim`.

---

## Phase 19. Lint and format with ruff

Runs last, after every other phase has landed, so the reformat touches each file once and no later diff fights it.

### Task 19.1: Configure ruff and pass it

**Files:**
- Modify: `pyproject.toml`: a `[tool.ruff]` section that pins the settings, so results do not drift with the ruff version.
  - `line-length = 120`. 1,284 lines of Python are over 100 characters and 56 are over 120, so 120 matches how the code is written.
  - `target-version` from `requires-python`.
  - `[tool.ruff.lint] select` lists the rule families explicitly, at least `E`, `F`, `W`, `I`, `B`, `UP`, `SIM`, `RUF`. Any per-file ignore names the rule and gives the reason in a comment.
- Modify: every Python file that `ruff check` or `ruff format` flags, under `src/`, `tests/`, `examples/`, `comparisons/` and `scripts/`.
- Modify: `PLAN.md`: mark phase 19 done.

- [ ] **Step 1:** Add the config. Record the starting counts. Before this phase, with no config, ruff 0.17.4 reported 160 lint errors and would reformat 133 files.
- [ ] **Step 2:** Run `uv run ruff check . --fix`, then fix the remaining errors by hand.
  - Apply an unsafe fix only after reading it.
  - Fix `B006` and `B008` (mutable or call defaults) by changing the signature, not by suppressing them. A default that is part of a public signature, such as `run_step(rows={})`, becomes `None` plus a fallback.
- [ ] **Step 3:** Run `uv run ruff format .`.
- [ ] **Step 4:** Check:
  - `uv run ruff check .` and `uv run ruff format --check .` both report nothing.
  - The protocol artifacts are unchanged: `uv run python -m tests.protocol.vectors` and `uv run python -m tests.protocol.fixtures` produce no diff, and `uv run python -m mz_agents.protocol | diff - docs/protocol.schema.json` is empty.
- [ ] **Step 5:** Run `MZ_REQUIRED=1 uv run pytest -q`. Expected: PASS with the same count as before the phase.
- [ ] **Step 6:** Commit in two parts, so a reviewer can skip the mechanical diff:
  - `Configure ruff and fix its lints`: the config and the hand fixes.
  - `Format with ruff`: the formatter output only.
- [ ] **Step 7:** Mark phase 19 done in `PLAN.md`.
