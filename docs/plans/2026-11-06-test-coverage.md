# Test coverage plan

Goal: less test code, more contracts covered. Every Materialize-backed test runs
the shipped engine. Every contract is tested once, at the cheapest layer that
can observe it.

Baseline (2026-11-06): 178 test functions, 4,661 lines under `tests/`, 878 lines
of reference SQL, 259 s. 123 semantic, 43 mixed, 12 implementation-coupled.

Targets: under 3,800 lines under `tests/`, `sql/reference/` gone, under 200 s,
no test against unshipped SQL, no sleep-then-assert-nothing, no wall-clock
bounds, every gap in section 4 closed.

## 0. Decisions

- D1: a 4xx from an endpoint follows the spec. The runtime records nothing,
  logs an error, and does not retry the work until the manifest is reloaded.
- D2: `sql/reference/durable-workflows.sql` is deleted.
- D3: NondeterminismError, the 16 MiB snapshot limit and refusing conflicting
  action declarations are marked unimplemented in the spec. No tests.
- One runtime per engine schema stays an unenforced assumption.

## 1. Infrastructure

Everything later depends on these.

1. **`tests/conftest.py`**: one `mz` fixture replaces the six per-module
   `materialize` fixtures. It skips when Materialize is unreachable, and fails
   instead when `MZ_REQUIRED=1` (set in CI).
2. **Simulation additions** (public, documented, each used by section 3 or 4):
   - `sim.restart()`: stop the runtime and start a new one on the same database.
   - `Simulation(maintenance_every=timedelta)`: run maintenance on a schedule
     (default off, as now).
   - `sim.fail_requests(path, *, status=None, timeout=False, times=1)`: inject
     HTTP 5xx, 4xx or a timeout in front of the endpoint for the next `times`
     requests to `path`.
   - `Client.rollout(...)` and `sim.rollout(...)`, if rollout is kept as a public
     operation. The rollout test inserts into the table by hand today.
3. **Engine harness** (`tests/engine/harness.py`): delete `REFERENCE_SQL`,
   `schema_sql`, `maintenance_sql`, `fresh_engine` and the reference-only
   branches. Only `fresh_deployed` remains.
4. **Demos under time scaling**: `examples/harness.py` takes a time scale, and
   `tests/examples/test_examples.py` passes 1/10. The refunds demo drops from
   32 s.

## 2. Delete

| Delete | Why | Covered by |
|---|---|---|
| `engine/test_reference_scenarios.py` (10 tests) | Runs unshipped SQL; asserts a fixed bug | Ports in 3.1 |
| `engine/test_phase1_checks.py`: `test_reserve_then_recheck_*` (2), `test_admission_cannot_be_insert_select_from_eligible`, `test_as_of_needs_retained_history` | Stand-in views; design rationale; unused path | 4.1 admission race; rationale stays in `sql-deltas.md` |
| `sql/reference/durable-workflows.sql` | D2 | |
| `sdk/test_simulation.py::test_chargeback_withdraws_a_pending_approval`, `::test_fraud_review_is_shared_by_customer` | Repeat refunds demo stories 2 and 3 | Demo, engine test |
| `e2e/test_blender_e2e.py::test_approved_refund`, `::test_small_refund_runs_to_completion`, `::test_chargeback_withdraws_a_pending_approval` | Repeat demo stories 1 to 3 | Demo, with the overlay assertion moved into story 1 |
| `protocol/test_keys.py` except `test_escape_matches_sql_expression` | Covered by key vectors and the escape property | `test_vectors.py`, `test_properties.py` |
| `protocol/test_fixtures.py::test_tool_fingerprint_ignores_fresh_for`, `::test_rounds_extend_the_snapshot` | Duplicate; tests fixture data, not code | `test_vectors.py::test_fresh_for_is_not_identity` |
| `sdk/test_conformance.py::test_manifest_matches_fixture` | Tautology: the fixture is generated from the same call | Manifest validation in `test_models.py` |
| `sdk/test_properties.py::test_sleep_until_rejects_naive_datetimes` | Duplicate | `test_ctx.py::test_naive_sleep_until_fails_the_run` |
| `runtime/test_schema.py`: `test_markers_are_all_filled`, `test_world_arms_cover_views_and_case_columns`, `test_step_ancestors_are_transitive`, `test_empty_manifest_generates_valid_shapes`, `test_cli_sql` | Assert generated SQL text | Every `fresh_deployed` test deploys the generated SQL; `test_world_keys_match_protocol_keys`; 3.1 step-graph test |
| `runtime/test_anthropic_backend.py::test_strict_schema_closes_nested_objects`, `::test_to_messages_starts_with_user` | Private helpers | Folded into the request-shape test through `complete()` |

## 3. Port and convert

### 3.1 Reference scenarios to the shipped engine

New file `engine/test_gate.py` and additions to `engine/test_engine.py`, all on
`fresh_deployed`, asserting only `current`, `due`, `approvals`, `case_results`,
`admissible` and outbox rows the runtime would write:

- Settle window: a premise change inside the window drops the effect.
- Conflicts: unequal args under one key are not admissible. A resolution admits
  the chosen version. A chosen version that is no longer wanted admits nothing.
- Overlay: a confirmed effect's predicted write is visible until CDC catches up,
  then the world value wins.
- Child sees its parent's tentative write, and is re-decided when the parent's
  effect is dropped.
- Late answer after a timeout fired cannot reverse it (step-qualified race key).
- Step graph: a downstream step is due only after its upstream step is done,
  through two levels (replaces the `step_ancestors` text test).

### 3.2 e2e files to Simulation

Convert to `sdk/test_simulation.py` (or split by topic under `tests/sim/`),
deleting the per-file `running`/`running_demo` scaffolding and every
`asyncio.sleep`:

| From | To |
|---|---|
| `e2e/test_budgets_e2e.py` | Rate and value budgets, asserted on admitted counts per window under `advance()` |
| `e2e/test_checks_e2e.py` | `hold_while` then `confirm_when` by evidence |
| `e2e/test_handlers_e2e.py` | Revisit and supersede |
| `e2e/test_operations_e2e.py::test_fresh_for_refreshes_and_logs` | `fresh_for` refresh |
| `e2e/test_blender_e2e.py::test_paused_action_waits_at_the_gate` | Pause, plus the 4.1 pause matrix |
| `e2e/test_blender_e2e.py::test_state_survives_a_runtime_restart`, `::test_recovery_of_effects_a_dead_runtime_left_mid_flight` | `sim.restart()` |

The pure manifest tests in those files (`test_budgets_in_the_manifest`,
`test_manifest_declares_*`, `test_a_check_may_only_read`) move to
`sdk/test_endpoint.py`.

What stays e2e: `test_rollout_and_canary` (two code versions behind one
runtime) and the three demos. The demos call the endpoint in process; HTTP
itself is covered by `sdk/test_endpoint.py`.

## 4. Gaps, by risk

### 4.1 Double execution and admission

| Test | Layer |
|---|---|
| Action outcome table: retryable then ok; retryable exhausted to `failed`; `unknown` on Idempotent retried within ttl then final `unknown`; `unknown` on NotIdempotent never retried. Assert body call counts. | Simulation (`ActionScript.fails`, `.unknown`) |
| Transport faults on `/act`: 5xx, timeout and connection error are `unknown`. 4xx per D1. A NotIdempotent body runs at most once. | Simulation (`fail_requests`) |
| Transport faults on `/tool` and `/invoke`: nothing recorded, retried. 4xx per D1. | Simulation (`fail_requests`) |
| Admission race on the shipped `admissible`: invalidate between `eligible` and reservation, expect `released` and no `/act`. | Engine, calling `Effects.handle` |
| Budget under concurrency: two eligible effects, `rate_count=1`, admitted concurrently, exactly one admitted. | Engine, `Effects.handle` |
| Pauses: by workflow, `"*"`, `resume` lifts only the exact match. | Engine |
| `hold_while` re-engages before admission and blocks again. | Simulation |
| Settle `ready_at` carries across re-runs caused by unrelated reads. | Simulation |

### 4.2 Restart, rollback and re-runs

| Test | Layer |
|---|---|
| Late commit: a run recorded with a read older than `current` is due again at once. | Engine |
| Round limit and `max_hold`: the runtime restarts the run and records nothing partial. | Simulation |
| A failed step re-runs when its input changes (refunds `need()` then the row appears). | Simulation |
| Crash after a tool answer, before `record_result`: the call is made again, once. | Simulation (`restart`) |
| Redeploy with a changed manifest (new column, new workflow) keeps runs and `current`. | Engine |

### 4.3 Timers and approvals

| Test | Layer |
|---|---|
| `ctx.confirmed(timeout=)` raises `EffectTimeoutError` when the race key says timed out. | `handle_invoke` |
| `ctx.sleep_until` ignores `timers`. | `handle_invoke` |
| Approval timeout fires end to end. | Simulation (`advance`) |
| A deadline survives re-runs: an unrelated read changes mid-wait, the case times out at the original deadline. | Simulation |
| An answer to a stale fingerprint has no effect (rename or replace `test_answer_binds_to_material_fingerprint`). | Engine |
| `rejected` and `edited` through the runtime, including the refunds `edited` branch and `guard`. | Simulation |
| Random-program property draws `rejected`, `edited` and `timed_out` answers. | Property |

### 4.4 Maintenance

| Test | Layer |
|---|---|
| One test per arm (`stale_runs`, `retired_runs`, `stale_results`, call/result/log/event retention, `admitted_writes`, leases): insert old rows, run `maintain()`, assert `current`, `due`, `approvals`, `cases` and `orphans` are unchanged. | Engine, parametrized over arms |
| A finished case with a revisit handler: maintenance does not resurrect the revisit or report orphans. | Engine |
| The refunds scenarios with `maintenance_every` short: outcomes unchanged. | Simulation |

### 4.5 Protocol and endpoint

| Test | Layer |
|---|---|
| Every `verify_invoke` check: one parametrized test mutating a valid fixture response, one row per check. Replaces the two ad hoc negatives. | Unit |
| `H(tag, doc)` against `hashlib.sha256` computed by hand. | Unit |
| `ProtocolViolation` records nothing and the work is retried. | Simulation (an endpoint that returns a response failing `verify_invoke`) |
| `ModelError` reaches a step when the model call fails. | Simulation (`sim.model.on(..., raises)`) |

### 4.6 Public API without tests

| API | Layer |
|---|---|
| `Client.cancel`, including revisit compensation | Simulation (`Table.delete` and `sim` equivalent) |
| `Client.resolve_conflict` | Simulation |
| `Client.start` with `input=None` (no `input:` key) | Engine |
| `sim.tool(...).raises`, `sim.output`, `sim.send` | Folded into the tests above that need them, no standalone tests |
| CLI `deploy` and `maintain` | One smoke test each against a scratch database |

## 5. Tighten

- Replace each sleep-then-assert-nothing with `sim.settle()` (sections 3.2 and 4
  remove most of them).
- Remove the wall-clock bounds: the budget gap becomes an assertion on admitted
  counts per window, and `test_held_read_transaction_does_not_block_writes_or_subscribe`
  asserts ordering, not `< 2 s`.
- Keep the remaining `test_phase1_checks.py` platform pins as
  `engine/test_materialize.py`, one docstring line each naming the runtime
  assumption it pins.
- `test_small_refund_runs_to_completion`'s run counts: drop them. Run counts are
  not a contract.
- Loosen message-text matches (`match=`) to the stable part of the message where
  the test is about the condition, not the wording.

## Order

1. D1 to D3.
2. Section 1. Run the suite.
3. Section 3, then section 2's deletions that 3 replaces. Run the suite after
   each file.
4. Section 4 in subsection order, which is risk order.
5. Section 5, then measure against the targets and record the numbers here.

## Results (2026-11-06)

| | Before | After |
|---|---|---|
| Collected tests | 323 | 344 |
| Lines under `tests/` | 4,661 | 4,667 |
| Reference SQL | 878 lines | deleted |
| Full suite | 259 s | 297 s |
| Tests against unshipped SQL | 19 | 0 |
| Sleep-then-assert-nothing | 5 | 0 |

The line target (under 3,800) and the time target (under 200 s) were missed.
About 1,100 lines of new coverage replaced about 1,100 lines of duplicated e2e,
reference-SQL and SQL-text tests. The time goes to Simulation scenarios whose
settle windows and deadlines are compressed but real; shrinking them further
brought back timing races.

Bugs found and fixed:
- Maintenance deleted the runs a revisit case is found through, so a revisit
  handler never ran once maintenance had passed (`stale_runs`).
- Maintenance deleted the effect intents of finished cases, so their confirmed
  effects showed up in `orphans` (`maintenance.sql`, `retired_runs` arm).
- `Action.with_body` and `Tool.with_body` resolved the args type from the new
  body, so Simulation scripts received raw dicts.
- A 4xx from an endpoint now follows the spec (D1).

Found and fixed in the example: `examples/refunds` (and the conformance app)
guarded a refund by "at most what remains refundable", which the refund itself
reduces, so the step reversed its refund after it went out. The guard now rests
only on facts the refund leaves unchanged, and the rule is documented in
docs/protocol.md §5.4, `Ctx.act` and `Writes`.

Not done: the round-limit and `max_hold` restart (4.2) has no test. With
`max_rounds` exhausted the work queue retries forever, so a Simulation cannot
settle on it; it needs an Invoker-level test.
