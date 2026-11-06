# SDK review — 2026-11-05

A read-only review of the Python SDK, by a separate review agent working from the
code, `docs/protocol.md`, `docs/sql-deltas.md` and the tests (not from the
implementer's notes).

- **Scope:** `src/mz_agents/sdk/` and `src/mz_agents/testing.py`, plus the parts
  of `src/mz_agents/protocol/` that affect SDK correctness.
- **Commit reviewed:** `5677413`.
- **Status:** findings only; nothing below is fixed yet.

| | Grade |
|---|---|
| Correctness | **C+** |
| Simplicity | **B** |

**What is sound:**
- The core round loop: `NeedKeys`/`Suspend` cannot be swallowed by user code.
- Reads are recorded in order and deduplicated.
- Answered calls are not re-emitted.
- Timers carry forward.
- The database-free suite passes (111 tests).

**Why C+:**
- A confirmed determinism break (issue 1) can double-execute effects.
- Several inputs produce an HTTP 500 or a protocol error instead of a `failed`
  run.
- Checks, handlers, supersedes and budgets have no database-free unit tests.

"Confirmed" means the reviewer reproduced the issue with a script. "From reading"
means it was found by inspection.

---

## Top 5 issues

### 1. Sets make identities differ between processes — high, confirmed

`to_json` (pydantic `to_jsonable_python`) turns a set into a list in hash order,
before canonical JSON and hashing. Any set in tool args, model params, approval
`show`, or action args (including a `set[str]` field on a pydantic args model)
therefore gets a different fingerprint or effect ID per Python process. The same
`ctx.tool(t, {"a", "b", ...})` produced three different `result:` keys under
`PYTHONHASHSEED=1/2/3`.

**Consequences:**
- After an endpoint restart, or across replicas, the ledger misses and model
  calls are paid for again.
- For effects the idempotency key changes, so an action can run twice (for
  example, a second refund).

**Fix:** sort sets into a canonical order before hashing, or reject them in
identity-bearing documents.

**Resolved:** sets are disallowed. `to_json` raises `SdkError` on a set or
frozenset at any depth (dicts, lists, tuples, pydantic models, dataclasses), so
the run fails with a message pointing at `sorted(...)`. Tool and action results
are exempt (`allow_sets=True`): they are recorded once and never hashed, and
refusing an action's result after it ran would make the runtime retry, and so
re-run, the action. Tests: `test_ctx.py::test_sets_fail_the_run`,
`test_properties.py::test_to_json_rejects_sets_at_any_depth`.

### 2. Checks cannot read a relation that two workflows declare differently — medium-high, confirmed

`check_workflow` (declarations.py:451-456) merges views by relation into **new**
`View` objects. `ctx.read` (ctx.py:370) checks `view not in self.workflow.views`,
so the user's own `View` object no longer matches.

**Scenario:** w1 declares `s.t[a]`, w2 declares `s.t[b]`, and a `@ax.confirmed`
check reads `V1`. It fails with "s.t is not a view of confirm:a.x".

**Consequences:**
- A `hold_while` check fails closed, so its effects are held forever.
- A `confirmed` check never proves the effect.

**Fix:** validate reads by relation and column (`view.relation` in the merged set,
fields within the merged columns), not by `View` object equality.

**Resolved:** `ctx.read` allows a read by relation, key and columns. The fields
read default to the caller's `View`'s columns, and must be among the declared
(merged) ones. `merge_views` unions columns per relation and refuses a relation
declared with two different keys; `Endpoint` runs it over every view and case
relation, so that conflict fails at startup instead of inside a check.
`Simulation` had the same bug (one view per relation, last declaration wins, so
`sim.table(...).insert` dropped the other workflow's columns) and now uses the
merged views. Tests: `test_ctx.py`, issue 2 section.

### 3. Some invalid responses become HTTP 500 instead of `failed`, and are retried forever — medium, confirmed

- **The `needs` response is built outside the try block** (invoke.py:91-92). An
  empty key component produces a `NeedKeys` with an unparseable key:
  `ctx.read(V, "")`, `ctx.events("")`, `ctx.sleep(..., name="")`. Building the
  `InvokeResponse` then raises a pydantic `ValidationError` out of
  `handle_invoke`.
- **A step returning `float("nan")`** produces a valid response model, but
  Starlette's `JSONResponse` (`allow_nan=False`) raises at endpoint.py:114.

Per §9, a 5xx means "record nothing, retry with backoff", so the case loops
forever.

**Fix:** validate keys and output inside the step's try block, or wrap response
construction so that such errors become a `failed` run.

### 4. Failure classification and threading in `/act` and `/tool` — medium

The classification problems are confirmed; the blocking problem is from reading.

- **`run_act` decodes args inside the catch-all** (invoke.py:142, 153-155). If
  decoding fails, the body never ran, yet the failure becomes `unknown` for
  `NotIdempotent` (escalated to an operator) or `retryable` for `Idempotent`.
  Confirmed: `{"n": "x"}` gives `unknown`. It should be `permanent`.
- **`run_tool` silently truncates arguments** (invoke.py:127-134). It uses
  `zip(param_types, args)`, so arity and validation errors become `retryable`
  instead of `permanent`.
- **Sync bodies run on the event loop.** `_call` (invoke.py:116-120) runs sync
  tool and action bodies, which the `action()` docstring allows, directly on the
  event loop. One blocking HTTP call in a body stalls `/invoke` and `/healthz`
  for the whole endpoint.

**Fix:** decode args before the catch-all and classify decode errors as
`permanent`; check arity; run non-coroutine bodies with `run_in_threadpool`.

**Resolved:** `/act` and `/tool` decode arguments (and check a tool's arity)
before the body runs, and a failure there is `permanent`. Sync bodies run in a
worker thread. An action whose body succeeded is always `ok`: if its result has
no JSON form, the endpoint logs a warning and records `null`, because failing
would make the runtime retry an action that already happened. A tool whose
result has no JSON form is `permanent`. Tests: `test_endpoint.py`, issue 4
section.

### 5. SDK and runtime disagree on identity or wire format in three places

- **Row IDs in predicted writes** (low-medium, confirmed). The SDK computes the
  write key with `row_id_text(args[key_arg])` (ctx.py:469), but verify.py:82
  recomputes it with `str(...)`. For a bool `key_arg` the SDK emits
  `row:s.f/true/cnt` and verify expects `row:s.f/True/cnt`, so a valid response
  is rejected as a protocol error. The SDK matches SQL's `::text`: fix
  verify.py.
- **Numerics decoded as floats** (medium, from reading). §3.1 requires numeric
  values to be decoded as `Decimal`, but the endpoint parses bodies with plain
  `json.loads` (`request.json()`, endpoint.py:105). Precision is lost before user
  code and predicted writes see the value.
  Fix: `parse_float=Decimal`, or pydantic's JSON parsing.
  **Resolved**, and wider than described: the runtime's `jsonb` reads, its HTTP
  client and its database writes also used plain `json`, so the value was a
  float before the SDK saw it. Every boundary now goes through
  `protocol/wire.py` (parse as `Decimal`, write exact text); the protocol's
  `JsonValue` admits `Decimal`; `to_json` keeps Decimals as numbers in stored
  values (outputs, predicted writes) while `to_identity_json` keeps the spec's
  strings for hashed documents; and `canonical` hashes a parsed number as the
  double it denotes, so the runtime's `verify` still agrees with the SDK. Spec
  §3.1, §3.4. Tests: `test_endpoint.py::test_numerics_round_trip_exactly_through_the_endpoint`,
  wire properties in `tests/protocol/test_properties.py`.
- **Naive datetimes in `sleep_until`** (medium, confirmed). `ms_of` (ctx.py:75)
  calls `.timestamp()`, which uses the host's local timezone.
  `datetime(2026, 11, 17)` gives 1794895200000 on this machine and 1794891600000
  under `TZ=America/New_York`, so the same request gets a different `fire_at`
  on different hosts.
  Fix: reject naive datetimes, or treat them as UTC.

---

## Other correctness findings

| Where | Severity | Finding |
|---|---|---|
| ctx.py:411-417, 450 | medium (from reading) | `ctx.tool` and `ctx.act` accept any `Tool` or `Action`, even one the endpoint does not serve. `verify` then rejects the response ("workflow does not use tool/action"), so a user mistake becomes a protocol-error loop. `_Child` already raises `SdkError` for the equivalent case (ctx.py:259); do the same here. |
| jsonable.py:17 | low (confirmed) | `to_jsonable_python` serializes by alias, but §7.3 says `model_dump(mode="json")`, which uses field names. With `Field(alias="orderId")` and `key=("order_id",)`, `act` fails with "args lack key fields". Pick one and align the spec. |
| timescale.py:18-19 | low (confirmed) | `int(total_seconds * 1000 * scale)` truncates: `ms(timedelta(milliseconds=1001)) == 1000`, and 187 of the first 20k ms values are off by one. This affects settle windows, TTLs, backoff and sleeps. Use `round`, or exact integer arithmetic (`d // timedelta(milliseconds=1)`) when the scale is 1. |
| timescale.py:26-33, testing.py:213, 262 | low (from reading) | `_scale` is a process global restored with last-in-first-out semantics. Overlapping Simulations corrupt it: if A starts, then B starts, then A closes, B runs at scale 1.0. |
| invoke.py:75-82 | low | The workflow and step lookups happen before the `code_version` check. A misrouted request for a workflow that only exists in another version gets 404 instead of the spec's 409 guard. |
| ctx.py:293-301 (`ctx.all`) | low (by design, undocumented) | With mixed outcomes, any `NeedKeys` gives `needs` and any `Suspend` gives `pending`, so a sibling's `ModelError` is hidden until the others resolve. Deterministic, but untested and undocumented. |
| ctx.py:392 | low | `ctx.events` raises `TypeError` on a present JSON null, and on a dict returns its keys. |
| ctx.py:263 | low | The child input conflict check uses Python `!=`, so `1`, `1.0` and `True` compare equal although their JSON differs. |
| ctx.py:101 | low (confirmed) | Returning a `Row` (for example `return ctx.read(...)`) fails with "Unable to serialize unknown type Row". Teach `to_json` about `Row`, or document it. |
| ctx.py:471 | low | `Writes.value` receives the raw base value, while `ctx.read` returns `normalize_world`'d values, so a timestamp field looks different in the two places. |
| identity.py:33 | low | `material_of` uses `show.get(f)`, so a missing material field and an explicit null hash the same. |
| Pending objects | low (from reading) | In an async step, `x = ctx.model(...)` without `await` silently emits nothing and gives no warning, because `Pending` is not a coroutine. A sync step that does `return ctx.model(...)` fails with a confusing serialization error. |
| declarations.py:485 vs 500 | low | `CommittedEffect.args` is raw JSON but `FailedEffect.args` is decoded to the args type. `CommittedEffect(**e)` will raise `TypeError` if the runtime ever adds a field (for example `issue`). |
| `failed` responses | note | `failed` responses include tracebacks with absolute paths, so replicas differ byte for byte. Harmless unless responses are ever compared. |

---

## Simplification opportunities (ranked)

1. **Replace the global `timescale._scale` with a parameter.**
   - For example `Endpoint(time_scale=)`, with `Ctx` reading it from the endpoint
     or the request context.
   - Removes the global state and the overlapping-Simulation bug.
   - Delete the dead `scale()` (timescale.py:22).
   - *Risk: medium.* `Retry`, `Idempotent` and `Budget.decl()` need the scale
     passed in.
2. **One "maybe await" helper.** The pattern is copied in invoke.py:116-120 and
   declarations.py:463-465, 486-487 and 503-504.
   *Risk: low.*
3. **Factor `handler_workflows`** (declarations.py:475-509). It has two
   near-identical blocks. One `_virtual(name, decl_attr, views, children,
   adapt_input)` helper would do, and `check_workflow` can share it.
   *Risk: low.*
4. **Build `_step_input`'s case branch on `Ctx._row`** (invoke.py:59-63). It
   duplicates the probe / normalize / all-absent-is-None logic; use
   `row = ctx._row(src.relation, ctx.key, cols, None)` then
   `row and row.as_dict()`.
   *Risk: low.*
5. **Implement `Ctx._get` as `_probe([key])[0]`.** The two differ only in passing
   `fire_at`/`ref` (ctx.py:334-348).
   *Risk: low.*
6. **Pass `ctx` into the `Pending` constructors**, and drop `_bind` and
   `_current_ctx` (ctx.py:166-172).
   *Risk: low.*
7. **Delete dead or redundant code:**
   - `CaseSource.as_view` (declarations.py:137) is unused.
   - Imports inside functions: `from_json` at declarations.py:459 and 498, and
     `BudgetDecl` at declarations.py:104. There is no import cycle to avoid.
   - The stray `# noqa: E402` import at declarations.py:34.
   - `Budget.value_per_day` (declarations.py:101-107) duplicates
     `value_limit` + `window`, with confusing precedence: setting both silently
     forces a one-day window. Unused in tests and examples.
8. **Names:**
   - `Endpoint.check_workflows` also holds the revisit and failure handlers;
     rename it to `virtual_workflows`.
   - invoke.py and endpoint.py each define a different `_error`.

   *Risk: low.*
9. **Narrow `__all__`** (sdk/__init__.py:38). `dir()` also exports the submodule
   names (`ctx`, `invoke`, `timescale`, …); use an explicit list.
10. **Move the virtual-workflow attributes off `Workflow`.** `check`, `revisit_of`
    and `failure_of` (declarations.py:338-340) live on every user `Workflow`;
    they could move to a small subclass.
    *Risk: medium*, since the manifest code reads them.

---

## Other notes for maintainers

### Missing database-free tests
- Check and handler workflows run through `handle_invoke`.
- `supersedes` / `issue`.
- The budget `value`.
- `ctx.all` with a mix of `Suspend`, errors and `NeedKeys`.
- Set and alias arguments.
- Invalid key components.
- `run_act` decode failures.
- Sync tool and action bodies.
- Millisecond rounding.

Today the checks, handlers and budgets paths are covered only by end-to-end tests
that need Materialize.

### Spec and code mismatches
- §5.4 promises a `NondeterminismError`. It is not implemented, and cannot happen
  because the snapshot is a dict; drop it from the spec.
- §7.2 lists approval outcomes without `timed_out`, but the SDK synthesizes
  `Decision(outcome="timed_out")`.
- `testing.py` says every duration is scaled, but `sleep_until` is absolute and
  not scaled.

### Model fingerprints include `json_schema(output)` (ctx.py:95)
Upgrading pydantic, or editing a docstring on an output model, changes every model
call's fingerprint, so the next re-run misses the ledger. Worth documenting.

### Simulation (testing.py)
- If `__init__` fails after `CREATE DATABASE` (lines 219-226), the database and
  the connection leak.
- `_ActionScript.applied()` (line 175) returns `[]` whenever the current outcome
  is not ok, even if earlier calls succeeded.
- `_create_world` silently takes the first key when two workflows key the same
  relation differently.

### Endpoint (endpoint.py)
- Declaration errors (no steps, a bad `Budget`) only surface on the first
  `/manifest`, as a 500. Building the manifest eagerly in `__init__` would fail
  fast.
- `/healthz` is not gated by the protocol header or auth, which is fine.

---

## Found by the formal checks

Added after the review, by the ABNF grammar (`docs/keys.abnf`), the test vectors
(`docs/conformance/vectors.json`) and the Hypothesis properties
(`tests/protocol/test_properties.py`, `tests/sdk/test_properties.py`).

| ID | Severity | Finding | Regression test |
|---|---|---|---|
| P1 | low | `keys.parse_key` is laxer than the grammar: it accepts non-hex fingerprints (`result:XYZ`), malformed escapes (`%zz`, lowercase `%2f`) and other keys `docs/keys.abnf` rejects. The runtime could store or route a key the engine's SQL never produces. **Resolved:** `parse_key` checks components and fingerprints against the grammar. | `test_vectors.py::test_parse_key_rejects_every_invalid_key` |
| P2 | low | `canonical()` rejects integers above 2^53 − 1, but renders the double 2^53 as `9007199254740992`, so it rejects its own output when that text is parsed back as an integer. JCS only requires an exact double. **Resolved:** an integer beyond 2^53 − 1 is accepted only when its text is exactly how JCS writes some double (the first idea, "any integer that is exactly a double", fails at 2^60, which JCS writes as `1152921504606847000`). Spec §3.4. | `test_properties.py::test_canonical_json_accepts_its_own_output_at_2_pow_53` |

These bugs were pinned by strict `xfail`s and are now fixed; the tests remain as
regressions:

| Bug | Fix | Regression test |
|---|---|---|
| Issue 1, set ordering | `to_json` refuses sets | `test_to_json_rejects_sets_at_any_depth`, `test_ctx.py::test_sets_fail_the_run` |
| Issue 3, empty key components | Key builders raise `InvalidKey`, so the run fails; `Client.start` and `Simulation.start` refuse an empty case ID | `test_key_builders_only_build_grammatical_keys`, `test_empty_read_key_fails_the_run_instead_of_raising` |
| Issue 3, NaN in a response | `handle_invoke` checks the whole response and fails the run | `test_ctx.py::test_values_without_a_json_form_fail_the_run` |
| Issue 5, bool row ids in `verify` | `row_id_text` moved to `protocol.keys`; `verify` uses it | `test_predicted_write_keys_agree_with_verify` |
| Issue 5, naive `sleep_until` | Naive datetimes raise `SdkError` | `test_sleep_until_rejects_naive_datetimes`, `test_ctx.py::test_naive_sleep_until_fails_the_run` |
| Millisecond truncation | `round(d / timedelta(milliseconds=1) * scale)` | `test_ms_is_exact` |
| P1, P2 | See above | See above |

The main property (random `ctx` programs through `handle_invoke`, with a
simulated runtime) passes. It checks determinism, `verify_invoke`, the grammar,
and round-loop convergence over 150 programs.

---

## Suggested order of work

1. ~~Issue 1 (sets): the only finding that can cause a double execution.~~ Done: sets are disallowed.
2. Issues 2–5, plus millisecond rounding, each with a database-free regression
   test. Done for issue 3 and the two pinned parts of issue 5 (bool row IDs, naive
   datetimes), millisecond rounding, P1 and P2, issue 4, and issue 5's numerics.
   Issue 2 is done too.
3. The simplifications, then the missing tests and spec fixes.

---

## Later: the API pass (2026-11-06)

The simplifications landed, then a review of the SDK as idiomatic Python
reshaped its public API. Names above are as they were at the time of this
review. The main renames:

- `SdkError` → `UsageError`; every user-facing exception now derives from
  `MzAgentsError`. `EffectFailed`, `EffectUnknown`, `EffectSuperseded` and
  `EffectTimeout` became `Effect*Error` subclasses of `EffectError` (the timeout
  is also a `TimeoutError`). `UnknownOutcome` → `OutcomeUnknownError`.
- `@action.confirmed` → `@action.confirm_when`; `ctx.confirmed(handle)` is unchanged.
- `Ctx[K]` → `Ctx`. `Row` is a `Mapping` (`dict(row)` replaces `row.as_dict()`),
  and `ctx.read(..., into=Model)` returns a validated model.
- `Budget.value_per_day` is gone; budgets validate when declared. `Writes`,
  `Retry`, `Idempotent` and `Budget` take keyword arguments only.
- `Simulation` matches `Client`: `result()` returns a `CaseResult` or None,
  `approvals()` returns `ApprovalRequest`s, `respond()` takes one, `settle()`
  takes a timedelta.
