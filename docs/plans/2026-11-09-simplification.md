# Simplifying the model

Status: proposals, none implemented. Decisions marked **open** need the user.

This document collects every simplification proposed by two independent reviews of the whole working set. The working set is the code under `src/mz_agents/`, the protocol spec, and the intended model in `docs/papers/mz-agents.md` and the three plans:

- `2026-11-06-own-writes.md`: `own_reads`, `frozen`, the effective value;
- `2026-11-07-read-rounds.md`: `wants`, the verified `needs` loop, `ReadSetUnstable`;
- `2026-11-07-review-fixes.md`: validated finish, `clear_to_run`, the outbox-derived idempotency window, revisit on global withdrawal, `waiting_on_ancestor` for failed ancestors.

The two reviews worked from the same brief without seeing each other's output. They are cited as **[C]** (reviewer C) and **[F]** (reviewer F). An idea both proposed is marked **[C+F]**.

Every proposal was checked against the five bugs the review-fixes plan closes. None may reopen them:

1. a stale finish;
2. two versions of one business key executing;
3. a resend past the idempotency TTL;
4. compensating an effect another case still wants;
5. a child committing under a failed parent.

## 1. Three distinctions that must survive

[C] found that most of the named machinery exists to keep three pairs of ideas apart. A simplification may change how they are represented. It must not merge them.

**Validity versus ownership.** Validity asks whether a run's reads are still true. Ownership asks whether the step still wants what the run declared. They diverge while a rolled-back run waits to re-run. Run 1 of `resolve` declares a refund, then a chargeback flag flips. Run 1 is invalid, so the refund must not be admitted. The refund is still owned, because run 1 is still the latest run and run 2 may declare the same refund again. If invalid meant withdrawn, an executed refund would be compensated before run 2 could confirm it. In SQL, `valid_intents` answers "may this proceed" and `live_intents` answers "is this still wanted".

**Value versus authority.** While `triage` re-runs, `resolve` can still read the previous `Evidence`, so downstream steps do not flicker. But nothing may act on that output until `triage` is done again. A child case relates to a re-deciding parent the same way. It keeps existing and computing, and its effects wait.

**Proposal versus commitment.** Recording a run proposes. It was decided at `read_at`, and the world may have moved before the run was written. Committing means a strictly later recheck found the proposal still valid. Effects already work this way (reserve, recheck, send). The validated-finish fix applies the same rule to ending a case.

## 2. Two candidate kernels

### 2.1 Kernel [C]: five primitives, behavior preserved

1. **Observation.** `observe(step, key, time) -> (present, value, provenance)`. One resolution order: the step's frozen value, else the nearest ancestor's prediction ordered by `(depth, effect_id)`, else `current`. Snapshot delivery and validation use the same function. Provenance names the provisional producer, if any, whose commit the reader must wait for.
2. **Evaluation.** One run against one snapshot, producing recorded reads and either declarations, an output, or an error. `done`, `pending` and `failed` are result tags, not separate scheduling paths. Scheduling follows changed observations, missing outputs and satisfied prerequisites.
3. **Owned declaration.** "This run supports resource R", for an output, an approval request, a child or an effect. Several owners may share one resource. Lifetime policies (an output survives a failed re-run, a child survives a failed parent, effects are global) are written once as library rules.
4. **Prerequisite.** `requires(consumer, operation, provider, predicate)`. Operations are evaluation, approval publication, effect admission and confirmation. This one relation expresses ancestry, upstream readiness, provisional-write dependencies, checks, pauses, budgets and settle windows. An unmet prerequisite holds a declaration and never withdraws it.
5. **Guarded commit.** A durable transition tied to one proposal. It requires a fresh authorization check, records progress durably and publishes an outcome. Effect admission, confirmation and finish acceptance share the driver. External effects add business-key arbitration, failure classification and idempotency windows.

### 2.2 Kernel [F]: four primitives, three loops, two behavior changes

1. **Keys.** `current: key -> val`, one generated arm per source. Time enters only as temporal filters.
2. **Runs and validation.** A run has `read` intents and `want` intents. The newest run per (case, step) is the live transaction. A declaration counts if and only if the newest run makes it and that run is not rolled back. Validation is one non-recursive join against a two-tier effective value: frozen if a frozen row exists, else `current`.
3. **Cases.** The existing fixed point over case-relation rows, `started` rows, `child` wants and outbox-derived handler and check cases.
4. **Gate.** Effects with content-hashed identity and a business-key lock in the outbox, reserve then recheck, orphans as "past the gate minus wanted". Finishing a case is an effect of an internal action, so there is one commit protocol.

Loops: `due -> invoke`, `open_calls -> call`, `eligible -> admit and act`.

The two-tier effective value depends on proposal A1 below. Three loops depend on B2 and C4.

## 3. Proposals

Grouped by kind. Each lists what goes, why, a sketch where useful, the guarantee impact, and the risk.

### A. Product contract changes (open)

These change observable behavior. They remove the most machinery.

#### A1. Descendants do not see tentative writes [F]

**What goes.** `tentative`, `visible`, `prior` and `depends` (`03_current.sql:213-235`). The `WITH MUTUALLY RECURSIVE` form of `rollback` (`03_current.sql:175-203`). The `visible` arm of `_fetch` (`invoker.py:89-94`) and the `visible` join in `due` (`04_agenda.sql:59`). The `depends` conjunct in `admissible` and `approvals`. The "waiting on an ancestor's write" reason in `held`. The `(depth, effect_id)` tie-break. Review findings 10 and 14 disappear, and so does the second half of paper §3.6.

**Why.** Letting a child read its parent's prediction before admission is the only reason `rollback` is recursive, the only reason a value has three sources, and the only reason `depends` exists. No example uses it. `examples/refunds/app.py` starts a child that reads risk signals, not the refunded amount. The rebooking and assistant examples have no children. One engine test exercises the mechanism (`tests/engine/test_gate.py:104`). A parent that wants its child to know an intention can put it in the child's input, for example `FraudInput(expected_refund=...)`. That input belongs to the parent's run, so it is withdrawn and re-issued with the parent's decision.

**Sketch.**

```sql
CREATE VIEW rollback AS
SELECT DISTINCT rd.run_id
FROM live_intents rd
LEFT JOIN frozen f ON (f.workflow, f.case_id, f.step, f.key) = (rd.workflow, rd.case_id, rd.step, rd.key)
LEFT JOIN current cur ON cur.key = rd.key
WHERE rd.kind = 'read'
  AND (CASE WHEN f.key IS NOT NULL THEN f.val ELSE cur.val END) IS DISTINCT FROM rd.val;
```

Predicted writes keep their role after admission. The `overlay` still substitutes them into `current` for every reader while CDC lags.

**Guarantee impact.** "Provisional values never commit" holds trivially, since nothing provisional is visible. Cascading abort is no longer needed, because a child acting on its parent's intention acted on the parent's `input`, and the child is held while the parent re-decides (B1). `test_child_sees_the_parent_tentative_write` becomes a test that the child sees the committed value.

**The product sentence becomes:** a step sees the world, overlaid with admitted predictions, except for keys its own effects changed, which stay as it decided them.

**Risk.** Low for correctness. It removes a feature no example uses.

**Against.** [C] kept pre-admission visibility as tested behavior. It also noted that predicted writes as a whole could be dropped only as a different product (see A3).

#### A2. No held read transaction: discovery runs in consistent passes [F]

**What goes.** The read transaction held across HTTP rounds (`invoker.py:113`). `max_rounds`, `max_hold` and the three-restart loop. The `wants` table, its maintenance deletes and the "persist on every exit" logic. `max_dead_keys` and `ReadSetUnstable`. The concern about pinning compaction. The round-limit paragraph of protocol §5.3.

**Why.** The read-rounds plan already establishes that a consistent snapshot is needed per recorded run, not per round. So each round, here called a pass, can be one statement that fetches the whole known key set at a fresh timestamp and returns `mz_now()` with it. The step runs against that snapshot. If it reports `needs`, the next pass fetches the larger set at a new timestamp. The pass that completes is recorded with its own `read_at`.

**Sketch.**

```python
keys = set(input_keys) | prev_reads
demanded: list[str] = []
for n in range(1, self.max_passes + 1):
    cur = await conn.execute(
        "SELECT mz_now()::text, w.key, w.val::text FROM warm w "
        "WHERE (w.workflow, w.case_id, w.step) = (%s, %s, %s) AND w.key = ANY(%s::text[])",
        [workflow, case_id, step, sorted(keys)])
    read_at, snap = consume(await cur.fetchall(), keys)   # a key with no row is absent
    res = await endpoint.invoke(request(n, read_at, snap))
    verify(res)                                            # every pass, needs included
    if demanded and not set(demanded) <= used(res):
        return await record_failed(NondeterminismError)
    if res.status != "needs":
        return await record(res, read_at, snap)
    demanded = res.missing
    keys |= set(res.missing)
    if len(keys) > self.max_keys:
        return await record_failed(ReadSetTooLarge)
return await record_failed(DidNotConverge)
```

**Guarantee impact.**
- Recorded reads are still exact, because they are the final pass's values at its `read_at`.
- No lost invalidation still holds, because the run is recorded after the pass and any later change rolls it back on landing.
- Convergence becomes: a step whose demanded keys are a function of the values it read reaches a recorded run in at most `|reads| + 1` passes.
- A step whose keys depend on `read_at`, such as a tool argument built from `ctx.now`, demands a different key each pass. The existing re-read rule then fails it with `NondeterminismError` after two passes, so no separate dead-key budget is needed.

**Costs.**
- Each pass refetches the whole known key set, so a cold N-link chain reads O(N²) keys.
- A crash or endpoint error mid-discovery loses the keys learned in that invocation. The next dispatch starts again from the previous run's reads.

**Risk.** Medium-low.

**Against.** [C] kept `wants` and the held transaction. It accepted the plan's argument that durable discovery is worth having for long chains.

#### A3. Drop predicted writes entirely [C, considered, not recommended by either]

**What goes.** `overlay`, `admitted_writes`, `visible`, the tentative-write half of `depends`, observe windows and the `unobserved` reconciliation alert.

**What stays.** `Writes` still declares which fields an action changes, because the freeze needs that list. `frozen` stays. The self-reversal hazard comes from replaying from the top plus absence meaning withdrawal, not from the overlay. CDC alone would still eventually show a step its own refund.

**Cost.** For the seconds between commit and CDC, every reader sees the old value. Children wanting the post-state must await the outcome or the source change.

**Verdict.** A coherent smaller product, but a different contract. A1 takes most of the simplification while keeping the post-admission overlay.

### B. Unifications that preserve behavior

#### B1. One blocking rule for upstream steps and ancestors [C+F]

**What goes.** `step_blocked` (`04_agenda.sql:7-11`) and `waiting_on_ancestor` (`03_current.sql:237-241`, widened by review-fixes §5) as separate views with separate explanations.

**The rule [F].** A run is blocked while the run that supplied its input is not that step's latest valid run, or is itself blocked.
- For a step with `after`, the supplier is the upstream's latest done run, so a pending, failed or rolled-back upstream blocks.
- For a child, the supplier is the parent run that declares the `child` intent, so a failed or rolled-back parent blocks.

The view is one recursive `blocked(run_id, why)`. `due`, `admissible` and `approvals` consult it once. It is transitive across a parent's own step chain, which today's `waiting_on_ancestor` is not.

**[C]'s form** is broader. A single `requires(consumer, operation, provider, predicate)` relation also absorbs `depends`, pauses, budgets, settle and checks, with operation-specific anti-joins:

| Provider | Ready when | Holds |
|---|---|---|
| upstream step | latest run done and valid | downstream runs, effects, approvals |
| parent case | latest run not failed or rolled back | the child's runs, effects, approvals |
| tentative writer | its effect admitted | effects and approvals only |

**Constraints.**
- A valid pending parent must count as ready. Otherwise a parent awaiting its own child deadlocks.
- A child that reads only its input still needs its structural ancestor prerequisite. Read provenance alone cannot supply it.
- Under [C]'s form, `depends` must come from the provenance of the value actually served, not from every ancestor that wrote the key.

**Guarantee impact.** None. The child-under-failed-parent fix is preserved and stated once.

**Risk.** Medium.

#### B2. Finish is an internal effect, one commit protocol [C+F]

Both reviews unify finish acceptance with effect admission. They differ in how far.

**[F]: finish is literally an effect.** `ctx.finish()` declares an effect of a reserved action `$finish` with `key = (workflow, case_id)` and `settle = 0`. The SDK adds the action to the manifest the way it adds check workflows (`sdk/virtual.py`). For actions named `$...`, the runtime sends no `/act`. After the recheck it writes `attempting` and `confirmed` in one transaction.

```sql
CREATE VIEW finished AS
SELECT DISTINCT i.workflow, i.case_id
FROM intents i JOIN effect_state s ON s.effect_id = i.ref
WHERE i.kind = 'effect' AND i.val ->> 'action' = '$finish' AND s.state = 'confirmed';
```

The `result:case:` arm and `case_results` select the output of the run whose `$finish` committed.

- **What goes:** `runs.finished`, the planned `finishes` table, the `finishing` view, the planned Finisher loop, the protocol's `finished` flag, and the special finishing-run selection in `03_current.sql` and `06_operations.sql`.
- **Adjustments:**
  - a global pause (`action = '*'`) must exclude internal actions so cases can still end;
  - revisit input must filter internal actions, so a cancelled case's finish is never handed to a compensator.
- **Gained for free:** a finish is held while an upstream step or ancestor re-decides, which the planned `finishing` view did not enforce.
- **Recovery:** a reservation in flight is recovered by the existing effect recovery path.

**[C]: a shared driver, finish not an effect.** One work queue fed by `eligible` (send), `proven` (confirm) and `finishing` (finish), with one driver for proposal lookup, recheck, durable recording and recovery, and a small adapter per kind. Finish keeps its own receipt and gets no `/act`, TTL, settle, compensation or conflict handling.

**Invariants either way.**
- A finishing run's reads stay live until acceptance.
- Child results come only from the accepted run.
- Finishing does not wait for the run's effects to complete. The rebooking example finishes right after declaring a notification.
- A finished case keeps owning its effects, so finishing does not manufacture orphans.
- The finish identity names the run, not just the output. Two runs can return equal outputs on different premises.

**Recommendation.** [F]'s form removes more and needs no new mechanism. Decide before review-fixes §1 is implemented.

**Risk.** Low for [F] by its own analysis, medium-to-high for [C]'s generic driver.

#### B3. One arbiter per business key [C]

**Today** admission is a ladder: `versions`, `candidates`, `admissible`, `eligible`, `clear_to_run`. The `held` view repeats the same conditions in a `CASE` to explain why an effect waits, and the two copies can drift.

**Proposal.** One relation of reasons, consumed by both admission and `held`:

```sql
blocked_commits(effect_id, reason) =
      unresolved_selection     -- more than one version wants the key, no operator choice
  ∪   competing_holder         -- another effect holds the key
  ∪   unsatisfied_prerequisite -- pause, hold_while, budget, settle, blocked (B1), depends
```

With `D_K` the authorized desired versions of key K, `H_K` the durable claim holders, and `S_K(e)` the selection rule:

```
may_proceed(e) = e desired AND S_K(e) AND no prerequisite unmet AND no holder in H_K other than e
may_reserve(e) = may_proceed(e) AND H_K is empty
```

`may_reserve` is `eligible`. `may_proceed` is `clear_to_run`, the recheck. Claims and conflicts stay separate facts, because a claim outlives the version that took it and two versions conflict before either holds a claim. One arbiter consumes both.

**Guarantee impact.** None. The other-holder recheck stays mandatory. Operator selection stays sticky when the chosen version disappears.

**Risk.** Medium.

#### B4. One admission lock [C+F]

Replace the per-budget `asyncio.Lock`s (`effects.py:58,72`) and the per-key queue keying planned in review-fixes §2 with one lock around reserve plus recheck:

```python
async with admission_lock:
    if not await may_reserve(effect):
        return
    await reserve(effect)
    if not await may_proceed(effect):     # strictly later transaction, includes other holders
        await release(effect)
        return
    await prepare_execution(effect)       # predictions and freezes, when applicable
await execute_with_durable_retry_policy(effect)
```

`/act`, retries and backoff run outside the lock. Recovery of an existing reservation goes through the `may_proceed` path, never `may_reserve`.

**Guarantee impact.** Safety unchanged. It makes "two reservations each release on seeing the other" impossible for every key and budget at once. The stale E2 task must still fail its recheck after E1 holds the key.

**Cost.** Admissions are serialized. That is milliseconds each, but it is a ceiling and a step further from multiple runtimes.

**Risk.** Low.

#### B5. Checks and handlers as ordinary derived workflows [C], partly contested by [F]

**Today.** `hold_while`, `confirm_when`, `revisit` and `on_effect_failed` are separate manifest declarations (`CheckDecl`, `RevisitDecl`, `FailureDecl`). Each has a runtime registry and a generated name family in `schema.py`. The SDK already wraps each as a one-step workflow (`sdk/virtual.py:58,87`).

**Proposal.** Each becomes a normal workflow plus two generated pieces:
- **A case source.** Hold checks get one case per effect at the gate. Confirm checks get one per executed effect. Revisit gets one per former declarer of a globally withdrawn effect. Failed handlers get one per failed effect.
- **A prerequisite, for checks only.** Admission requires the hold check's output to be false. Confirmation requires the confirm check's output to be true.

The public decorators stay. Check workflows keep their read-only restriction.

**Constraints.**
- The hold check must keep running after its effect is reserved. Ending it at reservation caused a reserve and release livelock (`docs/sql-deltas.md:167`).
- Revisit must keep the global no-owner test, the suppression while a step's latest run is pending, and one handler case per former declarer.

**What shrinks.** The three special declaration kinds in the protocol, `_checks`, `_checked_actions`, `_revisit_handlers`, `_failure_handlers`, and the separate generated families.

**[F] goes further on two of the four.** See C3 (delete `on_effect_failed`) and C4 (derive `confirmed`).

**Risk.** Low to medium.

#### B6. Approvals are calls [F]

**What goes.** `approval_responses` (`tables.sql:99-107`), `valid_responses` (`03_current.sql:68-71`), the approval arm of `current_base`, `runs.approvals`, the `approvals` field of `InvokeResponse` and the `Approval` wire type.

**Why.** Paper §3.4 already describes an approval as a request posted to a queue plus a read of the answer, which is what a call is. A person is a backend the runtime does not drive.

**Sketch.** `ctx.approval` emits `Call(kind="approval", request={step, name, queue, show, material})`. `Client.respond` inserts into `results`. `open_calls` keeps `kind IN ('model', 'tool')`, so the Caller never tries to answer a person. The queue becomes:

```sql
CREATE VIEW approvals AS
SELECT c.workflow, c.request ->> 'case' AS case_id, c.request ->> 'step' AS step,
       c.request ->> 'name' AS name, c.request ->> 'queue' AS queue, c.fingerprint,
       c.request -> 'show' AS show, c.request -> 'material' AS material
FROM calls c
WHERE c.kind = 'approval'
  AND NOT EXISTS (SELECT FROM results r WHERE r.fingerprint = c.fingerprint)
  AND EXISTS (SELECT FROM valid_intents i
              WHERE i.kind = 'read' AND i.key = 'result:' || c.fingerprint
                AND NOT EXISTS (SELECT FROM blocked b WHERE b.run_id = i.run_id))
  AND NOT EXISTS (SELECT FROM finished f WHERE (f.workflow, f.case_id) = (c.workflow, c.request ->> 'case'));
```

**Guarantee impact.** None. The identity still hashes the material fields, and the queue conjuncts are unchanged.

**Detail.** A re-run that rewords `show` keeps the fingerprint, so the queue shows the first wording. If the latest wording matters, insert a `calls` row per emission and take the newest.

**Risk.** Low. The protocol fixtures regenerate.

### C. Derivations and deletions

#### C1. Delete the unused lease subsystem [C+F]

`leases`, `claimable`, its index, its maintenance arm and the cleanup-only test (`tests/engine/test_maintenance.py:93`). The runtime subscribes to `due` and never writes a lease (`tables.sql:130`, `runtime.py:81`, `PLAN.md:162`). This does not add or remove multi-runtime support. No risk.

#### C2. Delete other dead code [C+F]

- `before:` keys. No SDK caller builds one, only `keys.py:117` and the conformance vectors. [F]
- The `orphans:` arm of `current_base` (`03_current.sql:129-141`). Revisit reads its case input, not this key. [F]
- The `own_admitted` exemption, which the effective value replaces. [C]
- The arbitrary round and restart caps, which the read-rounds plan or A2 replaces. [C]

No risk.

#### C3. Delete `on_effect_failed` [F]

**What goes.** `declarations.py:603-620`, the `failed:` arm of `cases` (`02_cases.sql:45-54`), `failure_handlers`, `FailureDecl` and `FailedEffect`.

**Why.** The handler exists for effects a step did not await. A step that cares awaits the outcome and supersedes inline:

```python
try:
    await ctx.confirmed(handle)
except EffectFailedError as e:
    if e.issue == 0:
        await ctx.confirmed(ctx.act(ship, args, supersedes=handle))
```

A failed effect of a finished case goes to an operator, as `unknown` does.

**Guarantee impact.** Supersede semantics and claims are unchanged.

**Against.** [C] kept failed handlers as a distinct derived workflow. Its point was that withdrawal and failure are different triggers that `tests/sim/test_lifecycle.py:136,148` distinguish (withdrawal causes a recall, a known failed shipment permits a reissue without a recall). C3 keeps that distinction by moving the reissue into the step.

**Risk.** Low to medium. It removes a feature for effects that steps do not await.

#### C4. Derive `confirmed`, one verdict view for checks [F]

**What goes.** The `proven` loop (`effects.py:186-194`, `runtime.py:85,90`), and `hold_clear` and `proven` as separate views. A generated `check_verdicts` view serves both check kinds. `effect_status` reports `confirmed` for an `executed` effect whose confirm check's latest valid run returned true.

**Semantic change.** A confirmation can retract if its proof does. That rolls the awaiting step back to pending. Under "validation never stops" this is the honest reading of a disappearing receipt. If a durable confirmation is wanted instead, keep a one-way latch loop that writes the row, as today.

**Risk.** Medium. This is a behavior change.

#### C5. Derive freezes and admitted writes from the bound run [F]

**What goes.** The `own_reads` and `admitted_writes` tables, `Effects._record_writes` (`effects.py:89-102`), and the own-writes plan's two freeze-attachment paths with their post-commit re-read.

**Why.** Everything a freeze records is already in `intents`. The frozen value is a `read` intent of the run that admission validated. The prediction is a `write` intent of the same run, and its base is that run's read of the key. Admission adds only which run became bound and when, and the first `attempting` row in the outbox records that.

**Sketch.** With `attempts(effect_id, first_at, attempts)` from review-fixes §3:

```sql
-- The run each declaring (case, step) is bound to: the newest one recorded before
-- admission, or for a late declarer, its first run that declared the effect.
CREATE VIEW bound AS
SELECT DISTINCT ON (r.workflow, r.case_id, r.step, i.ref)
       r.workflow, r.case_id, r.step, i.ref AS effect_id, r.run_id, a.first_at
FROM intents i
JOIN runs r USING (run_id)
JOIN attempts a ON a.effect_id = i.ref
WHERE i.kind = 'effect'
ORDER BY r.workflow, r.case_id, r.step, i.ref,
         (r.at <= a.first_at) DESC,
         CASE WHEN r.at <= a.first_at THEN -r.version ELSE r.version END;

CREATE VIEW frozen AS
SELECT DISTINCT ON (b.workflow, b.case_id, b.step, rd.key) b.workflow, b.case_id, b.step, rd.key, rd.val
FROM bound b
JOIN effect_state s ON s.effect_id = b.effect_id AND s.state NOT IN ('released', 'failed')
JOIN intents rd ON rd.run_id = b.run_id AND rd.kind = 'read'
WHERE EXISTS (SELECT FROM intents w
              WHERE w.run_id = b.run_id AND w.kind = 'write' AND w.ref = b.effect_id AND w.key = rd.key)
   OR (rd.val IS NOT NULL
       AND EXISTS (SELECT FROM writes_tools t JOIN calls c ON c.request ->> 'tool' = t.tool
                   WHERE t.action = s.action AND 'result:' || c.fingerprint = rd.key))
ORDER BY b.workflow, b.case_id, b.step, rd.key, b.first_at, b.effect_id;
```

`admitted_writes` becomes a view joining `bound` to the run's `write` intents and its reads of the same keys. `writes_tools(action, tool)` and `settings(observe_ms)` are generated like `budgets`. Maintenance must keep the bound run of every effect, not only of steps with a revisit handler. The freeze takes effect at the first `attempting` row, not at reservation, so a released reservation never flickers a prediction.

**Guarantee impact.** The values frozen are the same. Review findings 6, 7 and 8 are satisfied by construction: comparison not exemption, late declarers bind to their own run, and absent tool answers never freeze.

**Risk.** Medium.
- `r.at <= a.first_at` relies on `now()` in two write transactions being ordered as they committed. Strict serializability provides that, and `effect_state`'s tie-break already relies on it.
- [C] rejected deriving freezes from the prediction record, because a late declarer may have decided on a different value and tool freezes have no prediction. [F]'s `bound` view answers both by binding each declarer to its own run and reading tool results from that run's reads. This is the proposal most in need of a careful check.

## 4. Considered and rejected

| Idea | By | Why rejected |
|---|---|---|
| Steps are child cases | F | A child is shared by business key and its result fixes at finish. A step's output stays live. Merging would add a run per hop. Unify only the blocking rule (B1). |
| Children are effects | C, F | A child must be withdrawn for free. An effect commits through a gate and is compensated when withdrawn. |
| Withdraw children and upstream outputs immediately, no holds | C | Turns a temporary re-decision into withdrawal, causes needless downstream re-runs, and can compensate a child's effects on a transient parent failure. |
| First-admitted-wins instead of operator-resolved conflicts | F | "No last-writer-wins on an external key" is a stated guarantee pinned by `tests/engine/test_gate.py:61-80` and `tests/sim/test_effects.py:519-530`. Blocking is safer for money. Revisit only if operator queues become the bottleneck. |
| Replace claims with current conflicts | C | A claim outlives the version that took it, and two versions conflict before either holds a claim. One arbiter can read both (B3), but one set cannot represent both. |
| Delete settle windows | F | One column and one conjunct, and the only defense against a flapping decision reaching a target during fan-out. |
| Replace settle with `await ctx.sleep(...)` | C | Not equivalent. Settle measures continuous declaration of one effect. A sleep delays declaration, changes conflict visibility, and restarts on unrelated re-runs. |
| Make checks ordinary reads in the declaring step | C | A check gates a later transition on current evidence without re-running the step. A Boolean from an earlier snapshot cannot do that. |
| Delete `hold_while` | F | It is per action, fails closed and does not re-run the declaring step. A real operational feature for one view's cost. |
| Budgets as a `hold_while` over a spend view | F | A check cannot exclude its own effect's reservation from the spend it reads, so the reserve and release livelock returns. |
| Inline revisit through the `orphans:` key | F | A cancelled case has no step to run, and a pending step must not compensate yet. The derived case is the right shape. |
| Freeze the whole step once it has acted | C, F | Loses reactivity after acting, which is the product. Shipping recall requires reacting to premises the action did not write. |
| Make committed effects sticky forever | C | Loses automatic withdrawal and can leave a step reporting a decision inconsistent with its action. |
| Record each `needs` round as a run | C, F | A partial run as `latest` withdraws the previous run's effects, children and approvals and resets settle windows. A2 removes the need regardless. |
| Delete `wants` and keep held transactions | C | Bounded transactions would rediscover long chains repeatedly. (A2 deletes `wants` by dropping held transactions instead.) |
| Delete race keys, read answer and timer separately | C | A late answer would become a new invalidation and could reverse a timeout. |
| `output:` as a `write` intent | F | The arm must still select the latest done run, a different "latest" from `live_intents`. No concept removed. |

## 5. Where the reviews agree and differ

**Agree.**
- Delete leases and dead keys (C1, C2).
- One blocking rule (B1).
- One admission lock (B4).
- Finish shares the effect recheck protocol (B2).
- Keep `frozen`, the global orphan check, operator-resolved conflicts, race keys and checks as separate gates.

**Differ.**

| Question | C | F |
|---|---|---|
| Children see pre-admission predictions | keep | drop (A1) |
| Held read transaction and `wants` | keep | drop for consistent passes (A2) |
| Freezes | stored in `own_reads` | derived from the bound run (C5) |
| Finish | shared driver, own receipt | literally a `$finish` effect |
| Failed-effect handlers | keep as derived workflow | delete, supersede inline (C3) |
| `confirmed` | latched by a loop | derived from the check verdict (C4) |
| Approvals | keep as their own writer | calls (B6) |
| Admission views | one arbiter relation (B3) | keep the ladder, it is minimal |

## 6. Decisions and order

**Open, for the user.**
1. A1: drop pre-admission visibility of tentative writes.
2. A2: replace the held read transaction and `wants` with consistent passes.
3. C3: delete `on_effect_failed`.
4. C4: let `confirmed` retract with its proof, or keep the latch.

**Recommended order.**
1. C1 and C2. Deletions with no risk.
2. B2 in [F]'s form, before review-fixes §1 is built, so the Finisher loop is never written.
3. B1 and B4, folded into review-fixes §2 and §5.
4. A1 and A2 if accepted. Then rewrite the own-writes and read-rounds plans against the two-tier effective value and consistent passes before implementing either.
5. B6 and B3.
6. C5 after the own-writes plan is settled, with a test for a late declarer that decided on a different value than the bound run.

**Shrinkage if everything in F's set is taken.**
- Tables: from fourteen, plus the three planned (`own_reads`, `finishes`, `wants`), to eleven: `runs`, `intents`, `calls`, `results`, `started`, `events`, `outbox`, `pauses`, `conflict_resolutions`, `rollout`, `logs`.
- Views that go: `visible`, `tentative`, `prior`, `depends`, `own_admitted`, `step_blocked`, `waiting_on_ancestor`, `hold_clear`, `proven`, `finishing`, `valid_responses`, `wanted`, `claimable`.
- Loops: from five to three.
- Paper and protocol:
  - §3.6 loses its second half;
  - §3.3's finishing paragraph becomes one sentence;
  - §5.5 lists three loops and describes passes;
  - the protocol response loses `finished` and `approvals`.
