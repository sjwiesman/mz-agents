# mz-agents: reconciled kernel and API

Inputs: the kernel review (`fable-kernel-review.md`), the API review (`fable-api-review.md`), the repo at `/Users/sjwiesman/mz-agents`, and a fresh run of the kernel review's seven counterexamples. Nothing in the repo was edited.

Evidence labels:

- **[code]** verified by me in code, with file:line. Engine paths are relative to `src/mz_agents/runtime/`, views are in `sql/views/`, SDK paths are relative to `src/mz_agents/`.
- **[test]** verified by me in a test run on the emulator today. T1 to T5: `kr/test_kernel_review.py`, 5 passed in 55.7 s. T6 and T7: `kr/test_kernel_review2.py`, 2 passed in 23.5 s. The tests print behavior and do not assert it. I read the printed output.
- **[review]** taken from a review and not re-checked.
- **[reasoned]** argued from the code, not executed.

## 1. Verdict

1. Both reviews are right about their own half, and they agree on the root cause: nothing a case does becomes a fact until the whole case finishes.
2. All seven kernel counterexamples reproduce today [test]. The engine reverses work nobody asked it to reverse (T2, T6), counts reversed work as done (T1), and cannot replace a re-decided write (T7).
3. The API review's shape is the right public surface: one reactive body, called steps that are fixed once they return, effects that return results, undo declared on the action.
4. The API review's main cost claim is wrong. Settled steps are not SDK-only. They need three engine fixes first: a validated finish, the child ownership rule, and the hold on children of a re-deciding parent [code].
5. The kernel review's ordering claim is half right. The `seals` table and its recheck must come first, because validated finish is that mechanism at case grain. Sub-case scope seals can wait, because a finished child case already has the same semantics [code].
6. The reviews' ownership rules combine into one: a completed run withdraws what it omits, a suspended run holds what it omits. The engine already applies this to effects inside a step (`02_cases.sql:24-42`) and fails to apply it to children.
7. That rule breaks the API review's S2 as written. Its chargeback branch parks in a 120 day sleep, so the run never completes and the refund is never reversed [code, reasoned]. The fix is a small new primitive, `ctx.keep_open`, not a different rule.
8. Automatic undo waits until ownership is fixed. Explicit undo (`undo=`, `ctx.undo()`) can ship earlier.
9. After the roadmap, mz-agents scores 11 against 17 for DBOS, 19 for Restate and 23 for Temporal on S1 to S8. It still loses on footprint, request-path latency, loop throughput and maturity.
10. "Best durable execution system" is not achievable under the settled constraints. "Best for decisions that track data other systems write, and for effects that must not repeat" is achievable, and it is not yet true today.

## 2. Where the reviews agree

Each item was reached independently by both reviewers. Labels show what I re-verified.

- **Every read is a premise until the case finishes, and that is the root cause of the S2, S5 and S6 pains.** `live_intents` keeps reads until `finished` [code: `02_cases.sql:107-113`].
- **Action results are discarded.** The outbox has no result column, and `execute` drops `res.result` [code: `sql/tables.sql:66-76`, `effects.py:124-129`]. The `@action` docstring says the opposite [code: `sdk/declarations.py:318`].
- **Finish is not validated, and the paper says it is.** `finished` is any latest run with the flag [code: `02_cases.sql:102-103`]. The run is recorded in a later transaction than its reads [code: `invoker.py:113`, `209`]. The paper describes `finishes`, `finishing` and a fifth loop [code: `docs/papers/mz-agents.md:86`, `442`, `524`, `667`]. `tables.sql` has no such table and `runtime.py:81-92` starts four loops.
- **Deadlines carry only from the previous run** [code: `invoker.py:115-131`] [test: T3, run 1 fire_at `...269622`, run 2 none, run 3 `...271345`].
- **A compensated effect needs a state that releases the claim.** The kernel review calls it `compensated`, the API review `undone` [test: T1, T7].
- **Delete `on_effect_failed`. Make approvals ordinary requests. Do not build the own-writes freeze (option C).** Decide inside settled work and act outside it.
- **"S8 is already won" is overstated.** New code that decides differently withdraws or reverses work, and nothing previews it.
- **A code change must re-derive identical requests and effect args for work already done.** Effect identity hashes the full args [code: `protocol/identity.py:56-62`, `sdk/ctx.py:716`].
- **Scans and `ctx.where` are not core constructs.**
- **Footprint, per-hop latency, the single runtime and maturity are conceded.**
- **The paper states guarantees the code does not provide.** `clear_to_run`, `own_reads`, `frozen` and `wants` appear in the paper (`:146`, `:204-208`, `:441-443`, `:584`) and not in `sql/` [code].

## 3. Conflicts and rulings

### C1. Seals: engine primitive first, or SDK-only steps over child cases

- **Kernel review.** Validated seals in their own table, at case and sub-case grain, built first. Nothing else is safe before them.
- **API review.** A step is a child case whose return finishes it. Ship that SDK-only now. Build seals later as an optimization.
- **Evidence.**
  - A finished child is "live while running, fixed once finished": `due` excludes finished cases (`04_agenda.sql:66`), reads stop counting (`02_cases.sql:111-112`), the result is a key (`03_current.sql:126-128`). S5 does this by hand (`comparisons/mz_agents/s5_agent_loop.py`) [code].
  - A finished child is not safe today in three ways. Its finish is unvalidated, so a step can be fixed on a stale read (I2) [code]. A parent that suspends before re-reaching it cancels it and compensates its work [test: T6, one ship, one recall, parent reports `ok`]. Its effects and approvals are not held while its parent re-decides: `admissible` and `approvals` never consult `waiting_on_ancestor` [code: `05_gate.sql:78-100`, `06_operations.sql:38-52`].
  - Validated finish is a table plus a recheck loop in either review. Naming the table `seals` with a `scope` column costs nothing extra [reasoned].
- **Ruling.** Split by grain, on the evidence.
  1. Build the `seals` table and the recheck loop first, at case grain. This is the validated finish that both reviews require.
  2. Fix child ownership and the hold (C3) next.
  3. Then ship settled steps over child cases. The semantics are complete at that point.
  4. Add sub-case scope seals later behind the same API, for cost only (S5, S6).
- **What each review loses.** The API review's "SDK-only" label is dropped. The kernel review's claim that sub-case seals must precede the API is dropped. Its claim that the seal mechanism must precede the API is upheld.

### C2. Undo: automatic now, or after the ownership fixes

- **API review.** Automatic undo of orphaned effects and on cancel, with an `undone` state. Ranked third.
- **Kernel review.** Sound only after the ownership fixes. Today orphans are created by accident in at least four ways.
- **Evidence.** T2: a finished case's row was deleted and its shipment recalled [test]. T6: a pending parent recalled a finished child's shipment [test]. T7: a re-decided amount was reversed and the replacement got `EffectSupersededError` [test]. Each ran through a `revisit` handler. Automatic undo would run the same reversals with no handler code to stop them [reasoned].
- **Ruling.** The kernel review's order. Three steps:
  1. With action results: `undo=` on the action and explicit `await ctx.undo()` for sagas. Both are declarations the body makes, so no orphan inference is involved.
  2. Ownership, hold and the `compensated` state (C3, C4).
  3. Only then: automatic undo of orphans and on cancel.
- **A fix the merge forced.** The API review's `ctx.undo()` and the kernel review's `compensated` outcome collide. After the flight is undone, the body replays, `await ctx.act(flight)` now sees `compensated`, and the saga takes a different path [reasoned]. Ruling: `EffectUndone` is a subclass of `EffectFailed` and carries the original result. The saga's `except EffectFailed` then reaches `ctx.undo()` again, which finds nothing left to undo. Undo effects carry `compensates=<effect_id>` and are never orphans themselves.

### C3. Unwanted or owned: what an omission means

- **API review.** The latest run declares what the case wants. Settled work the body no longer reaches is unwanted. Its result is kept, its committed effects are undone.
- **Kernel review.** Only a done run withdraws. A pending, failed or invalid run holds what it omits. A seal owns its declarations.
- **Evidence.**
  - The engine already has the kernel rule for effects inside a step: the revisit arm fires only when the latest run is done and omits the effect, with the comment "a pending run is still deciding" [code: `02_cases.sql:24-42`].
  - It lacks the rule for children: `latest_run` takes the newest done or pending run [code: `02_cases.sql:59-70`]. T6 is the result [test].
  - Under the API review's rule as literally stated, T6 is intended behavior, and its end state is wrong: the parent returns `ok` for a shipment that was recalled [test].
  - Under the kernel review's rule that a seal owns its declarations, a refund made inside a step could never be undone by the body. S2 would need two rules [reasoned].
- **Ruling.** One rule, split by run status, with the case seal as the only permanent owner.
  1. A run that completes (done) withdraws what it omits. This is the API review's rule.
  2. A run that suspends, fails or is invalid holds what it omits: no admission, no request to a person, no seal, and no undo. This is the kernel review's rule.
  3. A step seal owns its declarations only while a live owner reaches the step. A step no completed run reaches is unwanted. Its result is kept. If it committed effects, they are undone and the seal is voided, so reaching it again runs it fresh.
  4. The case seal is a root. A sealed case ignores retraction of its source (T2).
- **Consequence for the API.** Sentence 1 of the API review's model changes from "what its latest run declares" to "what its latest completed run declares". The API review's S2 must change (C5).

### C4. Re-decided writes: compensate only, or compensate then replace

- **Positions.** The kernel review adds `compensated`, releases the claim and requires a new issue to declare the same effect again. The API review adds `undone` and raises `EffectUndone` on re-declare. These agree.
- **Evidence.** T1 and T7 [test]. `claims` releases only on `released` or a superseded failure [code: `03_current.sql:20-26`]. `superseded` is derived from another effect's claim, so it is not final [code: `03_current.sql:30-39`].
- **Ruling.** One state, named `compensated` in the outbox and surfaced as `EffectUndone`. A different-args effect on the same key waits while the holder is being compensated and is admitted after the claim is released. It does not see `superseded` during that wait. The same effect ID needs `reissue=`.

### C5. S2 as the API review wrote it does not work

- **Finding (mine, from combining the two).** The API review's chargeback branch is `ctx.act(send_mail)`, `await ctx.sleep(WINDOW)`, `return`. The run is pending for 120 days. Under today's revisit rule and under C3, a pending run does not withdraw a committed effect. The refund is not reversed until the sleep ends [code: `02_cases.sql:38-42`, reasoned].
- **Why today's S2 works.** `decide` returns `chargeback` as a done run, and a second step holds the sleep [code: `comparisons/mz_agents/s2_chargeback.py`]. One body loses that separation.
- **Ruling.** Add `ctx.keep_open(duration, name="watch")`. The body returns, the run is done and withdraws what it omits, and the case stays reactive until the deadline, then seals. Mechanism: a done run with a timer read. When the timer fires the body re-runs once and returns with the finish flag. This works on today's engine [code: done runs keep live reads, `02_cases.sql:107-113`]. It is SDK-only.
- **Residual rule for authors.** A run withdraws when it returns. Do not park a body in a long wait after it changed its mind. A `held` view lists committed effects that a pending run omits, so `why` can show it.

### C6. `retain=` on action identity

- **API review.** An epoch in the effect identity, so a repeat refund next year works.
- **Kernel review.** A time-derived component re-creates flapping at each boundary.
- **Evidence.** A live body re-declares its effects on every run. With an epoch in the ID, a case held open across a boundary (S2 keeps cases open 120 days) declares a new effect ID and pays again. That breaks the bounded-executions property (I13), the model's strongest [reasoned from `protocol/identity.py:56-62`].
- **Ruling.** Dropped for actions. Put the period in the business key where the business has one. Claim release on `compensated` covers the re-do case. For children, `retain=` becomes an expiry on the child's case seal, which a sealed reader never sees. That is late in the roadmap.

### C7. Predicted writes: delete or demote

- **Kernel review.** Delete `Writes` and the overlay machinery after seals exist.
- **API review.** Keep `Writes` as an optional prediction, and use it for a lint: raise when a run reads, outside a settled step, a field that an action it declares changes.
- **Evidence.** No scenario or example step reads a predicted value. The examples avoid the field on purpose [code: `examples/refunds/app.py:113`, `:199-206`, `comparisons/mz_agents/s1_refund.py:48`]. The machinery is `overlay`, `unobserved`, `own_admitted`, `tentative`, `visible`, `depends` and the recursion in `rollback` [code: `03_current.sql:44-63`, `164-235`].
- **Ruling.** Delete the engine machinery (kernel review). Keep a declaration on the action, renamed `changes=`, as metadata for the SDK lint and for `check_stable` (API review). No runtime prediction.

### C8. Child and step identity when the input changes

- **Positions.** Kernel review: keep the shared key and fail the parent when its input differs. API review: `StepInputChanged` from a stored args hash.
- **Evidence.** T5: the parent passed 2 and got the result for 1 [test].
- **Ruling.** Shared children (`ctx.child`): mismatch fails the parent loudly. Steps are private to a case, so identity is the function plus `key=` when given, else the hash of the args. Without `key=`, changed args are a new step instance and the old one is unreached (C3). With `key=`, changed args raise `StepInputChanged`. Same rule as `ctx.model(key=)`.

### C9. What a rollout may do to committed effects

- **Positions.** The API review adds a rollout plan. The kernel review says a single-endpoint redeploy should always read the `version:` key, after seals.
- **Evidence.** With one endpoint, the version key is not read and nothing re-runs [code: `invoker.py:136-141`, `174`]. Effects declared in the body are not sealed, so a deploy that changes any arg changes their ID. Under C3 a completed run then omits the old ID, which undoes a committed effect [reasoned].
- **Ruling.** Both, plus two guards. Identity JSON omits args equal to their declared default, so adding a defaulted field changes nothing. `rollout apply` refuses when the plan shows committed effects undone, unless forced.

### C10. Smaller rulings

| Topic | Ruling | Basis |
|---|---|---|
| Seal table or `$finish` effect | Own table, shared recheck code (kernel review) | A seal has no business key [reasoned] |
| Discovery: `wants` or stateless passes | Stateless passes (kernel review) | T4: 30-link chain recorded no run [test] |
| `ctx.first` | Keep, as a sealed winner. Late phase | Needs a validated seal [reasoned] |
| Timeouts on every wait | Keep. Only partly SDK-only (section 4) | `03_current.sql:93`, `155` [code] |
| Phases beside steps, or steps replace the chain | Steps replace the chain (API review) | Smaller surface [reasoned] |
| One admission lock or an owner token | Owner token (kernel review) | `effects.py:10` admits the gap [code] |
| S2 score today | 3 (API review) | T1, T3 reproduce [test] |

## 4. Dropped or amended findings

**Dropped.**

1. **"Settled steps are SDK-only" (API review 3.4, 6.2).** Needs validated finish, child ownership and the hold first. See C1.
2. **The API review's S2 code.** Does not reverse the refund. See C5.
3. **`retain=` as an epoch in action identity (API review 6.11).** Breaks bounded executions. See C6.
4. **"Sub-case seals must precede the API" (kernel review change 1, as ordering).** Child cases give the same semantics once C1 steps 1 and 2 land.
5. **"A seal owns its declarations" as a permanent owner (kernel review R7).** Only the case seal is permanent. See C3.
6. **"No child case" for S5 as a first-cut requirement (kernel review scenario check).** It is the later optimization.
7. **The 12.8 GB per year estimate (kernel review section 4).** From the ideas material, measured by nobody. Not used.

**Amended.**

8. **"Timeouts on child, step, tool, signal are SDK-only because the race key takes any key" (API review 3.4).** True only for keys with a `since`: results, outcomes, outputs, child results. `row:`, `input:` and `events:` keys have `since` NULL, so a race on them never resolves by value [code: `03_current.sql:93`, `155`]. `ctx.signal(timeout=)` and `ctx.until` must be a read plus a named sleep, or the events arm needs a `since`.
9. **"`ctx.undo()` is SDK-only once results exist" (API review 3.4).** True until the `compensated` outcome exists. Then it needs the `EffectUndone` rule in C2.
10. **"The approval clock surviving a flap needs the deadlines table" (API review S2).** In the child-case route the step's own last run still carries the timer, because the invoker reads `runs` by case, not through `cases` [code: `invoker.py:115-131`]. The general bug (T3) stands and is fixed by deadline rows in `seals`.
11. **"The latest run declares what the case wants" (API review 3.1).** Latest completed run. See C3.

**Kept, with a weaker label than the review gave.**

12. **I6 condition 1 (stale task double-admits a key).** The recheck reads `admissible`, which ignores claims, and a queued task runs on its stale row [code: `effects.py:76`, `84-87`, `05_gate.sql:75-100`, `watch.py:153-156`]. The interleaving that exploits it was not run [reasoned].
13. **I12, I16, I20.** Mechanisms verified in code (`03_current.sql:35-39`, `02_cases.sql:77-89`, `effects.py:45`, `caller.py:84`, `db.py:24`). Failures not executed [reasoned].
14. **Competitor S8 scores 4, 4, 3.** The API reviewer's estimates from docs [review].

**Every invariant the kernel review marks broken, re-checked.**

| Invariant | Result | Label |
|---|---|---|
| I2 unvalidated finish | holds up | [code] `02_cases.sql:102-113`, `invoker.py:113`, `209` |
| I4 discovery | holds up | [test] T4, no run recorded |
| I5 permanent error results | holds up | [code] `caller.py:59-63`, `86-91`, `06_operations.sql:20-34` |
| I6 gate conditions | holds up | [code], interleaving [reasoned] |
| I7 window resets | holds up | [code] `effects.py:115-116`, `137`, `178-181` |
| I8 stranded effect | holds up | [code] `runtime.py:76`, `watch.py:140-151` |
| I9 unasked compensation | holds up | [test] T2, T6. Shared effect [code] `02_cases.sql:38-42`. Code change [reasoned] |
| I10 resurrected effect | holds up | [test] T1, `shipped: True` after one ship and one recall |
| I11 no replacement | holds up | [test] T7 |
| I12 `superseded` not final | holds up | [reasoned] |
| I14 child input | holds up | [test] T5 |
| I15 child commits under re-deciding parent | holds up | [code] `05_gate.sql:78-100`, `06_operations.sql:38-52` |
| I16 ancestry divergence | plausible | [reasoned], not run |
| I19 deadline moves | holds up | [test] T3 |
| I20 mixed clocks | holds up | [code] for the mix, [reasoned] for the failure |
| I23 single-endpoint redeploy | holds up | [code] `invoker.py:136-141` |

**Claims the API review's design depends on, re-checked.**

| Claim | Result | Label |
|---|---|---|
| Child cases plus finish give "fixed once returned" | holds, unsafe until C1 fixes | [code], [test] T6 |
| The SDK can derive workflows | holds | [code] `sdk/virtual.py` |
| `finished` can be set by the SDK on return | holds | [code] `sdk/ctx.py:749-756`, `invoker.py:214` |
| An approval answer survives a flap | holds. Fingerprint is (workflow, case, step, name, material) | [code] `sdk/ctx.py:247-249` |
| The endpoint is a pure function of its request | holds | [code] `sdk/invoke.py:1-7` |
| `start` returns nothing, `result` is polled | holds | [code] `client.py:113`, `141` |
| Time is compressed 1/600 | holds | [code] `testing.py` `Simulation.__init__` |
| CLI has six commands, no `why` | holds | [code] `cli.py:176-207` |
| Superseded runs are deleted | holds | [code] `sql/maintenance.sql:6-7` |
| Race key takes any reference | partly, see item 8 | [code] |
| S6 costs 0.7 s per page, 149 s for 200 | not re-run | [review] `comparisons/mz_agents/NOTES.md` |

## 5. The unified kernel and API

### 5.1 Kernel

**Primitives.** Six, as in the kernel review: keys, cells and runs, requests, effects, ownership, seals.

**Tables.**

| Table | Holds | Change from today |
|---|---|---|
| `runs` | one row per run | drops `approvals`, `finished` moves to `seals` |
| `intents` | reads with values, declarations, held declarations | adds kind `held`, later a `scope` column |
| `requests` | model, tool and person questions | today's `calls`, plus approvals |
| `results` | answers | no error without an expiry |
| `outbox` | effect transitions | adds `result`, `owner`, `seq`, `compensates`, state `compensated` |
| `seals` | (workflow, case, scope, seq, run, output, state) | new. Scope `''` is the case, `timer:<name>` a deadline, later a step or a checkpoint |
| `facts` | client writes | today's `started` and `events` |

**Rules.**

- **K1 Record.** A run is recorded after its read, with exact values. A late run lands invalid.
- **K2 Validate.** A run is valid while every read outside a sealed scope matches the current value.
- **K3 Own.** A cell owns what its latest completed run declared, plus what later runs declare or hold. A completed run withdraws what it omits. Any other run holds it. Implementation: when a non-done run is recorded, the runtime copies forward the omitted committed effects and children as `held` intents, so only the latest done run and the latest run are kept [reasoned].
- **K4 Hold.** A held declaration, and any cell whose producer is not settled, may run but may not commit: no admission, no request to a person, no seal, no undo.
- **K5 Gate.** Reserve with an owner token, then a strictly later recheck: still wanted by a valid unheld owner, settle elapsed, no gate predicate blocks, no other holder, no other owner's reservation. The attempt window is measured from the first durable `attempting` row. The outcome, with the result, is a key.
- **K6 Compensate.** A committed effect with no owner anywhere is an orphan. With a declared undo it gets a derived compensation cell. Without one it goes to the operator view. A compensation names what it compensates. When it confirms, the original becomes `compensated`, its claim is released, and any step seal that owned it is voided.
- **K7 Seal.** A scope is sealed by a strictly later recheck that its run is still valid and unheld. The case seal is permanent and ignores source retraction. A step seal owns its declarations while a live owner reaches it. A deadline seals at recording.
- **K8 Time.** Every timestamp a view compares comes from Materialize's logical clock.

**Removed from today's engine.** Predicted writes and their seven views. `step_blocked` and `waiting_on_ancestor` as separate rules. `on_effect_failed`, `confirm_when`, `executed`, the prove loop. `leases`, `claimable`, `before:` keys, the `orphans:` arm. Budgets, pauses and conflict rules become rows of one `blocked_commits` relation.

### 5.2 Public API

```python
# Declaring
wf = Workflow("refund", cases=None)                 # cases="schema.relation": a row starts a case
orders = view("support.orders", key="order_id", row=Order)

@wf.run                                             # exactly one per workflow
async def body(ctx: Ctx, input: In) -> Out: ...

@wf.step                                            # await ctx.step(fn, *args, key=None, timeout=None)
async def fn(ctx: Ctx, *args) -> T: ...

@tool(name, version="1", retry=Retry(...))
async def t(*args) -> T: ...

@action(name, key="order_id" | (...), idempotent=timedelta | None, retry=Retry(...),
        settle=timedelta(0), permanent=(PermanentFailure,),
        undo=other_action, undo_args=lambda args, result: ...,
        changes=[Changes(view, key_arg, field)],    # lint metadata only, no prediction
        budget=..., on_conflict="hold" | "first")
async def a(args: A, idempotency_key: str) -> R: ...

# Inside the body or a step
ctx.read(view, key=None, fields=None) -> Row | None
ctx.get(view, key=None, fields=None) -> Row                       # waits for the row
await ctx.until(view, key, predicate, timeout=None) -> Row | None
await ctx.model(prompt, output=T, key=None)
await ctx.tool(tool, *args, fresh_for=None, timeout=None)
await ctx.approval(name, show=, material=, queue=, timeout=)
await ctx.act(action, args, timeout=None, reissue=None) -> R      # not awaited: fire and forget
await ctx.step(fn, *args, key=None, timeout=None) -> T
await ctx.child(workflow, key, input, timeout=None) -> T          # shared by key
await ctx.sleep(duration, name=None) / ctx.sleep_until(when, name=None)
ctx.events(name) -> list
await ctx.signal(name, timeout=None) -> payload
await ctx.all(*waits)
await ctx.first(*waits) -> (index, value)                          # late phase
async for it in ctx.each(name, items, init=state): ...
async for it in ctx.loop(name, init=state): ...
await ctx.undo()                                                   # this case's committed effects, newest first
ctx.keep_open(duration, name="watch")                              # stay reactive after returning, then seal
ctx.now, ctx.key, ctx.log(...)

# Errors
EffectFailed                    # not in force
EffectUndone(EffectFailed)      # was in force, compensated. Carries .result. Pass as reissue= to do it again
EffectUnknown                   # goes to an operator
StepInputChanged, ChildFailed, ChildInputMismatch

# Application side
h = client.start(wf, key, input)
h.result(timeout=None); h.send(name, payload); h.cancel(); h.describe()
client.approvals(queue); client.respond(req, "approved", approver=...)
client.rollout(wf, to="v2", plan=True) -> RolloutPlan

# Tests
run_step(fn, *args, rows={...}, answers={...}, now=...)
check_stable(wf, input, world)
with Simulation(wf, ...) as sim: ...
```

**The model an author learns.**

1. A workflow is one body. It re-runs from the top when something it read changes. What its latest completed run declares is what the case wants.
2. A step is live while it runs and fixed once it returns.
3. An effect passes the gate once under its business key and returns its result. A completed run that stops wanting a committed effect triggers its declared undo.
4. Returning ends the case, unless the body called `ctx.keep_open`.

**Differences from the API review's surface.** Adds `ctx.keep_open`, `reissue=`, `EffectUndone` as a subclass of `EffectFailed`, `ChildInputMismatch`. Renames `Writes` to `changes=` with no prediction. Drops `retain=` on actions and defers it on children.

### 5.3 Concept to mechanism

| API concept | Kernel mechanism | Engine change |
|---|---|---|
| Body, re-run on change | cell, run, K2 | none |
| `ctx.read`, `ctx.get`, `ctx.until` | reads. `until` is a read plus a deadline seal | deadline rows |
| `ctx.model`, `ctx.tool`, `fresh_for` | requests, expiry on the result | no permanent errors |
| `ctx.approval` | request of kind person | approvals become requests |
| `ctx.sleep`, timeouts | deadline sealed at recording, clock request or race | deadline rows, `since` on events |
| `ctx.step` | child cell plus case seal first. Scope seal later | K3, K4, K7 |
| `key=` on step and model | name-keyed identity | none |
| `ctx.child` | declared cell with several owners | input mismatch check |
| `await ctx.act` | effect, gate, outcome key with result | `outbox.result` |
| `undo=`, `ctx.undo()` | an ordinary effect with `compensates` | `compensated` state |
| Automatic undo, `h.cancel()` | orphan test and derived compensation cell (K6) | orphan arm, global owner test |
| `ctx.keep_open` | done run with a timer read, then case seal | none |
| Return ends the case | case seal (K7) | `seals`, Sealer loop |
| `ctx.each`, `ctx.loop` | child per iteration first. Checkpoint seal with `seq` later | scope column, `sealed:` arm |
| `ctx.first` | sealed winner | scope seal |
| `ctx.events`, `ctx.signal`, `client.start` | `facts` keys | merge two tables |
| `on_conflict`, `budget`, pause | `blocked_commits` rows read by K5 | one relation |
| `client.rollout(plan=True)` | `version:` key, dry invocation | always read the key |
| `run_step`, `check_stable`, `describe` | none. SDK and views | none |

**Kernel elements no API feature names.** The owner token, the durable attempt window, the recovery sweep, the recursion depth bound, the logical clock rule. All are infrastructure and should stay invisible. `revisit` survives as the user-written form of the compensation cell.

**API features the kernel cannot support as proposed.** `retain=` epochs (C6). The S2 sleep (C5). Signal and row timeouts through the race key (section 4, item 8).

**API features that would break an established invariant.**

| Feature | Invariant | Fix |
|---|---|---|
| Automatic undo before K3 | I9 | order (C2) |
| "Latest run declares" | I9, T6 | completed run (C3) |
| `retain=` epoch | I13 | dropped (C6) |
| `ctx.undo()` with `compensated` | replay stability | `EffectUndone` subclass (C2) |
| Step as child, approvals inside | I15, I18 | K4 before steps |
| Rollout with body-level effects | I9 code change | plan guard, default-free identity (C9) |

## 6. S1 to S8 and the scores

Code is shown where a ruling changed it. All of it is designed here, not built.

**S1. Refund with approval.** The API review's version stands unchanged. `choose` is a settled step, the refund and the mail are in the body, and returning seals the case. Needs phases 1 to 3 and 5. Difficulty 1.

**S2. React to a chargeback.** Changed by C3 and C5.

```python
wf = Workflow("refund_cb")
WINDOW = timedelta(days=120)

@wf.run
async def ticket(ctx: Ctx, t: Ticket) -> str:
    ctx.keep_open(WINDOW)                    # completed runs stay reactive for 120 days, then the case seals
    if ctx.get(pay, t.order_id, fields=("open_chargeback",)).open_chargeback:
        ctx.act(send_mail, outcome_mail(t, "chargeback"))
        return "chargeback"                  # a completed run that omits the refund: its undo runs
    remedy = await ctx.step(choose, t)       # fixed once chosen
    if remedy.kind != "refund":
        ctx.act(send_mail, outcome_mail(t, "reply_only"))
        return "reply_only"
    try:
        await ctx.act(refund, Refund(t.order_id, remedy.amount_cents))
    except EffectUndone:                     # a chargeback was opened and cleared after the reversal
        ctx.act(send_mail, outcome_mail(t, "reversed"))
        return "reversed"
    ctx.act(send_mail, outcome_mail(t, "refunded", remedy))
    return "refunded"
```

- Flag true before the refund: the completed run omits `choose`. The step is unreached, its approval leaves the queue, its result and any answer are kept.
- Flag true while the body is suspended on the refund: the next run completes with `chargeback`, the refund is an orphan, and its compensation waits for the outcome first.
- Flag clears after a reversal: the body sees `EffectUndone` and says so. It may pass the error as `reissue=` to refund again. This fixes the misreport in T1.
- A policy change after `choose` returned changes nothing.
- Difficulty 2. The author must know that returning is what withdraws.

**S3. Wait for a data condition.** The API review's version stands. `ctx.until` is a read plus a deadline row, not a race on the row key. Difficulty 1.

**S4. Shared review, deduplicated refund.** The API review's version without `retain=`. The child takes `timeout=` and raises `ChildFailed`. The verdict is reused until the child seal expiry lands in phase 10. Difficulty 2 until then, 1 after.

**S5. Agent loop.** The API review's code stands. The reviews differ on mechanism only: a child case per turn (API review) or a sealed scope per turn in one cell (kernel review). Ruling: child cases first, scope seals in phase 9. Cost per message is linear in turns until then. Difficulty 2.

**S6. 200 pages.** The API review's code stands. A child case per page is too heavy to recommend, so `ctx.loop` should ship with checkpoint seals in phase 9, not before. Until then S6 stays as today. Difficulty 3 until phase 9, then 2. A score of 1 needs eager calls to measure well.

**S7. Saga.** The API review's code stands, because `EffectUndone` is an `EffectFailed`:

```python
    try:
        for name, act in BOOK.items():
            refs[name] = await ctx.act(act, Booking(t.trip_id))
    except EffectFailed:                    # also raised on replay for a booking this case has undone
        await ctx.undo()                    # finds nothing left on the last replay
        ctx.act(send_mail, failed_mail(t))
        return None
```

`check_stable` must cover this path. Difficulty 1.

**S8. Code change with 1,000 waiting.** The API review's flow stands, with two additions: the plan's "committed effects undone" line blocks `apply` unless forced, and a single endpoint redeploy also moves cases. Difficulty 1.

### Score table

Scale from `comparisons/COMPARISON.md`: 1 trivial, 5 needs infrastructure the framework lacks. Competitor S1 to S7 scores are from that file [code]. Restate and DBOS were import-checked only, not run [code: `COMPARISON.md` verification table]. Competitor S8 scores are the API reviewer's estimates [review].

| Scenario | Temporal | Restate | DBOS | mz-agents today | After phase 5 | After the roadmap |
|---|---|---|---|---|---|---|
| S1 refund with approval | 2 | 2 | 1 | 2 | 1 | **1** |
| S2 chargeback | 4 | 4 | 4 | 3 | 2 | **2** |
| S3 data wait | 3 | 3 | 3 | 2 | 1 | **1** |
| S4 shared work, dedup | 4 | 2 | 2 | 2 | 2 | **1** |
| S5 agent loop | 2 | 1 | 2 | 3 | 2 | **2** |
| S6 200 pages | 2 | 1 | 1 | 3 | 3 | **2** |
| S7 saga | 2 | 2 | 1 | 3 | 1 | **1** |
| S8 code change, 1,000 waiting | 4 | 4 | 3 | 2 | 2 | **1** |
| Sum | 23 | 19 | 17 | 20 | 14 | **11** |

"Today" scores difficulty, not safety. T1, T2, T6 and T7 mean today's S2 and S7 can also be wrong, which the scale does not capture.

## 7. Roadmap

One ordered plan. Phases 1 to 4 are correctness, 5 to 7 are the new surface, 8 to 10 are cost. A developer-experience track runs beside them from the start.

**Phase 1. Effect results, and pin the counterexamples.**
- Engine: `outbox.result`. `outcome:<id>` carries state and result. Record `Ok.result` in `effects.py`.
- SDK: `await ctx.act` returns the result. `ctx.confirmed` stays as an alias. `permanent=`. Fix the docstring.
- Also: move T1 to T7 into `tests/` as expected failures. Record a baseline: seconds per hop, S6 at 200 pages, bytes per waiting case.
- Improves: S3, S7, S1.
- Breaks: the outcome key's shape. Protocol 0 to 1.
- Verify: S3 and S7 pass without the replay tool. A lost `/act` response still returns the result after retry.

**Phase 2. Validated seals at case grain, fixed deadlines.**
- Engine: `seals` table. `sealing` view and a Sealer loop. `finished` means a seal row exists. Reads count until then. A sealed case stays in `cases` whatever its source says. Deadlines written as `timer:` rows at recording, and the invoker reads them from there.
- SDK: none visible.
- Improves: every scenario's safety (I2). S2's approval clock (T3). S3.
- Breaks: a case ends one cycle later. Deleting the row of a finished case no longer compensates, so add an explicit operator cancel.
- Verify: an engine test records a finishing run over a stale read and sees a re-run. T2 and T3 stop reproducing.

**Phase 3. Ownership, hold, `compensated`.**
- Engine: K3 for children, with `held` intents. Orphan only when no owner remains anywhere. `admissible` and the approval queue consult one hold rule. `compensated` state, `compensates` field, claim release. No `superseded` outcome while the holder is being compensated. Depth bound on `ancestors`.
- SDK: `EffectUndone`, `reissue=`. Revisit handlers name what they compensate.
- Improves: S2 (misreport, T1), S4 (shared effect), S7 groundwork.
- Breaks: a child survives a suspended parent, held. Revisit handlers change. A new outcome value.
- Verify: T1, T6, T7 stop reproducing. New tests for the shared effect and for I15.

**Phase 4. Gate hardening and liveness.**
- Engine and runtime: owner token and other-holder recheck. Per-key queueing. Attempt window from the outbox. Recovery sweep on a timer. Stateless discovery passes. No error result without an expiry. Engine timestamps from the logical clock.
- SDK: none.
- Improves: no scenario score. Closes I4 to I8 and I20.
- Breaks: nothing visible.
- Verify: T4 records a run. Two runtimes on one schema admit each effect once. A restart mid-backoff does not extend the window.

**Phase 5. The new surface, over child cases.**
- Engine: `failed:case:` key. `since` on the events arm.
- SDK: `@wf.run`, `@wf.step` as derived child workflows, return seals the case, `ctx.keep_open`, `ctx.get`, `ctx.until`, typed views, `undo=`, `ctx.undo()`, timeouts on child, step and tool, `ChildFailed`, `ctx.each` over children, `changes=` lint. Deprecate the `after=` chain, `ctx.finish`, `on_effect_failed`, `confirm_when`.
- Improves: S1 to 1, S2 to 2, S3 to 1, S5 to 2, S7 to 1.
- Breaks: every existing workflow needs a port. Keep the old surface for one release.
- Verify: rewrite `comparisons/mz_agents/` and re-score. `check_stable` on every example.

**Phase 6. Automatic undo.**
- Engine: orphan arm that derives a compensation cell for actions with `undo=`. The same on cancel. Seal voiding.
- SDK: derived `undo:` workflows. `revisit` leaves the getting-started docs.
- Improves: S2 loses its handler. S7 on cancel.
- Breaks: orphans with a declared undo are now reversed without a person.
- Verify: S2 after-refund chargeback with no handler code. A property test: no compensation while any owner or held intent exists.

**Phase 7. Safe rollout.**
- Engine and runtime: always read `version:`. `rollout plan` as a dry invocation. `apply` refuses when the plan undoes committed effects.
- SDK: identity omits defaulted args. `client.rollout(plan=True)`.
- Improves: S8 to 1.
- Breaks: effect IDs change once for args that carry defaults. Ship with a one-time migration.
- Verify: S8 in all four frameworks. A deploy that adds a defaulted arg re-runs 1,000 cases and changes no effect ID.

**Phase 8. Simplification.**
- Engine: delete predicted writes. Approvals become requests. One `blocked_commits` relation. Delete dead code.
- SDK: remove `Writes`.
- Improves: nothing scored. `rollback` becomes one non-recursive join.
- Breaks: the `Writes` API. Readers see the old value during CDC lag.
- Verify: the suite passes. Compare view count and hydration time with the phase 1 baseline.

**Phase 9. Cost.**
- Engine and runtime: `scope` column, `sealed:` arm, checkpoint seals. Steps and loop iterations become scopes in one cell. Events tail key. Tool and model calls answered inside the invoke loop. Read `due` and `eligible` directly after the runtime's own writes.
- SDK: `ctx.loop`. No surface change otherwise.
- Improves: S6 to 2, S5 cost per message constant.
- Breaks: nothing visible.
- Verify: S6 at 200 pages against the 149 s baseline. S5 intent rows per message flat across 50 messages.

**Phase 10. Retention and operations.**
- Sealed cases to cold tables, claim compaction, world keys only for live reads. Append-only audit export. Child seal expiry (`retain=`). `ctx.first`. OpenTelemetry. Runtime failover on the owner token.
- Improves: S4 to 1. Resident state proportional to live cases.
- Verify: resident bytes flat while finished cases grow.

**Developer track, in parallel from phase 1. SDK and runtime only.**
- `mz-agents dev`, `run_step`, `check_stable`, `why`, the client handle with `result(timeout)` and `describe`, a per-test time scale.
- Verify: a new user runs a case in five minutes with no SQL typed.

## 8. Bottom line

**Where mz-agents would be best after the roadmap.**

- Decisions that must stay consistent with data other teams write. S2 and S3 need no poller. Every competitor needs one [code: `COMPARISON.md`].
- Effects that must not repeat. Business-key identity, at most once for non-idempotent targets, dedup across cases, and compensation computed from ownership. No competitor has these [review].
- Changing code under waiting cases, with a preview. No replay system can dry-run new code against live cases [reasoned].
- The cost of a waiting case: rows and a temporal filter, no process.

**Where it would still lose, and to whom.**

- Footprint: DBOS (a library on Postgres) and Restate (one binary). Materialize plus CDC per source does not shrink.
- Request-path latency and chat: Restate. Every awaited answer is at least one pass through the dataflow.
- Long sequential loops: DBOS and Restate. S6 stays at 2.
- Maturity, ecosystem, languages, UI, scale-out: Temporal.
- History and time-skipping tests: Temporal and Golem. The engine deletes superseded runs, and time cannot be faked on stock Materialize.

**The claim.** "Best durable execution system" is not achievable while views decide on stock Materialize, because the latency floor and the standing cluster are consequences of that choice. The achievable claim is "the best system for decisions that track other systems' data and for effects that must not repeat". The second half is not true today: T1, T2, T6 and T7 show the engine reversing or misreporting committed work. Phases 2 to 4 are what make the claim honest. Phases 5 to 7 are what make it usable.

## 9. Decisions only the author can make

1. **Adopt "a completed run withdraws, a suspended run holds" as the single ownership rule.** Recommendation: yes. It is the rule `02_cases.sql:24-42` already states.
2. **Add `ctx.keep_open`, so one body can return and stay reactive.** Recommendation: yes. Without it the one-body API cannot express S2.
3. **Build `seals` first at case grain and ship steps on child cases before scope seals.** Recommendation: yes.
4. **Is a step seal permanent, or only while reached.** Recommendation: only while reached. The case seal is the one permanent owner.
5. **Automatic undo after ownership, explicit undo before.** Recommendation: yes, in that order.
6. **Does re-declaring a compensated effect fail or re-issue.** Recommendation: raise `EffectUndone`, re-issue only with `reissue=`.
7. **Delete the predicted-write machinery and keep `changes=` as lint metadata.** Recommendation: yes, in phase 8.
8. **Drop `retain=` on actions.** Recommendation: yes. Put the period in the business key.
9. **Should `rollout apply` refuse to undo committed effects by default.** Recommendation: yes, with a force flag.
10. **What does cancelling a sealed case mean.** Recommendation: nothing by row deletion. An explicit operator command unwinds it.
11. **One runtime enforced, or several.** Recommendation: the owner token in phase 4. It makes rolling deploys safe now and several runtimes possible later.
12. **Keep the old step chain for a release, or cut over.** Recommendation: one release of overlap, then remove.
13. **Is the paper a description or a plan.** Recommendation: mark validated finish, the other-holder recheck, the durable window, own writes and discovery convergence as planned, today.
14. **Positioning.** Recommendation: the narrow claim in section 8, with the conceded rows named in the README.
