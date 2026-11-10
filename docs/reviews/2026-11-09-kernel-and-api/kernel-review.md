# mz-agents kernel review

Scope: correctness of the core model and the smallest kernel it can be built from. Nothing in the repo was edited.

Evidence labels used throughout:

- **[code]** verified by reading the code, with file:line. Paths are relative to `src/mz_agents/runtime/` unless they start with another directory. SQL views are in `sql/views/`.
- **[test]** verified by a test run against the emulator. The scratch tests are in `/private/tmp/claude-501/-Users-sjwiesman-mz-agents/250b8728-8cfd-4879-9e6e-7e0260082384/scratchpad/kr/test_kernel_review.py` (T1 to T5) and `/private/tmp/claude-501/-Users-sjwiesman-mz-agents/250b8728-8cfd-4879-9e6e-7e0260082384/scratchpad/kr/test_kernel_review2.py` (T6, T7). They use `Simulation`, which creates and drops its own scratch database. All seven ran and showed the behavior described.
- **[reasoned]** argued from the code but not executed.

The pass-1 notes written before opening any prior analysis are in the appendix.

## 1. Verdict

The central idea is sound: a run is a recorded read set plus declarations, validity is a join, and waiting, reacting and memoizing are all the same read rule. The effect side has one strong property that holds as built: a business key is claimed at most once, so effect executions are bounded and the system quiesces when the outside world does. The model is not sound at its edges, and the edges are where money moves. "Not declared by the latest run" is treated as "no longer wanted", and that inference is wrong in at least four situations I reproduced: a parent that suspends before re-reaching `ctx.child`, a finished case whose source row retracts, a compensated effect that is declared again, and a re-decided amount that can be reversed but never replaced. The paper describes a safer system than the code: validated finish, `clear_to_run`, the durable idempotency window, `wants` and the own-writes freeze are not built. The missing primitive is a commit for internal work. Only a whole-case finish makes anything stop being re-derived, which is why S2, S5 and S6 are costly and why a code change can orphan committed effects. A kernel of six primitives and seven tables covers all seven scenarios, and it is smaller than the current design because predicted writes, approvals, budgets, pauses and three handler kinds become library code. The one addition it needs is a validated seal of a named scope, of which case finish is the special case. Materialize is a real operational cost, but most of the limits found (single admitter, seconds of latency per hop, unbounded resident state) are implementation choices and not consequences of the model.

## 2. Invariants

Each is stated as what an author may rely on.

### Reads

**I1. A recorded read is the exact value the step was sent, and validation compares it with the same effective value. Holds.**
The runtime fills values from the snapshot text it fetched (`invoker.py:189`), and `rollback` compares against `current` or the ancestor's tentative write, the same two sources `_fetch` uses (`invoker.py:86-94`, `03_current.sql:193-202`). [code]

**I2. No change to a read is lost. Broken at finish.**
`finished` is any case whose latest run has `finished = true` (`02_cases.sql:102-103`) and `live_intents` drops that case's reads at once (`02_cases.sql:107-113`). The run is recorded after the read transaction closes (`invoker.py:209`). Counterexample: a step reads `ship = true` at `read_at`, declares the shipment and calls `ctx.finish()`. `ship` flips before the run is recorded. The run lands, the case is finished, no read is compared, the effect stays valid and is admitted. [code] The paper's acceptance step (`finishes`, `finishing`, a fifth loop) does not exist: `tables.sql` has no such table and `runtime.py:81-92` starts four loops.

**I3. A step re-decides when something it read changes. Holds, with one unchecked condition on the author.**
The condition is that the step must be a fixed point under its own effects. The paper's freeze (`own_reads`, `frozen`) is not built. The code has `own_admitted`, which only stops the overlay from waking the declaring run (`03_current.sql:166-170, 201`). The re-run for the outcome still reads the post-state (`invoker.py:86`). The current mitigation is documentation (`sdk/ctx.py:695-701`). [code]

**I4. Discovery converges. Broken for cold chains longer than 24 rounds.**
One invocation tries 3 transactions of 8 rounds, keeps learned keys only in a local list, then raises (`invoker.py:111-112, 147-163, 180`). The work queue retries from an empty list. T4: a step reading a 30-link chain of rows recorded no run at all. [test] `wants` from the paper is not built.

**I5. A transient failure does not become permanent. Broken for calls.**
A tool that exhausts its retries, or a model backend error, is stored as the call's result with no expiry (`caller.py:59-63, 84-91`). `open_calls` reopens a call only when `expires_at` is set (`06_operations.sql:28-34`). A `fresh_for` tool that fails one refresh replaces its good answer with an error and is never polled again. The step fails and re-runs only if another read changes. [code]

### Effects

**I6. One effect ID is admitted at most once, and one (action, key) has one holder. Holds with conditions, both violated by the code as built.**
- Condition 1: the recheck must see other holders. It reads `admissible`, which ignores claims by design (`effects.py:84-87`, `05_gate.sql:75-100`). The queue is keyed by effect ID (`runtime.py:89`) and a task that waited for a slot runs on its stale row (`watch.py:153-156`). So E1 can execute and confirm, the decision can move to E2, and a stale E2 task then reserves, passes the recheck and executes on the same key. [code]
- Condition 2: exactly one runtime. Nothing enforces it. Two runtimes that reserve the same effect ID both pass the recheck and both call `/act`. A rolling deploy creates this overlap by default. [code, reasoned for the interleaving]

**I7. An idempotent effect is never sent outside the target's deduplication window. Broken across restarts and backoff.**
The window and attempt count are process-local (`effects.py:115-116, 137`), and recovery calls `execute` afresh (`effects.py:178-181`). [code]

**I8. An admitted effect reaches a final state. Holds only across a restart.**
`recover` runs once at start (`runtime.py:76`). A database error after `attempting` leaves the effect claimed, absent from `eligible`, and untouched until the next restart. `stuck_effects` shows it. [code]

**I9. A committed effect is compensated only when nothing wants it any longer. Broken, four ways.**
- *Suspended parent.* A child exists while the parent's newest done-or-pending run declares it (`02_cases.sql:59-70`). A pending re-run that has not yet reached `ctx.child` withdraws the child, and the child's committed effects go to its revisit handler. T6: the parent reads a flag, optionally awaits an approval, then awaits a child that ships and finishes. Flipping the flag made the parent pend on the approval. The finished child's shipment was recalled. After the approval the parent reported `ok` with the shipment recalled. [test] Effects inside one step are protected from this (the revisit arm waits for a done run, `02_cases.sql:38-42`). Children are not.
- *Finished case, source row retracts.* Retraction is cancellation whether or not the case finished, because a case with no source has no `latest_run`. T2: a case from a case relation shipped, finished with result `done`, then its row was deleted. The recall ran. [test] Workflows keyed on a relation like `support.open_tickets` (`examples/refunds/app.py:142`) hit this the moment a resolved ticket leaves the open set.
- *Shared effect.* The revisit arm asks only whether this step stopped declaring, not whether another case still declares (`02_cases.sql:38-42`). [code]
- *Code change.* Effect identity hashes the full args (`sdk/ctx.py:716`). A deploy that adds a defaulted field to an args model, or rewords a prompt whose answer feeds args, gives every committed effect a new ID on the next re-run. The old one is orphaned and compensated. The new one is `superseded`. [reasoned, same mechanism as T7]

**I10. A compensated effect is never counted as done again. Broken.**
The outbox has no compensated state. T1: ship confirmed, decision flipped, recall confirmed, decision flipped back. The step declared the same effect ID, read `outcome: confirmed` and returned `shipped: true`. One ship, one recall, and the recall is now itself an orphan with no handler. [test] `comparisons/mz_agents/NOTES.md` records the same thing for S2.

**I11. A re-decided write can be replaced. Broken.**
A claim is permanent unless the effect failed and was superseded (`03_current.sql:20-26`). T7: paid 300, the amount changed to 250, the 300 was reversed by the revisit handler, the 250 got `EffectSupersededError` and can never commit. [test] Re-decision after commit can only subtract.

**I12. An outcome a step branches on is final. Holds for outbox states, broken for `superseded`.**
`superseded` is derived from another effect's current claim (`03_current.sql:35-39`). If that claim is a reservation that is later released, the outcome key disappears. [reasoned]

**I13. Effect executions are bounded. Holds.**
Every execution needs a distinct (action, key, issue), and claims are never reused. Internal re-runs need a changed key, and every engine-written key changes finitely often (results once or on expiry, timers once, outbox outcomes once). So with a quiescent world and no `fresh_for`, the system settles. This is the model's strongest property and it holds as built. [reasoned]

### Children

**I14. A child's result answers the input the parent passed. Broken.**
A child is identified by (workflow, key). When inputs differ, `cases` keeps the smallest (`02_cases.sql:71-73`), and a finished child never re-runs. T5: the parent changed the input from 1 to 2 and still received the result for 1. [test]

**I15. A child commits nothing while its parent is re-deciding. Broken.**
`admissible` and `approvals` do not consult `waiting_on_ancestor`, and a failed parent is not in `rollback` (`05_gate.sql:78-100`, `06_operations.sql:38-52`, `03_current.sql:237-241`). [code]

**I16. Case ancestry terminates. Holds only for acyclic parent choices.**
`ancestors` is a recursive union with an increasing depth column and no limit (`02_cases.sql:77-89`). `cases` picks one parent per case by sort order (`02_cases.sql:71-73`). If user code makes B a child of C and C a child of B, and the sort picks C over the real root, the recursion never reaches a fixed point. One workflow bug would stall every case in the schema. [reasoned, not run because it would wedge the shared emulator]

### Approvals and timers

**I17. An answer binds to the material fields approved. Holds.** Fingerprint over material (`sdk/ctx.py:247-249`), recomputed by the runtime (`protocol/verify.py:59-62`). [code]

**I18. A request leaves the queue when its run is invalid or its upstream re-decides. Holds for steps, not for children of a re-deciding parent** (see I15). [code]

**I19. A deadline fixed on first reach does not move. Broken.**
Deadlines carry only from the immediately previous run (`invoker.py:119-131`). T3: a run that pended on a new model call before reaching the sleep had no timer read, and the next run got a later `fire_at`. [test]

**I20. A late answer never replaces a timeout. Holds with a clock condition.**
The race compares `since`, which is wall-clock `now()` at insert, with `fire_at`, which is logical `mz_now()` plus a duration (`03_current.sql:148-160`, `client.py:172`, `caller.py:99`). An answer inserted with `now() < fire_at` but committed at a logical time at or after `fire_at` flips an observed timeout to the answer. The window is the gap between the two clocks. [reasoned] `observe_until` and `expires_at` use the runtime host's clock (`effects.py:96`, `caller.py:84`), so "the runtime owns no clock" is not true as built. `effect_state` orders by `now()` (`02_cases.sql:6-11`), so a wall-clock step backwards can make `attempting` look newer than `confirmed`. [reasoned]

### Finishing and code changes

**I21. Finished work is not re-decided. Holds for finished cases, with the two exceptions in I9** (source retraction and a suspended parent).

**I22. Work that is done but not finished stays as it was. Does not hold, by design.**
Every read of an unfinished case is a live premise and identity is structural. This is the S2, S5 and S6 weakness, and it is also the code-change hazard in I9.

**I23. A code change reaches waiting cases. Holds only with two endpoints and a rollout.**
The `version:` key is read only when several endpoints serve the workflow (`invoker.py:136-141, 174`). With one endpoint redeployed in place, nothing re-runs. Declarations recorded by old code stay admissible, and a failed run stays failed after the bug is fixed until some read changes. [code]

### Crash recovery

**I24. A restart loses no recorded state and no deadline. Holds.** All state is rows and temporal filters. A crash before a run is recorded leaves the case due. A crash after a call returns re-asks it, which tools must tolerate. [code] The exceptions are I7 (window resets) and I4 (learned keys are lost).

## 3. The kernel

### Primitives

1. **Keys.** One relation `current(key, val)`. Absence is a value. Sources: world relations, client facts, results, outcomes, cell outputs, seals, the clock.
2. **Cells and runs.** A cell is (workflow, case, scope). It exists while a source names it: a relation row, a client fact, the static step graph, another cell's declaration, or an outbox condition. A run records reads with values and a set of declarations. The newest run is live and is valid while every read matches.
3. **Requests.** A content-keyed question that something outside the step answers into `results`: a model, a tool, a person. A timer is a request the clock answers. A race is a result that counts only before a deadline.
4. **Effects.** A content ID, a business key, and an outbox lifecycle: `admitted`, `released`, `attempting`, `confirmed` with the action's result, `failed`, `unknown`, `compensated`.
5. **Ownership.** Every declaration (effect, child cell, request) has owners: runs or seals. A committed effect with no owner is an orphan and gets a compensation cell.
6. **Seals.** An accepted commit of a named scope of a cell. Case finish is the seal of the whole case.

### Tables

| Table | Holds |
|---|---|
| `runs` | one row per run |
| `intents` | reads with values, declarations, each tagged with its scope |
| `requests` | today's `calls`, with persons as a kind |
| `results` | answers, never errors without an expiry |
| `outbox` | effect transitions, with `result`, `owner` and a per-effect `seq` |
| `seals` | (workflow, case, step, scope, seq, run, output) |
| `facts` | client writes: today's `started` and `events` |

Operator inputs (`pauses`, `conflict_resolutions`, `rollout`) and budgets are ordinary relations read by gate predicates. They are configuration, not kernel state.

### Rules

- **R1 Record.** A run is recorded after its read, with exact values. A late run lands invalid.
- **R2 Validate.** A run is valid while every read outside a sealed scope matches the current value. An invalid latest run makes its cell due.
- **R3 Own.** A cell owns what its latest done run declared, plus what any newer run declares. Only a done run withdraws. A pending, failed or invalid run holds what it omits. This one rule covers effects (today's revisit arm), children (T6) and requests.
- **R4 Hold.** A cell whose input comes from a producer that is not settled may run but may not commit: no admission, no request to a person, no seal. Producers are the upstream cell and the declaring parent. This replaces `step_blocked`, `waiting_on_ancestor` and `depends`.
- **R5 Gate.** An effect commits by reserve with an owner token, then a strictly later recheck: still wanted by a valid unheld run, settle elapsed, no gate predicate blocks it, no other holder and no other owner's reservation. Attempts are bounded by a window measured from the first durable `attempting` row. The outcome, with the result, is a key.
- **R6 Compensate.** An orphan gets one compensation cell per former owner. A compensation names what it compensates. When it confirms, the original becomes `compensated`: its claim is released and its outcome says so. Declaring it again needs a new issue.
- **R7 Seal.** A scope is sealed by a strictly later recheck that its run is still valid and unheld. After that the scope's reads are not validated, its declarations are owned by the seal, and its output is a key the next run reads instead of running the body. A scope that read only immutable keys seals at recording. A sealed case ignores retraction of its source. Cancellation applies only before the case seal.
- **R8 Time.** Every deadline is a sealed value, so it cannot move. Every timestamp a view compares comes from Materialize's logical clock.

### What everything else becomes

| SDK feature | Over the kernel |
|---|---|
| `ctx.model`, `ctx.tool`, `fresh_for` | requests, with expiry on the result |
| `ctx.approval` | a request of kind person. The queue is "requests wanted by valid unheld runs with no result" |
| `ctx.sleep`, timeouts | a deadline sealed on first reach, then a clock request or a race |
| steps with `after` | cells from the static graph that read `output:` |
| `ctx.child` | a declared cell, with the input hashed into its identity or checked for equality |
| `ctx.finish` | seal of the case |
| `ctx.once`, loop state, checkpoints | seals of named scopes. A checkpoint is a seal with a sequence number, newest wins |
| `revisit` | the compensation cell |
| `on_effect_failed` | step code: catch the failure and supersede |
| `confirm_when` | step code: read the receipt row after `ctx.confirmed` |
| `hold_while`, pauses, budgets, conflicts | gate predicates: one `blocked_commits(effect_id, reason)` relation |
| own-writes | decide inside a sealed scope, act outside it |
| rollout | a `version:` key the runtime reads for the run |

### Diff against the current design

**The current design has, and the kernel does not need:**

- Predicted writes: `Writes`, `admitted_writes`, `overlay`, `tentative`, `visible`, `prior`, `depends`, `own_admitted`, `unobserved`, the observe window, and the recursion in `rollback` (`03_current.sql:44-63, 164-235`). No scenario uses a predicted value. The key lock already stops a double refund during CDC lag.
- Approvals as their own machinery: `approval_responses`, `valid_responses`, `runs.approvals`, the approval wire type.
- `step_blocked` and `waiting_on_ancestor` as two rules.
- `on_effect_failed` and `confirm_when` as engine concepts (`failed:` and `confirm:` case arms, `proven`, the prove loop).
- `leases`, `claimable`, `before:` keys, the `orphans:` arm of `current_base`. All dead. [code: `tables.sql:130-131`, `04_agenda.sql:75-80`, `03_current.sql:109-111, 129-141`]
- Budgets, pauses and conflict resolution as fixed conjuncts of `admissible`.
- The planned `own_reads`, `frozen`, `finishes` and `wants` tables.

**The kernel needs, and the current design lacks:**

- Validated seals, at case and sub-case grain (I2, I19, I22).
- The effect's result in the outbox and in `outcome:` (S3, S7).
- A `compensated` state that releases the claim (I10, I11).
- An owner token on reservations and an other-holder recheck (I6).
- A durable attempt window (I7) and a periodic recovery sweep (I8).
- The "only a done run withdraws" rule for children, and "a sealed case is not cancelled" (I9).
- Child identity bound to input (I14).
- Durable or stateless discovery (I4), and no permanent error results (I5).
- A depth bound on recursion (I16).

### Can the kernel make "work stays as it was" cheap?

Yes, and the seal is the minimal addition. It is one table, one `scope` column on `intents`, one arm in ownership, one `sealed:` arm in `current`, one filter in validation, and one runtime loop that also replaces the planned Finisher. Cost per seal is one row and one recheck cycle, or zero cycles when the scope read only immutable keys. It is also the only thing that protects committed work from a code change, because a sealed body is skipped and not re-derived.

It does not make the work free. One run per awaited answer remains, so S6 still takes about two subscription cycles per page unless tool calls are answered inside the invoke loop.

### Scenario check

| | Over the kernel | Needs beyond today |
|---|---|---|
| S1 | reads, a model request, a person request raced with a sealed deadline, two effects, case seal | validated seal |
| S2 | S1 with the decision in a sealed scope, the chargeback read left live, the reversal as a compensation cell | scope seal, `compensated` so a cleared chargeback is seen correctly |
| S3 | effect with result, a row read, a sealed deadline, case seal | effect result |
| S4 | a child cell keyed by customer with several owners, effect deduplication by ID | global orphan test, input bound to identity |
| S5 | one cell, events as a fact key, one sealed scope per turn, or one checkpoint for the transcript | scope seal. No child case, no quadratic input |
| S6 | one request per page, a checkpoint seal carrying totals and cursor, one effect | checkpoint seal. Snapshot becomes constant size |
| S7 | sequential effects with results, compensation as step code or as compensation cells on a failed group | effect result. No seal needed |

All seven are expressible. S6 remains the weakest: linear runs, each with a fixed overhead.

## 4. Operational limits

### What requiring Materialize costs

- **A standing cluster sized for resident state.** Every indexed view and every join input is an in-memory arrangement. Inherent to deciding in maintained views.
- **Every declared column of every row is a key in `current`**, whether or not any case reads it (`03_current.sql:8-16, 162`, `schema.py:211-229`). A 100 million row orders table with three declared columns is 300 million string-keyed rows in an index. Incidental. Reads can carry (relation, row id) and join each source on its own key, so memory follows live reads.
- **Deploy drops and recreates every view** (`deploy.py:50-58`), and the runtime must restart. Any manifest change rehydrates all engine state, with the engine down meanwhile. Incidental: steps, handlers and budgets can be tables, leaving only new world columns as DDL.
- **Strict serializable reads wait for the views.** Every snapshot fetch and every recheck blocks until `current` and `admissible` have caught up with the latest write. Under a burst, throughput is set by the slowest recursive view. Inherent to the recheck's safety argument.
- **Write throughput.** One transaction per run and three or four per effect, each a durable table write. Inherent to insert-only state on Materialize tables. [reasoned, not measured]
- **CDC per source system**, with its own lag and operational surface. Inherent to the reactive feature, and it is the feature.

### Effect latency

A step learns its effect happened after: record, view update, subscription progress, reserve, recheck, attempt, outcome, view update, subscription progress, re-run. That is three hops through the dataflow plus the settle window. The comparison measured about 0.35 s per hop locally (0.7 s per page for two hops). The work queue adds a wait for the subscription frontier after every handler (`watch.py:171-172`).

- Inherent: the hops through the dataflow, because the views decide. The floor is view propagation time per hop.
- Incidental: waiting on subscription progress for work the runtime itself just caused. It could read `eligible` or `due` for the affected case directly after its own write. Settle is the author's choice and can be zero.

### The single admitter

Incidental. Strict serializability gives a total order, which is enough for a fencing protocol: reservations carry an owner token, and the recheck releases when any other owner has an unreleased reservation on the key. That is safe for any number of runtimes. Liveness needs jittered retry. What is serious today is not the limit but that nothing enforces it (I6).

A second invoker is harmless apart from duplicate run versions, which `latest` breaks arbitrarily (`02_cases.sql:92-99`). A second caller repeats calls.

### Storage growth

- Never deleted: `outbox`, `approval_responses`, `started` (except by cancel), the latest run and effect intents of every finished case, results of unfinished cases, and all rows of withdrawn child cases (`sql/maintenance.sql`, all eleven statements read). [code]
- All of it stays in maintained views: `cases`, `latest`, `effect_state`, `claims`, the `output:` arms. The ideas material estimates 12.8 GB a year resident at 10,000 cases a day. I did not measure it.
- A case that never finishes is validated and stored forever. Relation-driven cases must not be ended by deleting the row (I9), so today they have no safe end except `ctx.finish`.
- Inherent: a permanent claim per (action, key), for as long as "one holder per business key" is promised. It can be compacted to one row per key.
- Incidental: everything else. A sealed case can be moved to a cold table no view reads, leaving its seal and its claims.

## 5. Ranked changes

**1. Validated seals, generalizing finish.**
- Leverage: closes I2, I19 and I22. Makes S2, S5 and S6 cheap. Replaces the planned Finisher, `finishes`, the deadlines table and the own-writes freeze. Protects committed work from code changes.
- Cost: medium to large. One table, a scope column, three views, one loop, `ctx.once` and a checkpoint in the SDK, a protocol field.
- Breaks: the `finished` flag in the protocol. Paper sections 3.3 and 3.8. Adds one rule an author must learn: inside a sealed scope the world is as it was.
- Depends on: nothing. Decide it before building the own-writes freeze or the Finisher.

**2. Complete the effect lifecycle.**
- Contents: `outbox.result`. A `compensated` state written when a named compensation confirms, releasing the claim. The other-holder recheck. An owner token. Per-key queueing and dropping stale rows. The attempt window read from the outbox. A recovery sweep on a timer.
- Leverage: closes I6, I7, I8, I10, I11, I12 and the S3 and S7 workarounds.
- Cost: medium. Mostly `effects.py`, `05_gate.sql` and `03_current.sql:20-39`.
- Breaks: revisit handlers must say what they compensate. Steps see a new outcome value.
- Depends on: nothing. The window and recheck parts are already specified in the review-fixes plan.

**3. One ownership rule and one hold rule.**
- Contents: only a done run withdraws, applied to children. A sealed case is not cancelled by retraction. Revisit only when no owner remains anywhere. `admissible` and `approvals` consult the hold.
- Leverage: closes I9, I15, I18 and I21. These are the cases where the engine reverses money nobody asked it to reverse.
- Cost: small to medium, SQL only, plus keeping runs since the last done run in `stale_runs`.
- Breaks: a child now survives a parent that suspends upstream of it, held. Deleting a case row after finish no longer compensates.
- Depends on: change 1 for the cancellation half. Otherwise independent.

**4. Liveness and containment.**
- Contents: stateless discovery passes or `wants` (I4). Errors are not stored as permanent results (I5). A depth limit on `ancestors` and on any recursive view (I16). Child input bound to identity (I14). Engine timestamps from the logical clock (I20).
- Leverage: each removes a way for one case or one outage to wedge itself or the engine.
- Cost: small each.
- Breaks: little. Child keys change if input is hashed in.
- Depends on: nothing.

**5. Delete predicted writes.**
- Leverage: the largest simplification available. `rollback` becomes one non-recursive join. Removes the three-source effective value, `depends`, the observe window, two tables (one planned), and the whole own-writes plan.
- Cost: deletion, plus rewriting two engine tests (`tests/engine/test_gate.py:83, 104`).
- Breaks: the `Writes` API. Readers see the old value during CDC lag. The self-reversal hazard remains reachable through CDC, so authors need the sealed decision from change 1.
- Depends on: change 1.

**6. Retention.**
- Contents: move sealed cases to cold tables, compact claims, stop materializing unread world rows.
- Leverage: turns resident state from unbounded into proportional to live cases.
- Cost: medium. Breaks nothing visible. Depends on change 1, because the seal row is the tombstone.

**7. Latency.**
- Contents: read the affected case's `due` and `eligible` directly after the runtime's own writes. Answer tool calls inside the invoke loop.
- Leverage: about halves the per-hop cost and takes S6 from two hops per page to one.
- Cost: small to medium. Breaks nothing. Independent.

## 6. Agreement and disagreement with the prior analysis

### Confirmed

- **Review-fixes, all five sections.** Each is true of the code today: stale finish (`02_cases.sql:102-113`), recheck ignores other holders (`effects.py:86`, `watch.py:153-156`), window resets (`effects.py:115, 181`), revisit ignores other owners (`02_cases.sql:38-42`), children commit under a re-deciding parent (`05_gate.sql:78-100`). Its E1 then E2 path for the gate is simpler than the one I first found and needs no concurrency.
- **Simplification B1** (one blocking rule), **B3** (one arbiter relation), **B6** (approvals are calls), **C1 and C2** (dead code), **C3** (delete `on_effect_failed`). All match the kernel above.
- **History and state, suggestions 1, 2 and 4.** I reached the seal independently in pass 1, and I agree it is the main missing construct. Recording action results is unambiguous. Deadlines from every run is confirmed by T3, which the comparison had only read from code.
- **The comparison's diagnosis** that S5 to S7 are weak for one reason.

### Disagreements

- **"No replay constraints" and "S8 already won"** (`comparisons/COMPARISON.md`, the ideas README). There is a constraint: new code must re-derive byte-identical requests and effect args for work already done. It is unchecked, and its failure mode is quieter and worse than a nondeterminism error. It compensates (I9) and then cannot replace (T7). Before seals, a rule change across 1,000 waiting cases is only safe for cases that have committed nothing.
- **Finish as a `$finish` effect** (B2, reviewer F's form). An effect brings claims, budgets, pauses, orphans and revisit input, and each needs an exclusion for internal actions. A seal needs no reservation, because the recorded run is the reservation. A `seals` table with the same recheck is smaller and also serves sub-case scopes, which have no business key.
- **Keep the overlay, drop only pre-admission visibility** (A1, with A3 "not recommended"). I recommend A3. No scenario or example reads a predicted value, and the document's own reason to keep `Writes` is the freeze, which seals replace.
- **The own-writes freeze** (option C). It pins a field for the life of the case against every writer, by inference from an action declaration. That hides real later changes and adds a third value source. An explicit sealed decision does the same job where the author can see it.
- **A derived `confirmed` that can retract** (C4). Steps branch on outcomes, so outcomes must be final. `superseded` already violates this (I12). Keep the latch.
- **Freezes derived from `r.at <= a.first_at`** (C5). It orders rows by wall-clock `now()` across transactions. The engine should not add another dependence on that (I20). It is moot if predicted writes go.
- **One process-wide admission lock** (B4). Correct for one runtime, but it does nothing about a second one, which is the realistic failure. The owner token does both jobs.
- **Automatic undo of orphaned effects** (ideas, suggestion 2). Sound only after change 3. Today orphans are created by accident in at least four ways. Making compensation automatic would turn each into an unattended reversal.
- **Identity expiry by epoch keys** (ideas, suggestion 4). A time-derived component in an effect ID re-creates the flapping problem at every epoch boundary. Claim release on `compensated`, plus the period in the business key where the business has one, is simpler.
- **Scans as an engine feature** (ideas, suggestion 3). Not kernel. A checkpoint seal plus calls answered in the invoke loop reaches the same shape as a library.
- **Consistent passes versus `wants`** (A2). I side with A2. It removes a table, the held transaction and two failure types. Either is urgent, because today's behavior is a livelock (T4), not a slow path.

### What the prior analysis missed

- A parent that suspends before re-reaching `ctx.child` cancels the child and compensates its work (T6). The review-fixes hold covers rolled-back and failed parents, not a valid pending one that omits the child.
- A finished case is compensated when its case-relation row is deleted (T2).
- A compensated business key can never be written again (T7). The flip-back bug was known. The dead end was not.
- Child results do not track input (T5). `PhaseInputChanged` was proposed for phases, not for the existing children.
- Errors are permanent results, and a failed `fresh_for` refresh stops polling (I5).
- `ancestors` can diverge on a parent cycle and take the engine with it (I16).
- Nothing fences a second runtime (I6).
- Wall-clock and logical time are mixed in the race rule, the overlay, freshness and outbox ordering (I20).
- `superseded` is not a final outcome (I12).
- An effect stranded by a database error waits for a restart (I8).
- With one endpoint, a redeploy re-runs nothing, including failed runs (I23).
- Deploy rebuilds every view (section 4).

## 7. Decisions for the author

1. **Is a seal an explicit boundary the author writes, or inferred?** Recommendation: explicit and named, with live as the default outside it. Inferred pins fail silently.
2. **Does a seal get its own table, or ride the outbox as an internal effect?** Recommendation: its own table, sharing only the recheck code.
3. **Do predicted writes stay?** Recommendation: remove them, after seals exist.
4. **What does a re-decided write do: compensate only, or compensate then allow a replacement?** Recommendation: add `compensated`, release the claim, and require a new issue to write again. This changes what a revisit handler must declare.
5. **What does deleting a case row mean after the case finished?** Recommendation: nothing. Cancellation is only for unsealed cases. Add an explicit cancel for the rare finished case that must be unwound.
6. **What should a parent's omission of a child mean while the parent is pending?** Recommendation: hold the child. Only a done run withdraws.
7. **Is a child identified by key alone?** Recommendation: keep the shared key, and fail the parent when its input differs from the case's, so the mismatch is loud.
8. **One runtime, enforced, or several?** Recommendation: add the owner token now. It makes one runtime safe during rolling deploys and leaves several possible later.
9. **Do failed calls ever become durable results?** Recommendation: no. Retry with backoff in the runtime and surface a stuck call to an operator. If an error value must reach the step, give it an expiry.
10. **Does a single-endpoint redeploy re-run waiting and failed cases?** Recommendation: always read the `version:` key, so one rule covers both deployment shapes. Do this after seals, since it triggers the re-derivation that seals make safe.
11. **Is the paper a description or a plan?** It currently states five guarantees the code does not provide (validated finish, the other-holder recheck, the durable window, own writes, discovery convergence). Recommendation: mark each as planned until built.

## Appendix: pass-1 notes, written before reading the prior analysis

### Kernel, first statement

- State is one key/value relation `current`. Absence is a value.
- A cell is a keyed unit of re-execution (workflow, case, step). It exists while some source names it.
- A run records a read set with values and a declaration set. The latest run of a cell is live. It is valid while every recorded read equals the current value. An invalid run makes its cell due.
- A request is a keyed question (model, tool, person, clock). Its answer is a key.
- An effect is a keyed external write. It commits through reserve, recheck, attempt, outcome. The outcome is a key.
- A committed effect no live run declares is an orphan and gets a compensation cell.
- A seal ends validation for a scope. Today only whole-case finish exists.
- A cell that consumed a value from a producer that is re-deciding is held.

### Invariants the system must hold

1. Recorded reads are exact and validation compares like with like.
2. No lost invalidation, including at finish.
3. An effect ID is executed at most once per idempotency window. One (action, key) has one holder.
4. A committed effect is compensated only when no live run wants it, and a compensated effect is never counted as done again.
5. Deadlines fixed on first reach do not move.
6. A child's result answers the input the parent passed.
7. Finished work is never re-decided or compensated by later data or code changes.
8. Recovery repeats nothing outside the idempotency contract.
9. Every case that can make progress does (discovery converges, transient errors retry).

### First problem list

- P1 Finish is not validated. `finished` drops the run's reads the moment it is recorded (`02_cases.sql:102-113`). The paper's acceptance step and `finishes` table are not built.
- P2 A compensated effect is resurrected when the step declares it again. Verified by test run.
- P3 A finished case whose case-relation row retracts is treated as cancelled and compensated. Verified by test run.
- P4 The admission recheck reads `admissible`, which ignores claims (`effects.py:84-87`). The paper's `clear_to_run` and per-key serialization are not built. Nothing fences a second runtime.
- P5 The idempotency window and attempt count live in process memory (`effects.py:115-137`). Recovery restarts both.
- P6 A deadline is carried only from the previous run (`invoker.py:119-131`). A run that does not reach the timer forgets it. Verified by test run.
- P7 Discovery is not durable. A cold chain of more than 24 data-dependent reads never records a run. Verified by test run.
- P8 A child is keyed by (workflow, key) only. A changed input gets the old result. Verified by test run.
- P9 Errors are memoized as results with no expiry (`caller.py:84-91`). One exhausted retry is permanent.
- P10 The own-writes freeze of paper section 3.8 is not built. The code has a narrower exemption (`own_admitted`).
- P11 Effect identity hashes full args, so a code change that alters args of committed work orphans it.
- P12 Action results are discarded. S3 and S7 recover them by replaying the action.
- P13 `since` and `at` use wall-clock `now()`, deadlines use `mz_now()`.
- P14 `ancestors` has no depth bound. A parent cycle diverges.
- P15 Outbox, latest runs and effect intents of finished cases are never deleted and stay in maintained views.

T6 (suspended parent cancels a child) and T7 (a compensated key cannot be rewritten) were found and run after pass 2 began. They do not appear in the prior material.
