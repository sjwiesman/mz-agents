# Safety and correctness review of `docs/papers/mz-agents.md`

Scope: sections 3, 5 and 6 of the paper, checked against the engine SQL (`src/mz_agents/runtime/sql/views/`), the runtime (`src/mz_agents/runtime/`), the SDK and the tests. Read only. Nothing was run against the emulator. `uv run pytest -q tests/sdk tests/protocol` passes (326 tests), which says nothing about the findings below because none of those tests touch the views.

Evidence labels: **[code]** means I read the code path and cite it. **[reasoned]** means the trace follows from the code but I did not execute it. Every counterexample below is [reasoned]. Each one should be pinned as a test before the text or code is changed.

Paths are relative to the repo root. `views/` is `src/mz_agents/runtime/sql/views/`, `runtime/` is `src/mz_agents/runtime/`.

The clock text (3.9, K8) is being edited by another agent. Finding 9 is about the stamp-then-write order, which the `now()` to `mz_now()` change does not affect.

## Summary

| # | Severity | Claim | Problem |
|---|---|---|---|
| 1 | invalid | No lost invalidation, seals are final | A run that was in flight when a seal landed is recorded after it, unvalidated, and replaces what the seal fixed |
| 2 | invalid | Ownership: nothing undone or committed for an invalid latest run | A done run that is rolled back still withdraws, and sealed-step effects still commit |
| 3 | invalid | K4: an unsettled cell gets no undo | `orphaned` never consults `unsettled` |
| 4 | invalid | Two versions of one key commit neither | A version leaves `versions` whenever its declarer is momentarily invalid or held, and the other commits |
| 5 | invalid | Compensation is ordered, maintenance changes no outcome | Maintenance deletes the run that relates two orphans, and the order is lost |
| 6 | invalid | A failed effect holds its claim until `reissue=` | Nothing releases the claim, so the reissue is superseded |
| 7 | overclaimed | Several runtimes keep effects and seals correct | Recovery and the sweep adopt a live runtime's effects |
| 8 | overclaimed | Point of no return, one-statement residue, at least one attempt | Retries and recovery re-send with no recheck, and the window is several statements |
| 9 | overclaimed | A late answer never replaces a timeout | `since` is stamped before the write commits |
| 10 | overclaimed | Assumption 1 is enough | The runtime never sets the isolation level, and four more Materialize behaviors are assumed silently |
| 11 | unclear | Per-attempt table | Three cells differ from `execute` |
| 12 | unclear | No case stays half-sealed | A failed Sealer handler leaves a reservation until restart |
| 13 | minor | Deadlines are monotone | Enforced by the SDK only |
| 14 | minor | A compensated effect raises when awaited | Declared again without `await`, it silently never runs |
| 15 | minor | K7 wording for scopes, recovery repeats nothing, scope seals from two runtimes | Text is looser than the code |

## Findings

### 1. A run recorded after a seal is never validated against it (invalid)

**Paper text.**

- 3.3: "A late record is harmless. [...] If an input changed in between, the recorded run is born rolled back and the case is due again. [...] The one place this argument does not reach is a seal, because a seal is what stops validation. Seals therefore take their own recheck."
- 3.5: "A `sealed` row is final: no later row of any runtime reopens the case." and "Reads stop counting, nothing re-runs."
- 6.2: "No lost invalidation. [...] Any input change committed after `read_at` makes the recorded run invalid the moment it is recorded."
- 6.2: "Seals are validated."

**What is wrong.** The recheck protects the seal from a stale *sealing* run. Nothing protects the sealed state from a *different* run that was already in flight when the seal was written. The argument in 3.3 has a second hole, on the other side of the seal, and the paper does not mention it. It does not need the residue window of 6.3. It needs one input to change and change back while an invocation is in flight.

**Case seal trace [reasoned].**

1. Run 7 of a case is `done`, `finished`, valid. It declared refund E, which is confirmed.
2. T1: key x changes. Run 7 is rolled back, the case is in `due`, and the Invoker starts an invocation with `read_at` after T1.
3. T2: x changes back. Run 7 matches `current` again, so it is in `sealable` (`views/04_agenda.sql:13-19`) and leaves `due`. The invocation is still running.
4. The Sealer reserves, rechecks (run 7 is still the latest run, valid, settled) and writes `sealed`. Every claim in "Seals are validated" holds at this point.
5. The invocation ends and `_record` writes run 8 (`runtime/invoker.py:407-479`). It is `done` and omits E, because it read the value x had between T1 and T2.
6. `latest` is the newest run by version (`views/02_cases.sql:316-323`). It does not look at the seal's `run_id`. So `owning_runs` is run 8 alone, `declarations` is what run 8 declared, and E has no declaration: it is `orphaned` (`views/02_cases.sql:286-294`) and an `undo:` case reverses it.
7. Reads of a finished case are not live (`views/02_cases.sql:341-342`), so run 8 is never rolled back, and the case is never due again (`views/04_agenda.sql:85`).

End state: `case_results` reports run 7's output, the refund is reversed on the word of a run that read a value which was already gone when the case sealed, and nothing can correct it. If run 8 is `pending` instead, run 7 becomes a held owner for good and any effect of run 7 that is not yet admitted never commits.

The Invoker runs a row from its watcher without rechecking `due` unless the case was locked or continued (`runtime/invoker.py:156-167`), so a stale `due` row reaches the same state without the flap. A recheck in the read transaction would not close it either, because the record is a later write.

**Scope seal trace [reasoned].**

1. Run n ended step S, having read x = 1 inside it, with output o1.
2. T1: x becomes 2. Run n is rolled back. An invocation starts and executes S afresh with x = 2, because `sealed:S` is absent at its `read_at`.
3. T2: x becomes 1 again. `sealable` lists S for run n, because that arm only checks the reads made in the scope (`views/04_agenda.sql:21-38`). The Sealer rechecks and seals S with o1.
4. The invocation records run n+1. Its reads inside S, including the absent read of `sealed:S` (the SDK records that read in the scope itself, `sdk/ctx.py:513-514`), are dropped from `live_intents` because S is now sealed (`views/02_cases.sql:344-347`).
5. Run n+1 is valid as long as its reads outside S match. Its output and effects were computed from o2, which is not the sealed output. They pass the gate.

If run n+1 is instead `pending` inside S, on a key that is not a first-time model or tool call, the key it waits on is not live either, so `rollback`, `open_calls` and `approvals` ignore it and the case hangs until an unrelated read changes.

**Fix.**

- Code, case grain: for a finished case, make `latest`, `owning_runs` and `live_intents` use `finished.run_id` and ignore every run recorded after it.
- Code, scope grain: add an arm to `rollback`: the latest run made a read in a sealed scope, or recorded a `scope` intent for it, and is not the run the seal names and did not read `sealed:<scope>` as present. That re-runs the case once, and the re-run reads the seal.
- Text: in 3.3, say that a seal has two sides. The recheck covers the run that seals. The views must also discard or roll back a run recorded after the seal that did not read it. Add both traces to `tests/sim/test_counterexamples.py`.

### 2. An invalid done run still withdraws, and sealed-step effects still commit for an invalid run (invalid)

**Paper text.** 6.2: "Ownership. No effect is undone, and no effect, approval or seal is committed, on behalf of a case whose latest run is pending, failed or invalid, or whose producer is not settled." Also 3.3: "A late record is harmless."

The earlier ruling says the same: "A run that suspends, fails or is invalid holds what it omits" (`docs/reviews/2026-11-09-kernel-and-api/reconciled.md:80`).

**What is wrong.** `owning_runs` and `declarations` (`views/02_cases.sql:72-80`, `189-205`) split by run *status* only. Neither reads `rollback`. A newest run that is `done` and rolled back is the sole owner, is not `held`, and withdraws what it omits at the instant it is recorded.

**Undo trace [reasoned].**

1. Run 7 is done under `keep_open` and declared refund E, confirmed. `payments.reverse` is declared as in the paper's own listing (4.1), with no `settle`, so its window is 0 (`sdk/declarations.py:343`).
2. The chargeback flag turns true and, 100 ms later, false again (a CDC flap, or a correction upstream).
3. An invocation reads the flag as true, returns `reply_only`, and is recorded after the flag cleared. Run 8 is done, omits E, and is born rolled back.
4. From that instant until run 9 is recorded, E is in `orphaned` and the `undo:payments.refund` case exists and is due. It is a root case, so it is settled. Its run declares the reversal with `ready_at = read_at + 0`.
5. Two cells now race, each one hop from done: the original case to run 9 (which declares E again and removes the undo case), and the undo case to its run plus an admission. If the undo is admitted first, the refund is reversed. 6.3 then applies ("an undo already admitted runs to its end"), and run 9 gets `EffectUndoneError`.

The settle window of the *undo action* is the only thing between a born-invalid run and a real reversal, and its default is zero. 6.3 lists "stopping an undo in flight" but not that an invalid run can start one.

**Commit trace [reasoned].** Effects of a reached sealed scope enter `live_intents` as `fixed` (`views/02_cases.sql:349-353`) and `valid_intents` keeps `fixed` rows whatever `rollback` says (`views/03_current.sql:241-244`). `reached.held` is the owning run's `held` flag, which is false for a newest run that did not fail, rolled back or not. So an effect declared in sealed step `pay` whose settle window ends while the latest run is rolled back (the flag flipped and the re-run has not landed, or `/invoke` is failing and recording nothing) is admissible and commits. The re-run then returns before the step and withdraws it.

**Fix.**

- Code: in `owning_runs`, treat a newest run that is in `rollback` as not completed: keep the runs since the newest done run that is not rolled back, and mark all but a valid newest run `held`. That needs `rollback` before `owning_runs`, or a second ownership view layered after `03_current.sql`, since `rollback` reads `live_intents`.
- Or text: weaken 6.2 to "pending or failed", state that a completed run withdraws from the moment it is recorded even if it is recorded invalid, state that sealed-step effects commit on a settle window alone, and tell authors to give every undo action a settle window longer than one hop.

### 3. An unsettled child's withdrawals are undone (invalid)

**Paper text.** 3.6, K4: "A held declaration, and any cell whose producer is not settled, may run but may not commit: no admission, no request to a person, no seal, and no undo." 3.6: "The gate, the approval queue and `sealable` each exclude unsettled cases."

**What is wrong.** Three of the four are implemented. "No undo" is not. `orphaned` and the `undo:` arm (`views/02_cases.sql:253-266`, `286-294`) do not read `unsettled`, and cannot as written, because `unsettled` is defined two layers later. The `undo:` case is a root, so it is settled and its effect passes the gate.

**Trace [reasoned].**

1. Parent P declares child C. C's run 1 is done and declared E, confirmed.
2. A key that both P and C read changes. P's run is rolled back, so C is unsettled (`views/03_current.sql:258-262`).
3. C runs, as an unsettled case may. Its run 2 is done and omits E.
4. E has no declaration of any live case. It is an orphan, its undo case runs, and the reversal is admitted while P is still re-deciding.
5. P's re-run declares C with the same input. C wants E again and gets `EffectUndoneError`.

`tests/sim/test_lifecycle.py:327` pins the admission half of K4 only.

**Fix.** Code: carry a `settled` flag through the recursion in `cases`, or define the `undo:` and `revisit:` arms to wait while the case that last declared the orphan is unsettled or its latest run is rolled back. Text until then: drop "and no undo" from K4 for cells whose producer is unsettled.

### 4. A conflict resolves itself when one declarer is momentarily invalid (invalid)

**Paper text.** 6.2: "No last-writer-wins on an external key. Two versions of one key commit neither until an operator chooses, unless the action declared `on_conflict=\"first\"`." 3.7: "Under the default `on_conflict=\"hold\"` neither commits until an operator chooses one."

**What is wrong.** A version exists only while a *valid latest* run declares it: `versions` reads `valid_intents` (`views/05_gate.sql:8-21`), and a conflict is two `candidates` of one key (`05_gate.sql:105-107`). A declarer whose latest run is rolled back, or is pending again before the `ctx.act`, contributes no version. The other version is then alone, and `admissible` has no memory that a conflict existed.

**Trace [reasoned].**

1. Ticket X declares refund A ($40) and ticket Y declares refund B ($50) for one order. Both are past their settle windows. `conflicts` lists the key.
2. An unrelated field Y read changes. Y's run is rolled back.
3. At that timestamp `versions` holds A alone. A is in `eligible`. The runtime reserves A and rechecks a few milliseconds later. Y's re-run needs a full hop, so the recheck passes and A is paid.
4. Y's re-run declares B, which is now `superseded`.

Which refund is paid was decided by which ticket happened to re-run first. That is not last-writer-wins, but it is not "neither commits" either. With the default `settle=0` the same happens with no invalidation at all: the first version recorded is admitted before the second exists. The paper's claim holds only when both versions are unclaimed candidates at the same timestamp and stay so until an operator acts.

**Fix.**

- Code: compute the conflict over what is *owned*, not what is currently valid. A key is in conflict while `owned` holds two effect IDs for it that are not compensated, whatever the state of the runs that declare them. `conflict_resolutions` then clears it, as today.
- Text: state the rule that is implemented. The key is a lock. The first version to pass the gate takes it, later versions are superseded, and `on_conflict="hold"` covers only versions that are candidates together.

### 5. Maintenance can destroy the undo order (invalid)

**Paper text.** 6.2: "Compensation is exact and ordered. [...] An orphan with a declared undo is undone once, after the related orphans confirmed later than it." 5.8: "maintenance is a set of statements, each derived from a view, that may run at any moment without changing any outcome."

**What is wrong.** "Related" is computed through `effect_declarers`, which joins `intents` to `runs` (`views/02_cases.sql:208-212`, used at `259-266`). The rows that relate two orphans are the intents of the last run that declared them. That run is stale as soon as a newer done run exists, and `stale_runs` (`views/06_operations.sql:95-125`) keeps it only when it sealed a scope or when its workflow has a revisit handler and the action has *no* undo. For an action with an undo there is no guard.

**Trace [reasoned].**

1. A saga body books a flight, then a hotel, in the body (not in steps). Run n declared both.
2. Run n+1 is done and omits both. Both are orphans. The `undo:` case for the hotel exists. The one for the flight waits.
3. A maintenance pass runs before the hotel's undo confirms (undo settle window plus the call, against a pass every 5 minutes). Run n is in `stale_runs`. `maintenance.sql:14-15` deletes its intents and its row.
4. `effect_declarers` now has no row for either effect. The `NOT EXISTS` that orders them is vacuously true, so the flight's undo case appears and both undos are in flight together.

The same deletion makes the archiving guard "no orphan it declared awaits an undo" (`maintenance.sql:115-123`) vacuous.

**Fix.** Code: add to `stale_runs` the guard the revisit arm already has, for any action: keep a run that declared an effect that is `admitted`, `attempting` or `confirmed` and is an orphan. Or record the declaring case on the outbox row at admission, so the relation does not depend on intents. Text: 5.8 should say which views maintenance must not starve, and name this one.

### 6. `reissue=` after a failure cannot take the key (invalid)

**Paper text.** 3.7: "A `failed` effect keeps its claim, so nothing retries it under a fresh key by accident, until a run declares it again with `reissue=`, which increments its issue and gives it a new idempotency key." 6.2 repeats it.

**What is wrong.** The first half is implemented. The second is not. `claims` is every (action, key) whose `effect_state` is not `released` or `compensated` (`views/03_current.sql:33-36`), so a `failed` or `unknown` effect holds its key with no exit. A reissue has a new effect ID and the *same* (action, key) (`sdk/ctx.py:1725-1733`). It is in `admissible` and never in `eligible` (`views/05_gate.sql:137-140`), and even if reserved, the recheck would see the failed effect in `key_holders` (`views/02_cases.sql:27-31`). `effect_status` reports it `superseded` (`views/03_current.sql:58-66`), so the body gets `EffectSupersededError`.

No view mentions `issue`. The only tests of `reissue=` reissue a *compensated* effect, whose claim was released (`tests/sim/test_counterexamples.py:108`, `tests/sim/test_undo.py:103`).

**Fix.** Code: release the claim of a `failed` effect while a valid run declares the same (action, key, args) at a higher issue. For example, exclude from `claims` a failed effect whose key has a candidate with a greater `issue`. Decide separately whether `unknown` may ever be reissued. Text until then: say that a failed effect holds its key until an operator acts, and that `reissue=` works after an undo only.

### 7. Several runtimes do not keep effects correct (overclaimed)

**Paper text.** 6.1 (2): "Several runtimes running at once against one schema keep effects and seals correct, because every reservation carries an owner token and the recheck refuses a key another effect or runtime holds, so each effect is admitted once and each case sealed once." 6.3: "Running several for availability is unsafe for cost, not for effects."

The same paragraph says recovery "assumes the runtimes before it have stopped". The two statements contradict each other, and the code follows the second.

**What is wrong.** The owner token argument covers two runtimes that both go through reserve and recheck. It does not cover the two paths that adopt another owner's rows:

- **Start.** `Effects.recover` adopts every `admitted` and `attempting` effect whoever wrote it (`runtime/effects.py:263-272`). For `admitted` it writes `released` *in the other owner's name* and reserves again (`effects.py:305-308`).
- **Sweep.** Every 60 s each runtime adopts whatever is in `stuck_effects` and not in its own `_live` set (`effects.py:274-298`). `_live` is per process.

**Trace, start [reasoned].** Runtime A has passed the recheck for a `NotIdempotent` email and has read the attempt history (`effects.py:219-220`, empty). Runtime B starts. B releases A's reservation as A, reserves as B, rechecks (A's head is now `released`, so no other holder), writes `attempting` and sends. A writes `attempting` and sends. Two emails.

**Trace, sweep [reasoned].** A's effect is between attempts in a backoff longer than five minutes (`backoff_ms * 2^(attempt-1)`, `effects.py:260-261`), so its newest row is an `attempting` row five minutes old. B's sweep adopts it. For an `Idempotent` action B sends concurrently under the same key, which the target absorbs. For a `NotIdempotent` one B writes `unknown` while A is still working, and if B's stamp is later than A's `confirmed`, `effect_state` ends `unknown` for an effect that succeeded.

Scope seals have a smaller version of the same gap. 3.5 says "two runtimes that seal one scope write the same output and input". That holds only if both rechecks saw the same run. If the scope re-ran with a different output between two runtimes' rechecks, both write `sealed`, and `seal_state` takes the later stamp (`views/02_cases.sql:40-44`), so a "fixed" result changes. Timer seals have it too: two runtimes that run a case for the first time record two deadlines.

**Fix.** Text: replace the sentence in 6.1 (2) with what holds. Two runtimes that both reserve and recheck admit an effect once. A runtime that starts, or sweeps, while another is alive may attempt an effect the other is attempting, so a `NotIdempotent` action can be sent twice. Change 6.3 to say several runtimes are unsafe for cost *and* for non-idempotent effects. Code, if the claim is to stay: adopt only rows whose owner is known dead (a heartbeat or lease row per owner), and never write a row in another owner's name.

### 8. Retries and recovery re-send without a recheck (overclaimed)

**Paper text.**

- 3.7: "The point of no return is between the recheck and the `/act` request."
- 6.3: "an admission does not react to [a change] between its recheck and the `/act` request. Each window holds one statement and no decision."
- 6.2: "at least one attempt per admitted effect" and "Once admitted and past the recheck, the effect reaches a final state: the runtime attempts it".

**What is wrong.**

- **The window is not one statement.** After the recheck, `execute` reads the attempt history, reads the logical time, inserts `attempting`, and only then sends (`runtime/effects.py:219-239`). For a case seal the window is `retained_for`, a time read and the insert (`runtime/sealer.py:136-139`).
- **Only the first attempt is rechecked.** After a `retryable` outcome the loop sleeps and sends again with no look at `admissible` (`effects.py:224-261`). A retryable error means the write did not happen, so the effect is not past any point of no return, yet it will be sent for as long as the retry policy runs, after its owner withdrew or held it.
- **Recovery is not rechecked either.** An `attempting` effect of an `Idempotent` action is re-sent on restart for as long as `ttl` is open (`effects.py:309-312`). With `ttl` of 24 hours, a runtime that was down for six hours sends a refund that its case withdrew six hours ago. That is correct if the first attempt may have landed, and the paper should say that this is the reason, and that the consequence is an orphan and an undo.
- **"At least one attempt" is false as stated.** A crash after the recheck and before the first `attempting` row leaves `admitted`. Recovery releases it and rechecks (`effects.py:305-308`). If the effect is no longer admissible it ends `released` with zero attempts. That is the right behavior, and the sentence is wrong.

**Fix.** Text: "The point of no return is the first `/act` request. Later attempts of the same effect are not rechecked: they are sent while the retry policy and the idempotency window allow, even if the effect was withdrawn meanwhile." Replace "one statement" with "a few statements and no decision". Replace "at least one attempt per admitted effect" with "an effect with an `attempting` row reaches a final state". Code, optional: recheck `admissible` before a retry that follows a `retryable` outcome when no earlier attempt was uncertain, and release if it fails.

### 9. A late answer can replace a timeout (overclaimed)

**Paper text.** 3.4: "The body reads only the race key, so a late answer never replaces a timeout." 6.2: "A late answer never replaces a timeout." 3.9: rows are "stamped with `mz_now()` read in the writing transaction or just before it".

**What is wrong.** It is never the writing transaction. Every writer reads the time in one statement and inserts in the next (`runtime/caller.py:191-202`, `client.py:290-293`, `runtime/effects.py:56-74`, `runtime/sealer.py:60-72`). So every `at` is earlier than the timestamp at which its row becomes visible. The race arm compares that stamp with the deadline: the answer wins when `since < fire_at` (`views/03_current.sql:217-225`).

**Trace [reasoned].**

1. The deadline is 1000. The reviewer's client reads the time, 998, and sends the insert.
2. At 1000 the temporal filter fires. No answer is visible, so the race key is `{"timed_out": true}`.
3. A run with `read_at` 1001 reads the timeout and takes the timeout branch. Any invocation of the case in this interval will do, for whatever reason it was due.
4. The insert commits at 1003 with `at = 998`. Now `since < fire_at`, the race key becomes the answer, the run is rolled back and the body takes the other branch.

The window is one client round trip. It is small, and it is not zero, and the claim is absolute. `tests/engine/test_engine.py:281` answers well after the deadline, so it does not reach this.

**Fix.** Either seal the outcome of a race the first time a run records it, as `ctx.first` does, so the first observation is the fact. Or weaken the text: "an answer stamped before the deadline wins, including one that becomes visible up to one write latency after it". In 3.9 delete "in the writing transaction or" and state the consequence: a stamp is a lower bound on visibility.

### 10. Assumption 1 is not enforced, and four more are unstated (overclaimed)

**Paper text.** 6.1 (1): "Materialize provides strict serializability for the runtime's reads and writes, consistent views as of a logical timestamp, and exact `SUBSCRIBE` progress." 5.4: "every runtime read is strictly serializable with respect to every write. Both rechecks rely on exactly this".

**What is wrong.**

- **The isolation level is a session setting and the runtime never sets it.** `Database.connect` sets `search_path` and nothing else (`runtime/db.py:41-48`). No file under `src/` mentions `transaction_isolation`. A role or system default of `serializable`, which Materialize documents as the faster choice, silently voids both rechecks and `logical_now`: a recheck may read a timestamp before the competing reservation. Fix in code: `SET transaction_isolation = 'strict serializable'` on every connection, the client's included, and fail at start if it does not take.
- **One timestamp per read transaction.** "All read at `read_at`" (3.2) needs every statement of the Invoker's transaction to read at the timestamp of its first statement, and `mz_now()` in that statement to be that timestamp (`runtime/db.py:24`, `runtime/invoker.py:240-241`). That is Materialize's timedomain rule. State it.
- **Write timestamps are strictly after earlier reads.** Views pick the newest row by a stamp read before the write (`outbox_heads`, `seal_state`, `latest_results`). For one writer's consecutive rows to carry increasing stamps, a write must commit strictly after any time already read, and a later read must be at or after that commit. State it. Across writers the stamp order is not the commit order, which the tie-breaks in `views/02_cases.sql:7-21` only partly cover.
- **Reads wait for sources.** Under strict serializability a read of a view over CDC sources waits until every source has reached the chosen timestamp. Assumption 6 says "lag is tolerated". For safety that is true. For liveness, one stalled source blocks every recheck, every seal and every snapshot, for every workflow, since `current`, `admissible` and `sealable` all sit above `world`.
- **Read-then-write statements.** Every maintenance `DELETE` reads a view and then writes. "May run at any moment" (5.8) needs that read and write to be atomic against the runtime's concurrent inserts. The paper should state what Materialize gives here. Finding 5 is a case that fails even if it is atomic.
- **`SUBSCRIBE`** is needed for liveness only. No safety argument uses it, because every action taken on a subscription row is rechecked or validated after the fact. The paper could say so, and finding 1 is the one place where acting on a stale `due` row is not harmless.

### 11. The per-attempt table differs from `execute` (unclear)

**Paper text.** The table in 6.2, and 3.7: "Every later attempt [...] is sent only while the action's `ttl`, measured from that row, is open".

**What is wrong [code: `runtime/effects.py:224-233`].**

- Once any attempt was uncertain, the final state is `unknown` whatever the last outcome was. An `Idempotent` effect whose first attempt timed out and whose second returned `permanent` ends `unknown`, not `failed`. That is the safe choice. The table says `failed`.
- The `unknown` row says retries continue "while `ttl` [...] is open". They also stop at `max_attempts`.
- The `ttl` check runs only when an attempt was uncertain. A series of plain `retryable` outcomes is not bounded by the window, so "every later attempt" is too strong.
- Assumption 5 says the target deduplicates. For "`confirmed`, with the result" after a lost response, the target must also return the *original* result to the duplicate. State it.

**Fix.** Text: add a row "any outcome after an uncertain attempt", and the result-replay clause to assumption 5.

### 12. A reservation left by a failed handler waits for a restart (unclear)

**Paper text.** 5.7: "A `reserved` case seal is rechecked and sealed or released, so no case stays half-sealed." 6.2: "Recovery loses nothing".

**What is wrong.** True at start. Between starts there is no sweep for seals. If the database fails between the `reserved` insert and `_settle` (`runtime/sealer.py:121-122`), the handler raises, and the work queue will not retry it, because the reservation removed the row from `sealing` (`views/04_agenda.sql:50-52`). The case can neither seal nor, if its run is later rolled back and a new finishing run appears, seal with the new run. Effects have `stuck_effects` and the sweep. Seals have nothing.

**Fix.** Code: a `stuck_seals` view (reserved for some minutes) read by the same sweep. Text until then: list it in 6.3.

### 13. Monotone deadlines are an SDK property (minor)

**Paper text.** 6.2: "Deadlines are monotone." 3.2: "The runtime owns time."

**What is wrong.** The runtime passes the sealed timers to the endpoint and accepts whatever `fire_at` comes back, writing a new timer seal when it differs (`runtime/invoker.py:459-470`). `verify_invoke` checks no `fire_at` (`protocol/verify.py`). It cannot, because `sleep_until` may move its deadline. So the guarantee is that a conforming SDK does not move a duration deadline.

**Fix.** Text: say so. Or mark each timed read as `duration` or `absolute` in the protocol and have the runtime reject a moved `duration` deadline.

### 14. A compensated effect declared without `await` is silently dropped (minor)

**Paper text.** 3.8: "A compensated effect, awaited again, raises `EffectUndoneError`." 3.2: "the declarations of a completed run are the complete statement of what the case needs."

**What is wrong.** A compensated effect ID is never a version again (`views/05_gate.sql:20`). A body that declares it fire-and-forget gets no error and no effect. The run is `done` and "declares" something the engine will never do.

**Fix.** Text: say it. Or have the SDK fail a run that declares, unawaited, an effect whose `outcome:` it can see is `compensated`.

### 15. Smaller wording points (minor)

- **K7** says a scope is sealed by a recheck "that its run is still valid". For a step, iteration or choice the recheck is only that the reads made *in the scope* are current (`views/04_agenda.sql:30-38`). The run as a whole may be rolled back. 6.2 states it correctly. Make K7 match.
- **6.2, "Recorded reads are exact"** says validation compares "against the same view". A `row:` key no live run reads yet is fetched from `world_rows`, and an `events_since:` key is sliced in Python (`runtime/invoker.py:80-94`). The comparison in `rollback` is `jsonb` equality, not text, so "byte-identical" (3.2) is stronger than what is needed or checked.
- **6.2, "Recovery loses nothing and repeats nothing"**: a model or tool call in flight at the crash is made again. 5.7 says so. The guarantee should carry the exception.
- **6.2, "Reactivity"** is circular with finding 1 as written: "outside a sealed scope" is exactly the set that the scope trace shrinks after the fact.
- **3.8** says orphans "one case declared are undone newest confirmed first". An orphan behind a compensation that ended `failed` or `unknown` waits forever (`views/02_cases.sql:259-266`). That is the right saga behavior and it should be stated next to `stuck_compensations`.

## Claims checked and believed sound

- **Two runtimes that both reserve and recheck admit one key at most once** (3.7, K5). The later reservation to commit sees the earlier one in `key_holders`. Both may release. Valid under strict serializability [code: `runtime/effects.py:171-203`, `views/02_cases.sql:27-31`].
- **The recheck sees every invalidation committed before it** (5.4), for invalidations Materialize has ingested. `admissible` ignores claims, so the recheck is not blocked by its own reservation [code: `views/05_gate.sql:127-132`].
- **An effect ID passes the gate once.** `confirmed`, `failed` and `unknown` keep the claim, and a compensated ID is never a version again.
- **Deduplication across cases** (6.2). The effect ID has no case in it, and an effect another case still declares is not an orphan [code: `views/02_cases.sql:291-293`].
- **The idempotency window does not restart** (3.7). It is measured from the first `attempting` row in the outbox, on the logical clock, and the attempt count is the number of such rows [code: `runtime/effects.py:219-228`]. The engine's window closes before the target's, which is the safe direction.
- **A crash at each Effects boundary** ends in the state the table gives: after `admitted`, release and recheck. After `attempting`, retry under the same key or `unknown`. After the response and before `confirmed`, the same. The undo's `confirmed` and the target's `compensated` are one transaction [code: `effects.py:78-101`, `300-315`].
- **A crash at each Invoker boundary.** Nothing is recorded before `_record`, and the run, its intents, timer seals, requests and logs are one transaction [code: `runtime/invoker.py:408-479`].
- **A stale finishing run cannot seal its case** (3.5), single runtime, when no other run is in flight. The reservation, the strictly later read of `sealable` and the `sealed`-is-final ordering in `seal_state` do what the paper says.
- **A suspended or failed run holds what it omits** (K3), including across restarts [code: `views/02_cases.sql:72-80`, test: `tests/sim/test_undo.py:425`].
- **A held or unsettled declaration is not admitted and asks no person** (K4, the admission and approval halves) [code: `views/05_gate.sql:83-90`, `views/06_operations.sql:80-81`].
- **Waiting is reading** (3.3). An absent read is a recorded `NULL`, and `IS DISTINCT FROM` turns its arrival into a rollback.
- **A timer needs no process** (5.3). The `after:` arm is a temporal filter over the recorded `fire_at`.
- **`ctx.undo()` undoes newest confirmed first, one at a time** [code: `sdk/ctx.py:406-417`, `views/03_current.sql:200-208`].
- **An undo not yet admitted is withdrawn when a case owns its target again** (3.8). The undo case exists only while the target is in `orphaned`.
- **A compensating effect that fails leaves the original confirmed with its claim** [test: `tests/sim/test_counterexamples.py:340`].
- **No engine SQL reads a wall clock** (K8), as `tests/runtime/test_logical_time.py` checks. The remaining gap is the stamp order in finding 9, not the clock.
