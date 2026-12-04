# The effects gate, model-checked

`Gate.tla` is a TLA+ model of the effects gate: `handle`, `_admit`, `_recheck`, `execute`, `recover`, `sweep`, `_adopt` and `_recover_one` in `src/mz_workflows/runtime/effects.py`, over the views `outbox_heads`, `effect_state`, `key_holders`, `claims`, `admissible`, `eligible` and `stuck_effects`. TLC checks it. Each `Gate_*.cfg` is one variant of the code with one set of properties.

The scope is the POC's: **exactly one runtime process at a time**, which may crash and restart. Three configs with two runtimes at once are kept as documented out-of-scope results.

Line numbers are those of the working tree on 2026-11-11 (HEAD `99c7af6` plus uncommitted changes). `rt/` is `src/mz_workflows/runtime/`, `views/` is `rt/sql/views/`. Another change to the engine SQL was in progress, so check a number against the function name next to it.

## Files

| File | What |
|---|---|
| `Gate.tla` | The model. Every action carries the `path:line` it mirrors. |
| `Gate_*.cfg` | 30 configs, listed under Results. |
| `check.sh` | Runs TLC on the named configs, or on all, and prints one line each. |
| `base/` | The model as first written, with the one rename that makes it parse (`Head` clashed with `Sequences!Head`), its four configs, and `gate_check.py`, the Python search that mirrors it. |

## Running

One config:

```
cd formal/tla/gate
/opt/homebrew/opt/openjdk/bin/java -XX:+UseParallelGC -cp ../../.tools/tla2tools.jar tlc2.TLC -deadlock -workers auto -config Gate_solo.cfg -metadir states/solo Gate.tla
```

Replace `solo` in both places with any name from the tables below. `-deadlock` turns deadlock checking off. It is needed because the bounds make every behavior end. Without it TLC reports the end as a deadlock.

All of them, or some:

```
cd formal/tla/gate
./check.sh
./check.sh solo solo_recover solo_fixed
```

`check.sh` runs exactly the command above per config and writes TLC's output to `states/<name>.log`. The whole set takes about ten minutes on a 16-core laptop. `solo_fixed_deep` is most of that.

The model as first written:

```
cd formal/tla/gate/base
/opt/homebrew/opt/openjdk/bin/java -XX:+UseParallelGC -cp ../../../.tools/tla2tools.jar tlc2.TLC -deadlock -workers auto -config Gate_solo.cfg -metadir states/solo Gate.tla
python3 gate_check.py
```

## Results

A violated run stops at the first violation. With several workers the state count at that point, and the trace, differ a little from run to run. The counts of runs that hold are exact.

### The model as first written (`base/`)

| Config | TLC | States | `gate_check.py` |
|---|---|---|---|
| `solo` | holds | 8,740 | holds, 8,740 |
| `multi` | holds | 212,884 | holds, 212,884 |
| `nofix` | `ActOnce` violated | stops early | violated |
| `adopt` | `ActOnce` violated | stops early | violated |

TLC and the Python search agree, state for state where the run is exhaustive. This model is too forgiving, as the next section shows, so its `solo` result says less than it seems to.

### One runtime, code as written

"Core" is `TypeOK`, `WriteAhead`, `NonIdemAppliedOnce`, `OneWritePerKey`, `KeyExclusive`, `OutcomeTruth` and `FinalIsStable`. The properties are defined under Properties.

| Config | Variant | Property | Result | States | Depth |
|---|---|---|---|---|---|
| `solo` | crash, restart, `recover` and `sweep` | core | **`FinalIsStable` violated** | about 9,000 | 21 |
| `solo_recover` | crash, restart, `recover` only | core | holds | 64,316 | 51 |
| `sweep_final` | as `solo` | `FinalIsStable` | **violated** | about 10,000 | 20 |
| `sweep_stale` | as `solo` | `OneWritePerKey` | **violated** | about 124,000 | 27 |
| `retry` | no crash | `NoStaleRetry` | **violated** | about 900 | 20 |
| `resume` | one crash | `NoStaleResume` | **violated** | about 7,900 | 25 |
| `unknown` | one crash | `UnknownIsHonest` | **violated** | about 1,800 | 20 |
| `reissue_dead` | two crashes, e2 a reissue of e1 | `ReissueNeverReserved` | holds, which is the bug | 5,007 | 41 |
| `reissue` | no crash, e2 a reissue of e1 | `ReissueRuns` (liveness) | **violated** | 403 | |
| `attempt` | one crash | `AdmittedIsAttempted` (liveness, the paper's claim) | **violated** | 13,559 | |
| `settles` | one crash | `Settles`, `AttemptedEnds` (liveness) | holds | 35,581 | 45 |
| `idem_sent` | one crash, `max_attempts` 1 | `IdemFinalWasSent` | **violated** | about 2,500 | 20 |
| `nonidem_sent` | one crash | `NonIdemFinalWasSent` | **violated**, and cannot be fixed | about 4,300 | 25 |
| `window` | no crash | `IdemAppliedOnce` | **violated** | about 900 | 22 |

### One runtime, with fixes

| Config | Fixes on | Property | Result | States | Depth |
|---|---|---|---|---|---|
| `sweep_gap` | `reread` only | `OneWritePerKey` | **violated**: `reread` alone is not enough | about 522,000 | 40 |
| `solo_sweepfix` | `reread`, `no_gap` | core | holds | 1,915,770 | 88 |
| `retry_naive` | `retry_recheck` only | `UnknownIsHonest` | **violated**: `retry_recheck` alone is not enough | about 2,100 | 30 |
| `retry_fix` | `retry_recheck`, `count_epoch` | core, `NoStaleRetry` | holds | 113,952 | 63 |
| `resume_fix` | `retry_recheck`, `count_epoch`, `record_clean` | core, `NoStaleRetry`, `NoStaleResume`, `UnknownIsHonest` | holds | 129,025 | 63 |
| `reissue_fix` | `reissue` | core, `ReissueRuns` (liveness) | holds | 10,852 | 44 |
| `reissue_fix_reach` | `reissue` | `ReissueNeverReserved` | violated, which is the wanted result: a reissue is reserved | about 400 | 25 |
| `idem_sent_fix` | `resume`, `max_attempts` 1 | core, `IdemFinalWasSent` | holds | 28,221 | 50 |
| `window_fix` | `ttl_slack` | core, `IdemAppliedOnce` | holds | 58,939 | 51 |
| `solo_fixed` | all eight, with `sweep` | core, `IdemAppliedOnce`, `NoStaleRetry`, `NoStaleResume`, `UnknownIsHonest`, `IdemFinalWasSent` | holds | 416,225 | 77 |
| `solo_fixed_deep` | all eight, with `sweep`, two crashes | the same | holds | 1,795,429 | 85 |
| `solo_fixed_reissue` | all eight, with `sweep`, e2 a reissue of e1 | core, `NoStaleRetry`, `NoStaleResume`, `UnknownIsHonest` | holds | 59,749 | 64 |
| `solo_fixed_live` | all eight, with `sweep`, one change of `admissible` | `Settles`, `AttemptedEnds` (liveness) | holds | 151,926 | 62 |

### Two runtimes at once (out of scope)

| Config | Variant | Property | Result | States | Depth |
|---|---|---|---|---|---|
| `multi` | handler path only, no `recover` or `sweep` | `TypeOK`, `WriteAhead`, `NonIdemAppliedOnce`, `OneWritePerKey`, `KeyExclusive` | holds, up to 8 outbox rows | 829,595 | 40 |
| `nofix` | as `multi`, the recheck does not read `key_holders` | `NonIdemAppliedOnce` | **violated** | about 27,000 | 23 |
| `adopt` | with `recover` and `sweep` | `NonIdemAppliedOnce` | **violated** | about 368,000 | 24 |

These agree with `base/` and with `gate_check.py`. `multi` holding says less than it did: the model writes a row's stamp and the row in one step, and with two live writers the code does not (`rt/effects.py:56-58`).

## What the first model got wrong

Task 2 was to check every action against the code. These are the places where `base/Gate.tla` was more forgiving than `effects.py`, and what `Gate.tla` does now.

| First model | Code | Now |
|---|---|---|
| A runtime has one task. Adoption runs only while the handler is idle. | `sweep` is a task of its own (`rt/runtime.py:141`) and runs beside the handler. Only `_live` separates them. | Two tasks per runtime, a `live` set, and `_live` checks as steps of their own (`rt/effects.py:155-157`, `288-290`). This is what exposes findings 1 and 2. |
| Adoption reads one effect's state and acts on it in the next step. | `_adopt` reads all rows once (`284-285`) and visits them in turn (`286`). Each visit may run a whole `execute`. `_live` is checked at the visit, the state is from the read. | `SweepRead`, then `AdoptNext` per row, with the row's state and owner as read. |
| A restarted runtime may admit before it adopts. | `recover` returns before any loop starts (`rt/runtime.py:99`, `139-141`). | `Start` reads the rows, `Pick` waits for `rec` to clear. |
| A restarted runtime reuses its owner token. | The token is a fresh UUID per process (`rt/runtime.py:78`). | A runtime name starts once. A crash uses one up. |
| `execute` is one attempt that ends `confirmed` or `failed`. | A loop with `retryable`, `permanent`, `unknown`, `max_attempts`, the window, and an attempt count read from the outbox (`219-261`). | `ReadAttempts`, `Decide`, `WriteAttempting`, `Act`, `Respond`, `WriteFinal`. |
| `ActOnce`: a NotIdempotent effect is sent at most once. | False by design: a `retryable` outcome is retried for either class (`226`). | `NonIdemAppliedOnce`: its write happens at most once. `applied` is a history variable driven by the outcome. |
| The outcome is unrelated to whether the body ran. | Assumption 5: bodies classify honestly. | `Act` ties `ok`, `retryable`, `permanent` and `unknown` to `applied`. `OutcomeTruth` checks the outbox against it. |
| The recheck is one step. | Two statements, `admissible` then `key_holders` (`195`, `197`), then the release as a third (`175`). | Three steps. |
| `adm` is any set of effects. | `admissible` holds at most one effect per key (`views/05_gate.sql:105-107`). | `adm` is one effect or none. |
| An adopted `attempting` effect of an Idempotent action is simply sent. | It goes through `execute`, which counts earlier attempts and checks the window (`219-228`). | The adopting task enters `ReadAttempts`. |
| A task never fails on its own. | Any statement can raise, and an endpoint refusal raises `EndpointError` (`rt/endpoints.py:66-67`). The effect stays `admitted` or `attempting` until a sweep. | `Fail`, bounded by `MaxFails`. |
| TLC reported the end of every behavior as a deadlock. | | Run with `-deadlock`. |

The first model was less forgiving than the code in one place, which is harmless: it let `adm` hold two effects of a key.

## Properties

Safety, as invariants:

| Name | Meaning |
|---|---|
| `WriteAhead` | A request is sent only for an effect that has an `attempting` row. |
| `NonIdemAppliedOnce` | **At most once, NotIdempotent.** The write of a NotIdempotent effect happens at most once, whatever crashes. |
| `IdemAppliedOnce` | **At most once, Idempotent.** The write of an Idempotent effect happens at most once, given a target that deduplicates inside the window. |
| `OneWritePerKey` | Of the effects on one key, at most one was written. |
| `KeyExclusive` | At most one effect of a key is `attempting`, `confirmed` or `unknown`. |
| `OutcomeTruth` | A `confirmed` effect was written. A `failed` effect was not. |
| `FinalIsStable` | Once an effect is `confirmed`, `failed` or `unknown`, no later row changes its state. |
| `NoStaleRetry` | No request is sent for an effect when, at the decision to send it, the task knew its body had not run and the effect was not admissible. |
| `NoStaleResume` | The same, for knowledge a dead process had: every earlier attempt was answered `retryable`, and the answer was acted on. |
| `UnknownIsHonest` | An effect is `unknown` only if some attempt of it had an outcome the runtime did not see as clean. |
| `IdemFinalWasSent` | **At least once, Idempotent.** An Idempotent effect is in a final state only if a request for it was sent, or its window closed first. |
| `NonIdemFinalWasSent` | The same for NotIdempotent. It cannot hold. It is there to show that. |
| `ReissueNeverReserved` | No outbox row is ever written for a reissued effect. True of the code as written. |

Liveness, under weak fairness of every task's next step and of a restart. Crashes, task failures and the environment are not fair. They stop at their bounds.

| Name | Meaning |
|---|---|
| `AdmittedIsAttempted` | The paper's 6.2: an effect that passed its recheck is attempted. |
| `Settles` | No effect stays `admitted` or `attempting` forever. |
| `AttemptedEnds` | An effect with an `attempting` row reaches a final state, or is released because it is known not to have run. |
| `ReissueRuns` | A reissue that stays admissible is attempted. |

There is no at-least-once property for NotIdempotent effects, because none can hold: after a crash mid-attempt the runtime must choose between sending twice and not sending. The code chooses `unknown`. What holds for them is `NonIdemAppliedOnce`, `OutcomeTruth` and `Settles`.

## Findings

Ranked by what they cost a single runtime. Findings 1 and 2 are new. They need rare timing and they break the gate's main promise. Findings 3 to 5 need no unusual timing at all.

### 1. `reissue=` after a failed effect can never run

Configs `reissue_dead`, `reissue`. Safety review finding 6.

**Trace** (`reissue`, 17 states):

1. The handler admits e1 and sends it. The body answers `permanent`, and `execute` writes `failed` (`rt/effects.py:231`).
2. A run catches `EffectFailedError` and declares the effect again with `reissue=`, which is a new effect ID e2 on the same (action, key) (`sdk/ctx.py:1726-1733`). e2 is in `admissible` (`views/05_gate.sql:127-132`).
3. `claims` holds the key for every effect whose state is not `released` or `compensated` (`views/03_current.sql:33-36`), so for e1. `eligible` leaves e2 out (`views/05_gate.sql:137-140`). The handler is never offered it. The behavior stutters here forever.

`reissue_dead` says the same as an invariant over every behavior, with crashes: no row is ever written for e2.

**Fix `reissue`.** A failed effect gives up its key while a reissue of the key is admissible. Two views change, and both must:

- `claims`, `views/03_current.sql:33-36`: leave out a `failed` effect when a valid run declares an effect of the same (action, key) with a higher issue.
- `key_holders`, `views/02_cases.sql:27-31`: the same. With `claims` alone the reissue is offered and reserved, and its recheck then finds e1 in `key_holders` and releases it, without end. I ran that variant by hand: the search was 934 steps deep and still growing when I stopped it.

`effect_status` (`views/03_current.sql:58-66`) reads `claims`, so `superseded` follows. No view reads `issue` today, so the intent row must carry it or the reissue must be recognizable some other way. Whether `unknown` may ever be reissued is a separate decision. The model keeps its claim.

`reissue_fix` passes: `ReissueRuns` holds, and so does the core, which is the point. Releasing a failed effect's key is safe because `OutcomeTruth` holds: a `failed` effect was never written.

### 2. A retry is sent with no recheck

Config `retry`. Safety review finding 8, second bullet.

**Property.** `NoStaleRetry`: no request is sent for an effect when, at the decision to send it, the task knew its body had not run and the effect was not admissible.

**Trace** (20 states):

1. The handler reserves e2 and passes the recheck (`rt/effects.py:171-174`).
2. It writes `attempting` and sends (`235`, `239`). The body answers `retryable` (`255`): nothing was written at the target.
3. e2 leaves `admissible`: its run was rolled back, or a hold or pause landed.
4. Back at the top of the loop, `execute` decides from `last`, the attempt count and nothing else (`225-229`). It writes `attempting` and sends e2 again (`235`, `239`).

The second request is the first write of an effect the engine has already withdrawn. Nothing was past a point of no return. The window is the whole backoff, `backoff_ms * 2^(attempt-1)` (`261`).

The other half of the question, "another holder took the key", cannot happen with one runtime: `KeyExclusive` and `OneWritePerKey` hold in `solo_recover`, `retry_fix` and `solo_fixed`. An effect that is `attempting` keeps its claim through every retry.

**Fix `retry_recheck` with `count_epoch`.** In `execute`, before a retry that follows only `retryable` outcomes (`rt/effects.py:226-229`, when `retry and not uncertain`): read `admissible` for the effect, and when it is gone write `released` and return. Two details, both found by TLC:

- `count_epoch`: `_ATTEMPTS_SQL` (`rt/effects.py:117`) must count the `attempting` rows written since the effect's last `released` row. Without it (`retry_naive`), the released effect is declared and admitted again, `execute` finds the old `attempting` row, takes it for a crashed attempt (`222-223`), and a NotIdempotent effect ends `unknown` with the error "runtime restarted mid-attempt" and no request sent.
- The release must cover every owner whose head for the effect is not `released`. After a restart the dead owner's head is still there, and `effect_state` falls back to it (`views/02_cases.sql:17-21`) once the live owner's head is `released`. This only matters together with `record_clean` below.

`retry_fix` passes. The residue after the fix is the one the paper already names: a change between the read of `admissible` and the request.

### 3. With the default `max_attempts`, recovery never sends an Idempotent effect again

Config `idem_sent`. Related to safety review findings 8 and 11.

**Property.** `IdemFinalWasSent`: an Idempotent effect is in a final state only if a request for it was sent, or its window closed first.

**Trace** (20 states, `max_attempts` 1, which is the default at `protocol/models.py:142`):

1. The handler admits e2 and writes `attempting` (`rt/effects.py:235`).
2. The process crashes before the request leaves (`239`).
3. The new process runs `recover`, finds e2 `attempting` and Idempotent, and calls `execute` (`310-312`).
4. `execute` counts one attempt (`219-221`). `attempt < max_attempts` is false (`226`), so it writes `unknown` (`231`). No request for e2 was ever sent.

The crash can as well come after the request. Either way the paper's table (6.2, "retried with the same key while `ttl` is open") describes only actions that set `max_attempts` to 2 or more. With a larger `max_attempts` each crash between `235` and the response still uses one attempt up.

**Fix `resume`.** In `execute`, an effect that is resumed (`attempt > 0` on entry, `rt/effects.py:221-223`) and Idempotent gets one attempt inside its window whatever the count: at `226`, `retry = last != "permanent" and (attempt < max_attempts or resumed)`, with `resumed` cleared at `234`. The window check at `228` still applies. `idem_sent_fix` passes.

The rule fix, if the code stays: in the 6.2 table, "retried while attempts remain and `ttl` is open", and a sentence that a crash mid-attempt uses an attempt up.

### 4. A sweep acts on a row that went stale, and overwrites a final state (new)

Configs `solo`, `sweep_final`, `sweep_stale`. This is why the main config fails.

**Trace** (`sweep_final`, 20 states, no crash, no failure):

1. The handler reserves e1, passes the recheck and is about to read its attempts (`rt/effects.py:219`). e1 is in `_live`.
2. The sweep reads `stuck_effects` and gets the row (e1, `admitted`, this owner) (`278-280`, `284-285`).
3. The handler writes `attempting`, sends, gets `ok`, writes `confirmed` (`235-252`) and drops e1 from `_live` (`161`).
4. The sweep reaches the row. e1 is not in `_live` (`288`), so it calls `_recover_one` with the state it read, `admitted`, and writes `released` (`306`).

`outbox_heads` takes the newest row per (effect, owner) (`views/02_cases.sql:7-12`), so e1's state is now `released`. A confirmed effect has lost its state and its claim. In `sweep_stale` the run goes on: e2 is eligible, is reserved, passes its recheck because e1's head is `released`, and is sent. Two writes on one key. If the stale state is `attempting` instead, a NotIdempotent effect gets `unknown` over `confirmed` (`314`) and an Idempotent one is sent again (`312`).

**When the code can reach it.** The model's sweep may read any `admitted` or `attempting` effect. The real one needs the newest row to be five minutes old (`views/06_operations.sql:22-26`) while a task still works on it. That takes a recheck read that waits five minutes on a lagging source, or a backoff of five minutes (`261`). Then the sweep must reach the row after the handler is done, which it can because `_adopt` visits rows one after another and each visit may run a whole `execute`. Rare, and it needs no second runtime and no crash.

**Fix `reread`.** In `_adopt`, after `self._live.add(...)` (`rt/effects.py:290`) and inside the `try`: read the effect's state again and go on only if it is still `admitted` or `attempting`, using the fresh state and owner. `SELECT state, owner FROM stuck_effects WHERE effect_id = %s` is an index lookup (`views/06_operations.sql:30`). `recover` needs no reread, since nothing else runs beside it, but it does no harm there.

`reread` is not enough alone. `sweep_gap` shows what is left, which is finding 5.

### 5. `_recover_one` leaves the key free between two statements (new)

Config `sweep_gap`, with `reread` on.

**Trace** (40 states):

1. The handler reserves e2 (`rt/effects.py:171`) and then fails, say on a database error. e2 stays `admitted`.
2. The sweep adopts e2, rereads it (still `admitted`) and writes `released` in the owner's name (`306`). Until `_admit` reserves again (`171`), the key is free.
3. In that gap the work queue's handler reads `eligible` and is offered e2 (`153`).
4. The sweep reserves e2, passes the recheck, sends it, writes `confirmed` and drops it from `_live` (`298`).
5. The handler resumes at `155`. e2 is not in `_live`, so it writes `admitted` (`171`), now the newest row of e2. Its recheck fails because e2 is no longer admissible, and it writes `released` (`175`).
6. e2's state is `released`. e1 is admitted and sent. Two writes on one key.

If e2 is still admissible in step 5 the recheck passes instead, `execute` finds the old `attempting` row, and a NotIdempotent e2 goes from `confirmed` to `unknown`.

**When the code can reach it.** The handler's read must fall in a one-statement gap, and its response must then be delayed past the sweep's whole admission. Very rare. It is a consequence of one design choice, that a `released` or `admitted` row by an owner hides that owner's own earlier `confirmed`.

**Fix `no_gap`.** In `_recover_one` (`rt/effects.py:305-308`), never leave the key unreserved:

- when `owner == self.owner`, write nothing and go straight to the recheck. The reservation is already this runtime's.
- otherwise write this runtime's `admitted` row first, then `released` for every other owner whose head for the effect is `admitted`, then recheck.

Both need `_admit` split after its reservation (`171`). The "every other owner" matters: TLC found that a crash between the two writes otherwise leaves a dead owner's `admitted` head that the next recheck takes for a rival.

`solo_sweepfix` passes with `reread` and `no_gap`. `no_gap` alone does not, because of finding 4.

### 6. A clean outcome is held in memory only

Configs `resume`, `unknown`. Safety review finding 8, third bullet.

**Properties.** `NoStaleResume` and `UnknownIsHonest`.

**Trace** (`resume`, 25 states): the handler sends e2 and the body answers `retryable`. The process crashes during the backoff (`rt/effects.py:261`). e2's run is rolled back while it is down. The new process finds e2 `attempting`, takes that to mean the body may have run (`222-223`), and since e2 is Idempotent and its window is open, sends it (`310-312`, `226-228`, `239`). Nothing on this path reads `admissible`.

**Trace** (`unknown`, 20 states): the same up to the crash, with a NotIdempotent e1. The new process writes `unknown` (`313-314`). An operator is asked to look at an effect whose body said it did nothing.

When an attempt may in fact have landed, re-sending an Idempotent effect is right, and the consequence of a withdrawn one is an orphan and an undo. These two traces are the cases where the runtime knew better and did not write it down.

**Fix `record_clean`** (with `retry_recheck` and `count_epoch`). After a `retryable` outcome with no uncertain attempt before it and an attempt left, write an outbox row with state `retryable` (`rt/effects.py`, after `258`). Then:

- `execute` on entry (`221-223`): an effect whose state is `retryable` is not uncertain, and `last` is `retryable`.
- `recover` and `stuck_effects` include `retryable` (`rt/effects.py:271`, `views/06_operations.sql:25`), and `_recover_one` sends it to `execute` for either class (`309-315`).
- the views that list states by name treat `retryable` like `attempting`: the tie-breaks in `views/02_cases.sql:11-12` and `21`, `orphans` in `views/06_operations.sql:10`, `compensating` in `views/03_current.sql:52`.

`resume_fix` passes. This is the largest of the fixes. The rule fix is smaller: say in 6.2 that recovery re-sends an Idempotent effect whatever its earlier outcomes were, and marks a NotIdempotent one `unknown` even if every attempt was answered `retryable`.

### 7. The window check and the request are two steps

Config `window`.

**Property.** `IdemAppliedOnce`.

**Trace** (22 states): e2 is sent, the write lands, the response is lost. `execute` checks the window (`rt/effects.py:228`) and it is open. The window closes. `execute` writes `attempting` and sends (`235`, `239`). The target has forgotten the key and writes again.

The model gives the target exactly the declared window, which is assumption 5 read with no slack. The real slack is the time between the first `attempting` stamp and the target's first receipt, which is about one insert and one request. A retry that takes longer than the first attempt did, at the edge of the window, is enough.

**Fix `ttl_slack`.** A rule, with a line of code to make it easy to meet. Rule: assumption 5 becomes "deduplicates for at least `ttl` plus one request timeout". Code: at `rt/effects.py:228` compare against `ttl_ms` minus the client timeout (60 s, `rt/endpoints.py:52`). `window_fix` passes with the assumption that the window does not close between a passed check and the delivery.

### 8. "At least one attempt per admitted effect" is false as stated

Configs `attempt`, `settles`, `nonidem_sent`. Safety review finding 8, last bullet.

**Trace** (`attempt`): e2 passes its recheck (`rt/effects.py:174`). The process crashes before `235`. e2 leaves `admissible`. The new process releases the reservation, reserves, rechecks and releases (`306`, `171`, `175`). e2 is never attempted. That is the right behavior.

`nonidem_sent` is the other direction: `attempting` is written (`235`), the process crashes before the request, and recovery writes `unknown` (`314`). A final state with no request. No code can tell this crash from one after the request, so there is no fix.

**Fix.** Text only, 6.2: replace "at least one attempt per admitted effect" with what `settles` checks and passes: no effect stays `admitted` or `attempting`, and an effect with an `attempting` row reaches a final state.

### Out of scope: two runtimes at once

`nofix`: both runtimes read `eligible` and reserve e1. Each recheck reads `admissible` only, both pass, both send. This is the bug the `key_holders` read at `rt/effects.py:197` fixed.

`adopt`: A reserves e1 and passes its recheck. B starts, and `recover` reads e1 as `admitted` by A (`270-271`), writes `released` in A's name (`306`), reserves as B (`171`) and passes its recheck, since A's head is now `released`. A writes `attempting` and sends. B does too. A NotIdempotent effect is written twice. Safety review finding 7.

## Bounds

| Bound | Value |
|---|---|
| Effects | 2, on one (action, key): e1 NotIdempotent, e2 Idempotent. Both NotIdempotent in the reissue configs. |
| Changes of `admissible` | 2, or 1 in `solo_fixed_live` |
| `max_attempts` | 2, or 1 in `idem_sent` and `idem_sent_fix` |
| Process crashes | 2 in `solo_recover`, `solo_sweepfix`, `solo_fixed_deep`, `reissue_dead` and the `*_fix` configs without `sweep`. 1 in the others. 0 in `retry`, `reissue`, `window`. |
| Task failures | 0 without `sweep`, 1 with it, 2 in `solo_sweepfix` |
| Tasks per runtime | 1 handler and 1 adopting task |
| Outbox rows | unbounded with one runtime. At most 8 in `multi`, `nofix`, `adopt`. |

Safety runs use symmetry over owner tokens. Liveness runs do not.

What this does not cover:

- **More than two effects on a key, more than two changes of `admissible`, more than two attempts or crashes.** A bug that needs three of any of these is not found.
- **Stamp order.** A row's position in the outbox stands for its `at`. `_outbox` reads the stamp and inserts in two statements (`rt/effects.py:56-58`). With one runtime the rows of one effect have one writer at a time, so this is exact. With two live runtimes it is not, so `multi` holding is weaker than it reads, while `nofix` and `adopt` are real traces.
- **Time.** There is no clock. The sweep's five-minute bound, the backoff and the settle window are absent, and the idempotency window is one bit per effect. Findings 4 and 5 are therefore statements that the code permits the interleaving, not that it is likely.
- **Compensation.** No `compensates`, no `compensated` state, so no key is ever freed by an undo and `_confirm`'s two-row transaction is not modeled.
- **Budgets** and the in-process budget lock, **contention backoff**, **maintenance** and archiving.
- **Everything before `admissible`.** The environment sets it freely. Whether the views compute it correctly is not this model's question.
- **Materialize.** Strict serializability and one transaction per statement are assumed (`rt/db.py:43`). The runtime does not set the isolation level (safety review finding 10).
- **The link to the code.** The model was written by reading `effects.py`. Nothing checks that the code is a refinement of it. The outbox is insert-only, so a test run's outbox could be replayed against the model. That is not done.
