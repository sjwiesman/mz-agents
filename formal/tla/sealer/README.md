# Sealer: runs, revalidation and seals

`Sealer.tla` models how recorded runs, continuous revalidation and seals interact, and TLC checks it.
It answers two questions about the code as it stands, under the POC assumption of one runtime process
that may crash and restart:

1. Is a run that is recorded after a seal validated against it? **No. Confirmed**, for the case seal
   and for a step seal.
2. Can a (case, scope) get a second `sealed` row with a different output, which `seal_state` would
   then prefer? **Not with one runtime. Refuted** inside the bounds below, crash and restart included.
   It is reachable with two runtimes.

The model also found a third problem that neither question names: with the two fixes for question 1 in
place, a case seal and a step seal of one case can still cross in the window between a recheck and its
write.

## What is modelled

| Model | Code |
|---|---|
| `Flip` | an input changes: a row of a user relation |
| `Dispatch` | the invoke queue hands a `due` row to `Invoker.handle`, which does not read `due` again (`watch.py:132-145`, `invoker.py:148-168`) |
| `Snapshot` | the read transaction: `read_at`, next version, snapshot (`invoker.py:240-269`) |
| `Record` | `_record` writes the run and its intents and checks nothing (`invoker.py:407-448`) |
| `Pick` | the seal queue hands a `sealing` row to `Sealer.handle`, one handler per (case, scope) (`runtime.py:134`, `04_agenda.sql:46-57`) |
| `Reserve` | the `reserved` row of a case seal (`sealer.py:121`) |
| `RecheckCase` | `_sealable` reads `sealable` for the reserved run (`sealer.py:163-167`) |
| `RecheckStep` | `_chain` reads `sealable` for the step, no reservation (`sealer.py:178-211`) |
| `Write` | `sealed` or `released` for a case, `sealed` or nothing for a step (`sealer.py:139`, `143`, `115`) |
| `Confirm`, `Undo` | the gate and compensation, one step each (`03_current.sql:241-244`, `02_cases.sql:253-258`, `286-294`) |
| `Crash`, `Start`, `Recovered` | the process dies, and `Sealer.recover` settles every `reserved` seal before the loops start (`runtime.py:100-101`, `sealer.py:213-226`) |

The views are transcribed as operators: `seal_state` (`02_cases.sql:40-44`), `finished` (`53-56`),
`latest` (`316-323`), `owning_runs` (`72-80`), `declarations` and `orphaned` (`189-205`, `286-294`),
`live_intents` and `rollback` (`02_cases.sql:337-347`, `03_current.sql:231-235`), `sealable`, `sealing`
and `due` (`04_agenda.sql:12-86`).

Every SQL statement is one atomic step, read at one time. A runtime runs one invocation per case and
one Sealer handler per (case, scope), all interleaved freely with each other and with the environment.

Every case runs the same body. It is a function of its snapshot:

```
o = step S            read sealed:S. When absent, read y inside S and end S with output y
declare g<o>          an effect outside S that depends on the step's output
x = read x            a read outside any scope
if x in PendingVals:  suspend
if x = "0":           declare e
return <<x, o>>       done, and asks to end the case
```

## Properties

| Property | Meaning |
|---|---|
| `CaseSealOwns` | The owning run of a sealed case is the sealed run, and no other. |
| `SealedEffectsKept` | No confirmed effect of a sealed run is orphaned. |
| `SealedRunIsLive` | The effects the gate may commit for a sealed case are exactly those of the sealed run. |
| `NoLateOwner` | A run recorded after a seal it does not agree with never stands as the valid latest run. |
| `StepSealRespected` | The run that stands for a case computed with the sealed output of its step. |
| `SealedOnce` | A (case, scope) has at most one `sealed` row. |
| `SealRowsAgree` | The `sealed` rows of a (case, scope) fix the same output. |
| `SealOutputFinal` | Once `seal_state` says sealed, the output it fixes never changes (an action property). |

## Switches

| Constant | TRUE means | Stands for |
|---|---|---|
| `FixLatest` | the views read only the sealed run of a finished case | fix 1 |
| `FixRollback` | `rollback` holds a latest run that executed a sealed step the seal does not name | fix 2 |
| `SealPerCase` | one Sealer handler per case | fix 3 |
| `FixFirstWins` | `seal_state` keeps the first `sealed` row | fix 4 |
| `AtomicSettle` | a recheck and its write are one step | a diagnostic, not a fix: it removes the window of paper 6.3 |

## Configs and results

Bounds are in the columns. `asis` has every switch off.

| Config | Runtimes | Cases | Step | Flips | Max flips, runs, crashes | Switches on |
|---|---|---|---|---|---|---|
| `Case_asis` | 1 | 1 | no | x | 3, 3, 1 | none |
| `Case_atomic` | 1 | 1 | no | x | 3, 3, 1 | `AtomicSettle` |
| `Case_fixed` | 1 | 1 | no | x | 3, 3, 1 | all four fixes |
| `Pending_asis` | 1 | 1 | no | x, body suspends on x = 1 | 3, 3, 1 | none |
| `Pending_fixed` | 1 | 1 | no | x, body suspends on x = 1 | 3, 3, 1 | all four fixes |
| `Step_asis` | 1 | 1 | yes | y | 3, 3, 1 | none |
| `Step_atomic` | 1 | 1 | yes | y | 3, 3, 1 | `AtomicSettle` |
| `Step_latest` | 1 | 1 | yes | y | 3, 3, 1 | fix 1 |
| `Step_rollback` | 1 | 1 | yes | y | 3, 3, 1 | fixes 1, 2 |
| `Step_fixed` | 1 | 1 | yes | y | 3, 3, 1 | fixes 1, 2, 3 |
| `Full_asis` | 1 | 1 | yes | x, y | 3, 3, 2 | none |
| `Full_fixed` | 1 | 1 | yes | x, y | 3, 3, 2 | all four fixes |
| `Two_fixed` | 1 | 2 | no | x | 2, 2, 1 | all four fixes |
| `Multi_case_asis` | 2 | 1 | no | x | 2, 2, 0 | none |
| `Multi_case_first` | 2 | 1 | no | x | 2, 2, 0 | all four fixes |
| `Multi_step_asis` | 2 | 1 | yes | y | 1, 2, 0 | none |
| `Multi_step_first` | 2 | 1 | yes | y | 1, 2, 0 | all four fixes |

Results, one TLC run per property (`./check.sh`). `ok` is "holds over the whole state space". A number
is a violation: the length in states, initial state included, of a shortest counterexample. The States
column is the distinct states of the full search. `Multi_step_asis` was stopped at 19 million states
with the queue still growing. Every property in its row is a violation, found within seconds, so
none of its cells needs the full search, and its config leaves `TypeOK` out.

| Config | States | `CaseSealOwns` | `SealedEffectsKept` | `SealedRunIsLive` | `NoLateOwner` | `StepSealRespected` | `SealedOnce` | `SealRowsAgree` | `SealOutputFinal` |
|---|---|---|---|---|---|---|---|---|---|
| `Case_asis` | 6,869 | **14** | **15** | **14** | **14** | ok | ok | ok | ok |
| `Case_atomic` | 4,342 | **14** | **15** | **14** | **14** | ok | ok | ok | ok |
| `Case_fixed` | 6,805 | ok | ok | ok | ok | ok | ok | ok | ok |
| `Pending_asis` | 2,748 | **14** | ok | **14** | **14** | ok | ok | ok | ok |
| `Pending_fixed` | 2,748 | ok | ok | ok | ok | ok | ok | ok | ok |
| `Step_asis` | 512,418 | **14** | **15** | **14** | **13** | **13** | ok | ok | ok |
| `Step_atomic` | 107,350 | **14** | **15** | **14** | **13** | **13** | ok | ok | ok |
| `Step_latest` | 513,022 | ok | ok | ok | **13** | **13** | ok | ok | ok |
| `Step_rollback` | 421,694 | ok | ok | ok | ok | **17** | ok | ok | ok |
| `Step_fixed` | 78,758 | ok | ok | ok | ok | ok | ok | ok | ok |
| `Full_asis` | 3,567,309 | **14** | **15** | **14** | **13** | **13** | ok | ok | ok |
| `Full_fixed` | 603,755 | ok | ok | ok | ok | ok | ok | ok | ok |
| `Two_fixed` | 210,894 | ok | ok | ok | ok | ok | ok | ok | ok |
| `Multi_case_asis` | 222,510 | **14** | **15** | **14** | **14** | ok | **13** | **21** | **21** |
| `Multi_case_first` | 220,916 | ok | ok | ok | ok | ok | **13** | **21** | ok |
| `Multi_step_asis` | over 19 million, not exhausted | **14** | **15** | **14** | **13** | **13** | **13** | **18** | **18** |
| `Multi_step_first` | 637,035 | ok | ok | ok | ok | **19** | **13** | **18** | ok |

Reading the table:

- **Bug 1 is confirmed with one runtime.** Every one-runtime `asis` config violates `CaseSealOwns`,
  `SealedRunIsLive` and `NoLateOwner`, and those with a step violate `StepSealRespected`.
  `SealedEffectsKept` holds in `Pending_asis` only because a suspended run holds what it omits (K3).
  There the sealed run's effects are withheld instead of orphaned.
- **Bug 2 is refuted with one runtime.** `SealedOnce`, `SealRowsAgree` and `SealOutputFinal` hold in
  every one-runtime config with every fix off, crashes included. They fail only with two runtimes.
- `Step_latest` and `Step_rollback` show what each fix buys. Fix 1 closes the case grain. Fix 2 closes
  `NoLateOwner`. `StepSealRespected` needs fix 3 as well.
- Fix 4 is not needed with one runtime. With two it makes `SealOutputFinal` hold while the rows still
  disagree. Two runtimes are outside the POC: fix 3 serializes handlers inside one runtime only, so
  `Multi_step_first` still violates `StepSealRespected`.

## Counterexamples, mapped to code

Run IDs are positions in `runs`. All have one runtime unless they say otherwise.

### C1. A run recorded after the case seal owns the case (bug 1, case grain)

`Case_atomic`, `SealedEffectsKept`, 15 states. This is the case trace of safety.md finding 1.

1. An invocation snapshots x = 0. x becomes 1. The invocation records run 1, which declares `e` and is
   rolled back from birth, so the case is due (`04_agenda.sql:73-81`).
2. `Dispatch`, `Snapshot`: a second invocation reads x = 1 (`invoker.py:240-269`).
3. x becomes 0 again. Run 1 matches `current`, leaves `rollback` and enters `sealable`
   (`04_agenda.sql:13-19`). The invocation is still in flight.
4. The Sealer reserves, rechecks and writes `sealed` for run 1 (`sealer.py:121`, `163-167`, `139`).
   Every condition of the recheck holds.
5. The gate confirms `e`, which the sealed run declared.
6. The invocation records run 2 (`invoker.py:407-448`). It read x = 1, so it omits `e`.
7. `latest` orders by version and never reads the seal's `run_id` (`02_cases.sql:316-323`). The same
   holds for the newest-run subquery of `owning_runs` (`02_cases.sql:74-76`). Run 2 is done, so it is
   the only owning run, `declarations` has no `e`, and `e` is in `orphaned` (`02_cases.sql:286-294`).
   An `undo:` case reverses it.
8. Reads of a finished case are not live (`02_cases.sql:341-342`), so run 2 is never rolled back, and
   `due` excludes finished cases (`04_agenda.sql:85`). Nothing corrects it.

`Pending_asis` is the same with a run 2 that suspends: `owning_runs` then holds runs 1 and 2, `latest`
is run 2, and `live_intents` carries only run 2's effects, so an effect of the sealed run that was not
yet admitted never commits (`SealedRunIsLive`).

### C2. The same, with one input change and no change back

`Case_asis`, `SealedEffectsKept`, 15 states.

1. Run 1 reads x = 0, is recorded valid, and declares `e`.
2. The Sealer reserves and rechecks run 1. The recheck passes (`sealer.py:163-167`).
3. x becomes 1. Run 1 is rolled back. The `sealed` row is not written yet, so the case is not
   finished and `due` lists it (`04_agenda.sql:62-86`). The Invoker starts and reads x = 1.
4. The Sealer writes `sealed` for run 1 (`sealer.py:139`).
5. The gate confirms `e`. The invocation records run 2, which omits it. `e` is orphaned as in C1.

Paper 6.3 says of the window between a seal's recheck and its write that it "holds one statement and
no decision". The window does hold a decision: the case is still due inside it, so an invocation can
start there and be recorded after the seal. The flip and flip back of C1 are not needed.

### C3. A run that executed a step afresh stands against the step's seal (bug 1, scope grain)

`Step_atomic`, `StepSealRespected`, 13 states. This is the scope trace of finding 1.

1. An invocation snapshots y = 0. y becomes 1. It records run 1, which ended S with output 0 and
   declared `g0`. Its read of y in S is live and stale, so the case is due.
2. A second invocation reads `sealed:S` as absent and y = 1 (`invoker.py:240-269`,
   `03_current.sql:190-195`). It executes S afresh.
3. y becomes 0 again. `sealable` lists S for run 1, since that arm checks only the reads made in the
   scope (`04_agenda.sql:21-38`). The Sealer rechecks and writes `sealed` with output 0
   (`sealer.py:178-211`, `115`).
4. The invocation records run 2: S ended with output 1, and `g1` was declared from it.
5. Run 2's reads in S, the absent read of `sealed:S` among them, are dropped from `live_intents`
   because S is sealed (`02_cases.sql:344-347`). Run 2 is the latest run and is not in `rollback`.
   The gate may commit `g1`, and the case may seal with an output computed from 1, while `sealed:S`
   says 0.

`Step_asis` reaches the same state in 13 states with one change of y, placed between the step's
recheck and its write, as in C2.

### C4. A case seal and a step seal cross between recheck and write (new)

`Step_rollback`, `StepSealRespected`, 17 states, with fixes 1 and 2 on.

1. Run 1 ends S with output 0. The step handler picks S and its recheck passes (`sealer.py:178-211`).
2. y becomes 1. Run 1 is rolled back. An invocation records run 2, which executed S afresh with
   output 1. S is not sealed yet, so run 2 is valid.
3. The case handler, which runs beside the step handler because the seal queue is keyed by
   (workflow, case, scope) (`runtime.py:134`), reserves run 2 and its recheck passes.
4. Both writes land: `sealed` for the case with run 2, and `sealed` for S with run 1 and output 0.

The case is finished on a run that computed with 1, and its step is sealed at 0. Each handler's
recheck was true when it ran. Each write landed in the other's window.

### C5. Two differing `sealed` rows (bug 2), two runtimes only

`Multi_case_asis`, `SealOutputFinal`, 21 states.

1. Runtime A records run 1, picks the case and writes `reserved`.
2. Runtime B starts. `Sealer.recover` adopts the reservation whoever wrote it (`sealer.py:218-220`).
3. One of the two rechecks run 1 and passes. It has not written yet.
4. x changes, an invocation records run 2, and the other runtime's recheck of run 1 fails. It writes
   `released`.
5. The case is in `sealing` again. A handler reserves run 2, rechecks and writes `sealed` for run 2.
6. The runtime of step 3 writes `sealed` for run 1. Its row has the later `at`, and `seal_state`
   orders sealed rows by `at DESC` (`02_cases.sql:43`), so the case's output changes from run 2's to
   run 1's.

`Multi_step_asis` gives the step variant in 18 states, with no reservation at all: A's recheck passes
for run 1 with output 0, y changes, run 2 ends S with output 1, B's recheck passes for run 2, and both
write. `sealed:S` goes from 0 to 1.

With one runtime neither is reachable in the model, for two reasons the code gives:

- One handler runs per (case, scope) at a time (`watch.py:138`), and a handler's verdict dies with the
  process. `recover` runs before the loops start (`runtime.py:100-101`), so it never runs beside a
  handler.
- `sealing` offers a scope only while it has no `sealed` row (`04_agenda.sql:17`, `27-29`), and a
  stale row that is dispatched anyway fails its recheck and writes `released` or nothing.

`SealedOnce` also fails with two runtimes, in 13 states and without any input change: both runtimes
recheck the same reservation and both write `sealed` for the same run. Those rows agree.

## Proposed fixes, smallest first within each bug

### Fix 1. A finished case is its sealed run (closes C1, C2)

Add one view to `02_cases.sql`, and have `latest_done` (`61-65`), both reads of `runs` in
`owning_runs` (`74-77`) and `latest` (`319-321`) read it instead of `runs`:

```sql
-- The runs the views read: every run of an unfinished case, and of a finished
-- case the run its seal names.
CREATE VIEW case_runs AS
SELECT r.*
FROM runs r
WHERE NOT EXISTS (SELECT FROM finished f
                  WHERE f.workflow = r.workflow AND f.case_id = r.case_id AND f.run_id <> r.run_id);
```

`finished` reads only `seal_state`, so this adds no cycle. The Invoker keeps reading `runs` for the
next version (`invoker.py:243`), so versions stay unique. The other readers of `runs` (`due`'s new-case
arm, `effect_declarers`, `06_operations.sql`, maintenance) were not checked against this change.

### Fix 2. An absent read of `sealed:S` stays live for every run but the one the seal names (closes C3)

In `live_intents`, the filter that drops reads made in a sealed scope (`02_cases.sql:344-347`) gets one
exception: a read of that scope's own `sealed:` key, recorded absent, by a run the seal does not name.

```sql
  AND NOT EXISTS (SELECT FROM seal_state s
                  WHERE s.workflow = l.workflow AND s.case_id = l.case_id AND s.state = 'sealed'
                    AND s.scope <> '' AND s.scope NOT LIKE 'timer:%'
                    AND (i.scope = s.scope OR substr(i.scope, 1, length(s.scope) + 1) = s.scope || '/')
                    AND NOT (i.kind = 'read' AND i.val IS NULL AND s.run_id <> i.run_id
                             AND i.key = 'sealed:' || ESC(s.workflow) || '/' || ESC(s.case_id)
                                         || '/' || ESC(s.scope)))
```

That read then differs from `current`, which holds the seal, so `rollback` holds the run and `due`
lists the case with the reason `read sealed:...`, with no change to either view. The re-run reads the
seal. The run the seal names is exempt, so a seal still never rolls back the run that produced it. A
run that executed the step afresh with the same output as the seal re-runs once more than it must.
Voiding is not modelled. A voided seal is present in `current`, so the exception covers it too.

This is the `rollback` arm safety.md proposes, placed where `due` sees it too. Written as an arm of
`rollback` alone it would leave the case out of `due`, because `due` names a live read that differs
(`04_agenda.sql:76-81`) and the arm has none.

### Fix 3. One seal handler per case (closes C4)

`runtime.py:134`: key the seal queue by `(r[0], r[1])` in place of `(r[0], r[1], r[5])`. The case
handler and a step handler of one case then never overlap, and with fix 2 a run that disagrees with a
step seal is rolled back before a case handler can recheck it.

### Fix 4. The first `sealed` row wins (bug 2, only for more than one runtime)

`02_cases.sql:43`: order sealed rows by `at ASC`. Not needed for the POC: with one runtime no second
`sealed` row is reachable. It must not apply to `timer:` scopes, which the Invoker seals again on
purpose when a run records a different deadline (`invoker.py:457-470`).

### Rank

1. Fix 1. It closes the trace that reverses a confirmed effect of a finished case, and it is one view.
2. Fix 2. It closes the trace that commits effects computed from a step output the seal does not hold.
3. Fix 3. One line. Without it fixes 1 and 2 leave C4.
4. Fix 4. Optional under the POC assumption.

Text: paper 3.3 should say a seal has two sides, and 6.3 should not say the window after a recheck
holds no decision.

## Bounds, and what they do not cover

- At most 3 input changes, 3 runs per case and 2 crashes with one case and one runtime. Fewer with two
  cases or two runtimes, as the config table says. Two world keys with two values each. A longer
  flap, a fourth run or a third crash is not explored.
- One step scope. Not modelled: nested scopes, iterations and `_chain` sealing several in one write,
  loop checkpoints, voiding, `ctx.first`, and timer seals. For bug 2 the chain case is argued by
  hand, not checked: `sealing` offers an iteration only once the one before it is sealed
  (`04_agenda.sql:53-56`), and a chain extends only through iterations that are not sealed, so no two
  handlers of one runtime can both hold a verdict for one iteration. Timer seals do get second
  `sealed` rows by design.
- Effects are declared outside the step only. `reached`, and the effects a sealed step owns through
  it, are not modelled.
- Every case is a root. Children, `unsettled`, cancellation, retained results and `expires_at` are not
  modelled. Cases therefore interact only through the shared inputs, and `Two_fixed` is a sanity
  check, not a test of cross-case rules.
- The gate is one step. Settle windows, holds, conflicts and the outbox are in `../gate/`.
- The model assumes a row's `at` stamp follows commit order within a case. The Sealer stamps before
  it writes (`sealer.py:60`).
- A crash loses every statement the process had not sent. A statement that the dead process sent and
  that commits after the next process started is not modelled with one runtime. It behaves as the
  two-runtime configs do.
- An invocation is one read transaction. The restart at a fresh `read_at` (`invoker.py:302-306`) and
  the inline re-run after a call (`invoker.py:203-220`) are not modelled. Both record runs without
  consulting `due`, which fix 1 and fix 2 do not rely on.
- Safety only. That a `reserved` seal is eventually settled (formal.md S7, safety.md finding 12) is
  not checked.
- The operators transcribe the views by hand. Nothing ties them to the SQL.

## Commands

One config, every property at once (TLC stops at the first violation):

```
cd formal/tla/sealer && /opt/homebrew/opt/openjdk/bin/java -XX:+UseParallelGC -cp ../../.tools/tla2tools.jar tlc2.TLC -workers auto -config Case_asis.cfg -metadir states Sealer.tla
```

One verdict and one counterexample per property, which is how the table was made:

```
cd formal/tla/sealer && ./check.sh                # every config
cd formal/tla/sealer && ./check.sh Step_rollback  # one config
PROPS="SealedOnce SealOutputFinal" ./check.sh Full_asis
```

`check.sh` searches with every core, and searches a violated property again with one worker so the
trace it reports is a shortest one. It writes TLC's output, traces included, to
`out/<config>.<property>.log`. `HEAP` sets the Java heap (default `6g`). `mk.sh` writes the `.cfg`
files from one line per config. The whole sweep takes about 25 minutes on 16 cores.
