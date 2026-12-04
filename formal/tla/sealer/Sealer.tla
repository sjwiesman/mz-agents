------------------------------- MODULE Sealer -------------------------------
(* Runs, revalidation and seals of mz-workflows (paper 3.2, 3.3, 3.5, 3.6;        *)
(* invoker.py, sealer.py; views seal_state, finished, latest, owning_runs,     *)
(* live_intents, rollback, sealable, sealing, due).                            *)
(*                                                                             *)
(* The body every case runs:                                                   *)
(*                                                                             *)
(*     o = step S            read `sealed:S`; when absent, read y inside S     *)
(*                           and end S with output y        (only if UseScope) *)
(*     declare g<o>          an effect outside S that depends on the output    *)
(*     x = read x            a read outside any scope                          *)
(*     if x in PendingVals:  suspend                                           *)
(*     if x = "0":           declare e                                         *)
(*     return <<x, o>>       done, and asks to end the case                    *)
(*                                                                             *)
(* Abstractions:                                                               *)
(*  - Every case is a root: it always exists and is always settled. Children,  *)
(*    `unsettled` and cancellation are not modelled.                           *)
(*  - All cases read the same two world keys, x and y. The environment flips   *)
(*    them (Flip). Effect IDs are per case.                                    *)
(*  - A run is the snapshot it read. Its status, output and declarations are   *)
(*    functions of the snapshot, as paper 3.2 requires of a body.              *)
(*  - `runs[c]` and `seals[c]` are sequences. An index is the commit order,    *)
(*    stands for the row's `at` stamp, and for a run is its run_id. The model  *)
(*    assumes stamp order equals commit order for the rows of one case.        *)
(*  - Each SQL statement of invoker.py and sealer.py is one atomic step: each  *)
(*    is its own Materialize transaction, read at one strictly serializable    *)
(*    time. A subscription row can be stale: Dispatch and Pick read the view,  *)
(*    and the handler acts on that row in later steps.                         *)
(*  - A runtime runs one invocation per case (the case lock) and one Sealer    *)
(*    handler per (case, scope) (the seal queue key), all concurrently.        *)
(*  - The gate is one step: an effect the latest valid run declares may be     *)
(*    confirmed, and an orphaned confirmed effect may be undone.               *)
(*  - One step scope, no nesting, no iterations, no voiding, no timer seals,   *)
(*    no effects declared inside the scope.                                    *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    Runtimes,       \* owner tokens. One token is the POC assumption
    Cases,          \* case IDs
    UseScope,       \* TRUE: the body has step S
    FlipKeys,       \* the world keys the environment may flip, a subset of {"x", "y"}
    PendingVals,    \* the values of x on which the body suspends
    FixLatest,      \* TRUE: the views read only the sealed run of a finished case
    FixRollback,    \* TRUE: a run that executed a sealed step the seal does not name is rolled back
    FixFirstWins,   \* TRUE: `seal_state` keeps the first `sealed` row, not the newest
    SealPerCase,    \* TRUE: a runtime runs one Sealer handler per case, not per (case, scope)
    AtomicSettle,   \* TRUE: a recheck and the write after it are one step
    MaxFlips,       \* bound on environment changes
    MaxRuns,        \* bound on recorded runs per case
    MaxCrashes      \* bound on crashes

VARIABLES
    world,          \* key -> current value
    runs,           \* case -> sequence of recorded runs
    seals,          \* case -> sequence of seal rows
    eff,            \* case -> effect ID -> "none" | "confirmed" | "undone"
    up,             \* runtime -> "down" | "recover" | "run"
    inv,            \* runtime -> case -> the invocation in flight
    slr,            \* runtime -> case -> scope -> the Sealer handler in flight
    flips, crashes

vars == <<world, runs, seals, eff, up, inv, slr, flips, crashes>>

Vals == {"0", "1"}
Other(v) == IF v = "0" THEN "1" ELSE "0"
Scopes == IF UseScope THEN {"case", "S"} ELSE {"case"}
EffIds == IF UseScope THEN {"e", "g0", "g1"} ELSE {"e"}

Max(S) == CHOOSE i \in S : \A j \in S : j <= i
Min(S) == CHOOSE i \in S : \A j \in S : i <= j

IdleInv == [st |-> "idle", ver |-> 0, x |-> "none", ss |-> "none", y |-> "none"]
IdleTask == [st |-> "idle", run |-> 0, out |-> "none", ok |-> FALSE]

----------------------------------------------------------------------------
(* The body, as functions of a run's snapshot. A run is                        *)
(* [ver, x, ss, y, late]: its version, the value of x, what `sealed:S` held    *)
(* ("absent", an output, or "none" without a step), the value of y read        *)
(* inside S ("none" when S did not execute), and a history flag.               *)

\* The run executed S afresh: it read `sealed:S` as absent, read y in S, and
\* recorded a `scope` intent with output y (sdk/ctx.py:513-530).
Executed(r) == UseScope /\ r.ss = "absent"

\* The output of S the rest of the body computed with.
Sout(r) == IF ~UseScope THEN "none" ELSE IF r.ss = "absent" THEN r.y ELSE r.ss

Status(r) == IF r.x \in PendingVals THEN "pending" ELSE "done"

\* The effects the run declared, all outside S.
Effects(r) ==
    (IF UseScope THEN {IF Sout(r) = "0" THEN "g0" ELSE "g1"} ELSE {})
    \cup (IF Status(r) = "done" /\ r.x = "0" THEN {"e"} ELSE {})

Output(r) == <<r.x, Sout(r)>>

----------------------------------------------------------------------------
(* The views.                                                                  *)

\* seal_state, as a row index, 0 when the scope has no row. A `sealed` row
\* beats every other, and among `sealed` rows the newest wins (`at DESC`,
\* 02_cases.sql:40-44). With FixFirstWins the first wins.
SealRows(c, s) == {i \in 1..Len(seals[c]) : seals[c][i].scope = s}
SealedRows(c, s) == {i \in SealRows(c, s) : seals[c][i].st = "sealed"}
SealHead(c, s) ==
    IF SealedRows(c, s) # {}
    THEN IF FixFirstWins THEN Min(SealedRows(c, s)) ELSE Max(SealedRows(c, s))
    ELSE IF SealRows(c, s) # {} THEN Max(SealRows(c, s)) ELSE 0
IsSealed(c, s) == SealedRows(c, s) # {}
Reserved(c, s) == SealHead(c, s) # 0 /\ seals[c][SealHead(c, s)].st = "reserved"

\* What a row fixes: a case seal holds the output of its run, a step seal the
\* step's output.
RowOutput(c, i) ==
    IF seals[c][i].scope = "case" THEN Output(runs[c][seals[c][i].run]) ELSE seals[c][i].out
SealOutput(c, s) == RowOutput(c, SealHead(c, s))

\* finished (02_cases.sql:53-56) and the run its seal names.
Finished(c) == IsSealed(c, "case")
FinRun(c) == seals[c][SealHead(c, "case")].run

\* The runs the views read. The SQL reads every row of `runs`. With FixLatest
\* a finished case shows only the run its seal names.
Visible(c) == IF FixLatest /\ Finished(c) THEN {FinRun(c)} ELSE 1..Len(runs[c])

\* `ORDER BY version DESC, run_id DESC` over a set of runs.
Newest(c, S) ==
    CHOOSE i \in S : \A j \in S :
        \/ runs[c][i].ver > runs[c][j].ver
        \/ runs[c][i].ver = runs[c][j].ver /\ i >= j

\* latest (02_cases.sql:316-323): the newest run by version. It never reads
\* the seal's run_id. 0 when the case has no run.
Latest(c) == IF Visible(c) = {} THEN 0 ELSE Newest(c, Visible(c))

\* owning_runs (02_cases.sql:72-80): the newest run, and while it is not done
\* every run since the newest done run.
OwningRuns(c) ==
    LET n == Latest(c)
        done == {i \in Visible(c) : Status(runs[c][i]) = "done"}
        dver == IF done = {} THEN 0 ELSE runs[c][Newest(c, done)].ver
    IN  IF n = 0 THEN {}
        ELSE IF Status(runs[c][n]) = "done" THEN {n}
        ELSE {i \in Visible(c) : runs[c][i].ver >= dver}

\* declarations (02_cases.sql:189-205), effects only, held or not.
Declared(c) == UNION {Effects(runs[c][i]) : i \in OwningRuns(c)}

\* orphaned (02_cases.sql:286-294): a confirmed effect no owning run declares.
Orphaned(c) == {e \in EffIds : eff[c][e] = "confirmed" /\ e \notin Declared(c)}

\* rollback (03_current.sql:231-235) for the latest run. Reads count through
\* live_intents (02_cases.sql:337-347): not once the case is finished, and
\* not when made in a sealed scope. The reads made in S are y and `sealed:S`
\* itself, and an unsealed S reads as absent, so only y can differ.
\* With FixRollback the absent read of `sealed:S` stays live for every run
\* but the one the seal names, so a latest run that executed S afresh differs
\* from `current` once S is sealed by another run.
RolledBack(c) ==
    LET l == runs[c][Latest(c)]
    IN  /\ Latest(c) # 0
        /\ ~Finished(c)
        /\ \/ l.x # world["x"]
           \/ Executed(l) /\ ~IsSealed(c, "S") /\ l.y # world["y"]
           \/ FixRollback /\ Executed(l) /\ IsSealed(c, "S")
              /\ seals[c][SealHead(c, "S")].run # Latest(c)

\* sealable, scope '' (04_agenda.sql:13-19): the latest run is done, asked to
\* end the case and is not rolled back, and the case is not finished.
SealableCase(c) ==
    /\ Latest(c) # 0
    /\ Status(runs[c][Latest(c)]) = "done"
    /\ ~Finished(c)
    /\ ~RolledBack(c)

\* sealable, a step (04_agenda.sql:21-38): the latest run ended S, S is not
\* sealed, and every read made in S is current. Reads outside S do not count.
SealableStep(c) ==
    /\ UseScope
    /\ Latest(c) # 0
    /\ ~Finished(c)
    /\ ~IsSealed(c, "S")
    /\ Executed(runs[c][Latest(c)])
    /\ runs[c][Latest(c)].y = world["y"]

Sealable(c, s) == IF s = "case" THEN SealableCase(c) ELSE SealableStep(c)

\* sealing (04_agenda.sql:46-57): sealable and not reserved.
Sealing(c, s) == Sealable(c, s) /\ ~Reserved(c, s)

\* due (04_agenda.sql:62-86): never run, or the latest run is rolled back.
Due(c) ==
    /\ ~Finished(c)
    /\ ~SealableCase(c)
    /\ (runs[c] = <<>> \/ RolledBack(c))

\* valid_intents (03_current.sql:241-244), effects only: what the latest run
\* declares while it is not rolled back. The gate admits from these.
ValidEffects(c) == IF Latest(c) = 0 \/ RolledBack(c) THEN {} ELSE Effects(runs[c][Latest(c)])

----------------------------------------------------------------------------
Init ==
    /\ world = [k \in {"x", "y"} |-> "0"]
    /\ runs = [c \in Cases |-> <<>>]
    /\ seals = [c \in Cases |-> <<>>]
    /\ eff = [c \in Cases |-> [e \in EffIds |-> "none"]]
    /\ up = [r \in Runtimes |-> "down"]
    /\ inv = [r \in Runtimes |-> [c \in Cases |-> IdleInv]]
    /\ slr = [r \in Runtimes |-> [c \in Cases |-> [s \in Scopes |-> IdleTask]]]
    /\ flips = 0
    /\ crashes = 0

\* The environment changes an input.
Flip(k) ==
    /\ flips < MaxFlips
    /\ world' = [world EXCEPT ![k] = Other(world[k])]
    /\ flips' = flips + 1
    /\ UNCHANGED <<runs, seals, eff, up, inv, slr, crashes>>

\* The invoke queue hands a `due` row to Invoker.handle (watch.py:132-145).
\* handle takes the case lock and does not read `due` again
\* (invoker.py:148-168), so the row can be stale by the time it runs.
Dispatch(r, c) ==
    /\ up[r] = "run"
    /\ inv[r][c].st = "idle"
    /\ Due(c)
    /\ Len(runs[c]) < MaxRuns
    /\ inv' = [inv EXCEPT ![r][c].st = "queued"]
    /\ UNCHANGED <<world, runs, seals, eff, up, slr, flips, crashes>>

\* Invoker.run opens the read transaction (invoker.py:240-269): one read_at,
\* the next version from the newest row of `runs`, and the snapshot. The
\* body then runs against the snapshot alone. `sealed:S` is read from
\* current_base (03_current.sql:190-195).
Snapshot(r, c) ==
    /\ up[r] = "run"
    /\ inv[r][c].st = "queued"
    /\ LET n == IF runs[c] = <<>> THEN 0 ELSE Newest(c, 1..Len(runs[c]))
           ss == IF ~UseScope THEN "none"
                 ELSE IF IsSealed(c, "S") THEN SealOutput(c, "S") ELSE "absent"
       IN  inv' = [inv EXCEPT ![r][c] =
                      [st |-> "running",
                       ver |-> IF n = 0 THEN 1 ELSE runs[c][n].ver + 1,
                       x |-> world["x"],
                       ss |-> ss,
                       y |-> IF ss = "absent" THEN world["y"] ELSE "none"]]
    /\ UNCHANGED <<world, runs, seals, eff, up, slr, flips, crashes>>

\* Invoker._record writes the run and its intents in one write transaction
\* (invoker.py:407-448). It checks nothing: not `due`, not the seals.
\* `late` is history: the run was recorded after its case sealed, or after S
\* sealed with an output the run did not compute with.
Record(r, c) ==
    /\ up[r] = "run"
    /\ inv[r][c].st = "running"
    /\ Len(runs[c]) < MaxRuns
    /\ LET t == inv[r][c]
           run == [ver |-> t.ver, x |-> t.x, ss |-> t.ss, y |-> t.y, late |-> FALSE]
           late == \/ Finished(c)
                   \/ IsSealed(c, "S") /\ Sout(run) # SealOutput(c, "S")
       IN  runs' = [runs EXCEPT ![c] = Append(@, [run EXCEPT !.late = late])]
    /\ inv' = [inv EXCEPT ![r][c] = IdleInv]
    /\ UNCHANGED <<world, seals, eff, up, slr, flips, crashes>>

\* The seal queue hands a `sealing` row to Sealer.handle, one handler per
\* (case, scope) (runtime.py:134, watch.py:138). The row holds the run and,
\* for a step, the output (04_agenda.sql:47-48).
Pick(r, c, s) ==
    /\ up[r] = "run"
    /\ slr[r][c][s].st = "idle"
    /\ SealPerCase => \A s2 \in Scopes : slr[r][c][s2].st = "idle"
    /\ Sealing(c, s)
    /\ slr' = [slr EXCEPT ![r][c][s] =
                  [st |-> "picked", run |-> Latest(c),
                   out |-> IF s = "S" THEN runs[c][Latest(c)].y ELSE "none",
                   ok |-> FALSE]]
    /\ UNCHANGED <<world, runs, seals, eff, up, inv, flips, crashes>>

\* A case seal starts with a `reserved` row (sealer.py:121).
Reserve(r, c) ==
    /\ slr[r][c]["case"].st = "picked"
    /\ seals' = [seals EXCEPT ![c] =
                    Append(@, [scope |-> "case", st |-> "reserved",
                               run |-> slr[r][c]["case"].run, out |-> "none"])]
    /\ slr' = [slr EXCEPT ![r][c]["case"].st = "reserved"]
    /\ UNCHANGED <<world, runs, eff, up, inv, flips, crashes>>

\* The row a handler writes after its recheck. A case: `sealed`, else
\* `released` (sealer.py:136-143). A step: `sealed`, else nothing
\* (sealer.py:111-115).
Written(c, s, t) ==
    IF t.ok \/ s = "case"
    THEN Append(seals[c], [scope |-> s, st |-> IF t.ok THEN "sealed" ELSE "released",
                           run |-> t.run, out |-> t.out])
    ELSE seals[c]

\* A recheck ends with its verdict held in memory, and the write is a later
\* statement. With AtomicSettle the verdict and the write are one step.
Checked(r, c, s, t) ==
    IF AtomicSettle
    THEN /\ seals' = [seals EXCEPT ![c] = Written(c, s, t)]
         /\ slr' = [slr EXCEPT ![r][c][s] = IdleTask]
    ELSE /\ slr' = [slr EXCEPT ![r][c][s] = t]
         /\ UNCHANGED seals

\* The recheck of a case seal, Sealer._sealable (sealer.py:163-167): is the
\* reserved run in `sealable`, that is, still the latest and valid.
RecheckCase(r, c) ==
    /\ slr[r][c]["case"].st = "reserved"
    /\ LET t == slr[r][c]["case"]
           ok == SealableCase(c) /\ Latest(c) = t.run
       IN  Checked(r, c, "case", [t EXCEPT !.st = "checked", !.ok = ok])
    /\ UNCHANGED <<world, runs, eff, up, inv, flips, crashes>>

\* The recheck of a step seal, Sealer._chain (sealer.py:178-211): is S in
\* `sealable` with the output of the picked row. The seal names the run
\* `sealable` holds, which is the latest, not the picked one. No reservation.
RecheckStep(r, c) ==
    /\ UseScope
    /\ slr[r][c]["S"].st = "picked"
    /\ LET t == slr[r][c]["S"]
           ok == SealableStep(c) /\ runs[c][Latest(c)].y = t.out
       IN  Checked(r, c, "S", [t EXCEPT !.st = "checked", !.ok = ok,
                                        !.run = IF ok THEN Latest(c) ELSE @])
    /\ UNCHANGED <<world, runs, eff, up, inv, flips, crashes>>

\* The write after the recheck (sealer.py:139, 143, 115). It reads nothing:
\* what was committed since the recheck is not seen.
Write(r, c, s) ==
    /\ slr[r][c][s].st = "checked"
    /\ seals' = [seals EXCEPT ![c] = Written(c, s, slr[r][c][s])]
    /\ slr' = [slr EXCEPT ![r][c][s] = IdleTask]
    /\ UNCHANGED <<world, runs, eff, up, inv, flips, crashes>>

\* The gate, coarsely: an effect of valid_intents is admitted.
Confirm(c, e) ==
    /\ \E r \in Runtimes : up[r] = "run"
    /\ eff[c][e] = "none"
    /\ e \in ValidEffects(c)
    /\ eff' = [eff EXCEPT ![c][e] = "confirmed"]
    /\ UNCHANGED <<world, runs, seals, up, inv, slr, flips, crashes>>

\* Compensation, coarsely: an orphan gets an `undo:` case that reverses it
\* (02_cases.sql:253-258).
Undo(c, e) ==
    /\ \E r \in Runtimes : up[r] = "run"
    /\ e \in Orphaned(c)
    /\ eff' = [eff EXCEPT ![c][e] = "undone"]
    /\ UNCHANGED <<world, runs, seals, up, inv, slr, flips, crashes>>

\* The process dies. Everything it held in memory is gone, and a statement
\* it had not sent is never sent.
Crash(r) ==
    /\ up[r] # "down"
    /\ crashes < MaxCrashes
    /\ up' = [up EXCEPT ![r] = "down"]
    /\ inv' = [inv EXCEPT ![r] = [c \in Cases |-> IdleInv]]
    /\ slr' = [slr EXCEPT ![r] = [c \in Cases |-> [s \in Scopes |-> IdleTask]]]
    /\ crashes' = crashes + 1
    /\ UNCHANGED <<world, runs, seals, eff, flips>>

\* Start runs Sealer.recover before any loop (runtime.py:100-101): it reads
\* every `reserved` head of seal_state, whichever runtime wrote it, and
\* settles each (sealer.py:213-226). Only case seals are ever reserved.
Start(r) ==
    /\ up[r] = "down"
    /\ up' = [up EXCEPT ![r] = "recover"]
    /\ slr' = [slr EXCEPT ![r] = [c \in Cases |-> [s \in Scopes |->
                  IF s = "case" /\ Reserved(c, "case")
                  THEN [st |-> "reserved", run |-> seals[c][SealHead(c, "case")].run,
                        out |-> "none", ok |-> FALSE]
                  ELSE IdleTask]]]
    /\ UNCHANGED <<world, runs, seals, eff, inv, flips, crashes>>

\* recover has settled every reservation it read, and the loops start.
Recovered(r) ==
    /\ up[r] = "recover"
    /\ \A c \in Cases, s \in Scopes : slr[r][c][s].st = "idle"
    /\ up' = [up EXCEPT ![r] = "run"]
    /\ UNCHANGED <<world, runs, seals, eff, inv, slr, flips, crashes>>

Next ==
    \/ \E k \in FlipKeys : Flip(k)
    \/ \E r \in Runtimes :
        \/ Start(r) \/ Recovered(r) \/ Crash(r)
        \/ \E c \in Cases :
            \/ Dispatch(r, c) \/ Snapshot(r, c) \/ Record(r, c)
            \/ Reserve(r, c) \/ RecheckCase(r, c)
            \/ RecheckStep(r, c)
            \/ \E s \in Scopes : Pick(r, c, s) \/ Write(r, c, s)
    \/ \E c \in Cases, e \in EffIds : Confirm(c, e) \/ Undo(c, e)

Spec == Init /\ [][Next]_vars

----------------------------------------------------------------------------
(* Properties.                                                                 *)

TypeOK ==
    /\ world \in [{"x", "y"} -> Vals]
    /\ \A c \in Cases : Len(runs[c]) <= MaxRuns
    /\ \A c \in Cases : \A i \in 1..Len(seals[c]) :
        seals[c][i].run \in 1..Len(runs[c]) /\ seals[c][i].scope \in Scopes
    /\ up \in [Runtimes -> {"down", "recover", "run"}]

\* A sealed case's owning run is the sealed run, and no other.
CaseSealOwns == \A c \in Cases : Finished(c) => OwningRuns(c) = {FinRun(c)}

\* No confirmed effect of a sealed run is orphaned.
SealedEffectsKept ==
    \A c \in Cases : Finished(c) => Orphaned(c) \cap Effects(runs[c][FinRun(c)]) = {}

\* The effects the gate may admit for a sealed case are exactly those of the
\* sealed run: none is added, none is withheld.
SealedRunIsLive ==
    \A c \in Cases : Finished(c) => ValidEffects(c) = Effects(runs[c][FinRun(c)])

\* A run recorded after a seal it does not agree with never stands as the
\* valid latest run of its case.
NoLateOwner ==
    \A c \in Cases : Latest(c) # 0 /\ runs[c][Latest(c)].late => RolledBack(c)

\* The run that stands for a case computed with the sealed output of S.
StepSealRespected ==
    \A c \in Cases :
        UseScope /\ IsSealed(c, "S") /\ Latest(c) # 0 /\ ~RolledBack(c)
            => Sout(runs[c][Latest(c)]) = SealOutput(c, "S")

\* A (case, scope) has at most one `sealed` row.
SealedOnce == \A c \in Cases, s \in Scopes : Cardinality(SealedRows(c, s)) <= 1

\* The `sealed` rows of a (case, scope) all fix the same output.
SealRowsAgree ==
    \A c \in Cases, s \in Scopes : \A i, j \in SealedRows(c, s) : RowOutput(c, i) = RowOutput(c, j)

\* A seal's output never changes: once seal_state says sealed, what it fixes
\* is the same in every later state.
SealOutputFinal ==
    [][\A c \in Cases, s \in Scopes :
          IsSealed(c, s) => SealOutput(c, s)' = SealOutput(c, s)]_vars
=============================================================================
