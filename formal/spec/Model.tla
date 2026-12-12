------------------------------- MODULE Model -------------------------------
(* The execution model of mz-workflows, defined in ../MODEL.md.                   *)
(*                                                                             *)
(* One runtime process at a time, which may crash and restart. Two cases: a    *)
(* root P and a child C that P declares. The bodies are functions of their     *)
(* snapshot, set by the constants:                                             *)
(*                                                                             *)
(*   P:  o = step S        read `sealed:S`. When absent read y inside S and    *)
(*                         end S with output y              (only if UseStep)  *)
(*       x = read x                                                            *)
(*       declare PE0 or PE1                by the value of x                   *)
(*       declare child C                   when x is in KidOn                  *)
(*       await AwaitP                      when declared                       *)
(*   C:  z = read z                                                            *)
(*       declare CE0 or CE1                by the value of z                   *)
(*       await AwaitC                      when declared                       *)
(*                                                                             *)
(* A body declares an effect with `ctx.maintain`, or with `ctx.commit` when    *)
(* the effect is in CommitP or CommitC for its case. A maintained declaration  *)
(* of "e" reads the issue key of "e" for the case. "1": the body declares "r", *)
(* the next issue, in place of "e", and an await of "e" awaits "r". A          *)
(* committed declaration reads no issue key: a commit is never redone.         *)
(*                                                                             *)
(* An await reads the effect's outcome key. Absent: the run is pending.        *)
(* Confirmed: the body goes on and the run is done. Failed: with UseReissue    *)
(* and the awaited effect "e" the body declares the reissue "r" and is done,   *)
(* otherwise it takes the failure path. Unknown: `ctx.maintain` reads the      *)
(* operator's decision on the awaited effect. No decision: the run is          *)
(* pending. "reissue": the call declares the reissue "r" and awaits its        *)
(* outcome in turn. "done": the body goes on and the run is done. "abandon":   *)
(* the failure path. A case in RaiseUnknown awaits with on_unknown="raise":    *)
(* the run failed, with no read of the decision. Compensated: the await        *)
(* raises `EffectUndoneError`. With ReissueUndone and the awaited effect "e"   *)
(* the body passes the error as `reissue=`, declares "r" and is done,          *)
(* otherwise it takes the failure path. On the failure path the run failed,    *)
(* unless the case is in Saga. A done run of a case outside NoEnd returns      *)
(* `ctx.end` and asks to end the case. A done run of a case in NoEnd returns   *)
(* plainly, and the case stays live.                                           *)
(*                                                                             *)
(* A case in Leavers may stop existing: its row departs (after its grace) or   *)
(* an operator stops it. A case that ended exists whatever happens to it.      *)
(* What a stopped case maintains is orphaned and undone, and what it           *)
(* committed stays.                                                            *)
(*                                                                             *)
(* An effect is committed once the table `commitments` records it. The         *)
(* admission of an effect a standing run declares with `ctx.commit` records    *)
(* it. The runtime records an effect already past the gate that an owning      *)
(* run declares with `ctx.commit` (a conversion), and a maintained effect      *)
(* whose commit time passed (`commit_after=`, `commit_at=`, for the effects    *)
(* in Timed). A committed effect is never orphaned and never undone. An ended  *)
(* case commits what its sealed run declares by owning it. It also keeps       *)
(* what its child still declares: the effects of the child's latest accepted   *)
(* run. An effect the child withdraws by a later accepted run is an orphan.    *)
(*                                                                             *)
(* An effect an ended case keeps holds no key once no live unfinished case     *)
(* owns it. The admission of another effect of its key records it in `ended`,  *)
(* and from then on it holds no key, whatever the cases declare.               *)
(*                                                                             *)
(* The action of the effects of a key in UpdKeys declares `update=`. An        *)
(* orphan of such a key that a live case replaces with another version is      *)
(* updated in place by that version, not undone: the version takes the key,    *)
(* and its confirmation compensates the orphan. An effect is taken back once:  *)
(* an update is not admitted while an undo of the effect it replaces is in     *)
(* flight, and no undo is admitted while an update that replaces its target    *)
(* is.                                                                         *)
(*                                                                             *)
(* A case in Saga calls `ctx.undo()` on its failure path. When its input is    *)
(* in UndoVals it declares no effect and calls `ctx.undo()` at once. The call  *)
(* first reads what the case has in flight: the effects it owns that are       *)
(* `attempting`, the effects this run names that are idle, and the effects it  *)
(* owns that are `unknown` with no decision of an operator. Not empty: the     *)
(* run is pending. Then it reads `undoable:`, the confirmed effects with an    *)
(* undo that the case owns, newest first. Empty: the run is done. Otherwise    *)
(* the body declares the undo of the first and awaits its outcome. Absent:     *)
(* the run is pending. Final: the run failed. A confirmed undo takes its       *)
(* target off the list, so a run never reads it.                               *)
(*                                                                             *)
(* With UseTimer the spec has a clock, `now`, that the environment moves up   *)
(* to MaxNow, and the bodies of the cases in Sleepers wait for a timer:        *)
(*                                                                             *)
(*   P:  x = read x, declare PreP0 or PreP1 by x                               *)
(*       t2 = read timer2 with `fired`     (only if FiredP; when fired, skip)  *)
(*       await timer, or race it with w    (only if x is in SleepOn)           *)
(*       ... the rest of P from "declare PE0 or PE1" on                        *)
(*   C:  z = read z                                                            *)
(*       await timer                       (only if z is in SleepOn)           *)
(*       ... the rest of C from "declare CE0 or CE1" on                        *)
(*                                                                             *)
(* The deadline of P's timer is Dl0 or Dl1 by x, of C's DlC, of timer2 Dl2. A  *)
(* timer key is present exactly when the latest run of the case read it and   *)
(* `now` has reached that run's deadline, as `current` serves an `after:` key. *)
(* An absent timer ends the run pending. With RaceP the wait also ends when    *)
(* the input w is "1": w stands for a `race:` key. With FiredForm the body     *)
(* reads the timer with `fired` and returns plainly when it has not fired.     *)
(*                                                                             *)
(* With PeekP P also peeks the input q, `rows.peek`: the run records the      *)
(* value, and P declares PE0 or PE1 by the value of q in place of x. A peek is *)
(* no premise: no rule compares it with the current value. With a step S the  *)
(* peek is made inside S, and a run that reads the seal of S gets the peeked   *)
(* value with it.                                                              *)
(*                                                                             *)
(* Effects are "f", "e" and "r" on key "k" and "e2" on key "k2". "r" is the    *)
(* next issue of "e": its reissue, declared by `reissue=`, by an operator's    *)
(* decision, or in place of "e" once "e" is compensated and its action redoes  *)
(* after an undo. The undo of an                                               *)
(* effect with a declared undo is an effect of its own, `UndoOf(e)`, on a key  *)
(* of its own. `All` is both kinds.                                            *)
(*                                                                             *)
(* Abstractions, each argued in MODEL.md under "What the TLA+ spec abstracts": *)
(*  - A step of the model is one database statement, read at one time.         *)
(*  - An index of `runs[c]` is the run's version and its commit order.         *)
(*  - A deleted run keeps its place in `runs[c]` with the flag `gone`. No      *)
(*    derived relation reads a run that is gone.                               *)
(*  - The table `accepted` is its newest case-scope row per case, `base`, and  *)
(*    its one row for step S, `sseal`. Acceptances of a case are written in    *)
(*    version order (`BaseAdvances`), and no relation reads an older one.      *)
(*  - The outbox is the state of each effect, with the count of its            *)
(*    `attempting` rows. An effect with no row and an effect whose newest row  *)
(*    is `retryable` are both "idle".                                          *)
(*  - A read followed by a write that depends on nothing else is one step      *)
(*    wherever a change between the two has the same effect as a change after  *)
(*    the write. The two places where it does not, the Settler's recheck and   *)
(*    its write, and an invocation's read and its record, are two steps.       *)
(*  - The undo case of an orphan is not a case of the model. Its one effect,   *)
(*    the undo, is: it takes both steps of the gate, and `UndoAdmissible` is   *)
(*    what makes it wanted.                                                    *)
(*  - No clock but the one of UseTimer, which only timers read. The settle    *)
(*    window, pauses, budgets, loops, voiding and requests to models and       *)
(*    people are not modelled. A commit time that                              *)
(*    passes is a step of the environment, and so is the end of a stay's       *)
(*    grace. A row that returns after its grace is a new case, which the       *)
(*    model does not have: a stopped case never returns.                       *)
(*                                                                             *)
(* `Off` names the rules switched off, for the mutation configs that show a    *)
(* property is not vacuous. The model is `Off = {}`.                           *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    Effects,        \* the effect IDs in play, a subset of {"f", "e", "e2", "r"}
    PE0, PE1,       \* the effects P declares when x is "0", "1"
    KidOn,          \* the values of x on which P declares C
    CE0, CE1,       \* the effects C declares when z is "0", "1"
    AwaitP, AwaitC, \* the effect whose outcome the body awaits, or "none"
    UseReissue,     \* TRUE: a body that sees "e" failed declares "r"
    ReissueUndone,  \* TRUE: a body that sees "e" compensated declares "r", by `reissue=`
    CommitP,        \* the effects P declares with `ctx.commit`, the others with `ctx.maintain`
    CommitC,        \* the same for C
    Timed,          \* the effects maintained with `commit_after=` or `commit_at=`
    Leavers,        \* the cases that may depart or be stopped
    UpdKeys,        \* the keys whose action declares `update=`
    RaiseUnknown,   \* the cases whose await passes on_unknown="raise"
    NoEnd,          \* the cases whose done runs return without `ctx.end`
    UseStep,        \* TRUE: P has step S
    NonIdem,        \* the effects and undos whose window is empty (NotIdempotent)
    HasUndo,        \* the effects whose action declares an undo
    FlipKeys,       \* the input keys the environment may change
    StaleDispatch,  \* TRUE: an invocation may start for a case that is not due
    MaxFlips, MaxRuns, MaxCrashes, MaxAttempts, MaxLost,
    MaxUndoFails,   \* the clean refusals, retryable or permanent, the undos get in all
    MaxResolves,
    MaxPermits,     \* 1: an operator may decide on "e" once it is `unknown`
    Choices,        \* what the operator may decide: "reissue", "done", "abandon"
    Saga,           \* the cases whose body calls `ctx.undo()`
    UndoVals,       \* the input values on which a Saga body only calls `ctx.undo()`
    UseTimer,       \* TRUE: the clock `now` exists and the cases in Sleepers read a timer
    MaxNow,         \* the last value of `now`
    Sleepers,       \* the cases whose body waits for its timer
    SleepOn,        \* the input values on which a body reads its timer
    Dl0, Dl1,       \* the deadline of P's timer when x is "0", "1"
    DlC,            \* the deadline of C's timer
    PreP0, PreP1,   \* the effects P declares before its timer when x is "0", "1"
    RaceP,          \* TRUE: P's wait also ends when the input w is "1"
    FiredForm,      \* TRUE: the body reads its timer with `fired` and returns when it has not
    FiredP,         \* TRUE: P first reads a second timer with `fired` and skips the wait once it fired
    Dl2,            \* the deadline of that second timer
    PeekP,          \* TRUE: P peeks the input q and declares PE0 or PE1 by it in place of x
    Obl,            \* the effects that share the one commit obligation "o"; each other effect is its own
    Off             \* the rules switched off, a set of the names below

\* "A1":  the latest run of a finished case is its sealed run
\* "A2":  a run is accepted by a recheck, never at its record
\* "A2V": acceptance is a stored row, not a view over `rollback`
\* "A4":  a finished case exists and is settled whatever its parent declares
\* "B1":  a run that executed a sealed step the seal does not name is rolled back
\* "B2":  one Settler handler per case
\* "C1":  an undo waits until every live case that asked for its target is decided
\* "C2":  the undo order reads the stored table `declared`
\* "C3":  the undo wait covers every case that declared a declarer of the target
\* "C3V": the parents of a declarer are read from `declared`, not from the kept runs
\* "D1":  a conflict counts what every live case wants, valid or not
\* "D2":  a case whose latest run names nothing for a key wants what it holds
\* "H":   only an effect a standing run names is admissible
\* "K4":  an effect is admitted only for a case that stands, not for one that is only settled
\* "L1":  an admission needs a case that stands, not one that is decided
\* "L2":  an undo needs every asker decided, not only standing
\* "L3":  an undo needs every asker decided, not only with its latest run accepted
\* "M2":  maintenance keeps the run a scope acceptance names
\* "M4":  maintenance keeps the objects of the run a scope acceptance names
\* "K":   the key is a lock: no effect is admissible while another blocks it
\* "FK":  a failed effect keeps its key against every effect but its reissue
\*        and the version an operator's resolution names
\* "FR":  a failed effect yields its key to another version only on a resolution
\*        that names that version
\* "FRU": an unknown effect yields its key to no resolution
\* "F1":  a failed effect yields its key to a validly declared reissue
\* "F2":  a request after a clean refusal needs `admissible` like the first one
\* "F3":  the attempt count is not read before an uncertain effect is sent again
\* "F6":  a clean refusal with an attempt left is a durable `retryable` row
\* "F8":  an unknown effect yields its key to a validly declared reissue
\* "F9":  an effect that is not idle is never admissible
\* "F10": a failed or unknown effect yields its key to its reissue alone
\* "U":   a refusal after an uncertain attempt ends the effect `unknown`, not `failed`
\* "W":   an uncertain effect is sent again only inside its window
\* "UR":  a clean `retryable` refusal of an undo with an attempt left is retried
\* "UF2", "UF3", "UF6": the rules F2, F3 and F6 for an undo
\* "E0":  an undo that every owner of its target asks for is admissible
\* "E1":  the wait of such an undo leaves out the cases that ask for it
\* "E2":  that wait counts a parent only through a child that does not ask
\* "E3":  every case that owns the target asks for the undo
\* "E4":  a case asks by the latest run of a case that stands, not by a held declaration
\* "E6":  every other asker of the target is decided
\* "UK":  an `unknown` answer is not a refusal: the effect stays uncertain
\* "UC":  an `unknown` answer with no attempt left ends the effect `unknown`
\* "H9":  a body declares the reissue of an unknown effect only on the decision "reissue"
\* "DL":  a declaration of an unknown effect reads the operator's decision, awaited or not
\* "E7":  `ctx.undo()` waits while the case has an effect in flight
\* "E8":  `ctx.undo()` waits while an unknown effect the case owns has no decision
\* "AR":  a declaration of a compensated effect declares its next issue
\* "R1":  the next issue is declared only once the effect is compensated
\* "R2":  a case that declared the undo of an effect keeps declaring that effect
\* "R3":  a failed or an unknown effect has no next issue without a reissue
\* "CM":  a committed effect is never orphaned
\* "CU":  `undoable:` leaves out committed effects
\* "CA":  the admission of an effect a standing run commits records it in
\*        `commitments`
\* "CD":  a commit time is recorded only for an effect a live case owns and
\*        whose undo has not started
\* "CV":  a conversion is recorded only while its undo has not started
\* "CS":  a conversion is recorded only for a standing run that commits the
\*        effect, not for a held declaration
\* "KP":  a finished parent keeps the effects its child still declares
\* "EK":  an effect an ended case keeps frees its key
\* "ES":  the admission of an effect records the ended effects of its key, and
\*        a recorded effect never holds the key again
\* "UP":  an orphan a live case replaces under an `update=` key gets no undo
\* "UU":  an effect whose undo is in flight or `unknown` is not updated
\* "UA":  no undo is admitted for an effect while an admitted update replaces it
\* "KL":  a finished parent keeps what the latest accepted run of its child
\*        declares, not every effect the child ever declared
\* "OR":  a commit reads its obligation and declares the effect recorded for its issue
\* "OG":  the gate admits no commit while another effect recorded for its obligation is
\*        `attempting`, `confirmed` or `unknown`
\* "OU":  an `unknown` effect of an obligation yields to the reissue an operator chose
\* "TN":  a timed wait waits on its timer alone, not on a race with another key
\* "TP":  a timed wait read its timer with a deadline after its `read_at`
\* "TR":  a timed wait is accepted by a recheck, never at its record
\* "TO":  maintenance keeps the newest done run of a case, which its outcome reads
\* "PH":  a run that continues a pending run holds the value it peeked (DD41)
\* "PS":  a peek in S holds while no read inside S moved, whatever the body read (DD41)
On(n) == n \notin Off

\* The effects before the wait read no issue key.
ASSUME (PreP0 \cup PreP1) \cap {"e", "r"} = {}

VARIABLES
    world,      \* input key -> value
    runs,       \* case -> sequence of recorded runs
    base,       \* table accepted, scope '': case -> the newest run accepted, 0 when none
    sseal,      \* table accepted, scope S: the run of P whose execution of S was
                \*   accepted, 0 when none
    decl,       \* table declared: <<effect or child, case>> pairs, insert only
    st,         \* effect or undo -> outbox state
    natt,       \* effect or undo -> its `attempting` rows, counted up to MaxAttempts
    expired,    \* the effects with a nonempty window whose window has closed
    conf,       \* the confirmed effects, in the order they confirmed
    res,        \* key -> the effect an operator chose, or "none"
    stopped,    \* the cases that departed or that an operator stopped
    cmts,       \* table commitments: the committed effects
    upd,        \* the effects compensated by the confirmation of an update
    repl,       \* effect -> the effect its admission replaces by an update, or "none"
    ended,      \* the ended effects the admission of another effect of their key recorded
    cadm,       \* history: the effects admitted while a standing run commits them
    up,         \* the runtime process is running
    inv,        \* case -> the invocation in flight
    slr,        \* case -> scope -> the run of the Settler verdict in flight, 0 when idle
    fresh,      \* in memory: effects whose `attempting` row this process wrote and has not sent
    applied,    \* history: effect -> times its write happened at the target
    sent,       \* history: effects for which a request reached the target
    dirty,      \* effects with an attempt whose outcome the runtime did not see. It is a
                \*   function of the outbox: an `attempting` row that is neither the newest
                \*   row nor followed by an answer row
    wasValid,   \* history: case -> runs that were, at some instant after their record,
                \*   the latest run, done, current and of a live settled case
    bad,        \* history: names of the rule violations seen, see the properties
    flips, crashes, losts, ufails, resolves,
    now,        \* the logical clock, which timers read
    waitChecked, \* history: <<case, run, now>> of each recheck that passed for a pending
                \*   run that was then the latest run, current, of a live settled case
    waits       \* history: one record per acceptance of a pending run: the case, the run,
                \*   the keys it waited on, its deadline, and the effects that left `owned`

durable == <<runs, base, sseal, decl>>
outbox == <<st, natt, expired, conf, cmts, upd, repl, ended, cadm>>
memory == <<inv, slr, fresh>>
counts == <<flips, crashes, losts, ufails, resolves>>
timer == <<now, waitChecked, waits>>
vars == <<world, durable, outbox, res, stopped, up, memory, applied, sent, dirty, wasValid, bad, counts, timer>>

Cases == {"P", "C"}
Vals == {"0", "1"}
Keys == {"k", "k2"}
ReissueOf(e) == IF e = "r" THEN "e" ELSE "none"
\* The undo of an effect is an effect with a key of its own.
UndoOf(e) == CASE e = "f" -> "uf" [] e = "e" -> "ue" [] e = "e2" -> "ue2" [] OTHER -> "ur"
Undos == {UndoOf(e) : e \in Effects \cap HasUndo}
Target(u) == CHOOSE e \in Effects : UndoOf(e) = u
All == Effects \cup Undos
KeyOf(a) == IF a \in Undos THEN a ELSE IF a = "e2" THEN "k2" ELSE "k"
\* A rule of the gate, by its name for an effect and its name for an undo.
RuleOn(a, n, un) == IF a \in Undos THEN On(un) ELSE On(n)
Other(v) == IF v = "0" THEN "1" ELSE "0"
Max(S) == CHOOSE i \in S : \A j \in S : j <= i
Bump(n) == IF n < 2 THEN n + 1 ELSE n
Count(n) == IF n < MaxAttempts THEN n + 1 ELSE n

\* The outbox states. An `idle` effect has no request outstanding and every
\* request sent for it was refused: its newest row is `retryable`, or it has
\* no row. `compensated` is not stored: see `State`.
Final == {"confirmed", "failed", "unknown"}
States == {"idle", "attempting"} \cup Final

IdleInv == [st |-> "idle", v |-> "-", ss |-> "-", y |-> "-", ai |-> "-", oc |-> "-", d |-> "-",
            ro |-> "-", fl |-> {}, ul |-> <<>>, uo |-> "-",
            ra |-> 0, dl |-> 0, tk |-> "-", t2 |-> "-", rw |-> "-", pk |-> "-", ob |-> "-"]
\* The scopes of the Settler: the body of a run, and step S.
Scopes == {"", "S"}

----------------------------------------------------------------------------
\* The body, as functions of a run's snapshot. A run is the record of its
\* reads plus the flags `gone` (deleted by maintenance) and `late` (history).
\*   v   the value of the case's input key
\*   ss  what `sealed:S` held: "absent", an output, or "none" without a step
\*   y   the value of y read inside S, "none" when S did not execute
\*   ai  the issue key of "e" for the case: "0", "1", or "-" when the body
\*       does not declare "e"
\*   oc  the outcome read by the await, "-" when the body awaited nothing
\*   d   the operator's decision on the awaited effect, "0" when there is
\*       none and "-" when `ctx.maintain` did not read it
\*   ro  the outcome of the reissue that `ctx.maintain` declared on the decision
\*       "reissue", "-" when it declared none
\*   fl  what `ctx.undo()` found in flight, {} when it found nothing or was
\*       not called
\*   ul  what `undoable:` held, <<>> when the body did not read it
\*   uo  the outcome of the undo the body awaited, "-" when it awaited none
\*   ra  the clock at the read transaction, the run's `read_at`
\*   dl  the deadline the run's timer read carries, 0 when it read no timer
\*   tk  the timer as the run saw it: "absent", "present", or "-" unread
\*   t2  the second timer, read with `fired`, the same way
\*   rw  the race input w, "-" when the run did not wait on it
\*   ob  the obligation key a plain commit of the obligation read: the effect
\*       recorded for it at issue 0, "none" when there is none, "-" when the
\*       body commits no effect of the obligation
\*   pk  the peeked input q, "-" when the run peeked nothing. No rule reads it
\*       against the current value

InKey(c) == IF c = "P" THEN "x" ELSE "z"
HasStep(c) == UseStep /\ c = "P"
\* The timer. A case in Sleepers reads it on the input values in SleepOn.
TimerRead(c, v) == UseTimer /\ c \in Sleepers /\ v \in SleepOn
DlOf(c, v) == IF c = "C" THEN DlC ELSE IF v = "0" THEN Dl0 ELSE Dl1
PreEff(c, v) == IF UseTimer /\ c = "P" THEN (IF v = "0" THEN PreP0 ELSE PreP1) ELSE {}
\* The run waits on its timer, alone or in a race with w. It is pending.
Waits(r) == r.tk = "absent" /\ r.rw # "1" /\ ~FiredForm
\* The body went past the timer: it read none, it fired, or w ended the race.
Reached(r) == ~(r.tk = "absent" /\ r.rw # "1")
\* The keys the run waits on: the timer, and w in a race.
Raced(r) == r.rw # "-"
WaitKeys(r) == {"t"} \cup (IF Raced(r) THEN {"w"} ELSE {})
BodyEff(c, v) ==
    IF c \in Saga /\ v \in UndoVals THEN {}
    ELSE IF c = "P" THEN (IF v = "0" THEN PE0 ELSE PE1) ELSE (IF v = "0" THEN CE0 ELSE CE1)
Aw(c) == IF c = "P" THEN AwaitP ELSE AwaitC
Awaited(c, v) == IF Aw(c) \in BodyEff(c, v) THEN Aw(c) ELSE "none"
\* The value P's effects depend on: x, or with PeekP the peeked q.
EffVal(c, r) == IF PeekP /\ c = "P" THEN r.pk ELSE r.v
\* The declaration of e by case c is a commit.
IsCommit(c, e) == e \in (IF c = "P" THEN CommitP ELSE CommitC)

\* Commit obligations (DD37). The effects in Obl share the obligation "o", and
\* each other effect is its own. Two effects of one obligation are two IDs for
\* one thing to do once: a conversion keeps the maintained effect's ID, and the
\* stays, cases or workflows of the scope may declare another. An effect is
\* recorded for its obligation by the row of `commitments` that commits it at
\* admission or at a conversion. A commit time records no obligation, and no
\* config with Obl has one.
Obligation(e) == IF e \in Obl THEN "o" ELSE e
Iss(e) == IF e = "r" THEN 1 ELSE 0
Recorded(o) == {g \in cmts : Obligation(g) = o}
\* The key `obligation:`: the effect recorded for the obligation of x at the
\* issue of x, or "none".
OblEntry(x) ==
    LET R == {g \in Recorded(Obligation(x)) : Iss(g) = Iss(x)}
    IN  IF R = {} THEN "none" ELSE CHOOSE g \in R : TRUE
\* The plain commit of the obligation the body declares on value v, which
\* reads the key, or "none".
OblRead(c, v) ==
    LET X == {x \in BodyEff(c, v) \cap Obl : IsCommit(c, x) /\ Iss(x) = 0}
    IN  IF X = {} THEN "none" ELSE CHOOSE x \in X : TRUE
\* What the body declares after its timer and before the issue key of "e": a
\* plain commit of the obligation whose key names another effect declares
\* that effect, with the args it was sent with, in its place (OR).
Subst(c, r) ==
    LET x == OblRead(c, EffVal(c, r))
    IN  IF On("OR") /\ x # "none" /\ r.ob \notin {"-", "none", x}
        THEN (BodyEff(c, EffVal(c, r)) \ {x}) \cup {r.ob} ELSE BodyEff(c, EffVal(c, r))
\* What the body declares and awaits under the issue it read for "e".
Decl(c, r) ==
    PreEff(c, r.v)
    \cup (IF ~Reached(r) THEN {}
          ELSE IF r.ai = "1" THEN (Subst(c, r) \ {"e"}) \cup {"r"} ELSE Subst(c, r))
AwEff(c, r) ==
    IF ~Reached(r) THEN "none"
    ELSE IF Awaited(c, EffVal(c, r)) = "e" /\ r.ai = "1" THEN "r" ELSE Awaited(c, EffVal(c, r))
\* The operator's decision on an effect. The model has one, for "e".
Dec(e) == IF e = "e" THEN world["u"] ELSE "0"
\* `ctx.maintain` reads the decision when it sees the awaited effect unknown.
Asks(c, r) == AwEff(c, r) # "none" /\ r.oc = "unknown" /\ c \notin RaiseUnknown
\* The run declares "r" as the reissue of "e": the body passes `reissue=` for
\* a failed "e" or for a compensated "e", or `ctx.maintain` applies the operator's
\* decision "reissue".
Reissues(c, r) ==
    /\ AwEff(c, r) = "e" /\ "r" \in Effects
    /\ \/ UseReissue /\ r.oc = "failed"
       \/ ReissueUndone /\ r.oc = "compensated"
       \/ Asks(c, r) /\ (r.d = "reissue" \/ ~On("H9"))
\* The await raised an `EffectFailedError` that the body answers with no
\* reissue: the failure path.
Fails(c, r) ==
    \/ r.oc = "compensated" /\ ~Reissues(c, r)
    \/ r.oc = "failed" /\ ~Reissues(c, r)
    \/ Asks(c, r) /\ (IF Reissues(c, r) THEN r.ro \in {"failed", "compensated"} ELSE r.d = "abandon")
\* The body calls `ctx.undo()`.
Undoes(c, r) == Reached(r) /\ c \in Saga /\ (r.v \in UndoVals \/ Fails(c, r))

Executed(c, r) == HasStep(c) /\ r.ss = "absent"
Sout(c, r) == IF ~HasStep(c) THEN "none" ELSE IF r.ss = "absent" THEN r.y ELSE r.ss
Status(c, r) ==
    IF Waits(r) THEN "pending"
    ELSE IF Undoes(c, r)
    THEN (IF r.fl # {} THEN "pending" ELSE IF r.ul = <<>> THEN "done"
          ELSE IF r.uo = "absent" THEN "pending" ELSE "failed")
    ELSE IF r.oc \in {"-", "confirmed"} THEN "done"
    ELSE IF r.oc = "absent" THEN "pending"
    ELSE IF Fails(c, r) \/ (r.oc = "unknown" /\ c \in RaiseUnknown) THEN "failed"
    ELSE IF r.oc \in {"failed", "compensated"} THEN "done"
    ELSE IF Reissues(c, r) THEN (IF r.ro = "confirmed" THEN "done" ELSE "pending")
    ELSE IF r.d = "0" THEN "pending"
    ELSE "done"
\* The undo the run declares: of the newest effect `undoable:` listed.
UndoNames(c, r) == IF Undoes(c, r) /\ r.ul # <<>> THEN {UndoOf(Head(r.ul))} ELSE {}
\* The effects the run declares, the undo it declares, and whether it
\* declares the child.
Fwd(c, r) == (Decl(c, r) \cup (IF Reissues(c, r) THEN {"r"} ELSE {})) \cap Effects
Names(c, r) == Fwd(c, r) \cup UndoNames(c, r)
Spawns(c, r) == c = "P" /\ r.v \in KidOn /\ Reached(r)
Ends(c, r) == Status(c, r) = "done" /\ c \notin NoEnd

\* An effect is compensated when its undo is confirmed, or when the update
\* that replaced it is. The outcome key and every relation that asks for
\* `compensated` read the state through `State`.
Compensated(a) == a \in Effects \cap HasUndo /\ (st[UndoOf(a)] = "confirmed" \/ a \in upd)
State(a) == IF Compensated(a) THEN "compensated" ELSE st[a]
Outcome(e) == IF State(e) \in Final \cup {"compensated"} THEN State(e) ELSE "absent"

\* The issue key of "e" for a case: "1" once the engine compensated "e": by
\* the undo of an orphan or by an update, not by an undo the case itself
\* declared. `Released` is the rule, and only a maintained declaration
\* reads it. "1" also once "e" is `unknown` and an operator chose to
\* reissue it: a declaration of "e", maintained or committed, awaited or
\* not, reads the decision and declares "r" (DD28). A case that awaits
\* with on_unknown="raise" reads no decision.
Undone(c) == Compensated("e") /\ <<UndoOf("e"), c>> \notin decl
Released(c) == Undone(c)
ChoseReissue(c) == st["e"] = "unknown" /\ Dec("e") = "reissue" /\ c \notin RaiseUnknown
Issue(c) ==
    IF {"e", "r"} \ Effects # {} THEN "0"
    ELSE IF \/ On("DL") /\ ChoseReissue(c)
            \/ /\ On("AR") /\ ~IsCommit(c, "e")
               /\ \/ Released(c)
                  \/ ~On("R1") /\ "e" \in HasUndo /\ st[UndoOf("e")] = "attempting"
                  \/ ~On("R2") /\ Compensated("e")
                  \/ ~On("R3") /\ st["e"] \in {"failed", "unknown"}
         THEN "1" ELSE "0"
TrueIssue(c) ==
    IF {"e", "r"} \subseteq Effects /\ ((~IsCommit(c, "e") /\ Released(c)) \/ (On("DL") /\ ChoseReissue(c)))
    THEN "1" ELSE "0"

----------------------------------------------------------------------------
\* The derived relations of MODEL.md.

Kept(c) == {i \in 1..Len(runs[c]) : ~runs[c][i].gone}
\* The newest kept run is nearly always the last one recorded.
Top(c) ==
    LET n == Len(runs[c])
    IN  IF n = 0 \/ ~runs[c][n].gone THEN n ELSE IF Kept(c) = {} THEN 0 ELSE Max(Kept(c))

\* The timer keys of a case, as `current` serves them: present once the clock
\* reached the deadline of the newest run's read. Only the reads of an
\* unfinished case are live, and its latest run is its newest.
TimerKey(c) ==
    IF Top(c) # 0 /\ runs[c][Top(c)].tk # "-" /\ now >= runs[c][Top(c)].dl THEN "present" ELSE "absent"
Timer2Key(c) ==
    IF Top(c) # 0 /\ runs[c][Top(c)].t2 # "-" /\ now >= Dl2 THEN "present" ELSE "absent"

\* The seal of step S is the acceptance of a run's execution of S. Its output
\* is the output that run recorded for S.
SSealRun == IF UseStep /\ sseal # 0 /\ ~runs["P"][sseal].gone THEN sseal ELSE 0
SSealOut == IF SSealRun = 0 THEN "-" ELSE IF runs["P"][SSealRun].lost THEN "lost" ELSE runs["P"][SSealRun].y
\* The value the sealed execution of S peeked, read with the seal.
SSealPk == IF SSealRun = 0 THEN "-" ELSE runs["P"][SSealRun].pk

\* A read of run i, other than the reads of its `ctx.undo()`, differs from
\* the key's current value. A read made in a sealed
\* scope does not count, except the absent read of the scope's own seal by a
\* run the seal does not name (B1).
ChangedIn(c, i) ==
    LET l == runs[c][i]
    IN  \/ l.v # world[InKey(c)]
        \/ l.ob # "-" /\ l.ob # OblEntry(OblRead(c, EffVal(c, l)))
        \/ l.ai # "-" /\ l.ai # Issue(c)
        \/ l.oc # "-" /\ l.oc # Outcome(AwEff(c, l))
        \/ l.d # "-" /\ l.d # Dec(AwEff(c, l))
        \/ l.ro # "-" /\ l.ro # Outcome("r")
        \/ Executed(c, l) /\ SSealRun = 0 /\ l.y # world["y"]
        \/ On("B1") /\ Executed(c, l) /\ SSealRun \notin {0, i}
        \/ l.tk # "-" /\ l.tk # TimerKey(c)
        \/ l.t2 # "-" /\ l.t2 # Timer2Key(c)
        \/ l.rw # "-" /\ l.rw # world["w"]

\* The reads a pending run waits on, as its `suspended_on` names them: the
\* timer and the race input, else the awaited outcome, the reissue's outcome
\* or the operator's decision.
WaitedOn(c, l) ==
    IF Waits(l) THEN WaitKeys(l)
    ELSE IF l.oc = "absent" THEN {"oc"}
    ELSE IF Reissues(c, l) THEN {"ro"}
    ELSE IF l.d = "0" THEN {"d"} ELSE {}

\* A run of c now continues run i (DD41): run i was pending, and every read
\* of it that differs from the current value is one it waited on, or the
\* seal of S, which it executed. ChangedIn without the waited reads.
Continues(c, i) ==
    LET l == runs[c][i]
        W == WaitedOn(c, l)
    IN  /\ Status(c, l) = "pending"
        /\ l.v = world[InKey(c)]
        /\ l.ob # "-" => l.ob = OblEntry(OblRead(c, EffVal(c, l)))
        /\ l.ai # "-" => l.ai = Issue(c)
        /\ "oc" \notin W /\ l.oc # "-" => l.oc = Outcome(AwEff(c, l))
        /\ "d" \notin W /\ l.d # "-" => l.d = Dec(AwEff(c, l))
        /\ "ro" \notin W /\ l.ro # "-" => l.ro = Outcome("r")
        /\ Executed(c, l) /\ SSealRun = 0 => l.y = world["y"]
        /\ "t" \notin W /\ l.tk # "-" => l.tk = TimerKey(c)
        /\ l.t2 # "-" => l.t2 = Timer2Key(c)
        /\ "w" \notin W /\ l.rw # "-" => l.rw = world["w"]

\* The newest run of c peeked q in the scope a run begun now peeks it in:
\* the body, or S executed afresh.
PeekedThere(c) ==
    /\ Top(c) # 0 /\ runs[c][Top(c)].pk # "-"
    /\ HasStep(c) => runs[c][Top(c)].ss = "absent"

\* A read run i made inside S, which it executed, has moved: y, while S is
\* not sealed.
MovedInS(c, i) == LET l == runs[c][i] IN Executed(c, l) /\ SSealRun = 0 /\ l.y # world["y"]

\* The peek of run i holds for a run begun now: run i was pending, and no
\* read of the peek's scope moved. A peek in the body holds while run i is
\* continued. A peek in S holds while no read inside S moved, whatever the
\* body read. With PS off a peek in S is held by the body's rule (Mut_PS).
PeekHolds(c, i) ==
    /\ Status(c, runs[c][i]) = "pending"
    /\ IF HasStep(c) /\ On("PS") THEN ~MovedInS(c, i) ELSE Continues(c, i)

\* The value of q a run begun now peeks, outside a sealed S: the value the
\* run before it peeked there when that peek holds, else q now. With PH off
\* a peek is read afresh by every run (Mut_PH).
HeldPk(c) ==
    IF On("PH") /\ PeekedThere(c) /\ PeekHolds(c, Top(c)) THEN runs[c][Top(c)].pk ELSE world["q"]

\* base: the newest accepted run. With A2V off acceptance is read from a view:
\* the newest done run that is not the newest run with a changed read.
Base(c) ==
    IF On("A2V") THEN base[c]
    ELSE LET D == {i \in Kept(c) : Status(c, runs[c][i]) = "done" /\ ~(i = Top(c) /\ ChangedIn(c, i))}
         IN  IF D = {} THEN 0 ELSE Max(D)

\* The case seal is the acceptance of a run that asked to end the case.
Finished(c) == Base(c) # 0 /\ Ends(c, runs[c][Base(c)])

\* The newest done run, whose output is the outcome of the case. For a
\* finished case its sealed run.
NewestDone(c) ==
    IF Finished(c) THEN Base(c)
    ELSE LET D == {i \in Kept(c) : Status(c, runs[c][i]) = "done"}
         IN  IF D = {} THEN 0 ELSE Max(D)

\* The runs the engine reads. A finished case shows its base run.
Vis(c) == IF Finished(c) /\ On("A1") THEN {Base(c)} ELSE Kept(c)
Latest(c) == IF Finished(c) /\ On("A1") THEN Base(c) ELSE Top(c)
LRun(c) == runs[c][Latest(c)]

\* owning_runs: the runs from the base to the latest.
OwningRuns(c) == {i \in Kept(c) : Base(c) <= i /\ i <= Latest(c)}

\* cases: P is a root while it is not stopped. C exists while its seal or an
\* owning run of P declares it, P exists and C is not stopped. A finished
\* case is a root (A4): it exists whatever its parent declares, and a stop
\* does not end it.
Rooted(c) == (c = "P" /\ c \notin stopped) \/ (Finished(c) /\ On("A4"))
Live(c) ==
    \/ Rooted(c)
    \/ /\ c = "C" /\ c \notin stopped /\ Rooted("P")
       /\ \E i \in OwningRuns("P") : Spawns("P", runs["P"][i])

\* owned: what the owning runs of a live case declare, held or not.
Owned(c) == IF Live(c) THEN UNION {Names(c, runs[c][i]) : i \in OwningRuns(c)} ELSE {}
OwnedAny(e) == \E c \in Cases : e \in Owned(c)

\* committed: the table `commitments` records it.
Committed(e) == e \in cmts
Sent(e) == State(e) \in {"attempting", "confirmed", "failed", "unknown"}
\* Its undo has started, or an admitted update replaces it.
UndoStarted(e) ==
    \/ e \in HasUndo /\ (st[UndoOf(e)] # "idle" \/ natt[UndoOf(e)] > 0)
    \/ \E g \in Effects : repl[g] = e /\ st[g] # "idle"
\* An owning run of a live case, done or pending, declares e. With `commit`:
\* declares it with `ctx.commit`.
OwnDeclared(e, commit) ==
    \E c \in Cases : /\ Live(c) /\ (commit => IsCommit(c, e))
                    /\ \E i \in OwningRuns(c) : /\ e \in Names(c, runs[c][i])
                                                /\ Status(c, runs[c][i]) \in {"done", "pending"}

\* The child still declares e: its latest accepted run names it.
ChildKeeps(e) == Base("C") # 0 /\ e \in Names("C", runs["C"][Base("C")])
\* A finished parent whose sealed run declares C keeps what C still declares,
\* whether or not C is stopped. `ParentKeeps` is the rule. With KL off the
\* parent keeps every effect a run of C declared: a row of `declared`.
ParentEnded == Finished("P") /\ Spawns("P", runs["P"][Base("P")])
ParentKeeps(e) == ParentEnded /\ ChildKeeps(e)
KeptByParent(e) ==
    On("KP") /\ ParentEnded /\ (IF On("KL") THEN ChildKeeps(e) ELSE <<e, "C">> \in decl)

\* ended: confirmed or failed, committed or named by a sealed run, and owned
\* by no live unfinished case. It claims no key. `EndedNow` is a function of
\* the cases, and a case may declare the effect again. `ended` is stored: the
\* effects that had ended when another effect of their key was admitted.
EndedNow(e) ==
    /\ e \in Effects /\ st[e] \in {"confirmed", "failed"} /\ ~Compensated(e)
    /\ Committed(e) \/ \E c \in Cases : Finished(c) /\ e \in Names(c, runs[c][Base(c)])
    /\ ~\E c \in Cases : Live(c) /\ ~Finished(c) /\ e \in Owned(c)
Ended(e) == EndedNow(e) \/ e \in ended
\* The key `undoable:` of a case: the confirmed effects with a declared undo
\* that the case owns, newest confirmed first.
Rev(q) == [i \in 1..Len(q) |-> q[Len(q) + 1 - i]]
Undoable(c) ==
    SelectSeq(Rev(conf), LAMBDA e : /\ e \in HasUndo /\ State(e) = "confirmed" /\ e \in Owned(c)
                                    /\ (On("CU") => ~Committed(e)))

\* What `ctx.undo()` of run r waits for. An effect the case owns that is
\* `attempting` may confirm. An idle effect that the run names may be
\* attempted for it. An effect the case owns that is `unknown` waits for an
\* operator's decision. An idle effect that only an earlier owning run named
\* is held: it is not attempted for this case, and an acceptance of this run
\* withdraws it. `InFlight` is the rule.
InFlight(c, r) ==
    {e \in (Owned(c) \cap Effects) \cup Fwd(c, r) :
        \/ st[e] = "attempting"
        \/ st[e] = "idle" /\ e \in Fwd(c, r)
        \/ st[e] = "unknown" /\ Dec(e) = "0"}
WaitFor(c, r) ==
    IF ~On("E7") THEN {} ELSE {e \in InFlight(c, r) : On("E8") \/ st[e] # "unknown"}

\* A read of run i differs from the key's current value.
Changed(c, i) ==
    LET l == runs[c][i]
    IN  \/ ChangedIn(c, i)
        \/ Undoes(c, l) /\ l.fl # WaitFor(c, l)
        \/ Undoes(c, l) /\ l.fl = {} /\ l.ul # Undoable(c)
        \/ l.uo # "-" /\ l.uo # Outcome(UndoOf(Head(l.ul)))

\* rollback: a live read of the latest run differs from the key's current
\* value. Reads of a finished case are not live.
RolledBack(c) == Latest(c) # 0 /\ ~Finished(c) /\ Changed(c, Latest(c))

\* settled: a root, a finished case, or a child the latest run of its settled
\* parent declares, that run neither failed nor rolled back.
Settled(c) ==
    \/ Rooted(c)
    \/ /\ Live(c) /\ Latest("P") # 0
       /\ Status("P", LRun("P")) # "failed"
       /\ ~RolledBack("P")
       /\ Spawns("P", LRun("P"))

\* The levels of certainty of a case, each a conjunct on the one before.
\* It stands: settled, and its latest run is neither failed nor rolled back.
\* It is decided: it stands, and its latest run is its base.
Stands(c) == Settled(c) /\ Latest(c) # 0 /\ ~RolledBack(c) /\ Status(c, LRun(c)) # "failed"
Decided(c) == Stands(c) /\ Base(c) = Latest(c)

\* An admission needs a case that stands.
Admits(c) ==
    IF ~On("K4") THEN Settled(c) /\ Latest(c) # 0 ELSE IF ~On("L1") THEN Decided(c) ELSE Stands(c)
ValidDecl(e) == \E c \in Cases : Admits(c) /\ e \in Names(c, LRun(c))

\* What a live case wants for a key: what its latest run names for it, else
\* what it still holds. `WantsOf(c, k, TRUE)` is the rule.
WantsOf(c, k, held) ==
    IF ~Live(c) \/ Latest(c) = 0 THEN {}
    ELSE LET named == {e \in Names(c, LRun(c)) : KeyOf(e) = k}
         IN  IF named # {} \/ ~held THEN named ELSE {e \in Owned(c) : KeyOf(e) = k}

\* A version contends for its key while it is idle.
ContendedBy(e, held) ==
    \E c \in Cases : \E e2 \in WantsOf(c, KeyOf(e), held) \ {e} : st[e2] = "idle"
Contended(e) == ContendedBy(e, On("D2"))
ContendedValid(e) ==
    \E e2 \in Effects \ {e} : KeyOf(e2) = KeyOf(e) /\ ValidDecl(e2) /\ st[e2] = "idle"
Conflict(e) ==
    /\ res[KeyOf(e)] # e
    /\ \/ res[KeyOf(e)] # "none"
       \/ IF On("D1") THEN Contended(e) ELSE ContendedValid(e)

\* The key is a lock that an effect takes with an `attempting` row and gives
\* back with a `retryable` row. A final state keeps it, `compensated` frees
\* it. A failed or an unknown effect f yields it to its reissue e while a
\* valid run declares the reissue (F1, F8, F10). For an unknown effect that
\* run read the operator's decision. A failed effect also yields it to the
\* version an operator's resolution of the key names. An unknown effect
\* yields to its reissue alone.
Reissued(f) == \E r \in Effects : ReissueOf(r) = f /\ ValidDecl(r)
GaveUp(f) == (st[f] = "failed" /\ On("F1")) \/ (st[f] = "unknown" /\ On("F8"))
Chosen(e) == res[KeyOf(e)] = e
Yields(f, e) ==
    \/ GaveUp(f) /\ Reissued(f) /\ (On("F10") => ReissueOf(e) = f)
    \/ st[f] = "failed" /\ (IF On("FR") THEN Chosen(e) ELSE ~Conflict(e))
    \/ st[f] = "unknown" /\ ~On("FRU") /\ Chosen(e)
\* An undo of f may write, or may have written.
UndoInFlight(f) == f \in HasUndo /\ st[UndoOf(f)] \in {"attempting", "unknown"}
\* An orphan of an `update=` key that a live case replaces with another
\* version, confirmed, not committed and not kept by a finished parent: the
\* version updates it in place.
\* An effect is not updated while an undo of it is in flight or `unknown`.
Updates(f, e) ==
    /\ KeyOf(f) \in UpdKeys /\ f \in Effects /\ e \in Effects /\ f # e
    /\ KeyOf(e) = KeyOf(f) /\ State(f) = "confirmed" /\ ~Committed(f) /\ ~OwnedAny(f)
    /\ ~KeptByParent(f)
    /\ On("UU") => ~UndoInFlight(f)
    /\ \E c \in Cases : Live(c) /\ Latest(c) # 0 /\ e \in Names(c, LRun(c))
\* An admitted update keeps its replacement, whatever the cases declare after,
\* until it fails: the outbox row of its admission records it.
UpdateAdmitted(f) == \E e \in Effects : repl[e] = f /\ st[e] \in {"attempting", "unknown"}
UpdatedAway(f) == (\E e \in Effects : Updates(f, e)) \/ UpdateAdmitted(f)
Holds(f) ==
    /\ State(f) \notin {"idle", "compensated"} /\ (On("FK") \/ st[f] # "failed")
    /\ ~(On("EK") /\ Ended(f)) /\ ~UpdatedAway(f)
Blocks(f, e) == f # e /\ KeyOf(f) = KeyOf(e) /\ Holds(f) /\ ~Yields(f, e)
KeyFree(e) == On("K") => \A f \in All : ~Blocks(f, e)

\* orphaned: in flight or confirmed, no live case owns it, held declarations
\* included, it is not committed, and no finished parent keeps it.
OrphanedBy(e, Kp(_)) ==
    /\ State(e) \in {"attempting", "confirmed"} /\ ~OwnedAny(e)
    /\ ~(On("CM") /\ Committed(e)) /\ ~Kp(e)
Orphaned(e) == OrphanedBy(e, KeptByParent)

\* Two effects are related when one case declared both. The table, or with C2
\* off the runs maintenance has kept.
Related(a, b) ==
    IF On("C2") THEN \E c \in Cases : <<a, c>> \in decl /\ <<b, c>> \in decl
    ELSE \E c \in Cases : \E i, j \in Kept(c) : a \in Names(c, runs[c][i]) /\ b \in Names(c, runs[c][j])
Pos(e) == CHOOSE i \in 1..Len(conf) : conf[i] = e
Later(n, o) == Pos(n) > Pos(o)

\* The undo case of an orphan: confirmed, with a declared undo, and no related
\* orphan with an undo is in flight or was confirmed later.
\* An orphan that a live case replaces under an `update=` key gets no undo.
HasSuccessor(e) ==
    /\ KeyOf(e) \in UpdKeys
    /\ \E c \in Cases : Live(c) /\ \E e2 \in Owned(c) \cap Effects : e2 # e /\ KeyOf(e2) = KeyOf(e)
Replacing(e) == On("UP") /\ HasSuccessor(e)
UndoWantedBy(e, Kp(_)) ==
    /\ State(e) = "confirmed" /\ e \in HasUndo /\ OrphanedBy(e, Kp) /\ ~Replacing(e)
    /\ \A n \in Effects \ {e} :
        (n \in HasUndo /\ OrphanedBy(n, Kp) /\ Related(n, e)) => (State(n) = "confirmed" /\ ~Later(n, e))
UndoWanted(e) == UndoWantedBy(e, KeptByParent)

\* Every case that asked for the effect, itself or through a child (C3). The
\* child rows of the table, or with C3V off the runs maintenance has kept.
Declarers(e) == {c \in Cases : <<e, c>> \in decl}
Askers(e) == Declarers(e) \cup (IF <<"C", "P">> \in decl /\ <<e, "C">> \in decl THEN {"P"} ELSE {})
ParentSeen ==
    IF On("C3V") THEN <<"C", "P">> \in decl ELSE \E i \in Kept("P") : Spawns("P", runs["P"][i])
Waited(e) ==
    Declarers(e) \cup (IF On("C3") /\ ParentSeen /\ <<e, "C">> \in decl THEN {"P"} ELSE {})
Quiet(e) == \A c \in Askers(e) : Live(c) => Decided(c)
UndoWait(e) ==
    \A c \in Waited(e) :
        Live(c) => IF ~On("L2") THEN Stands(c) ELSE IF ~On("L3") THEN Base(c) = Latest(c) ELSE Decided(c)
UndoAdmissible(e) == UndoWanted(e) /\ (On("C1") => UndoWait(e))

\* The asked arm of the undo rule, for `ctx.undo()` and every undo a case
\* declares for an effect it owns. `X` is the cases that ask for the undo.
\* The wait leaves them out, and counts a parent only through a child that
\* does not ask. `strict` counts the parent through every child.
AskedWaited(e, X, strict) ==
    LET D == Declarers(e) \ X
    IN  D \cup (IF <<"C", "P">> \in decl /\ <<e, "C">> \in decl /\ ("C" \in D \/ strict)
                THEN {"P"} \ X ELSE {})
\* No effect with an undo that an asking case owns is in flight or was
\* confirmed later.
AskedOrder(e, X) ==
    \A n \in (Effects \cap HasUndo) \ {e} :
        (\E c \in X : n \in Owned(c))
            => st[n] # "attempting" /\ ~(State(n) = "confirmed" /\ Later(n, e))
AskedReady(e, X, wait, order) ==
    /\ State(e) = "confirmed" /\ e \in HasUndo /\ X # {}
    /\ wait => \A c \in AskedWaited(e, X, FALSE) : Live(c) => Decided(c)
    /\ order => AskedOrder(e, X)

\* A case asks for the undo of e: its latest run names the undo, and the
\* case stands. With E4 off a held declaration of the undo asks.
AsksUndo(c, e) ==
    IF On("E4") THEN Admits(c) /\ UndoOf(e) \in Names(c, LRun(c)) ELSE UndoOf(e) \in Owned(c)
\* An effect may be undone at the request of its owners: it is confirmed,
\* every case that owns it asks for the undo, and every other asker is
\* decided. The order is in the reads of `ctx.undo()`: a run that asks stands
\* only while nothing its case owns is in flight and the target is the newest
\* entry of `undoable:`.
AskedUndo(e) ==
    LET X == {c \in Cases : AsksUndo(c, e)}
    IN  /\ On("E0")
        /\ AskedReady(e, X, FALSE, FALSE)
        /\ On("E3") => \A c \in Cases : e \in Owned(c) => c \in X
        /\ On("E6") =>
              \A c \in AskedWaited(e, IF On("E1") THEN X ELSE {}, ~On("E2")) : Live(c) => Decided(c)

\* admissible: the one test before a request for an effect known not to have
\* written. An undo is an effect. It is wanted while its target is an orphan
\* that may be undone, or while the owners of its target ask for it. An
\* effect that is not idle is never admissible (F9).
Wanted(a) ==
    IF a \in Undos
    THEN /\ UndoAdmissible(Target(a)) \/ AskedUndo(Target(a))
         /\ On("UA") => ~UpdateAdmitted(Target(a))
    ELSE (On("H") => ValidDecl(a)) /\ ~Conflict(a)
Ready(a) == st[a] = "idle" \/ (~On("F9") /\ GaveUp(a) /\ Reissued(a))
\* The gate condition of an obligation (DD37): no commit of an obligation is
\* admitted while another effect recorded for it is `attempting` or
\* `confirmed`, or `unknown` unless the commit is the reissue of that effect an
\* operator chose. A `failed` effect did not write and blocks nothing.
CommitsNow(a) == \E c \in Cases : Admits(c) /\ a \in Names(c, LRun(c)) /\ IsCommit(c, a)
OblHolds(g, a) ==
    /\ g # a
    /\ \/ st[g] \in {"attempting", "confirmed"}
       \/ st[g] = "unknown" /\ ~(On("OU") /\ ReissueOf(a) = g /\ Dec(g) = "reissue")
OblBlocked(a) == On("OG") /\ a \in Obl /\ CommitsNow(a) /\ \E g \in Recorded("o") : OblHolds(g, a)
Admissible(a) == Ready(a) /\ Wanted(a) /\ KeyFree(a) /\ ~OblBlocked(a)

\* An attempt whose request this process did not send or did not see answered.
Uncertain(a) == st[a] = "attempting" /\ a \notin fresh
\* The window of an effect. A NotIdempotent action has an empty one.
InWindow(a) == a \notin NonIdem /\ a \notin expired

\* The agenda. A finished case is decided, so only an unfinished case is
\* acceptable. The conjunct is stated for the config with A1 off.
Due(c) == Live(c) /\ ~Finished(c) /\ (Latest(c) = 0 \/ RolledBack(c))
\* A timed wait: pending on its timer alone, read with a deadline after its
\* `read_at`. `TimedWaitIs` spells it out for the properties.
TimedWait(r) == Waits(r) /\ (On("TN") => ~Raced(r)) /\ (On("TP") => r.dl > r.ra)
TimedWaitIs(r) == Waits(r) /\ ~Raced(r) /\ r.dl > r.ra
Acceptable(c) ==
    /\ Stands(c) /\ ~Decided(c) /\ ~Finished(c)
    /\ Status(c, LRun(c)) = "done" \/ TimedWait(LRun(c))
SealableStep(c) ==
    /\ HasStep(c) /\ Settled(c) /\ ~Finished(c) /\ Latest(c) # 0
    /\ SSealRun = 0 /\ Executed(c, LRun(c)) /\ LRun(c).y = world["y"]
Offered(c, s) == IF s = "" THEN Acceptable(c) ELSE SealableStep(c)

\* stale_runs: the kept runs that are not owning runs. The run a scope
\* acceptance names is kept: the seal's output is read from it (M2). So is
\* the newest done run, which the outcome of the case reads (M3).
Stale(c, i) ==
    /\ i \in Kept(c) \ OwningRuns(c) /\ (On("M2") => ~(c = "P" /\ i = sseal))
    /\ On("TO") => i # NewestDone(c)

\* What the runtime may record in `commitments`: a commit time that passed,
\* and a conversion.
TimeDue(e) ==
    /\ e \in Timed /\ e \notin cmts /\ State(e) \in {"attempting", "confirmed"}
    /\ IF On("CD") THEN OwnDeclared(e, FALSE) /\ ~UndoStarted(e)
       ELSE \E c \in Cases : \E i \in Kept(c) :
               e \in Names(c, runs[c][i]) /\ Status(c, runs[c][i]) \in {"done", "pending"}
Convertible(e) ==
    /\ e \notin cmts /\ Sent(e)
    /\ IF On("CS") THEN \E c \in Cases : Admits(c) /\ e \in Names(c, LRun(c)) /\ IsCommit(c, e)
       ELSE OwnDeclared(e, TRUE)
    /\ On("CV") => ~UndoStarted(e)

----------------------------------------------------------------------------
\* What the properties mean, written from the base facts.

\* Every read the run made matches now, and its step output is the sealed one.
Current(c, r) ==
    /\ r.v = world[InKey(c)]
    /\ r.ob = "-" \/ r.ob = OblEntry(OblRead(c, EffVal(c, r)))
    /\ r.ai = "-" \/ r.ai = TrueIssue(c)
    /\ r.oc = "-" \/ r.oc = Outcome(AwEff(c, r))
    /\ r.d = "-" \/ r.d = Dec(AwEff(c, r))
    /\ r.ro = "-" \/ r.ro = Outcome("r")
    /\ HasStep(c) => IF SSealRun # 0 THEN Sout(c, r) = SSealOut ELSE r.y = world["y"]
    /\ Undoes(c, r) => r.fl = InFlight(c, r)
    /\ (Undoes(c, r) /\ r.fl = {}) => r.ul = Undoable(c)
    /\ r.uo = "-" \/ r.uo = Outcome(UndoOf(Head(r.ul)))
    /\ r.tk = "-" \/ r.tk = TimerKey(c)
    /\ r.t2 = "-" \/ r.t2 = Timer2Key(c)
    /\ r.rw = "-" \/ r.rw = world["w"]
\* The newest run of a live settled unfinished case is current.
CurrentNow(c) ==
    /\ Top(c) # 0 /\ ~Finished(c) /\ Live(c) /\ Settled(c) /\ Current(c, runs[c][Top(c)])
\* ... and it is done or a timed wait.
ValidNow(c) ==
    /\ CurrentNow(c)
    /\ Status(c, runs[c][Top(c)]) = "done" \/ TimedWaitIs(runs[c][Top(c)])
\* The newest run of a live settled case names the effect, is current and did
\* not fail. For a finished case the sealed run names it.
NamedNow(c, a) ==
    IF Finished(c) THEN a \in Names(c, runs[c][Base(c)])
    ELSE /\ Live(c) /\ Settled(c) /\ Top(c) # 0
         /\ Current(c, runs[c][Top(c)])
         /\ Status(c, runs[c][Top(c)]) # "failed"
         /\ a \in Names(c, runs[c][Top(c)])
TrulyWanted(e) == \E c \in Cases : NamedNow(c, e)
\* Run r read what run q read, outside the keys W. A run that waits reads
\* nothing after its wait, so the reads before it are compared.
SameOutside(r, q, W) ==
    /\ r.v = q.v /\ r.ss = q.ss /\ r.y = q.y /\ r.t2 = q.t2 /\ r.pk = q.pk
    /\ "t" \notin W => r.tk = q.tk
    /\ "w" \notin W => r.rw = q.rw
\* An effect, or the next issue of one, that left `owned` at the acceptance
\* of a pending run is attempted before that run's deadline, on the word of
\* the latest run of its case, which read what the accepted run read
\* outside the keys it waited on.
WaitResent(a) ==
    \E w \in waits :
        /\ now < w.d /\ (a \in w.e \/ ReissueOf(a) \in w.e)
        /\ Admits(w.c) /\ a \in Names(w.c, LRun(w.c))
        /\ SameOutside(LRun(w.c), w.r, w.w)
\* The cases whose newest run asks for the undo of e, in that sense.
Askings(e) == {c \in Cases : NamedNow(c, UndoOf(e))}
\* Every asker of e that still exists is decided, except a case that asks for
\* the undo, and a parent counted only through such a case.
UndoQuiet(e) == \A c \in AskedWaited(e, Askings(e), FALSE) : Live(c) => Decided(c)
\* For a target no case owns: an orphan one case declared with it is in
\* flight or was confirmed later. For a target a case owns: an effect with an
\* undo that a case asking for the undo owns is.
OutOfOrder(e) ==
    IF OwnedAny(e) THEN ~AskedOrder(e, Askings(e))
    ELSE \E n \in Effects \ {e} :
            /\ Orphaned(n) /\ n \in HasUndo
            /\ \E c \in Cases : <<n, c>> \in decl /\ <<e, c>> \in decl
            /\ ~(State(n) = "confirmed" /\ ~Later(n, e))
\* What an `attempting` row written now for an idle effect would break. For
\* an undo: an asker of its target is undecided, the order, or a case owns
\* its target and does not ask for the undo. For an effect:
\* no standing run wants it, its key is contested, another effect of its key
\* is between two attempts and still valid and unconflicted, another effect
\* of its key is `unknown` and no operator chose this one as its reissue, or
\* another effect of its key is `failed` and this one is neither its reissue
\* nor the version an operator's resolution names. For an undo, also: its
\* target is committed, a finished parent keeps its target and no case asks,
\* or its target is an orphan a live case replaces under an `update=` key.
Breaks(a) ==
    IF a \in Undos
    THEN (IF UndoQuiet(Target(a)) THEN {} ELSE {"undoUndecided"})
         \cup (IF OutOfOrder(Target(a)) THEN {"undoOrder"} ELSE {})
         \cup (IF \E c \in Cases : Target(a) \in Owned(c) /\ c \notin Askings(Target(a))
               THEN {"undoUnasked"} ELSE {})
         \cup (IF Committed(Target(a)) THEN {"undoCommitted"} ELSE {})
         \cup (IF ParentKeeps(Target(a)) /\ Askings(Target(a)) = {} THEN {"undoKept"} ELSE {})
         \cup (IF ~OwnedAny(Target(a)) /\ HasSuccessor(Target(a)) THEN {"undoReplaced"} ELSE {})
    ELSE (IF TrulyWanted(a) THEN {} ELSE {"heldAdmission"})
         \cup (IF res[KeyOf(a)] # a /\ ContendedBy(a, TRUE) THEN {"contested"} ELSE {})
         \cup (IF \E g \in Effects \ {a} :
                    /\ KeyOf(g) = KeyOf(a) /\ st[g] = "idle" /\ natt[g] > 0
                    /\ ValidDecl(g) /\ ~Conflict(g)
               THEN {"tookKey"} ELSE {})
         \cup (IF \E f \in Effects \ {a} :
                    /\ KeyOf(f) = KeyOf(a) /\ st[f] = "unknown"
                    /\ ~(ReissueOf(a) = f /\ world["u"] = "reissue")
               THEN {"unchosen"} ELSE {})
         \cup (IF \E f \in Effects \ {a} :
                    /\ KeyOf(f) = KeyOf(a) /\ st[f] = "failed" /\ ~Ended(f)
                    /\ ReissueOf(a) # f /\ res[KeyOf(a)] # a
               THEN {"failedKey"} ELSE {})
         \cup (IF WaitResent(a) THEN {"waitResent"} ELSE {})

----------------------------------------------------------------------------
Init ==
    /\ world = [k \in {"x", "y", "z", "u", "w", "q"} |-> "0"]
    /\ runs = [c \in Cases |-> <<>>]
    /\ base = [c \in Cases |-> 0]
    /\ sseal = 0
    /\ decl = {}
    /\ st = [a \in All |-> "idle"]
    /\ natt = [a \in All |-> 0]
    /\ expired = {}
    /\ conf = <<>>
    /\ res = [k \in Keys |-> "none"]
    /\ stopped = {} /\ cmts = {} /\ upd = {} /\ repl = [e \in Effects |-> "none"] /\ ended = {} /\ cadm = {}
    /\ up = TRUE
    /\ inv = [c \in Cases |-> IdleInv]
    /\ slr = [c \in Cases |-> [s \in Scopes |-> 0]]
    /\ fresh = {}
    /\ applied = [a \in All |-> 0]
    /\ sent = {}
    /\ dirty = {}
    /\ wasValid = [c \in Cases |-> {}]
    /\ bad = {}
    /\ flips = 0 /\ crashes = 0 /\ losts = 0 /\ ufails = 0 /\ resolves = 0
    /\ now = 0 /\ waitChecked = {} /\ waits = {}

----------------------------------------------------------------------------
\* The environment.

\* The history of valid runs, kept by every step.
Hist == wasValid' = [c \in Cases |-> wasValid[c] \cup (IF ValidNow(c)' THEN {Top(c)'} ELSE {})]

\* An input changes.
Flip(k) ==
    /\ flips < MaxFlips
    /\ world' = [world EXCEPT ![k] = Other(world[k])]
    /\ flips' = flips + 1
    /\ UNCHANGED <<durable, outbox, res, stopped, up, memory, applied, sent, dirty, bad,
                   crashes, losts, ufails, resolves>>
    /\ UNCHANGED timer
    /\ Hist

\* The window of e closes. It opens at the first `attempting` row after the
\* newest `retryable` row. It does not close between a passed window check
\* and the delivery of the request (assumption H5). The window of an effect
\* that is not `attempting` is not modelled: no step reads it.
Expire(e) ==
    /\ InWindow(e) /\ st[e] = "attempting" /\ e \notin fresh
    /\ expired' = expired \cup {e}
    /\ UNCHANGED <<world, durable, st, natt, conf, cmts, upd, repl, ended, cadm, res, stopped, up, memory, applied, sent,
                   dirty, bad, counts>>
    /\ UNCHANGED timer
    /\ Hist

\* The clock moves. Not fair: it may stop anywhere up to MaxNow.
Tick ==
    /\ UseTimer /\ now < MaxNow
    /\ now' = now + 1
    /\ UNCHANGED <<world, durable, outbox, res, stopped, up, memory, applied, sent, dirty, bad, counts,
                   waitChecked, waits>>
    /\ Hist

\* An operator decides on "e", which is `unknown`: reissue it, take it as
\* done, or abandon it. The decision is a fact: one per effect, never taken
\* back.
Decide(ch) ==
    /\ MaxPermits > 0 /\ world["u"] = "0"
    /\ "e" \in Effects /\ st["e"] = "unknown"
    /\ ch = "reissue" => "r" \in Effects
    /\ world' = [world EXCEPT !["u"] = ch]
    /\ UNCHANGED <<durable, outbox, res, stopped, up, memory, applied, sent, dirty, bad, counts>>
    /\ UNCHANGED timer
    /\ Hist

\* An operator resolves a conflict on a key.
Resolve(k, e) ==
    /\ resolves < MaxResolves
    /\ KeyOf(e) = k /\ res[k] = "none"
    /\ res' = [res EXCEPT ![k] = e]
    /\ resolves' = resolves + 1
    /\ UNCHANGED <<world, durable, outbox, stopped, up, memory, applied, sent, dirty, bad,
                   flips, crashes, losts, ufails>>
    /\ UNCHANGED timer
    /\ Hist

\* A case departs (its row left and its grace passed) or an operator stops
\* it. A finished case is left as it is by either: `cases` keeps it.
Stop(c) ==
    /\ c \in Leavers /\ c \notin stopped
    /\ stopped' = stopped \cup {c}
    /\ UNCHANGED <<world, durable, outbox, res, up, memory, applied, sent, dirty, bad, counts>>
    /\ UNCHANGED timer
    /\ Hist

\* The commit time of a maintained effect passes, and the runtime records it
\* in `commitments`: for an effect that an owning run of a live case, done or
\* pending, declares, and whose undo has not started. With CD off: for an
\* effect that any kept done or pending run declares.
CommitDue(e) ==
    /\ up /\ TimeDue(e)
    /\ cmts' = cmts \cup {e}
    /\ UNCHANGED <<world, durable, st, natt, expired, conf, upd, repl, ended, cadm, res, stopped, up, memory, applied,
                   sent, dirty, bad, counts>>
    /\ UNCHANGED timer
    /\ Hist

\* A conversion: an effect already past the gate that the latest run of a
\* case that stands declares with `ctx.commit`. The runtime records it, with
\* CV only while the undo of the effect has not started. With CS off: an
\* effect that any owning run of a live case commits.
Convert(e) ==
    /\ up /\ Convertible(e)
    /\ cmts' = cmts \cup {e}
    /\ bad' = bad \cup (IF \E c \in Cases : NamedNow(c, e) /\ IsCommit(c, e) THEN {} ELSE {"heldCommit"})
    /\ UNCHANGED <<world, durable, st, natt, expired, conf, upd, repl, ended, cadm, res, stopped, up, memory, applied,
                   sent, dirty, counts>>
    /\ UNCHANGED timer
    /\ Hist

\* The process dies. What it held in memory is gone. An attempt it had
\* written and not seen answered is uncertain from here on.
Crash ==
    /\ up /\ crashes < MaxCrashes
    /\ up' = FALSE
    /\ crashes' = crashes + 1
    /\ inv' = [c \in Cases |-> IdleInv]
    /\ slr' = [c \in Cases |-> [s \in Scopes |-> 0]]
    /\ dirty' = dirty \cup fresh
    /\ fresh' = {}
    /\ UNCHANGED <<world, durable, outbox, res, stopped, applied, sent, bad, flips, losts, ufails, resolves>>
    /\ UNCHANGED timer
    /\ Hist

\* A new process starts. Recovery is the loops themselves: every loop reads
\* the durable state it acts on.
Start ==
    /\ ~up
    /\ up' = TRUE
    /\ UNCHANGED <<world, durable, outbox, res, stopped, memory, applied, sent, dirty, bad, counts>>
    /\ UNCHANGED timer
    /\ Hist

----------------------------------------------------------------------------
\* K1 Record. The Invoker.

\* The read transaction: one read_at, the case is due, and the snapshot.
Begin(c) ==
    /\ up /\ inv[c].st = "idle" /\ Len(runs[c]) < MaxRuns
    /\ Due(c) \/ (StaleDispatch /\ Live(c) /\ ~Finished(c))
    \* Each read is bound to its value by a quantifier over a set of one.
    /\ \E v \in {world[InKey(c)]} :
       \E ss \in {IF ~HasStep(c) THEN "none" ELSE IF SSealRun # 0 THEN SSealOut ELSE "absent"} :
       \E t2 \in {IF TimerRead(c, v) /\ FiredP /\ c = "P" THEN Timer2Key(c) ELSE "-"} :
       \E tk \in {IF TimerRead(c, v) /\ t2 # "present" THEN TimerKey(c) ELSE "-"} :
       \E rt \in {[IdleInv EXCEPT !.st = "run", !.v = v, !.ss = ss,
                                   !.y = IF ss = "absent" THEN world["y"] ELSE "none",
                                   !.ra = now, !.dl = IF tk # "-" THEN DlOf(c, v) ELSE 0,
                                   !.tk = tk, !.t2 = t2,
                                   !.rw = IF tk # "-" /\ RaceP /\ c = "P" THEN world["w"] ELSE "-"]} :
       \E rp \in {[rt EXCEPT !.pk = IF ~(PeekP /\ c = "P") THEN "-"
                                   ELSE IF HasStep(c) /\ ss # "absent" THEN SSealPk ELSE HeldPk(c)]} :
       \E rb \in {[rp EXCEPT !.ob = IF ~Reached(rp) \/ OblRead(c, EffVal(c, rp)) = "none" THEN "-"
                                   ELSE OblEntry(OblRead(c, EffVal(c, rp)))]} :
       \E r0 \in {[rb EXCEPT !.ai = IF Reached(rb) /\ "e" \in Subst(c, rb) THEN Issue(c) ELSE "-"]} :
       \E r1 \in {[r0 EXCEPT !.oc = IF AwEff(c, r0) = "none" THEN "-" ELSE Outcome(AwEff(c, r0))]} :
       \E r2 \in {[r1 EXCEPT !.d = IF Asks(c, r1) THEN Dec(AwEff(c, r1)) ELSE "-"]} :
       \E r3 \in {[r2 EXCEPT !.ro = IF Asks(c, r2) /\ Reissues(c, r2) THEN Outcome("r") ELSE "-"]} :
       \E r4 \in {[r3 EXCEPT !.fl = IF Undoes(c, r3) THEN WaitFor(c, r3) ELSE {}]} :
       \E ul \in {IF Undoes(c, r4) /\ r4.fl = {} THEN Undoable(c) ELSE <<>>} :
           inv' = [inv EXCEPT ![c] =
                      [r4 EXCEPT !.ul = ul,
                                 !.uo = IF ul = <<>> THEN "-" ELSE Outcome(UndoOf(Head(ul)))]]
    /\ UNCHANGED <<world, durable, outbox, res, stopped, up, slr, fresh, applied, sent, dirty,
                   bad, counts>>
    /\ UNCHANGED timer
    /\ Hist

\* The write transaction: the run, its intents, and one row of `declared` per
\* effect, per undo and per child. It reads nothing and accepts nothing. `late` is
\* history: the run is recorded after its case sealed, or after S sealed with
\* an output it did not use.
Record(c) ==
    /\ up /\ inv[c].st = "run"
    /\ LET t == inv[c]
           r == [v |-> t.v, ss |-> t.ss, y |-> t.y, ai |-> t.ai, oc |-> t.oc, d |-> t.d,
                 ro |-> t.ro, fl |-> t.fl, ul |-> t.ul, uo |-> t.uo,
                 ra |-> t.ra, dl |-> t.dl, tk |-> t.tk, t2 |-> t.t2, rw |-> t.rw, pk |-> t.pk, ob |-> t.ob,
                 gone |-> FALSE, late |-> FALSE, lost |-> FALSE]
           late == Finished(c) \/ (HasStep(c) /\ SSealRun # 0 /\ Sout(c, r) # SSealOut)
       IN  /\ runs' = [runs EXCEPT ![c] = Append(@, [r EXCEPT !.late = late])]
           /\ decl' = decl \cup {<<e, c>> : e \in Names(c, r)}
                           \cup (IF Spawns(c, r) THEN {<<"C", c>>} ELSE {})
           /\ base' = IF /\ ~Finished(c)
                          /\ \/ ~On("A2") /\ Status(c, r) = "done"
                             \/ ~On("TR") /\ TimedWait(r)
                       THEN [base EXCEPT ![c] = Len(runs[c]) + 1] ELSE base
    /\ inv' = [inv EXCEPT ![c] = IdleInv]
    /\ UNCHANGED <<world, sseal, outbox, res, stopped, up, slr, fresh, applied, sent, dirty, bad, counts>>
    /\ UNCHANGED timer
    /\ Hist

----------------------------------------------------------------------------
\* K7 Settle. One handler per case accepts a run, for its body or for a scope.

\* The recheck: one read, strictly after the run was recorded. The verdict
\* is held in memory.
Check(c, s) ==
    /\ up /\ slr[c][s] = 0
    /\ On("B2") => \A s2 \in Scopes : slr[c][s2] = 0
    /\ Offered(c, s)
    /\ slr' = [slr EXCEPT ![c][s] = Latest(c)]
    /\ UNCHANGED <<world, durable, outbox, res, stopped, up, inv, fresh, applied, sent, dirty,
                   bad, counts>>
    /\ waitChecked' = IF s = "" /\ Status(c, LRun(c)) = "pending" /\ Latest(c) = Top(c) /\ CurrentNow(c)
                     THEN waitChecked \cup {<<c, Latest(c), now>>} ELSE waitChecked
    /\ UNCHANGED <<now, waits>>
    /\ Hist

\* The write: one row of `accepted`. It reads nothing. The acceptance of the
\* body of a run that asked to end the case is the case seal.
Write(c, s) ==
    /\ up /\ slr[c][s] # 0
    /\ base' = IF s = "" THEN [base EXCEPT ![c] = slr[c][s]] ELSE base
    /\ sseal' = IF s = "S" THEN slr[c][s] ELSE sseal
    /\ slr' = [slr EXCEPT ![c][s] = 0]
    /\ UNCHANGED <<world, runs, decl, outbox, res, stopped, up, inv, fresh, applied, sent, dirty,
                   bad, counts>>
    /\ UNCHANGED <<now, waitChecked>>
    \* History for O8, read after the write: what the acceptance of a pending run withdrew.
    /\ waits' = IF s = "" /\ Status(c, runs[c][slr[c][s]]) = "pending"
                THEN LET r == runs[c][slr[c][s]]
                     IN  waits \cup {[c |-> c, r |-> r, w |-> WaitKeys(r), d |-> r.dl,
                                       e |-> (Owned(c) \ Owned(c)') \cap Effects]}
                ELSE waits
    /\ Hist

\* Maintenance deletes one stale run.
Maintain(c, i) ==
    /\ up /\ Stale(c, i)
    /\ runs' = [runs EXCEPT ![c][i].gone = TRUE]
    /\ UNCHANGED <<world, base, sseal, decl, outbox, res, stopped, up, memory, applied, sent,
                   dirty, bad, counts>>
    /\ UNCHANGED timer
    /\ Hist

\* A step output is stored as an object, shared by every run that recorded the
\* same output. Maintenance deletes the object of an output no kept run holds,
\* and every run that held it loses it (`lost`). The run a scope acceptance
\* names is kept (M2), and so are its objects (M4).
ObjectKept(v) ==
    \E c \in Cases : \E i \in 1..Len(runs[c]) :
        /\ ~runs[c][i].gone /\ runs[c][i].y = v
        /\ On("M4") \/ ~(c = "P" /\ i = sseal)
MaintainObject(v) ==
    /\ up /\ UseStep /\ v # "-" /\ ~ObjectKept(v)
    /\ \E c \in Cases : \E i \in 1..Len(runs[c]) : runs[c][i].y = v /\ ~runs[c][i].lost
    /\ runs' = [c \in Cases |-> [i \in 1..Len(runs[c]) |->
                    IF runs[c][i].y = v THEN [runs[c][i] EXCEPT !.lost = TRUE] ELSE runs[c][i]]]
    /\ UNCHANGED <<world, base, sseal, decl, outbox, res, stopped, up, memory, applied, sent,
                   dirty, bad, counts>>
    /\ UNCHANGED timer
    /\ Hist

----------------------------------------------------------------------------
\* K5 Gate. One handler per key. Every step reads the outbox state it acts on.
\* K6 Compensate. The undo of an orphan is an effect and takes the same steps.

\* Attempt: the `attempting` row that precedes every request.
\*  - For an effect known not to have written, idle: it is admissible. The
\*    first request and a retry are this one case.
\*  - For an uncertain effect: its window is open. Else it ends `unknown`.
Attempt(a) ==
    /\ up
    /\ \/ /\ Admissible(a) \/ (st[a] = "idle" /\ natt[a] > 0 /\ ~RuleOn(a, "F2", "UF2"))
          /\ st' = [st EXCEPT ![a] = "attempting"]
          /\ natt' = [natt EXCEPT ![a] = Count(@)]
          /\ fresh' = fresh \cup {a}
          \* The admission records a commit, and the effect an update replaces.
          /\ LET commit == /\ a \in Effects /\ st[a] = "idle"
                           /\ \E c \in Cases : Admits(c) /\ a \in Names(c, LRun(c)) /\ IsCommit(c, a)
             IN  /\ cmts' = IF On("CA") /\ commit THEN cmts \cup {a} ELSE cmts
                 /\ cadm' = IF commit THEN cadm \cup {a} ELSE cadm
          /\ repl' = IF a \in Effects /\ \E f \in Effects : Updates(f, a)
                     THEN [repl EXCEPT ![a] = CHOOSE f \in Effects : Updates(f, a)]
                     ELSE [repl EXCEPT ![a] = "none"]
          \* The admission records the ended effects of its key.
          /\ ended' = IF On("ES") /\ a \in Effects
                      THEN ended \cup {f \in Effects \ {a} : KeyOf(f) = KeyOf(a) /\ EndedNow(f)}
                      ELSE ended
          /\ bad' = bad \cup Breaks(a)
                        \cup (IF Wanted(a) /\ KeyFree(a) THEN {} ELSE {"staleRetry"})
       \/ /\ Uncertain(a)
          /\ IF (On("W") => InWindow(a)) /\ (RuleOn(a, "F3", "UF3") \/ natt[a] < MaxAttempts)
             THEN /\ fresh' = fresh \cup {a}
                  /\ natt' = [natt EXCEPT ![a] = Count(@)]
                  /\ bad' = IF a \in dirty \/ (Wanted(a) /\ KeyFree(a)) THEN bad
                            ELSE bad \cup {"staleResume"}
                  /\ UNCHANGED <<st, repl, ended, cmts, cadm>>
             ELSE /\ st' = [st EXCEPT ![a] = "unknown"]
                  /\ UNCHANGED <<natt, fresh, bad, repl, ended, cmts, cadm>>
    /\ UNCHANGED <<world, durable, expired, conf, upd, res, stopped, up, inv, slr, applied, sent, dirty,
                   counts>>
    /\ UNCHANGED timer
    /\ Hist

\* Send: the request reaches the target and its answer is recorded, or is
\* lost. A target inside the window that already wrote writes nothing and
\* replays ok. A refusal says that this request did not write, and nothing
\* about an earlier one: a target may refuse a request for an effect it
\* already wrote (assumption H5). The `confirmed` row of an undo is what
\* compensates its target. A `retryable` refusal with an attempt left puts the
\* effect back where it was before the request: idle, or uncertain. Any other
\* refusal ends it: `failed` when every request was answered, `unknown`
\* otherwise. With F6 off a clean refusal writes no row, and the next reader
\* sees an uncertain attempt. The answer `unknown` says that this request may
\* have written: the effect is uncertain from here on, and with no attempt
\* left it ends `unknown`. It is bounded like a lost response.
Send(a) ==
    /\ up /\ st[a] = "attempting" /\ a \in fresh
    /\ sent' = sent \cup {a}
    /\ fresh' = fresh \ {a}
    /\ LET dedup == applied[a] > 0 /\ InWindow(a)
           unc == a \in dirty /\ On("U")
           left == natt[a] < MaxAttempts
           end == IF unc THEN "unknown" ELSE "failed"
           \* The refusals of the undos are bounded.
           refused == /\ a \in Undos => ufails < MaxUndoFails
                      /\ ufails' = IF a \in Undos THEN ufails + 1 ELSE ufails
       IN  \/ /\ applied' = IF dedup THEN applied ELSE [applied EXCEPT ![a] = Bump(@)]
              /\ st' = [st EXCEPT ![a] = "confirmed"]
              /\ conf' = IF a \in Undos THEN conf ELSE Append(conf, a)
              \* The confirmation of an update compensates the effect it replaced.
              /\ upd' = IF a \in Effects /\ repl[a] # "none" THEN upd \cup {repl[a]} ELSE upd
              /\ UNCHANGED <<dirty, losts, ufails, bad>>
           \/ /\ refused
              /\ IF ~left THEN st' = [st EXCEPT ![a] = end] /\ UNCHANGED bad
                 ELSE IF unc THEN UNCHANGED <<st, bad>>
                 ELSE IF a \in Undos /\ ~On("UR")
                 THEN st' = [st EXCEPT ![a] = "failed"] /\ bad' = bad \cup {"earlyFail"}
                 ELSE IF RuleOn(a, "F6", "UF6")
                 THEN st' = [st EXCEPT ![a] = "idle"] /\ UNCHANGED bad
                 ELSE UNCHANGED <<st, bad>>
              /\ UNCHANGED <<applied, conf, upd, dirty, losts>>
           \/ /\ refused
              /\ st' = [st EXCEPT ![a] = end]
              /\ UNCHANGED <<applied, conf, upd, dirty, losts, bad>>
           \/ /\ losts < MaxLost
              /\ losts' = losts + 1
              /\ dirty' = dirty \cup {a}
              /\ applied' \in IF dedup THEN {applied} ELSE {applied, [applied EXCEPT ![a] = Bump(@)]}
              /\ UNCHANGED <<st, conf, upd, ufails, bad>>
           \/ /\ losts < MaxLost
              /\ losts' = losts + 1
              /\ applied' \in IF dedup THEN {applied} ELSE {applied, [applied EXCEPT ![a] = Bump(@)]}
              /\ IF ~On("UK")
                 THEN \* Read as a `retryable` refusal.
                      /\ st' = [st EXCEPT ![a] = IF ~left THEN end ELSE IF unc THEN @ ELSE "idle"]
                      /\ UNCHANGED <<dirty, bad>>
                 ELSE /\ dirty' = dirty \cup {a}
                      /\ IF left THEN UNCHANGED <<st, bad>>
                         ELSE IF On("UC") THEN st' = [st EXCEPT ![a] = "unknown"] /\ UNCHANGED bad
                         ELSE UNCHANGED st /\ bad' = bad \cup {"uncounted"}
              /\ UNCHANGED <<conf, upd, ufails>>
    /\ expired' = IF st'[a] = "idle" THEN expired \ {a} ELSE expired
    /\ UNCHANGED <<world, durable, natt, cmts, repl, ended, cadm, res, stopped, up, inv, slr, flips, crashes, resolves>>
    /\ UNCHANGED timer
    /\ Hist

----
InvokerStep(c) == Begin(c) \/ Record(c)
SettlerStep(c) == \E s \in Scopes : Check(c, s) \/ Write(c, s)
GateStep(e) == Attempt(e) \/ Send(e)

Next ==
    \/ \E k \in FlipKeys : Flip(k)
    \/ Tick
    \/ \E a \in All : Expire(a) \/ GateStep(a)
    \/ \E e \in Effects : Resolve(KeyOf(e), e)
    \/ (\E ch \in Choices : Decide(ch)) \/ Crash \/ Start
    \/ \E c \in Cases : Stop(c)
    \/ \E e \in Effects : CommitDue(e) \/ Convert(e)
    \/ \E c \in Cases : InvokerStep(c) \/ SettlerStep(c) \/ (\E i \in 1..Len(runs[c]) : Maintain(c, i))
    \/ \E c \in Cases : \E i \in DOMAIN runs[c] : MaintainObject(runs[c][i].y)

Spec == Init /\ [][Next]_vars

\* Every loop of the runtime takes its next step, and a dead runtime restarts.
\* The environment, the operator, crashes and maintenance are not fair.
Fair ==
    /\ WF_vars(Start)
    /\ \A c \in Cases : WF_vars(Begin(c)) /\ WF_vars(Record(c)) /\ WF_vars(SettlerStep(c))
    /\ \A a \in All : WF_vars(GateStep(a))
    /\ \A e \in Effects : WF_vars(Convert(e))
LiveSpec == Spec /\ Fair

----------------------------------------------------------------------------
\* Safety.

TypeOK ==
    /\ world \in [{"x", "y", "z", "u", "w", "q"} -> Vals \cup Choices] /\ world["u"] \in {"0"} \cup Choices
    /\ now \in 0..MaxNow
    /\ \A c \in Cases : Len(runs[c]) <= MaxRuns /\ base[c] \in 0..Len(runs[c])
    /\ sseal \in 0..Len(runs["P"])
    /\ st \in [All -> States] /\ natt \in [All -> 0..MaxAttempts]
    /\ fresh \subseteq All /\ up \in BOOLEAN /\ repl \in [Effects -> Effects \cup {"none"}]
    /\ stopped \subseteq Leavers /\ cmts \subseteq Effects /\ upd \subseteq Effects /\ ended \subseteq Effects

\* S1. A seal never changes: a finished case stays finished with the same
\* sealed run, that run is kept with its content, and the seal of S keeps its
\* run and its output.
SealFinal ==
    [][/\ \A c \in Cases : Finished(c) =>
            Base(c)' = Base(c) /\ runs'[c][Base(c)] = runs[c][Base(c)]
       /\ SSealRun # 0 => SSealRun' = SSealRun /\ SSealOut' = SSealOut]_vars

\* X2. The base of a case only advances.
BaseAdvances == [][\A c \in Cases : base'[c] >= base[c]]_vars

\* S2. The owning run of a finished case is its sealed run, and no other.
CaseSealOwns == \A c \in Cases : Finished(c) => OwningRuns(c) = {Base(c)}

\* An effect for which a request was authorised and that no live case owns.
\* It is `orphaned` and, on top, every unowned effect between two attempts.
Unowned(e) == (State(e) \in {"attempting", "confirmed"} \/ natt[e] > 0) /\ ~OwnedAny(e)

\* S3. No effect of a sealed run is an orphan.
SealedEffectsKept ==
    \A c \in Cases : Finished(c) => \A e \in Names(c, runs[c][Base(c)]) : ~Unowned(e)

\* S4. A finished case stands, exists, and the effects that may be admitted for it
\* are those of its sealed run.
SealedRunIsLive ==
    \A c \in Cases : Finished(c) =>
        Stands(c) /\ Live(c) /\ Names(c, LRun(c)) = Names(c, runs[c][Base(c)])

\* X1. The levels nest: decided, stands, settled, exists.
LevelsNest == \A c \in Cases : (Decided(c) => Stands(c)) /\ (Stands(c) => Settled(c)) /\ (Settled(c) => Live(c))

\* S5. A run recorded after a seal it does not agree with never stands.
NoLateOwner == \A c \in Cases : Latest(c) # 0 /\ LRun(c).late => RolledBack(c)

\* S6. The run that stands for P computed with the sealed output of S.
StepSealRespected ==
    (UseStep /\ SSealRun # 0 /\ Latest("P") # 0 /\ ~RolledBack("P"))
        => Sout("P", LRun("P")) = SSealOut

\* S7. A case seal names a run that was valid, done, latest and settled.
SealedWasValid == \A c \in Cases : Finished(c) => Base(c) \in wasValid[c]

\* O1. An accepted run was valid, done or a timed wait, latest and settled at
\* some instant.
\* Every accepted run is the base when it is accepted, and `wasValid` only
\* grows, so the invariant covers every acceptance.
AcceptedWasValid == \A c \in Cases : base[c] # 0 => base[c] \in wasValid[c]

\* O2. Withdrawal is a decision: an orphan that a live case declared was
\* dropped by a run of that case that was valid, with every later run.
WithdrawalDecided ==
    \A e \in Effects : Unowned(e) =>
        \A c \in Cases : (Live(c) /\ <<e, c>> \in decl) =>
            \E j \in Vis(c) : /\ j \in wasValid[c]
                              /\ \A i \in Vis(c) : i >= j => e \notin Names(c, runs[c][i])

\* O3. A child that no longer exists was dropped by a valid run of its parent.
ChildDropDecided ==
    (<<"C", "P">> \in decl /\ ~Live("C") /\ stopped = {}) =>
        \E j \in Vis("P") : /\ j \in wasValid["P"]
                            /\ \A i \in Vis("P") : i >= j => ~Spawns("P", runs["P"][i])

\* O4 (K4). No `attempting` row is written for an idle effect unless the
\* newest run of a live settled case names it, is current and did not fail.
NoHeldAdmission == "heldAdmission" \notin bad

\* O5 (K4). No `attempting` row is written for an idle undo while a live case
\* that asked for its target, itself or through a child, is undecided. A case
\* whose newest run asks for the undo, is current and did not fail does not
\* count, nor does a parent counted only through such a case.
NoUndoWhileUndecided == "undoUndecided" \notin bad

\* O7. A pending run is accepted only if it waits on its timer alone and, at
\* the instant of its recheck, it was the latest run, current, of a live
\* settled case, and the clock was before its deadline. Stated at the recheck:
\* the write reads nothing, and the clock may pass the deadline before it.
WaitRecheckedBeforeDeadline ==
    \A c \in Cases :
        (base[c] # 0 /\ Status(c, runs[c][base[c]]) = "pending") =>
            LET r == runs[c][base[c]]
            IN  /\ Waits(r) /\ ~Raced(r)
                /\ \E t \in 0..MaxNow : <<c, base[c], t>> \in waitChecked /\ t < r.dl

\* O8. Before the deadline of an accepted pending run, no `attempting` row is
\* written for an idle effect that left `owned` at its acceptance, or for the
\* next issue of one, on the word of a run of its case that read what the
\* accepted run read outside the keys it waited on.
WaitWithdrawalHolds == "waitResent" \notin bad

\* O6 (K4). No `attempting` row is written for an idle undo while a live case
\* owns its target, unless the newest run of every such case names the undo,
\* is current and did not fail, and the case is settled.
NoUnaskedUndo == "undoUnasked" \notin bad

\* G1. A write happened only for an effect the outbox knows was attempted.
AppliedIsRecorded == \A e \in All : applied[e] > 0 => st[e] # "idle" /\ natt[e] > 0

\* G2, G3. At most once, for an empty window and for a nonempty one.
NonIdemAppliedOnce == \A e \in All \cap NonIdem : applied[e] <= 1
IdemAppliedOnce == \A e \in All \ NonIdem : applied[e] <= 1

\* An `unknown` effect whose reissue has taken the key. The operator who chose
\* the reissue accepted that both may have written.
Replaced(f) == st[f] = "unknown" /\ \E e \in Effects : ReissueOf(e) = f /\ st[e] # "idle"

\* G4. The key is a lock: one effect of a key holds it at a time. An effect
\* between two attempts does not hold it, and no effect takes the key while
\* such an effect of its key is still valid and unconflicted.
\* Business keys are claimed among live cases: an effect an ended case keeps,
\* and an orphan being updated in place, hold no key.
KeyExclusive ==
    \A k \in Keys :
        Cardinality({e \in Effects : /\ KeyOf(e) = k /\ ~Replaced(e) /\ ~Ended(e) /\ ~UpdatedAway(e)
                                     /\ State(e) \in {"attempting", "confirmed", "unknown"}}) <= 1
RetryKeepsKey == "tookKey" \notin bad

\* G5. Of the effects of one key, at most one is written, not compensated, not
\* kept by an ended case and not being updated in place.
OneWritePerKey ==
    \A k \in Keys :
        Cardinality({e \in Effects : /\ KeyOf(e) = k /\ ~Replaced(e) /\ ~Ended(e) /\ ~UpdatedAway(e)
                                     /\ applied[e] > 0 /\ ~Compensated(e)}) <= 1

\* G6. The recorded outcome is true. A compensated effect has a `confirmed` row.
OutcomeTruth ==
    \A e \in All : /\ st[e] = "confirmed" => applied[e] >= 1
                   /\ st[e] = "failed" => applied[e] = 0

\* G7. A final row is final, and a compensated effect stays compensated.
FinalIsStable ==
    [][\A e \in All : /\ st[e] \in Final => st'[e] = st[e]
                      /\ State(e) = "compensated" => State(e)' = "compensated"]_vars

\* G8. `unknown` only after an attempt whose outcome the runtime did not see as clean.
UnknownIsHonest == \A e \in All : st[e] = "unknown" => e \in dirty

\* G9. At least once, Idempotent: a final state only after a request, or a closed window.
IdemFinalWasSent == \A e \in All \ NonIdem : st[e] \in Final => e \in sent \/ e \in expired

\* G10. No request is sent for an effect or an undo known not to have run
\* and not admissible, after a refusal or after a restart.
NoStaleRetry == "staleRetry" \notin bad
NoStaleResume == "staleResume" \notin bad

\* G11. No `attempting` row is written for an idle effect while a live case
\* wants another version of its key that is idle, unless an operator chose it.
NoContestedCommit == "contested" \notin bad

\* G12. A `failed` or `unknown` effect is never admissible or sent again,
\* whether or not it gave its key to a reissue.
GivenUpIsDead ==
    [][\A e \in All : st[e] \in {"failed", "unknown"} =>
          /\ ~Admissible(e) /\ st'[e] = st[e] /\ e \notin fresh' /\ applied'[e] = applied[e]]_vars

\* G13. A request starts for an effect while another effect of its key is
\* `unknown` only if it is the reissue of that effect and an operator chose it.
UnknownReissueIsChosen == "unchosen" \notin bad

\* G14. A clean `retryable` refusal with an attempt left never ends an effect
\* or an undo `failed`.
RetryableIsRetried == "earlyFail" \notin bad

\* G15. A request starts for an effect while another effect of its key is
\* `failed` only if it is the reissue of that effect, or the version an
\* operator's resolution of the key names.
FailedKeepsKey == "failedKey" \notin bad

\* G16. An `unknown` answer with no attempt left ends the effect `unknown`.
UnknownIsCounted == "uncounted" \notin bad

\* U1. Newest first: no undo request starts while an orphan one case declared
\* with its target is in flight or was confirmed later. For a target a case
\* owns: while an effect with an undo that a case asking for the undo owns is
\* in flight or was confirmed later.
UndoNewestFirst == "undoOrder" \notin bad

\* U2. Only a confirmed effect is undone: an undo leaves idle only for a
\* target the outbox has `confirmed`, and that row never changes (G7). The
\* target is compensated exactly when the undo or the update that replaced it
\* is confirmed, by definition, and then wrote.
UndoOnlyConfirmed ==
    /\ \A u \in Undos : (st[u] # "idle" \/ natt[u] > 0) => st[Target(u)] = "confirmed"
    /\ \A e \in Effects : Compensated(e) => st[e] = "confirmed" /\ (applied[UndoOf(e)] >= 1 \/ e \in upd)

\* U5. An effect is taken back once: never both undone and updated.
TakenBackOnce == \A e \in upd : applied[UndoOf(e)] = 0

\* U6. An orphan that a live case replaces under an `update=` key is updated,
\* not undone: no undo request starts for it.
ReplacedNotUndone == "undoReplaced" \notin bad

\* C1. A committed effect, and an effect admitted while a standing run commits
\* it, is never compensated, and no undo request starts for an effect while
\* it is committed.
CommittedKept ==
    /\ \A e \in cmts \cup cadm : ~Compensated(e)
    /\ "undoCommitted" \notin bad

\* C3. A commitment is a binding write: a conversion is recorded only while
\* the newest run of a live settled case commits the effect, is current and
\* did not fail.
NoHeldCommit == "heldCommit" \notin bad

\* C2. A finished parent keeps what its child declared: no undo request starts
\* for an effect a run of a child declared, once the parent's sealed run
\* declares that child, unless the child asks for the undo itself.
ChildOfEndedKept == "undoKept" \notin bad

\* U3. `ctx.undo()` leaves nothing in flight. A case that an accepted run
\* ended or decided by returning from `ctx.undo()` owns no effect that is idle
\* or `attempting`, no `unknown` effect without an operator's decision, and no
\* `confirmed` effect with a declared undo.
SagaLeavesNothing ==
    \A c \in Cases :
        ((Finished(c) \/ Decided(c)) /\ Undoes(c, runs[c][Base(c)])) =>
            \A e \in Owned(c) \cap Effects :
                /\ st[e] \in Final
                /\ st[e] = "unknown" => Dec(e) # "0"
                /\ e \in HasUndo /\ ~Committed(e) => State(e) # "confirmed"

\* U4. The next issue is declared in place of an effect only by a run that
\* read the effect compensated, so a run recorded after the undo confirmed,
\* only for a case that did not declare that undo, and only by a run that
\* maintains the effect: an engine undo never redoes a commit. Or by a run
\* that read the effect `unknown` and the operator's decision to reissue it,
\* maintained or committed (H9).
IssueAfterUndo ==
    \A c \in Cases : \A i \in Kept(c) :
        runs[c][i].ai = "1" =>
            \/ Compensated("e") /\ <<UndoOf("e"), c>> \notin decl /\ ~IsCommit(c, "e")
            \/ ChoseReissue(c)

\* M3. Maintenance never deletes the newest done run of an unfinished case
\* that exists: the outcome of the case is read from it.
OutcomeKept ==
    \A c \in Cases :
        (Live(c) /\ ~Finished(c)) =>
            LET D == {i \in 1..Len(runs[c]) : Status(c, runs[c][i]) = "done"}
            IN  D # {} => ~runs[c][Max(D)].gone

\* M1. Maintenance is invisible: deleting a stale run changes no derived relation.
\* `NewestDone` is the outcome: the outcome of a case is that run's output.
Derived ==
    <<[c \in Cases |-> <<Live(c), Settled(c), Stands(c), Decided(c), Owned(c), RolledBack(c), Due(c),
                         Acceptable(c), SealableStep(c), Latest(c), Base(c), Finished(c), NewestDone(c)>>],
      [e \in Effects |-> <<Orphaned(e), UndoAdmissible(e), ValidDecl(e), Committed(e), Ended(e),
                            UpdatedAway(e), KeptByParent(e), TimeDue(e), Convertible(e)>>],
      [a \in All |-> Admissible(a)],
      <<SSealRun, SSealOut>>>>
GoneSet == {<<c, i>> \in Cases \X (1..MaxRuns) : i <= Len(runs[c]) /\ runs[c][i].gone}
MaintenanceInvisible == [][GoneSet' # GoneSet => Derived' = Derived]_vars

----------------------------------------------------------------------------
\* Liveness, under LiveSpec.

RunsLeft(c) == Len(runs[c]) < MaxRuns
\* Spelled out from `Stands`, so that no switch on `ValidDecl` weakens it.
Entitled(e) ==
    /\ \E c \in Cases : Stands(c) /\ e \in Names(c, LRun(c))
    /\ ~Conflict(e) /\ st[e] = "idle" /\ ~OblBlocked(e)
    /\ \A f \in Effects \ {e} : KeyOf(f) = KeyOf(e) =>
          \/ State(f) \in {"idle", "compensated"} \/ Ended(f) \/ UpdatedAway(f)
          \/ st[f] \in {"failed", "unknown"} /\ ReissueOf(e) = f
          \/ st[f] = "failed" /\ res[KeyOf(e)] = e

\* The runtime has nothing left to do.
Stable ==
    /\ up
    /\ \A c \in Cases :
        /\ inv[c].st = "idle" /\ \A s \in Scopes : slr[c][s] = 0
        /\ ~(Due(c) /\ RunsLeft(c)) /\ ~Acceptable(c) /\ ~SealableStep(c)
    /\ \A a \in All : ~Admissible(a) /\ st[a] # "attempting"

\* L1. Once the environment is quiet, every loop runs out of work.
Converges == <>[]Stable

\* L2. Reactivity: the newest run of every live unfinished case becomes current
\* in its premises. `Current` reads no peek.
Reactive ==
    \A c \in Cases :
        <>[]((Live(c) /\ ~Finished(c) /\ RunsLeft(c)) => (Top(c) # 0 /\ Current(c, runs[c][Top(c)])))

\* L3. A done, current run of a settled case is accepted, and its case ends
\* if it asked to. So is a current timed wait of a settled case. A run that executed a step afresh and agrees with the seal
\* another run's execution got is re-run once first (B1), so the property
\* speaks of cases that have a run left.
DoneIsDecided ==
    \A c \in Cases :
        <>[]((ValidNow(c) /\ RunsLeft(c)) => (base[c] = Top(c) /\ ~Ends(c, runs[c][Top(c)])))

\* L4. No effect and no undo stays in flight, and none stays admissible
\* between two attempts.
Settles == \A a \in All : <>[](st[a] # "attempting" /\ ~(natt[a] > 0 /\ Admissible(a)))

\* L5. An effect that is wanted, uncontested and whose key is free, or held
\* only by the failed or unknown effect it reissues, or by a failed effect
\* while an operator's resolution names this one, is admitted.
EntitledIsAdmitted == \A e \in Effects : <>[]~Entitled(e)

\* L6. An orphan with an undo whose askers are decided is compensated, unless
\* its undo ended `failed` or `unknown`.
OrphanIsUndone ==
    \A e \in Effects \cap HasUndo :
        <>[]~(UndoWantedBy(e, ParentKeeps) /\ Quiet(e) /\ st[UndoOf(e)] \notin {"failed", "unknown"})

\* L7. An undo that the owners of its target ask for reaches a final state:
\* every case that owns the target stands on a run that names the undo, every
\* other asker is decided, and the target is next in the undo order. So a run
\* that awaits such an undo does not stay pending on it. Spelled out from
\* `Stands`, so that no switch weakens it.
StandAsks(e) == {c \in Cases : Stands(c) /\ UndoOf(e) \in Names(c, LRun(c))}
AskedEntitled(e) ==
    /\ AskedReady(e, StandAsks(e), TRUE, TRUE)
    /\ \A c \in Cases : e \in Owned(c) => c \in StandAsks(e)
SagaEnds ==
    \A e \in Effects \cap HasUndo :
        <>[]~(AskedEntitled(e) /\ st[UndoOf(e)] \in {"idle", "attempting"})

\* L8. `ctx.undo()` does not wait for good on effects in flight alone: a
\* case does not stay on a run that waits only for effects that are
\* `attempting`, or idle and entitled.
UndoWaitEnds ==
    \A c \in Cases :
        <>[]~(/\ Stands(c) /\ Undoes(c, LRun(c)) /\ LRun(c).fl # {}
              /\ \A e \in LRun(c).fl : st[e] = "attempting" \/ Entitled(e))

\* L9. A maintained declaration of an effect the engine compensated gets the
\* next issue: a case that did not declare the undo does not stay on a run
\* that names the compensated effect. With L5 the next issue is then
\* attempted. `TrueIssue` is "0" for a commit.
UndoneIsReissued ==
    \A c \in Cases :
        <>[]~(/\ Live(c) /\ ~Finished(c) /\ RunsLeft(c) /\ Top(c) # 0
              /\ runs[c][Top(c)].ai = "0" /\ TrueIssue(c) = "1")

\* G17. One write per obligation: at most one effect recorded for an
\* obligation is `attempting`, `confirmed` or `unknown`, not counting an
\* `unknown` effect whose reissue an operator chose, which the model accepts
\* may have written beside its reissue (as `KeyExclusive` does). A `failed`
\* effect did not write and is not counted.
MayWrite(g) == st[g] \in {"attempting", "confirmed"} \/ (st[g] = "unknown" /\ Dec(g) # "reissue")
OnceObligation ==
    \A o \in {Obligation(e) : e \in Effects} : Cardinality({g \in Recorded(o) : MayWrite(g)}) <= 1

\* L11. A commit a standing run declares gets an outcome once the other
\* effects recorded for its obligation have theirs: the run declares the
\* recorded effect, or the gate admits the commit.
ObligationIsAnswered ==
    \A c \in Cases : \A x \in Obl :
        <>[]~(/\ Live(c) /\ ~Finished(c) /\ RunsLeft(c) /\ Stands(c)
              /\ x \in Names(c, LRun(c)) /\ IsCommit(c, x) /\ st[x] = "idle"
              /\ Recorded("o") \ {x} # {}
              /\ \A g \in Recorded("o") \ {x} : st[g] \in Final)

\* L10. A declaration of an effect an operator chose to reissue gets the
\* next issue, awaited or not: a case does not stay on a run that names the
\* `unknown` effect once the decision is there.
DecisionFollowed ==
    \A c \in Cases :
        <>[]~(/\ Live(c) /\ ~Finished(c) /\ RunsLeft(c) /\ Top(c) # 0
              /\ runs[c][Top(c)].ai = "0" /\ ChoseReissue(c))

----------------------------------------------------------------------------
\* Witnesses. Each is the negation of a behavior the model must be able to
\* reach, so each must be violated. `check.sh` does not run them. `wit.sh`
\* does, from the list in witnesses.txt.

W_Compensated == \A e \in Effects : ~Compensated(e)
\* A commit that read its obligation and declares the effect another stay or
\* case committed, on a run that stands.
W_OblFound == \A c \in Cases : ~(Top(c) # 0 /\ runs[c][Top(c)].ob \notin {"-", "none"} /\ Stands(c))
W_ChildSealed == ~Finished("C")
W_ParentSealed == ~Finished("P")
W_StepSealed == SSealRun = 0
\* A step is sealed for the latest run while that run is rolled back and its
\* body has no acceptance.
W_StepSealedUnaccepted ==
    ~(SSealRun # 0 /\ SSealRun = Latest("P") /\ RolledBack("P") /\ base["P"] # SSealRun)
W_Unknown == \A e \in Effects : st[e] # "unknown"
W_Failed == \A e \in Effects : st[e] # "failed"
W_RetryDropped == \A e \in Effects : ~(st[e] = "idle" /\ natt[e] > 0 /\ ~Wanted(e))
W_ReissueConfirmed == st["r"] # "confirmed"
W_BothConfirmed == ~(st["f"] = "confirmed" /\ State("e") = "confirmed")
W_TwoCompensated == Cardinality({e \in Effects : Compensated(e)}) < 2
W_Maintained == GoneSet = {}
W_UndoWithdrawn ==
    [][\A u \in Undos : ~(natt[u] = 0 /\ Admissible(u) /\ st'[u] = "idle" /\ ~Admissible(u)')]_vars
W_UndoRetryWithdrawn ==
    [][\A u \in Undos : ~(natt[u] > 0 /\ Admissible(u) /\ st'[u] = "idle" /\ ~Admissible(u)')]_vars
W_UndoRetried == [][\A u \in Undos : ~(st[u] = "idle" /\ natt[u] > 0 /\ st'[u] = "attempting")]_vars
W_Retried == [][\A e \in Effects : ~(st[e] = "idle" /\ natt[e] > 0 /\ st'[e] = "attempting")]_vars
W_Resent == \A e \in Effects : ~(e \in dirty /\ st[e] = "confirmed")
W_RefusedUncertain ==
    [][\A a \in All : ~(a \in dirty /\ a \in fresh /\ a \notin fresh' /\ st'[a] = "attempting" /\ dirty' = dirty)]_vars
W_UndoRetriedDone == \A u \in Undos : ~(st[u] = "confirmed" /\ natt[u] > 1)
W_UndoFailed == \A u \in Undos : st[u] # "failed"
W_UndoUnknown == \A u \in Undos : st[u] # "unknown"
W_UndoResent == \A u \in Undos : ~(u \in dirty /\ st[u] = "confirmed")
W_FinishedDropped ==
    ~(Finished("C") /\ Decided("P") /\ ~Spawns("P", LRun("P"))
      /\ \E e \in Names("C", runs["C"][Base("C")]) : State(e) = "confirmed")
W_UnknownReissued == ~("e" \in Effects /\ "r" \in Effects /\ st["e"] = "unknown" /\ st["r"] = "confirmed")
W_BothWritten == ~("e" \in Effects /\ "r" \in Effects /\ applied["e"] > 0 /\ applied["r"] > 0)
W_FailedReissued == ~("e" \in Effects /\ "r" \in Effects /\ st["e"] = "failed" /\ st["r"] = "confirmed")
\* A failed effect keeps its key from a valid, unconflicted version that is
\* not its reissue.
W_FailedHolds ==
    \A e, f \in Effects :
        ~(st[f] = "failed" /\ st[e] = "idle" /\ ValidDecl(e) /\ ~Conflict(e) /\ Blocks(f, e))
W_ConflictSeen == \A e \in Effects : ~(ValidDecl(e) /\ st[e] = "idle" /\ Contended(e))
W_UndoWaits == \A e \in Effects : ~(UndoWanted(e) /\ ~Quiet(e))
W_HeldOwned == \A e \in Effects : ~(OwnedAny(e) /\ ~ValidDecl(e) /\ State(e) = "confirmed")
W_Unsettled == ~(Live("C") /\ ~Settled("C"))
W_Resolved == \A k \in Keys : res[k] = "none"
W_StandsUndecided == \A c \in Cases : ~(Stands(c) /\ ~Decided(c) /\ Status(c, LRun(c)) = "pending")
W_AcceptedOpen == \A c \in Cases : ~(Decided(c) /\ ~Finished(c))
W_Reaccepted == [][\A c \in Cases : ~(base[c] # 0 /\ base'[c] > base[c])]_vars
\* `ctx.undo()`.
\* A case stands on a run that is pending on an undo.
W_SagaPending == \A c \in Cases : ~(Stands(c) /\ UndoNames(c, LRun(c)) # {})
\* An undo gets an `attempting` row while a case owns its target.
W_AskedUndoSent ==
    [][\A u \in Undos : ~(st[u] = "idle" /\ st'[u] = "attempting" /\ OwnedAny(Target(u)))]_vars
\* A decided case whose latest run took the undo path and that owns a
\* compensated effect.
W_SagaEnded ==
    \A c \in Cases :
        ~(Decided(c) /\ Undoes(c, LRun(c)) /\ \E e \in Effects : Compensated(e) /\ <<e, c>> \in decl)
W_SagaSealed ==
    \A c \in Cases : ~(Finished(c) /\ Undoes(c, LRun(c)) /\ \E e \in Owned(c) : Compensated(e))
\* An asked undo waits: another case owns its target, another asker is
\* undecided, or an effect of the asking case went in flight after the run
\* that asked read what was in flight.
W_AskedHeldByOwner ==
    \A e \in Effects \cap HasUndo :
        ~(st[UndoOf(e)] = "idle" /\ AskedReady(e, StandAsks(e), TRUE, TRUE)
          /\ \E c \in Cases : e \in Owned(c) /\ c \notin StandAsks(e))
W_AskedWaits ==
    \A e \in Effects \cap HasUndo :
        ~(st[UndoOf(e)] = "idle" /\ AskedReady(e, StandAsks(e), FALSE, TRUE)
          /\ (\A c \in Cases : e \in Owned(c) => c \in StandAsks(e))
          /\ ~AskedReady(e, StandAsks(e), TRUE, TRUE))
W_AskedOrderWaits ==
    \A e \in Effects \cap HasUndo : \A c \in Cases :
        ~(/\ st[UndoOf(e)] = "idle" /\ State(e) = "confirmed" /\ Top(c) # 0
          /\ UndoOf(e) \in Names(c, runs[c][Top(c)])
          /\ \E n \in Owned(c) \cap Effects : st[n] = "attempting")
\* An idle asked undo stops being admissible before its first request.
W_AskedWithdrawn ==
    [][\A u \in Undos : ~(natt[u] = 0 /\ AskedUndo(Target(u)) /\ st[u] = "idle"
                           /\ st'[u] = "idle" /\ ~Admissible(u)')]_vars
\* An undo that a case asked for gets its `attempting` row for an orphan.
W_AskedThenOrphan ==
    [][\A u \in Undos : ~(st[u] = "idle" /\ st'[u] = "attempting" /\ ~OwnedAny(Target(u))
                           /\ \E c \in Cases : <<u, c>> \in decl)]_vars
\* A run that awaited its undo and saw it `failed` or `unknown`.
W_SagaUndoFailed == \A c \in Cases : Latest(c) = 0 \/ LRun(c).uo \notin {"failed", "unknown"}
\* A saga ends while its parent is pending.
W_SagaEndedParentPending ==
    ~(Decided("C") /\ Undoes("C", LRun("C")) /\ (\E e \in Owned("C") : Compensated(e))
      /\ Latest("P") # 0 /\ Status("P", LRun("P")) = "pending")
\* The answer `unknown`: a clean effect ends `unknown` at its answer.
W_UnknownAnswered ==
    [][\A a \in All : ~(a \in fresh /\ a \notin dirty /\ st'[a] = "unknown")]_vars
\* The operator's decision. A case stands on a run that waits for it.
W_AwaitsDecision ==
    \A c \in Cases : ~(Stands(c) /\ LRun(c).oc = "unknown" /\ LRun(c).d = "0"
                        /\ Status(c, LRun(c)) = "pending")
W_DecidedDone ==
    \A c \in Cases : ~(Finished(c) /\ LRun(c).oc = "unknown" /\ LRun(c).d = "done")
W_DecidedAbandon ==
    \A c \in Cases : ~(Latest(c) # 0 /\ ~RolledBack(c) /\ LRun(c).oc = "unknown"
                        /\ LRun(c).d = "abandon" /\ Status(c, LRun(c)) = "failed")
\* `ctx.maintain` declared the reissue on the decision and waits for its outcome.
W_ReissueAwaited ==
    \A c \in Cases : ~(Stands(c) /\ LRun(c).d = "reissue" /\ LRun(c).ro = "absent")
\* A case finished by a run whose `ctx.maintain` returned the reissue's result.
W_ReissueReturned ==
    \A c \in Cases : ~((Finished(c) \/ Decided(c)) /\ LRun(c).d = "reissue" /\ LRun(c).ro = "confirmed")
\* The reissue ended `unknown`, and the run waits again.
W_ReissueWaitsAgain ==
    \A c \in Cases : ~(Stands(c) /\ LRun(c).d = "reissue" /\ LRun(c).ro = "unknown"
                        /\ Status(c, LRun(c)) = "pending")
\* on_unknown="raise": a run failed on an `unknown` effect with no read of
\* the decision.
W_RaisedUnknown ==
    \A c \in Cases : ~(Latest(c) # 0 /\ ~RolledBack(c) /\ LRun(c).oc = "unknown"
                        /\ LRun(c).d = "-" /\ Status(c, LRun(c)) = "failed")
\* A failed effect yields its key to the version a resolution names.
W_FailedHandedOn ==
    [][\A e, f \in Effects :
          ~(/\ f # e /\ KeyOf(f) = KeyOf(e) /\ st[f] = "failed" /\ ReissueOf(e) # f
            /\ res[KeyOf(e)] = e /\ st[e] = "idle" /\ st'[e] = "attempting")]_vars
\* `ctx.undo()` waits for an effect in flight.
W_UndoWaitsFlight ==
    \A c \in Cases : ~(Stands(c) /\ Undoes(c, LRun(c))
                        /\ \E e \in LRun(c).fl : st[e] \in {"idle", "attempting"})
\* `ctx.undo()` waits for an operator's decision on an `unknown` effect.
W_UndoWaitsDecision ==
    \A c \in Cases : ~(Stands(c) /\ Undoes(c, LRun(c)) /\ \E e \in LRun(c).fl : st[e] = "unknown")
\* A saga ended after the decision, with the `unknown` effect left in place.
W_UndoAfterDecision ==
    \A c \in Cases : ~((Finished(c) \/ Decided(c)) /\ Undoes(c, LRun(c))
                        /\ \E e \in Owned(c) \cap Effects : st[e] = "unknown")
\* An effect that was in flight when `ctx.undo()` was called is compensated
\* when the saga ends.
W_LateEffectUndone ==
    \A c \in Cases :
        ~(/\ (Finished(c) \/ Decided(c)) /\ Undoes(c, LRun(c))
          /\ \E i \in 1..Len(runs[c]) : \E e \in runs[c][i].fl : Compensated(e))
\* The next issue. Recall, lift, recall again: the next issue is confirmed
\* for a run that declared it in place of the compensated effect.
W_RecallAgain ==
    \A c \in Cases : ~(Stands(c) /\ LRun(c).ai = "1" /\ Compensated("e") /\ st["r"] = "confirmed")
\* The undo confirmed under a run that had declared the effect again: the
\* issue key of that run changed.
W_IssueTurned ==
    \A c \in Cases : ~(Top(c) # 0 /\ runs[c][Top(c)].ai = "0" /\ TrueIssue(c) = "1"
                        /\ st["e"] = "confirmed")
\* A next issue that was declared and withdrawn before its first request.
W_IssueDropped ==
    \A c \in Cases : ~("r" \in Effects /\ <<"r", c>> \in decl /\ natt["r"] = 0
                        /\ Decided(c) /\ "r" \notin Owned(c) /\ Compensated("e"))
\* A case that declared the undo of an effect declares the effect again and
\* gets no next issue.
W_OwnUndoKeeps ==
    \A c \in Cases : ~(/\ {"e", "r"} \subseteq Effects /\ Top(c) # 0 /\ runs[c][Top(c)].ai = "0"
                        /\ Compensated("e") /\ <<UndoOf("e"), c>> \in decl
                        /\ Current(c, runs[c][Top(c)]))
\* A second issue that is compensated in its turn.
W_IssueUndone == ~("r" \in Effects /\ Compensated("r"))
\* Maintain, commit and end.
\* An effect is committed.
W_Committed == \A e \in Effects : ~Committed(e)
\* A commit time is recorded.
W_TimedCommitted == cmts = {}
\* A stopped case: what it maintained is compensated, and what it committed
\* is confirmed.
W_StopUndoes == ~(stopped # {} /\ \E e \in Effects : Compensated(e))
W_StopKeepsCommit == ~(stopped # {} /\ \E e \in Effects : Committed(e) /\ st[e] = "confirmed")
\* An effect an ended case keeps frees its key, and another effect of the key
\* is confirmed.
W_EndedFreed ==
    ~\E e, f \in Effects : e # f /\ KeyOf(e) = KeyOf(f) /\ Ended(f) /\ st[e] = "confirmed"
\* An ended effect that a live unfinished case owns again while another
\* effect of its key holds the key.
W_EndedReclaimed ==
    ~\E e \in ended : \E f \in Effects \ {e} :
        /\ KeyOf(f) = KeyOf(e) /\ st[f] \in {"attempting", "confirmed"}
        /\ \E c \in Cases : Live(c) /\ ~Finished(c) /\ e \in Owned(c)
\* An update waits for an undo of the effect it would replace.
W_UpdateWaitsUndo ==
    ~\E f, e \in Effects : /\ f # e /\ KeyOf(f) = KeyOf(e) /\ KeyOf(f) \in UpdKeys /\ UndoInFlight(f)
                            /\ st[e] = "idle" /\ ValidDecl(e)
\* A conversion is recorded.
W_Converted == [][\A e \in Effects : ~(Sent(e) /\ e \notin cmts /\ e \in cmts' /\ st' = st)]_vars
\* An orphan is updated in place.
W_Updated == upd = {}
\* The redo of an effect an update compensated is confirmed.
W_UpdatedRedone == ~("e" \in upd /\ st["r"] = "confirmed")
\* A finished parent keeps an effect its child no longer declares.
W_ParentKeeps ==
    ~\E e \in Effects : ParentKeeps(e) /\ ~OwnedAny(e) /\ State(e) = "confirmed"
\* An effect the child of a finished parent withdrew is undone.
W_KeptWithdrawn ==
    ~\E e \in Effects \cap HasUndo :
        /\ ParentEnded /\ "C" \notin stopped /\ <<e, "C">> \in decl /\ Compensated(e)
        /\ applied[UndoOf(e)] > 0
\* The guarantee a peek gives up: the peeked value of the standing run of P
\* is the current one. It is false of the model (`Peek_Lag`).
FollowsPeek == (Stands("P") /\ LRun("P").pk # "-") => LRun("P").pk = world["q"]
\* DD41. A run of P begun while the peek of the newest run of P holds, peeking
\* where it peeked, sees the value it saw: a peek in the body while that run
\* is continued, a peek in S while no read inside S moved. Mut_PH reads q
\* afresh, and Mut_PS holds a peek in S by the body's rule.
PeekHoldsOnContinue ==
    [][(/\ PeekP /\ inv["P"].st = "idle" /\ inv'["P"].st = "run" /\ inv'["P"].ss \in {"absent", "none"}
        /\ PeekedThere("P") /\ Status("P", runs["P"][Top("P")]) = "pending"
        /\ IF HasStep("P") THEN ~MovedInS("P", Top("P")) ELSE Continues("P", Top("P")))
       => inv'["P"].pk = runs["P"][Top("P")].pk]_vars
\* A timed wait. Its acceptance removes an effect from `owned`.
W_WaitWithdrew == \A w \in waits : w.e = {}
\* The next issue of the effect it withdrew is attempted.
W_NextIssueSent == natt["r"] = 0
\* A base that is a pending run whose deadline the clock has reached: the
\* clock passed it between the recheck and the write.
W_WaitPastDeadline ==
    \A c \in Cases : ~(base[c] # 0 /\ Status(c, runs[c][base[c]]) = "pending" /\ now >= runs[c][base[c]].dl)
\* An effect a wait withdrew is attempted before the deadline, on another
\* snapshot.
W_SentBeforeDeadline ==
    [][\A a \in Effects :
          ~(st[a] = "idle" /\ st'[a] = "attempting"
            /\ \E w \in waits : now < w.d /\ (a \in w.e \/ ReissueOf(a) \in w.e))]_vars
=============================================================================
