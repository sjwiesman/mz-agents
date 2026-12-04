------------------------------- MODULE Gate -------------------------------
(***************************************************************************)
(* The effects gate of mz-workflows: paper 3.7, rule K5, and effects.py.      *)
(*                                                                         *)
(* Code modeled, as path:line of the working tree this model was checked   *)
(* against (`rt/` is src/mz_workflows/runtime/, `views/` is rt/sql/views/):   *)
(*   rt/effects.py   handle 143-161, _admit 163-189, _recheck 191-203,     *)
(*                   execute 205-261, recover 263-272, sweep 274-280,      *)
(*                   _adopt 282-298, _recover_one 300-315                  *)
(*   rt/runtime.py   owner token 78, recover before the loops 99,          *)
(*                   sweep task 141 and 203-209                            *)
(*   rt/watch.py     one handler task per (action, key) 138-145            *)
(*   views/02_cases.sql      outbox_heads 7-12, effect_state 17-21,        *)
(*                           key_holders 27-31                             *)
(*   views/03_current.sql    claims 33-36                                  *)
(*   views/05_gate.sql       admissible 127-132, eligible 137-140          *)
(*   views/06_operations.sql stuck_effects 22-26                           *)
(*                                                                         *)
(* One step of the model is one database statement, or one stretch of      *)
(* Python between two awaits. Every statement is its own Materialize       *)
(* transaction (autocommit, rt/db.py:43) and reads are strictly            *)
(* serializable, so a statement is atomic. The `_live` set is touched only *)
(* between awaits, so each touch is atomic too, and it is a step of its    *)
(* own wherever the code separates it from the statement before it.        *)
(*                                                                         *)
(* Abstractions:                                                           *)
(*  - Every effect in Effects wants the same (action, key). Effects on     *)
(*    different keys interact only through budgets, which are not modeled. *)
(*  - `adm` is the one effect of the key that the view `admissible` holds, *)
(*    or None. `blocked_admissions` (views/05_gate.sql:105-107) blocks every  *)
(*    candidate of a key that has two, so `admissible` never holds two     *)
(*    effects of one key. The environment changes `adm` at will (Flip):    *)
(*    rollback, hold, pause, budget, conflict, settle window.              *)
(*  - A row's index in `outbox` stands for its `at` stamp. _outbox reads   *)
(*    the stamp and then inserts (rt/effects.py:56-58). With one runtime   *)
(*    the rows of one effect have one writer at a time, so stamp order is  *)
(*    commit order. With several runtimes it need not be, and the model    *)
(*    does not cover that.                                                 *)
(*  - A runtime has one handler task and one adopting task. The handler    *)
(*    is the work queue's task for the key (rt/watch.py:138-145). The      *)
(*    adopting task is recover() at start and sweep() afterwards.          *)
(*  - stuck_effects needs a row five minutes old. The model has no clock,  *)
(*    so a sweep may read any admitted or attempting effect.               *)
(*  - `expired[e]` says the idempotency window of e, measured from its     *)
(*    first attempting row, has closed. The target of an Idempotent action *)
(*    deduplicates exactly while it is open: assumption 5 with no slack.   *)
(*  - Action bodies classify honestly (assumption 5): ok means the write   *)
(*    happened, retryable and permanent mean it did not, unknown means     *)
(*    either.                                                              *)
(*  - No compensation, no budgets and their lock, no contention backoff,   *)
(*    no maintenance.                                                      *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS
    Runtimes,       \* owner tokens. Each names one process, started at most once
    Effects,        \* effect IDs, all on one (action, key)
    NonIdem,        \* the effects whose action is NotIdempotent
    Reissues,       \* the effects declared with reissue= after another effect of the key failed
    MaxAttempts,    \* retry.max_attempts of the action
    MaxFlips,       \* bound on changes of `adm`
    MaxCrashes,     \* bound on process crashes
    MaxFails,       \* bound on task failures that leave the process up
    MaxRows,        \* bound on outbox rows, applied only by a config that names RowBound
    Solo,           \* TRUE: at most one runtime is up at a time
    CheckHolders,   \* TRUE: the recheck reads key_holders
    Recover,        \* TRUE: a starting runtime runs recover()
    Sweep,          \* TRUE: a running runtime runs sweep()
    Fixes           \* the proposed fixes that are switched on, a set of the names below

\* "reread":        _adopt reads the effect's state again once it holds `_live`.
\* "no_gap":        _recover_one keeps the key reserved: it leaves this runtime's
\*                  own reservation in place, and reserves before it releases
\*                  the other owners'.
\* "retry_recheck": execute reads `admissible` before a retry that follows only
\*                  retryable outcomes. When the effect is gone it releases it,
\*                  in the name of every owner with a head for it.
\* "count_epoch":   execute counts the attempting rows written since the effect's
\*                  last released row, not all of them.
\* "record_clean":  execute writes a `retryable` row after a retryable outcome
\*                  when no attempt was uncertain, and recovery resumes from it.
\* "reissue":       claims and key_holders leave out a failed effect while a
\*                  reissue of its key is admissible.
\* "resume":        a resumed Idempotent effect gets one attempt inside its
\*                  window even when max_attempts is used up.
\* "ttl_slack":     an assumption, not code: the target's window outlasts the
\*                  runtime's by more than one check-to-delivery delay.
Fix(name) == name \in Fixes

VARIABLES
    outbox,     \* the outbox table, a sequence of [e, o, s]
    wasFinal,   \* history: per effect, the first final state it reached, or None
    adm,        \* what `admissible` holds for the key
    expired,    \* the Idempotent effects whose window has closed
    up,         \* per runtime: "fresh", "up" or "dead"
    live,       \* per runtime: its `_live` set
    tk,         \* per task: its program point and locals
    sent,       \* history: the effects for which a request reached the target
    applied,    \* history: how many times each effect's write happened at the target
    passed,     \* history: the effects that passed a recheck
    dirty,      \* history: the effects with an attempt whose outcome the runtime did not see as clean
    staleRetry, \* history: see NoStaleRetry
    staleResume,\* history: see NoStaleResume
    flips, crashes, fails

vars == <<outbox, wasFinal, adm, expired, up, live, tk, sent, applied, passed, dirty,
          staleRetry, staleResume, flips, crashes, fails>>

None == "none"
Tasks == Runtimes \X {"h", "a"}     \* "h": the handler task. "a": recover() and sweep()
H(r) == <<r, "h">>
A(r) == <<r, "a">>

\* A task that holds nothing. The fields of a task:
\*   st    its program point: the next step it takes
\*   e     the effect it works on
\*   n     execute's `attempt`, the attempting rows it counted and wrote
\*   unc   execute's `uncertain`
\*   last  execute's `last`, the outcome of the latest attempt
\*   g     the one attempt the "resume" fix grants
\*   ok    what the recheck read from `admissible`
\*   s, o  the adopted row's state and owner, as the adopting task read them
\*   q     the rows the adopting task has yet to visit
\*   rec   the adopting task is recover(), so the loops have not started
\*   sd    history: the effect was not admissible when the task decided to
\*         send it again, after a retry ("retry") or a restart ("resume")
\*   tc    the pending request passed the window check
Blank == [st |-> "idle", e |-> None, n |-> 0, unc |-> FALSE, last |-> None, g |-> FALSE,
          ok |-> FALSE, s |-> None, o |-> None, sd |-> None, tc |-> FALSE,
          q |-> {}, rec |-> FALSE]

-----------------------------------------------------------------------------
\* The views.

RowsOf(e, o) == {i \in 1..Len(outbox) : outbox[i].e = e /\ outbox[i].o = o}
Max(S) == CHOOSE i \in S : \A j \in S : j <= i

\* outbox_heads (views/02_cases.sql:7-12): the newest row per (effect, owner),
\* as an index. 0 when none.
HeadIx(e, o) == IF RowsOf(e, o) = {} THEN 0 ELSE Max(RowsOf(e, o))
Heads(e) == {HeadIx(e, o) : o \in Runtimes} \ {0}

\* effect_state (views/02_cases.sql:17-21): the newest head that is not
\* released, else the newest head.
StateIx(e) ==
    LET kept == {i \in Heads(e) : outbox[i].s # "released"}
    IN  IF kept # {} THEN Max(kept) ELSE IF Heads(e) # {} THEN Max(Heads(e)) ELSE 0
St(e) == IF StateIx(e) = 0 THEN None ELSE outbox[StateIx(e)].s

Final(e) == St(e) \in {"confirmed", "failed", "unknown"}
MidFlight(e) == St(e) \in ({"admitted", "attempting"} \cup IF Fix("record_clean") THEN {"retryable"} ELSE {})
HasAttempt(e) == \E i \in 1..Len(outbox) : outbox[i].e = e /\ outbox[i].s = "attempting"

\* With the "reissue" fix: a failed effect gives up its key while a reissue of
\* the key is admissible.
GivesUp(f) == Fix("reissue") /\ St(f) = "failed" /\ adm \in Reissues /\ adm # f

\* claims (views/03_current.sql:33-36): some effect holds the key.
Claimed == \E e \in Effects : St(e) \notin {None, "released"} /\ ~GivesUp(e)

\* key_holders (views/02_cases.sql:27-31): every head that is not released.
KeyHolders ==
    {<<f, o>> \in Effects \X Runtimes :
        /\ HeadIx(f, o) # 0
        /\ outbox[HeadIx(f, o)].s # "released"
        /\ ~GivesUp(f)}

\* eligible (views/05_gate.sql:137-140): admissible, and its key unclaimed.
Eligible == IF adm # None /\ ~Claimed THEN {adm} ELSE {}

\* The rows recover() reads (rt/effects.py:270-271) and, without the age
\* bound, the rows of stuck_effects (views/06_operations.sql:22-26).
MidFlightRows ==
    {[e |-> e, s |-> St(e), o |-> outbox[StateIx(e)].o] : e \in {f \in Effects : MidFlight(f)}}

\* _ATTEMPTS_SQL (rt/effects.py:117, read at 219): the effect's attempting rows.
\* With "count_epoch", those after its last released row.
Attempts(e) ==
    LET rel == {i \in 1..Len(outbox) : outbox[i].e = e /\ outbox[i].s = "released"}
        from == IF Fix("count_epoch") /\ rel # {} THEN Max(rel) ELSE 0
    IN  Cardinality({i \in 1..Len(outbox) : i > from /\ outbox[i].e = e /\ outbox[i].s = "attempting"})

Write(e, o, s) ==
    /\ outbox' = Append(outbox, [e |-> e, o |-> o, s |-> s])
    /\ wasFinal' = [f \in Effects |-> IF wasFinal[f] = None /\ Final(f)' THEN St(f)' ELSE wasFinal[f]]

-----------------------------------------------------------------------------
Init ==
    /\ outbox = <<>>
    /\ wasFinal = [e \in Effects |-> None]
    /\ adm \in (Effects \ Reissues) \cup {None}
    /\ expired = {}
    /\ up = [r \in Runtimes |-> "fresh"]
    /\ live = [r \in Runtimes |-> {}]
    /\ tk = [t \in Tasks |-> Blank]
    /\ sent = {}
    /\ applied = [e \in Effects |-> 0]
    /\ passed = {}
    /\ dirty = {}
    /\ staleRetry = {}
    /\ staleResume = {}
    /\ flips = 0 /\ crashes = 0 /\ fails = 0

hist == <<sent, applied, passed, dirty, staleRetry, staleResume>>
env == <<adm, expired, flips, crashes, fails>>

\* The environment changes what `admissible` holds. A reissue is declared only
\* by a run that saw another effect of the key fail (sdk/ctx.py:1726-1733).
Flip(a) ==
    /\ flips < MaxFlips
    /\ a # adm
    /\ a \in Reissues => \E f \in Effects \ {a} : St(f) = "failed"
    /\ adm' = a
    /\ flips' = flips + 1
    /\ UNCHANGED <<outbox, wasFinal, expired, up, live, tk, hist, crashes, fails>>

\* The idempotency window of e closes. It is measured from the first attempting
\* row (rt/effects.py:221, 228). "ttl_slack" keeps it open while a request that
\* passed the window check is on its way.
Expire(e) ==
    /\ e \notin NonIdem /\ e \notin expired /\ HasAttempt(e)
    /\ Fix("ttl_slack") => \A t \in Tasks : ~(tk[t].e = e /\ tk[t].tc /\ tk[t].st \in {"attempt", "posting"})
    /\ expired' = expired \cup {e}
    /\ UNCHANGED <<outbox, wasFinal, adm, up, live, tk, hist, flips, crashes, fails>>

\* A runtime process starts (rt/runtime.py:87-99). Under Solo, only when no
\* other is up. With Recover it runs recover() before any loop: the adopting
\* task reads every admitted or attempting effect (rt/effects.py:269-272, 284-285).
Start(r) ==
    /\ up[r] = "fresh"
    /\ Solo => \A q \in Runtimes : up[q] # "up"
    /\ up' = [up EXCEPT ![r] = "up"]
    /\ tk' = [tk EXCEPT ![A(r)] =
                IF Recover THEN [Blank EXCEPT !.st = "next", !.q = MidFlightRows, !.rec = TRUE] ELSE Blank]
    /\ UNCHANGED <<outbox, wasFinal, live, hist, env>>

\* A task that dies here leaves an attempt whose outcome the runtime has not
\* seen as clean: it was at its request, or its response was not yet acted on.
Unseen(t) == tk[t].st \in {"posting", "responded"} \/ (tk[t].st = "final" /\ tk[t].last # None)

\* The process dies. Its tasks and its `_live` set are gone.
Crash(r) ==
    /\ up[r] = "up"
    /\ crashes < MaxCrashes
    /\ crashes' = crashes + 1
    /\ up' = [up EXCEPT ![r] = "dead"]
    /\ live' = [live EXCEPT ![r] = {}]
    /\ tk' = [tk EXCEPT ![H(r)] = Blank, ![A(r)] = Blank]
    /\ dirty' = dirty \cup {tk[t].e : t \in {u \in {H(r), A(r)} : Unseen(u)}}
    /\ UNCHANGED <<outbox, wasFinal, adm, expired, sent, applied, passed, staleRetry, staleResume, flips, fails>>

\* What a task goes back to once it is done with an effect. The adopting task
\* goes on to its next row (rt/effects.py:286).
Rest(t) == IF t[2] = "h" THEN Blank ELSE [Blank EXCEPT !.st = "next", !.q = tk[t].q, !.rec = tk[t].rec]

Holding == {"entered", "reserved", "rechecked", "releasing", "dropping", "exec", "loop", "attempt", "posting",
            "responded", "final", "reread", "adopted", "handover"}

\* A task raises while the process stays up: a database error, an endpoint
\* refusal (EndpointError, rt/endpoints.py:66-67) or a malformed response. The
\* handler's `finally` drops the effect from `_live` (rt/effects.py:160-161),
\* and _adopt logs and goes on (rt/effects.py:293-298).
Fail(t) ==
    /\ fails < MaxFails
    /\ tk[t].st \in Holding
    /\ fails' = fails + 1
    /\ live' = [live EXCEPT ![t[1]] = @ \ {tk[t].e}]
    /\ tk' = [tk EXCEPT ![t] = Rest(t)]
    /\ dirty' = IF Unseen(t) THEN dirty \cup {tk[t].e} ELSE dirty
    /\ UNCHANGED <<outbox, wasFinal, adm, expired, up, sent, applied, passed, staleRetry, staleResume, flips, crashes>>

-----------------------------------------------------------------------------
\* The handler: handle().

\* rt/effects.py:153-154. The handler reads `eligible` for its key. The loops
\* start only after recover() returned (rt/runtime.py:99, 139-141).
Pick(r) ==
    /\ up[r] = "up" /\ tk[H(r)].st = "idle" /\ ~tk[A(r)].rec
    /\ \E e \in Eligible : tk' = [tk EXCEPT ![H(r)] = [Blank EXCEPT !.st = "picked", !.e = e]]
    /\ UNCHANGED <<outbox, wasFinal, live, up, hist, env>>

\* rt/effects.py:155-157. Back in Python: give up if a task of this runtime
\* works on the effect, else enter `_live`.
Enter(r) ==
    /\ tk[H(r)].st = "picked"
    /\ IF tk[H(r)].e \in live[r]
       THEN tk' = [tk EXCEPT ![H(r)] = Blank] /\ UNCHANGED live
       ELSE /\ live' = [live EXCEPT ![r] = @ \cup {tk[H(r)].e}]
            /\ tk' = [tk EXCEPT ![H(r)].st = "entered"]
    /\ UNCHANGED <<outbox, wasFinal, up, hist, env>>

-----------------------------------------------------------------------------
\* _admit() and execute(), run by either task.

\* rt/effects.py:171. The reservation: an `admitted` row owned by this runtime.
Reserve(t) ==
    /\ tk[t].st = "entered"
    /\ Write(tk[t].e, t[1], "admitted")
    /\ tk' = [tk EXCEPT ![t].st = "reserved"]
    /\ UNCHANGED <<live, up, hist, env>>

\* rt/effects.py:195-196. The first statement of _recheck reads `admissible`.
RecheckAdmissible(t) ==
    /\ tk[t].st = "reserved"
    /\ tk' = [tk EXCEPT ![t].st = "rechecked", ![t].ok = (adm = tk[t].e)]
    /\ UNCHANGED <<outbox, wasFinal, live, up, hist, env>>

\* rt/effects.py:197-202, 174. The second statement reads key_holders. The
\* reservation stands when the effect was admissible and nothing but this
\* runtime's own head for this effect holds the key.
RecheckHolders(t) ==
    /\ tk[t].st = "rechecked"
    /\ LET e == tk[t].e
           stands == tk[t].ok /\ (~CheckHolders \/ KeyHolders \ {<<e, t[1]>>} = {})
       IN  /\ tk' = [tk EXCEPT ![t].st = IF stands THEN "exec" ELSE "releasing", ![t].ok = FALSE]
           /\ passed' = IF stands THEN passed \cup {e} ELSE passed
    /\ UNCHANGED <<outbox, wasFinal, live, up, sent, applied, dirty, staleRetry, staleResume, env>>

\* rt/effects.py:175 for a reservation that does not stand.
Release(t) ==
    /\ tk[t].st = "releasing"
    /\ Write(tk[t].e, t[1], "released")
    /\ tk' = [tk EXCEPT ![t].st = "leaving"]
    /\ UNCHANGED <<live, up, hist, env>>

\* The release of the "retry_recheck" fix. The effect is known not to have
\* run, so it is released whole: one `released` row for every owner whose head
\* for it is not released, a dead owner's included.
Drop(t) ==
    /\ tk[t].st = "dropping"
    /\ LET e == tk[t].e
           held == {o \in Runtimes : HeadIx(e, o) # 0 /\ outbox[HeadIx(e, o)].s # "released"}
       IN  IF held = {}
           THEN tk' = [tk EXCEPT ![t].st = "leaving"] /\ UNCHANGED <<outbox, wasFinal>>
           ELSE \E o \in held : Write(e, o, "released") /\ UNCHANGED tk
    /\ UNCHANGED <<live, up, hist, env>>

\* rt/effects.py:219-223. execute reads the effect's attempt history. Any
\* attempting row means the body may have run. With "record_clean" it has not
\* when the effect's state is `retryable`. With "resume" a resumed Idempotent
\* effect is granted one attempt.
ReadAttempts(t) ==
    /\ tk[t].st = "exec"
    /\ LET e == tk[t].e
           n == Attempts(e)
           clean == Fix("record_clean") /\ St(e) = "retryable"
           unc == n > 0 /\ ~clean
       IN  tk' = [tk EXCEPT ![t].st = "loop", ![t].n = n, ![t].unc = unc,
                            ![t].last = IF clean THEN "retryable" ELSE IF n = 0 THEN None ELSE "unknown",
                            ![t].g = Fix("resume") /\ unc /\ e \notin NonIdem]
    /\ UNCHANGED <<outbox, wasFinal, live, up, hist, env>>

\* rt/effects.py:225-233. The top of the loop: send again or stop. After an
\* uncertain attempt only an Idempotent effect inside its window is sent again
\* (228, a read of the logical time). Nothing here reads `admissible`, unless
\* "retry_recheck" is on and every attempt so far was answered retryable.
\* `sd` records, for the history variables, that the effect was not admissible
\* at this decision.
Decide(t) ==
    /\ tk[t].st = "loop"
    /\ LET e == tk[t].e
           more == tk[t].last # "permanent" /\ (tk[t].n < MaxAttempts \/ tk[t].g)
           retry == IF more /\ tk[t].unc THEN e \notin NonIdem /\ e \notin expired ELSE more
       IN  tk' = [tk EXCEPT ![t] =
                IF tk[t].last = None THEN [@ EXCEPT !.st = "attempt"]
                ELSE IF ~retry THEN [@ EXCEPT !.st = "final", !.n = 0, !.last = None, !.g = FALSE]
                ELSE IF Fix("retry_recheck") /\ ~tk[t].unc /\ adm # e
                     THEN [@ EXCEPT !.st = "dropping", !.n = 0, !.last = None, !.g = FALSE]
                ELSE [@ EXCEPT !.st = "attempt", !.g = FALSE, !.tc = tk[t].unc,
                               !.sd = IF adm = e THEN None
                                      ELSE IF ~tk[t].unc THEN "retry"
                                      ELSE IF e \notin dirty THEN "resume" ELSE None]]
    /\ UNCHANGED <<outbox, wasFinal, live, up, hist, env>>

\* rt/effects.py:231. The final row once no attempt is left.
WriteFinal(t) ==
    /\ tk[t].st = "final"
    /\ Write(tk[t].e, t[1], IF tk[t].unc THEN "unknown" ELSE "failed")
    /\ tk' = [tk EXCEPT ![t].st = "leaving"]
    /\ UNCHANGED <<live, up, hist, env>>

\* rt/effects.py:234-235. The `attempting` row, written before the request.
WriteAttempting(t) ==
    /\ tk[t].st = "attempt"
    /\ Write(tk[t].e, t[1], "attempting")
    /\ tk' = [tk EXCEPT ![t].st = "posting", ![t].n = @ + 1]
    /\ UNCHANGED <<live, up, hist, env>>

Bump(e) == [applied EXCEPT ![e] = IF @ < 2 THEN @ + 1 ELSE @]

\* rt/effects.py:239-249. POST /act reaches the target, which answers. The
\* target of an Idempotent action that already wrote, inside the window,
\* writes nothing and replays ok. A lost response is `unknown` (256-257).
Act(t) ==
    /\ tk[t].st = "posting"
    /\ LET e == tk[t].e
           dedup == e \notin NonIdem /\ applied[e] > 0 /\ e \notin expired
       IN  /\ sent' = sent \cup {e}
           /\ staleRetry' = IF tk[t].sd = "retry" THEN staleRetry \cup {e} ELSE staleRetry
           /\ staleResume' = IF tk[t].sd = "resume" THEN staleResume \cup {e} ELSE staleResume
           /\ \E out \in IF dedup THEN {"ok", "unknown"} ELSE {"ok", "retryable", "permanent", "unknown"} :
                /\ tk' = [tk EXCEPT ![t].st = "responded", ![t].last = out, ![t].tc = FALSE, ![t].sd = None]
                /\ \/ out = "ok" /\ applied' = IF dedup THEN applied ELSE Bump(e)
                   \/ out \in {"retryable", "permanent"} /\ applied' = applied
                   \/ out = "unknown" /\ applied' \in IF dedup THEN {applied} ELSE {applied, Bump(e)}
    /\ UNCHANGED <<outbox, wasFinal, live, up, passed, dirty, env>>

\* rt/effects.py:250-261. ok is recorded `confirmed` (_confirm, 78-101), and
\* `unknown` makes every later decision uncertain. A clean outcome with no
\* attempt left and no uncertain attempt before it goes straight to the
\* `failed` row (229-231). One with an attempt left sleeps the backoff (260-261)
\* and goes back to the top of the loop: from here on the runtime has seen
\* that the body did not run, and holds that in memory only. With
\* "record_clean" it writes a `retryable` row first.
Respond(t) ==
    /\ tk[t].st = "responded"
    /\ LET e == tk[t].e
           out == tk[t].last
           clean == out \in {"retryable", "permanent"} /\ ~tk[t].unc
           more == out # "permanent" /\ tk[t].n < MaxAttempts
       IN  IF out = "ok"
           THEN /\ Write(e, t[1], "confirmed")
                /\ tk' = [tk EXCEPT ![t].st = "leaving"]
                /\ UNCHANGED dirty
           ELSE IF clean /\ ~more
           THEN /\ tk' = [tk EXCEPT ![t].st = "final"]
                /\ UNCHANGED <<outbox, wasFinal, dirty>>
           ELSE /\ tk' = [tk EXCEPT ![t].st = "loop", ![t].unc = @ \/ out = "unknown"]
                /\ dirty' = IF out = "unknown" THEN dirty \cup {e} ELSE dirty
                /\ IF Fix("record_clean") /\ clean
                   THEN Write(e, t[1], "retryable")
                   ELSE UNCHANGED <<outbox, wasFinal>>
    /\ UNCHANGED <<live, up, sent, applied, passed, staleRetry, staleResume, env>>

\* rt/effects.py:160-161 and 297-298. Back in Python: leave `_live`.
Leave(t) ==
    /\ tk[t].st = "leaving"
    /\ live' = [live EXCEPT ![t[1]] = @ \ {tk[t].e}]
    /\ tk' = [tk EXCEPT ![t] = Rest(t)]
    /\ UNCHANGED <<outbox, wasFinal, up, hist, env>>

-----------------------------------------------------------------------------
\* The adopting task: sweep(), and the rest of recover().

\* rt/effects.py:278-280, 284-285. A sweep reads stuck_effects. The rows carry
\* each effect's state and owner as of this read.
SweepRead(r) ==
    /\ Sweep /\ up[r] = "up" /\ tk[A(r)].st = "idle"
    /\ MidFlightRows # {}
    /\ tk' = [tk EXCEPT ![A(r)] = [Blank EXCEPT !.st = "next", !.q = MidFlightRows]]
    /\ UNCHANGED <<outbox, wasFinal, live, up, hist, env>>

\* rt/effects.py:286-290. Back in Python: the next row, in no fixed order. A
\* row whose effect a task of this runtime works on is skipped. The check is
\* made now. The row's state and owner are those of the read.
AdoptNext(r) ==
    /\ tk[A(r)].st = "next"
    /\ IF tk[A(r)].q = {}
       THEN tk' = [tk EXCEPT ![A(r)] = Blank] /\ UNCHANGED live
       ELSE \E row \in tk[A(r)].q :
              IF row.e \in live[r]
              THEN tk' = [tk EXCEPT ![A(r)].q = @ \ {row}] /\ UNCHANGED live
              ELSE /\ live' = [live EXCEPT ![r] = @ \cup {row.e}]
                   /\ tk' = [tk EXCEPT ![A(r)].q = @ \ {row}, ![A(r)].e = row.e, ![A(r)].s = row.s,
                                       ![A(r)].o = row.o,
                                       ![A(r)].st = IF Fix("reread") THEN "reread" ELSE "adopted"]
    /\ UNCHANGED <<outbox, wasFinal, up, hist, env>>

\* The "reread" fix: one read of effect_state for the effect, made while the
\* task holds `_live`. An effect that is no longer mid-flight is left alone.
Reread(r) ==
    /\ tk[A(r)].st = "reread"
    /\ LET e == tk[A(r)].e
       IN  tk' = [tk EXCEPT ![A(r)] =
                IF MidFlight(e)
                THEN [@ EXCEPT !.st = "adopted", !.s = St(e), !.o = outbox[StateIx(e)].o]
                ELSE [@ EXCEPT !.st = "leaving", !.s = None, !.o = None]]
    /\ UNCHANGED <<outbox, wasFinal, live, up, hist, env>>

\* rt/effects.py:300-315, _recover_one. An `admitted` reservation is released
\* in its owner's name (306) and the effect goes through _admit again (307). An
\* `attempting` effect goes to execute when Idempotent (312), else to `unknown`
\* (314). With "record_clean", a `retryable` effect goes to execute. With
\* "no_gap", an `admitted` effect is never unreserved on the way.
AdoptAct(r) ==
    /\ tk[A(r)].st = "adopted"
    /\ LET e == tk[A(r)].e
       IN  IF tk[A(r)].s = "admitted" /\ ~Fix("no_gap")
           THEN /\ Write(e, tk[A(r)].o, "released")
                /\ tk' = [tk EXCEPT ![A(r)].st = "entered", ![A(r)].s = None, ![A(r)].o = None]
           ELSE IF tk[A(r)].s = "admitted" /\ tk[A(r)].o = r
           THEN /\ tk' = [tk EXCEPT ![A(r)].st = "reserved", ![A(r)].s = None, ![A(r)].o = None]
                /\ UNCHANGED <<outbox, wasFinal>>
           ELSE IF tk[A(r)].s = "admitted"
           THEN /\ Write(e, r, "admitted")
                /\ tk' = [tk EXCEPT ![A(r)].st = "handover", ![A(r)].s = None, ![A(r)].o = None]
           ELSE IF e \notin NonIdem \/ tk[A(r)].s = "retryable"
           THEN /\ tk' = [tk EXCEPT ![A(r)].st = "exec", ![A(r)].s = None, ![A(r)].o = None]
                /\ UNCHANGED <<outbox, wasFinal>>
           ELSE /\ Write(e, r, "unknown")
                /\ tk' = [tk EXCEPT ![A(r)].st = "leaving", ![A(r)].s = None, ![A(r)].o = None]
    /\ UNCHANGED <<live, up, hist, env>>

\* The rest of the "no_gap" fix: once this runtime's reservation stands, every
\* other owner's reservation of the effect is released, one row at a time.
Handover(r) ==
    /\ tk[A(r)].st = "handover"
    /\ LET e == tk[A(r)].e
           old == {o \in Runtimes \ {r} : HeadIx(e, o) # 0 /\ outbox[HeadIx(e, o)].s = "admitted"}
       IN  IF old = {}
           THEN tk' = [tk EXCEPT ![A(r)].st = "reserved"] /\ UNCHANGED <<outbox, wasFinal>>
           ELSE \E o \in old : Write(e, o, "released") /\ UNCHANGED tk
    /\ UNCHANGED <<live, up, hist, env>>

-----------------------------------------------------------------------------
TaskStep(t) ==
    \/ Reserve(t) \/ RecheckAdmissible(t) \/ RecheckHolders(t) \/ Release(t) \/ Drop(t)
    \/ ReadAttempts(t) \/ Decide(t) \/ WriteFinal(t) \/ WriteAttempting(t)
    \/ Act(t) \/ Respond(t) \/ Leave(t)

HandlerStep(r) == Pick(r) \/ Enter(r) \/ TaskStep(H(r))
AdopterStep(r) == SweepRead(r) \/ AdoptNext(r) \/ Reread(r) \/ AdoptAct(r) \/ Handover(r) \/ TaskStep(A(r))

Next ==
    \/ \E a \in Effects \cup {None} : Flip(a)
    \/ \E e \in Effects : Expire(e)
    \/ \E r \in Runtimes : Start(r) \/ Crash(r) \/ HandlerStep(r) \/ AdopterStep(r)
    \/ \E t \in Tasks : Fail(t)

Spec == Init /\ [][Next]_vars

\* A state constraint for configs with several runtimes at once. Two runtimes
\* that reserve one key can both release and try again without end
\* (rt/effects.py:8-9, 104-109), so the outbox has no bound of its own there.
RowBound == Len(outbox) <= MaxRows

\* Owner tokens are interchangeable. For safety checks only.
RuntimeSymmetry == Permutations(Runtimes)

\* Every task takes its next step, and a runtime that can start does. Crashes,
\* task failures and the environment are not fair: they stop at their bounds.
Fair == \A r \in Runtimes : WF_vars(HandlerStep(r)) /\ WF_vars(AdopterStep(r)) /\ WF_vars(Start(r))
LiveSpec == Spec /\ Fair

-----------------------------------------------------------------------------
\* Safety.

TypeOK ==
    /\ adm \in Effects \cup {None}
    /\ expired \subseteq Effects \ NonIdem
    /\ \A r \in Runtimes : up[r] \in {"fresh", "up", "dead"} /\ live[r] \subseteq Effects
    /\ \A i \in 1..Len(outbox) : outbox[i].e \in Effects /\ outbox[i].o \in Runtimes
    /\ Solo => Cardinality({r \in Runtimes : up[r] = "up"}) <= 1

\* The outbox is a write-ahead record: a request is sent only for an effect
\* that has an `attempting` row.
WriteAhead == \A e \in sent : HasAttempt(e)

\* At most once, NotIdempotent: the write of a NotIdempotent effect happens at
\* most once, whatever crashes.
NonIdemAppliedOnce == \A e \in NonIdem : applied[e] <= 1

\* At most once, Idempotent: the write of an Idempotent effect happens at most
\* once, given a target that deduplicates inside the window.
IdemAppliedOnce == \A e \in Effects \ NonIdem : applied[e] <= 1

\* One key, one write: of the effects on one key, at most one was written.
OneWritePerKey == Cardinality({e \in Effects : applied[e] > 0}) <= 1

\* The key is a lock: at most one effect of the key is past the gate and not
\* failed, by the outbox's own account.
KeyExclusive == Cardinality({e \in Effects : St(e) \in {"attempting", "retryable", "confirmed", "unknown"}}) <= 1

\* The recorded outcome is true: a confirmed effect was written, a failed one
\* was not.
OutcomeTruth ==
    \A e \in Effects : /\ St(e) = "confirmed" => applied[e] >= 1
                       /\ St(e) = "failed" => applied[e] = 0

\* A final state is final: no later row changes the state of an effect that is
\* confirmed, failed or unknown.
FinalIsStable == \A e \in Effects : wasFinal[e] # None => St(e) = wasFinal[e]

\* No stale retry. No request is sent for an effect when, at the decision to
\* send it, the task knew the body had not run (every attempt so far was
\* answered retryable) and the effect was not admissible.
NoStaleRetry == staleRetry = {}

\* No stale resume. The same, for knowledge the runtime had and lost: no
\* request is sent for an effect whose every earlier attempt was seen to be
\* answered retryable, by this process or one before it, when the effect was
\* not admissible at the decision to send it.
NoStaleResume == staleResume = {}

\* `unknown` means what it says: an effect is unknown only if some attempt of
\* it had an outcome the runtime did not see as clean.
UnknownIsHonest == \A e \in Effects : St(e) = "unknown" => e \in dirty

\* At least once, Idempotent: an Idempotent effect is in a final state only if
\* a request for it was sent, or its window closed first.
IdemFinalWasSent == \A e \in Effects \ NonIdem : Final(e) => e \in sent \/ e \in expired

\* The same for NotIdempotent effects. It cannot hold: a crash between the
\* `attempting` row and the request is indistinguishable from one after it.
NonIdemFinalWasSent == \A e \in NonIdem : Final(e) => e \in sent

\* A reissued effect never gets as far as a reservation. An invariant of the
\* code as written, which is the reissue finding. It must fail once the
\* "reissue" fix is on.
ReissueNeverReserved == \A i \in 1..Len(outbox) : outbox[i].e \notin Reissues

-----------------------------------------------------------------------------
\* Liveness, under LiveSpec.

\* The paper's 6.2: at least one attempt per admitted effect.
AdmittedIsAttempted == \A e \in Effects : (e \in passed) ~> HasAttempt(e)

\* What holds instead: no effect stays mid-flight forever.
Settles == \A e \in Effects : []<>(~MidFlight(e))

\* An effect that was attempted ends in a final state, or was released because
\* it is known not to have run ("retry_recheck").
AttemptedEnds == \A e \in Effects : HasAttempt(e) ~> (Final(e) \/ St(e) = "released")

\* A reissue that stays admissible passes the gate and is attempted.
ReissueRuns == \A e \in Reissues : <>[](adm = e) => <>HasAttempt(e)
=============================================================================
