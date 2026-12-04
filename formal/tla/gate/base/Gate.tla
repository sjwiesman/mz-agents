------------------------------- MODULE Gate -------------------------------
(* The effects gate of mz-workflows (paper 3.7, rule K5; effects.py; views        *)
(* outbox_heads, effect_state, key_holders, claims, admissible, eligible).     *)
(*                                                                             *)
(* Abstractions:                                                               *)
(*  - Every effect in Effects wants the same (action, key). That is the only   *)
(*    interesting case: effects on different keys do not interact.             *)
(*  - `adm` is the set of effects the view `admissible` holds. The environment *)
(*    changes it at will (Flip), which stands for rollback, hold, pause,       *)
(*    budget, conflict and the settle window.                                  *)
(*  - The outbox is a sequence. A row's index is its commit order, and it      *)
(*    stands for the row's `at` stamp. The model therefore assumes stamp order *)
(*    equals commit order. See formal.md for why that deserves its own model.  *)
(*  - Each statement of effects.py is one atomic step, because every statement *)
(*    is its own Materialize transaction and reads are strictly serializable.  *)
(*  - A runtime has one task. A real runtime has one task per (action, key),   *)
(*    and all effects here share a key, so this is exact for the handler path. *)
(*  - No compensation: a key, once an effect on it was attempted, is never     *)
(*    free again.                                                              *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    Runtimes,       \* owner tokens
    Effects,        \* effect IDs, all on one (action, key)
    NonIdem,        \* subset of Effects whose action is NotIdempotent
    CheckHolders,   \* TRUE: the recheck reads key_holders (the K5 fix for I6)
    Adopt,          \* TRUE: recover() and sweep() are modelled
    Solo,           \* TRUE: at most one runtime is up at a time (assumption 2)
    MaxFlips,       \* bound on environment changes
    MaxCrashes      \* bound on crashes

VARIABLES outbox, adm, pc, acts, flips, crashes

vars == <<outbox, adm, pc, acts, flips, crashes>>

Idle == [st |-> "idle"]
Down == [st |-> "down"]

Rows(e, o) == {i \in 1..Len(outbox) : outbox[i].e = e /\ outbox[i].o = o}
Max(S) == CHOOSE i \in S : \A j \in S : j <= i

\* outbox_heads: the newest row per (effect, owner), as an index. 0 when none.
HeadIx(e, o) == IF Rows(e, o) = {} THEN 0 ELSE Max(Rows(e, o))
Heads(e) == {HeadIx(e, o) : o \in Runtimes} \ {0}

\* effect_state: the newest head that is not released, else the newest head.
EffectState(e) ==
    LET live == {i \in Heads(e) : outbox[i].s # "released"}
    IN  IF live # {} THEN Max(live) ELSE IF Heads(e) # {} THEN Max(Heads(e)) ELSE 0

\* claims: some effect holds the key.
Claimed == \E e \in Effects : EffectState(e) # 0 /\ outbox[EffectState(e)].s # "released"

\* key_holders, minus this runtime's own head for this effect.
Others(e, r) ==
    {<<f, o>> \in Effects \X Runtimes :
        /\ <<f, o>> # <<e, r>>
        /\ HeadIx(f, o) # 0
        /\ outbox[HeadIx(f, o)].s # "released"}

Write(e, o, s) == outbox' = Append(outbox, [e |-> e, o |-> o, s |-> s])

Init ==
    /\ outbox = <<>>
    /\ adm \in SUBSET Effects
    /\ pc = [r \in Runtimes |->
               IF Solo /\ r # (CHOOSE x \in Runtimes : TRUE) THEN Down ELSE Idle]
    /\ acts = [e \in Effects |-> 0]
    /\ flips = 0
    /\ crashes = 0

\* The environment invalidates or revalidates an effect.
Flip(e) ==
    /\ flips < MaxFlips
    /\ adm' = IF e \in adm THEN adm \ {e} ELSE adm \cup {e}
    /\ flips' = flips + 1
    /\ UNCHANGED <<outbox, pc, acts, crashes>>

\* handle(): read `eligible` afresh. The read is a transaction of its own.
Pick(r, e) ==
    /\ pc[r] = Idle
    /\ e \in adm
    /\ ~Claimed
    /\ pc' = [pc EXCEPT ![r] = [st |-> "picked", e |-> e]]
    /\ UNCHANGED <<outbox, adm, acts, flips, crashes>>

\* _admit(): the reservation.
Reserve(r) ==
    /\ pc[r].st = "picked"
    /\ Write(pc[r].e, r, "admitted")
    /\ pc' = [pc EXCEPT ![r] = [st |-> "reserved", e |-> pc[r].e]]
    /\ UNCHANGED <<adm, acts, flips, crashes>>

\* _recheck(), strictly after the reservation, then either go on or release.
Recheck(r) ==
    /\ pc[r].st = "reserved"
    /\ LET e == pc[r].e
           ok == e \in adm /\ (~CheckHolders \/ Others(e, r) = {})
       IN  IF ok
           THEN /\ pc' = [pc EXCEPT ![r] = [st |-> "go", e |-> e]]
                /\ UNCHANGED outbox
           ELSE /\ Write(e, r, "released")
                /\ pc' = [pc EXCEPT ![r] = Idle]
    /\ UNCHANGED <<adm, acts, flips, crashes>>

\* execute(): write `attempting`, then POST /act. The target runs the body.
Attempt(r) ==
    /\ pc[r].st = "go"
    /\ Write(pc[r].e, r, "attempting")
    /\ acts' = [acts EXCEPT ![pc[r].e] = @ + 1]
    /\ pc' = [pc EXCEPT ![r] = [st |-> "acting", e |-> pc[r].e]]
    /\ UNCHANGED <<adm, flips, crashes>>

\* The outcome arrives and is recorded.
Finish(r) ==
    /\ pc[r].st = "acting"
    /\ \E s \in {"confirmed", "failed"} : Write(pc[r].e, r, s)
    /\ pc' = [pc EXCEPT ![r] = Idle]
    /\ UNCHANGED <<adm, acts, flips, crashes>>

Crash(r) ==
    /\ pc[r] # Down
    /\ crashes < MaxCrashes
    /\ crashes' = crashes + 1
    /\ pc' = [pc EXCEPT ![r] = Down]
    /\ UNCHANGED <<outbox, adm, acts, flips>>

Start(r) ==
    /\ pc[r] = Down
    /\ Solo => \A q \in Runtimes : pc[q] = Down
    /\ pc' = [pc EXCEPT ![r] = Idle]
    /\ UNCHANGED <<outbox, adm, acts, flips, crashes>>

\* recover() and sweep(): read effect_state for an admitted or attempting
\* effect, whichever runtime wrote it. effects.py guards only against a task of
\* the same process (`_live`), which the idle precondition stands for.
AdoptRead(r, e) ==
    /\ Adopt
    /\ pc[r] = Idle
    /\ EffectState(e) # 0
    /\ outbox[EffectState(e)].s \in {"admitted", "attempting"}
    /\ pc' = [pc EXCEPT ![r] = [st |-> "adopting", e |-> e,
                                 s |-> outbox[EffectState(e)].s,
                                 o |-> outbox[EffectState(e)].o]]
    /\ UNCHANGED <<outbox, adm, acts, flips, crashes>>

\* _recover_one(): an admitted reservation is released in its owner's name and
\* reserved afresh. An attempting effect is resumed if idempotent, else unknown.
AdoptWrite(r) ==
    /\ pc[r].st = "adopting"
    /\ LET e == pc[r].e
       IN  IF pc[r].s = "admitted"
           THEN /\ Write(e, pc[r].o, "released")
                /\ pc' = [pc EXCEPT ![r] = [st |-> "picked", e |-> e]]
           ELSE IF e \in NonIdem
                THEN /\ Write(e, r, "unknown")
                     /\ pc' = [pc EXCEPT ![r] = Idle]
                ELSE /\ pc' = [pc EXCEPT ![r] = [st |-> "go", e |-> e]]
                     /\ UNCHANGED outbox
    /\ UNCHANGED <<adm, acts, flips, crashes>>

Next ==
    \/ \E e \in Effects : Flip(e)
    \/ \E r \in Runtimes, e \in Effects : Pick(r, e) \/ AdoptRead(r, e)
    \/ \E r \in Runtimes :
          Reserve(r) \/ Recheck(r) \/ Attempt(r) \/ Finish(r) \/ Crash(r) \/ Start(r) \/ AdoptWrite(r)

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
\* Safety.

\* A NotIdempotent action body is sent at most once per effect ID.
ActOnce == \A e \in NonIdem : acts[e] <= 1

\* One (action, key) is acted on by at most one effect (no last-writer-wins).
OneEffectPerKey == Cardinality({e \in Effects : acts[e] > 0}) <= 1

\* An effect is acted on only if it has an `attempting` row (outbox is the commit record).
ActsAreRecorded == \A e \in Effects : acts[e] > 0 =>
                       \E i \in 1..Len(outbox) : outbox[i].e = e /\ outbox[i].s = "attempting"

\* Liveness, under weak fairness of every runtime step and no further crashes:
\* an effect past its recheck reaches a final outbox state (6.2, "at least one attempt").
Final(e) == EffectState(e) # 0 /\ outbox[EffectState(e)].s \in {"confirmed", "failed", "unknown"}
Fair == \A r \in Runtimes :
            WF_vars(Reserve(r) \/ Recheck(r) \/ Attempt(r) \/ Finish(r) \/ Start(r) \/ AdoptWrite(r)
                    \/ \E e \in Effects : AdoptRead(r, e))
Admitted(e) == \E r \in Runtimes : pc[r].st = "go" /\ pc[r].e = e
ReachesFinal == \A e \in Effects : Admitted(e) ~> Final(e)
LiveSpec == Spec /\ Fair
=============================================================================
