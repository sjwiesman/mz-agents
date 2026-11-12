------------------------------- MODULE Model -------------------------------
(* The execution model of mz-agents with one commitment fact, defined in       *)
(* MODEL.md in this directory. The one fact is `base[c]`, the newest run of    *)
(* case c the Settler accepted. Ownership, the case seal, `decided` and        *)
(* staleness are functions of it.                                              *)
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
(* An await reads the effect's outcome key. Absent: the run is pending.        *)
(* Confirmed: the body goes on and the run is done. Failed: with UseReissue    *)
(* and the awaited effect "e" the body declares the reissue "r" and is done,   *)
(* otherwise the run failed. Unknown: with UseReissue and the awaited effect   *)
(* "e" the body reads the operator's decision key u. With the decision it      *)
(* declares the reissue "r" and is done, otherwise the run failed.             *)
(* Compensated: the run failed. A done run of a case outside KeepOpen asks to  *)
(* end the case.                                                               *)
(*                                                                             *)
(* Effects are "f", "e" and "r" on key "k" and "e2" on key "k2". "r" is the    *)
(* reissue of "e". The undo of an effect with a declared undo is an effect of  *)
(* its own, `UndoOf(e)`, on a key of its own. `All` is both kinds.             *)
(*                                                                             *)
(* Abstractions, each argued in MODEL.md under "What the TLA+ spec abstracts": *)
(*  - A step of the model is one database statement, read at one time.         *)
(*  - An index of `runs[c]` is the run's version and its commit order.         *)
(*  - The outbox is the state of its newest row per effect, with the count of  *)
(*    `attempting` rows since the last `released` row.                         *)
(*  - A read followed by a write that depends on nothing else is one step      *)
(*    wherever a change between the two has the same effect as a change after  *)
(*    the write. The two places where it does not, the Settler's recheck and   *)
(*    its write, and an invocation's read and its record, are two steps.       *)
(*  - The undo case of an orphan is not a case of the model. Its one effect,   *)
(*    the undo, is: it passes every step of the gate, and `UndoAdmissible` is  *)
(*    its `admissible`.                                                        *)
(*  - No clock. The settle window, pauses, budgets, timers, loops, voiding,    *)
(*    cancellation and requests to models and people are not modelled.         *)
(*                                                                             *)
(* `Off` names the rules switched off, for the mutation configs that show a    *)
(* property is not vacuous. The intended model is `Off = {}`.                  *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    Effects,        \* the effect IDs in play, a subset of {"f", "e", "e2", "r"}
    PE0, PE1,       \* the effects P declares when x is "0", "1"
    KidOn,          \* the values of x on which P declares C
    CE0, CE1,       \* the effects C declares when z is "0", "1"
    AwaitP, AwaitC, \* the effect whose outcome the body awaits, or "none"
    UseReissue,     \* TRUE: a body that sees "e" failed declares "r"
    KeepOpen,       \* the cases whose done runs do not ask to end the case
    UseStep,        \* TRUE: P has step S
    NonIdem,        \* the effects and undos whose action is NotIdempotent
    HasUndo,        \* the effects whose action declares an undo
    FlipKeys,       \* the input keys the environment may change
    StaleDispatch,  \* TRUE: an invocation may start for a case that is not due
    MaxFlips, MaxRuns, MaxCrashes, MaxAttempts, MaxLost,
    MaxUndoFails,   \* the clean refusals, retryable or permanent, the undos get in all
    MaxResolves,
    MaxPermits,     \* 1: an operator may choose to reissue "e" once it is `unknown`
    Off             \* the rules switched off, a set of the names below

\* "A1":  a finished case shows only its sealed run
\* "A2":  a run is accepted by a recheck, never at its record
\* "A4":  a finished case exists and is settled whatever its parent declares
\* "B1":  a run that executed a sealed step the seal does not name is rolled back
\* "B2":  one Settler handler per case
\* "C1":  an undo waits until every live case that asked for its target is decided
\* "C2":  the undo order reads the stored table of declarers
\* "C3":  the undo wait covers every case that declared a declarer of the target
\* "D1":  a conflict counts what every live case wants, valid or not
\* "F1":  a failed effect gives up its key to a validly declared reissue
\* "F2":  a retry after a clean refusal rechecks `admissible`
\* "F3":  an uncertain Idempotent effect is sent again whatever its attempt count
\* "F6":  a clean refusal with an attempt left is a durable `retryable` row
\* "F8":  an unknown effect gives up its key to a validly declared reissue
\* "F9":  an effect that has been through the gate is never eligible again
\* "F10": a failed or unknown effect gives up its key to its reissue alone
\* "K4":  an effect commits only for a case that stands
\* "L1":  an admission needs a case that stands, not one that is decided
\* "L2":  an undo needs every asker decided, not only standing
\* "L3":  an undo needs every asker decided, not only with its latest run accepted
\* "UR":  a clean `retryable` refusal of an undo with an attempt left is retried
\* "UF2", "UF3", "UF6": the rules F2, F3 and F6 for an undo
On(n) == n \notin Off

VARIABLES
    world,      \* input key -> value
    runs,       \* case -> sequence of recorded runs
    base,       \* case -> the newest run the Settler accepted, 0 when none
    sseal,      \* the seal of P's step S: [run, out], run 0 when not sealed
    decl,       \* table effect_declarers: <<effect, case>> pairs, insert only
    kid,        \* table case_declarers: P has declared C
    st,         \* effect or undo -> outbox state
    natt,       \* effect or undo -> `attempting` rows since its last `released` row
    hasAtt,     \* the effects with an `attempting` row since their last release
    expired,    \* the Idempotent effects whose window has closed
    conf,       \* the confirmed effects, in the order they confirmed
    res,        \* key -> the effect an operator chose, or "none"
    up,         \* the runtime process is running
    inv,        \* case -> the invocation in flight
    slr,        \* case -> slot -> the Settler handler in flight
    fresh,      \* in memory: effects whose `attempting` row this process wrote and has not sent
    clean,      \* in memory, only without F6: effects whose last attempt was refused cleanly
    applied,    \* history: effect -> times its write happened at the target
    sent,       \* history: effects for which a request reached the target
    dirty,      \* effects with an attempt whose outcome the runtime did not see as clean. It is
                \*   a function of the outbox: an `attempting` row since the last release that
                \*   is neither the newest row nor followed by a `retryable` row
    wasValid,   \* history: case -> runs that were, at some instant after their record,
                \*   the latest run, done, current and of a live settled case
    bad,        \* history: names of the rule violations seen, see the properties
    flips, crashes, losts, ufails, resolves

durable == <<runs, base, sseal, decl, kid>>
outbox == <<st, natt, hasAtt, expired, conf>>
memory == <<inv, slr, fresh, clean>>
counts == <<flips, crashes, losts, ufails, resolves>>
vars == <<world, durable, outbox, res, up, memory, applied, sent, dirty, wasValid, bad, counts>>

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

MidFlight == {"admitted", "attempting", "retryable"}
Final == {"confirmed", "failed", "unknown"}
Open == {"none", "released"}

IdleInv == [st |-> "idle", v |-> "-", ss |-> "-", y |-> "-", oc |-> "-", d |-> "-"]
IdleTask == [job |-> "idle", run |-> 0, out |-> "-"]
Slots == {"case", "step"}

----------------------------------------------------------------------------
(* The body, as functions of a run's snapshot. A run is [v, ss, y, oc, d] plus *)
(* the flags `gone` (deleted by maintenance) and `late` (history). v is the    *)
(* value of the case's input key. ss is what `sealed:S`                        *)
(* held: "absent", an output, or "none" without a step. y is the value of y    *)
(* read inside S, "none" when S did not execute. oc is the outcome read by     *)
(* the await, "-" when the body awaited nothing. d is the operator's decision  *)
(* on reissuing "e", "-" when the body did not read it.                        *)

InKey(c) == IF c = "P" THEN "x" ELSE "z"
HasStep(c) == UseStep /\ c = "P"
BodyEff(c, v) == IF c = "P" THEN (IF v = "0" THEN PE0 ELSE PE1) ELSE (IF v = "0" THEN CE0 ELSE CE1)
Aw(c) == IF c = "P" THEN AwaitP ELSE AwaitC
Awaited(c, v) == IF Aw(c) \in BodyEff(c, v) THEN Aw(c) ELSE "none"
\* The body reads the operator's decision when it sees "e" unknown.
Asks(c, v, oc) == UseReissue /\ Awaited(c, v) = "e" /\ oc = "unknown"
Reissues(c, r) ==
    /\ UseReissue /\ Awaited(c, r.v) = "e"
    /\ r.oc = "failed" \/ (r.oc = "unknown" /\ r.d = "1")

Executed(c, r) == HasStep(c) /\ r.ss = "absent"
Sout(c, r) == IF ~HasStep(c) THEN "none" ELSE IF r.ss = "absent" THEN r.y ELSE r.ss
Status(c, r) ==
    IF r.oc \in {"-", "confirmed"} THEN "done"
    ELSE IF r.oc = "absent" THEN "pending"
    ELSE IF Reissues(c, r) THEN "done"
    ELSE "failed"
\* The effects the run declares, and whether it declares the child.
Names(c, r) == (BodyEff(c, r.v) \cup (IF Reissues(c, r) THEN {"r"} ELSE {})) \cap Effects
Spawns(c, r) == c = "P" /\ r.v \in KidOn
Ends(c, r) == Status(c, r) = "done" /\ c \notin KeepOpen

\* The outcome key of an effect.
Outcome(e) == IF st[e] \in Final \cup {"compensated"} THEN st[e] ELSE "absent"

----------------------------------------------------------------------------
(* The derived relations of MODEL.md.                                          *)

Kept(c) == {i \in 1..Len(runs[c]) : ~runs[c][i].gone}
\* The newest kept run is nearly always the last one recorded.
Top(c) ==
    LET n == Len(runs[c])
    IN  IF n = 0 \/ ~runs[c][n].gone THEN n ELSE IF Kept(c) = {} THEN 0 ELSE Max(Kept(c))

\* The case seal is the acceptance of a run that asked to end the case.
Finished(c) == base[c] # 0 /\ Ends(c, runs[c][base[c]])

\* case_runs: the runs the engine reads. A finished case shows its base run.
Vis(c) == IF Finished(c) /\ On("A1") THEN {base[c]} ELSE Kept(c)
Latest(c) == IF Finished(c) /\ On("A1") THEN base[c] ELSE Top(c)
LRun(c) == runs[c][Latest(c)]

\* owning_runs: the runs from the base to the latest.
OwningRuns(c) == {i \in Kept(c) : base[c] <= i /\ i <= Latest(c)}

\* rollback: a live read of the latest run differs from the key's current
\* value. Reads of a finished case are not live. Reads made in a sealed scope
\* are not live, except the absent read of the scope's own seal by a run the
\* seal does not name (B1).
RolledBack(c) ==
    /\ Latest(c) # 0
    /\ ~Finished(c)
    /\ LET l == LRun(c)
       IN  \/ l.v # world[InKey(c)]
           \/ l.oc # "-" /\ l.oc # Outcome(Awaited(c, l.v))
           \/ l.d # "-" /\ l.d # world["u"]
           \/ Executed(c, l) /\ sseal.run = 0 /\ l.y # world["y"]
           \/ On("B1") /\ Executed(c, l) /\ sseal.run \notin {0, Latest(c)}

\* cases: P is a root. C exists while its seal or an owning run of P declares it.
\* A finished case is a root (A4): it exists whatever its parent declares.
Rooted(c) == c = "P" \/ (Finished(c) /\ On("A4"))
Live(c) == Rooted(c) \/ \E i \in OwningRuns("P") : Spawns("P", runs["P"][i])

\* settled: a root, a finished case, or a child the latest run of its settled
\* parent declares, that run neither failed nor rolled back.
Settled(c) ==
    \/ Rooted(c)
    \/ /\ Latest("P") # 0
       /\ Status("P", LRun("P")) # "failed"
       /\ ~RolledBack("P")
       /\ Spawns("P", LRun("P"))

\* owned: what the owning runs of a live case declare, held or not.
Owned(c) == IF Live(c) THEN UNION {Names(c, runs[c][i]) : i \in OwningRuns(c)} ELSE {}
OwnedAny(e) == \E c \in Cases : e \in Owned(c)

\* The levels of commitment of a case, each a conjunct on the one before.
\* It stands: settled, and its latest run is neither failed nor rolled back.
\* It is decided: it stands, and its latest run is its base.
Stands(c) == Settled(c) /\ Latest(c) # 0 /\ ~RolledBack(c) /\ Status(c, LRun(c)) # "failed"
Decided(c) == Stands(c) /\ base[c] = Latest(c)

\* An admission needs a case that stands.
Commits(c) ==
    IF ~On("K4") THEN Settled(c) /\ Latest(c) # 0 ELSE IF ~On("L1") THEN Decided(c) ELSE Stands(c)
ValidDecl(e) == \E c \in Cases : Commits(c) /\ e \in Names(c, LRun(c))

\* What a live case wants for a key: what its latest run names for it, else
\* what it still holds.
Wants(c, k) ==
    IF ~Live(c) \/ Latest(c) = 0 THEN {}
    ELSE LET now == {e \in Names(c, LRun(c)) : KeyOf(e) = k}
         IN  IF now # {} THEN now ELSE {e \in Owned(c) : KeyOf(e) = k}

\* A version contends for its key while it has not been through the gate.
Contended(e) ==
    \E c \in Cases : \E e2 \in Wants(c, KeyOf(e)) \ {e} : st[e2] \in Open
ContendedValid(e) ==
    \E e2 \in Effects \ {e} : KeyOf(e2) = KeyOf(e) /\ ValidDecl(e2) /\ st[e2] \in Open
Conflict(e) ==
    /\ res[KeyOf(e)] # e
    /\ \/ res[KeyOf(e)] # "none"
       \/ IF On("D1") THEN Contended(e) ELSE ContendedValid(e)

\* key_holders: the key is a lock. A failed or an unknown effect f yields it
\* to its reissue e, and to no other effect, while a valid run declares the
\* reissue (F1, F8, F10). For an unknown effect that run read the operator's
\* decision.
Reissued(f) == \E r \in Effects : ReissueOf(r) = f /\ ValidDecl(r)
GaveUp(f) == (st[f] = "failed" /\ On("F1")) \/ (st[f] = "unknown" /\ On("F8"))
Yields(f, e) == GaveUp(f) /\ Reissued(f) /\ (On("F10") => ReissueOf(e) = f)
Blocks(f, e) ==
    f # e /\ KeyOf(f) = KeyOf(e) /\ st[f] \notin Open \cup {"compensated"} /\ ~Yields(f, e)
KeyFree(e) == \A f \in All : ~Blocks(f, e)

\* orphaned: past the gate and no live case owns it, held declarations included.
Orphaned(e) == st[e] \in MidFlight \cup {"confirmed"} /\ ~OwnedAny(e)

\* Two effects are related when one case declared both. The table, or with C2
\* off the runs maintenance has kept.
Related(a, b) ==
    IF On("C2") THEN \E c \in Cases : <<a, c>> \in decl /\ <<b, c>> \in decl
    ELSE \E c \in Cases : \E i, j \in Kept(c) : a \in Names(c, runs[c][i]) /\ b \in Names(c, runs[c][j])
Pos(e) == CHOOSE i \in 1..Len(conf) : conf[i] = e
Later(n, o) == Pos(n) > Pos(o)

\* The undo case of an orphan: confirmed, with a declared undo, and no related
\* orphan with an undo is in flight or was confirmed later.
UndoWanted(e) ==
    /\ st[e] = "confirmed" /\ e \in HasUndo /\ Orphaned(e)
    /\ \A n \in Effects \ {e} :
        (n \in HasUndo /\ Orphaned(n) /\ Related(n, e)) => (st[n] = "confirmed" /\ ~Later(n, e))

\* Every case that asked for the effect, itself or through a child (C3).
Declarers(e) == {c \in Cases : <<e, c>> \in decl}
Askers(e) == Declarers(e) \cup (IF kid /\ <<e, "C">> \in decl THEN {"P"} ELSE {})
Quiet(e) == \A c \in Askers(e) : Live(c) => Decided(c)
UndoWait(e) ==
    \A c \in (IF On("C3") THEN Askers(e) ELSE Declarers(e)) :
        Live(c) => IF ~On("L2") THEN Stands(c) ELSE IF ~On("L3") THEN base[c] = Latest(c) ELSE Decided(c)
UndoAdmissible(e) == UndoWanted(e) /\ (On("C1") => UndoWait(e))

\* admissible, eligible, and the recheck. An undo is an effect: its case
\* exists and stands while `UndoAdmissible` holds for its target. An effect
\* that has been through the gate is never eligible again (F9). With F9 off
\* only its own claim on the key keeps it out.
Wanted(a) == IF a \in Undos THEN UndoAdmissible(Target(a)) ELSE ValidDecl(a) /\ ~Conflict(a)
Admissible(a) == st[a] \in Open \cup MidFlight /\ Wanted(a)
Eligible(a) ==
    /\ KeyFree(a) /\ Wanted(a)
    /\ IF On("F9") THEN st[a] \in Open
       ELSE st[a] \in Open \/ (st[a] \in {"failed", "unknown"} /\ GaveUp(a) /\ Reissued(a))
RecheckOK(a) == Admissible(a) /\ KeyFree(a)

\* The agenda.
Due(c) == Live(c) /\ ~Finished(c) /\ (Latest(c) = 0 \/ RolledBack(c))
\* A finished case is decided, so only an unfinished case is acceptable. The
\* conjunct is stated for the config with A1 off.
Acceptable(c) == Stands(c) /\ ~Decided(c) /\ ~Finished(c) /\ Status(c, LRun(c)) = "done"
SealableStep(c) ==
    /\ HasStep(c) /\ Settled(c) /\ ~Finished(c) /\ Latest(c) # 0
    /\ sseal.run = 0 /\ Executed(c, LRun(c)) /\ LRun(c).y = world["y"]
Offered(c, job) == IF job = "accept" THEN Acceptable(c) ELSE SealableStep(c)

\* stale_runs: the recorded runs that are not owning runs.
Stale(c, i) == i \in Kept(c) \ OwningRuns(c)

----------------------------------------------------------------------------
(* What the properties mean, written from the base facts.                      *)

\* Every read the run made matches now, and its step output is the sealed one.
Current(c, r) ==
    /\ r.v = world[InKey(c)]
    /\ r.oc = "-" \/ r.oc = Outcome(Awaited(c, r.v))
    /\ r.d = "-" \/ r.d = world["u"]
    /\ HasStep(c) => IF sseal.run # 0 THEN Sout(c, r) = sseal.out ELSE r.y = world["y"]
ValidNow(c) ==
    /\ Top(c) # 0 /\ ~Finished(c) /\ Live(c) /\ Settled(c)
    /\ Status(c, runs[c][Top(c)]) = "done" /\ Current(c, runs[c][Top(c)])
\* The newest run of a live settled case names the effect, is current and did
\* not fail. For a finished case the sealed run names it.
TrulyWanted(e) ==
    \E c \in Cases :
        IF Finished(c) THEN e \in Names(c, runs[c][base[c]])
        ELSE /\ Live(c) /\ Settled(c) /\ Top(c) # 0
             /\ Current(c, runs[c][Top(c)])
             /\ Status(c, runs[c][Top(c)]) # "failed"
             /\ e \in Names(c, runs[c][Top(c)])
OutOfOrder(e) ==
    \E n \in Effects \ {e} :
        /\ Orphaned(n) /\ n \in HasUndo
        /\ \E c \in Cases : <<n, c>> \in decl /\ <<e, c>> \in decl
        /\ ~(st[n] = "confirmed" /\ ~Later(n, e))
\* What a request that starts now would break. For an undo: an asker of its
\* target is undecided, or the order. For an effect: no standing run wants
\* it, its key is contested, or another effect of its key is `unknown` and
\* no operator chose this one as its reissue.
Breaks(a) ==
    IF a \in Undos
    THEN (IF Quiet(Target(a)) THEN {} ELSE {"undoUndecided"})
         \cup (IF OutOfOrder(Target(a)) THEN {"undoOrder"} ELSE {})
    ELSE (IF TrulyWanted(a) THEN {} ELSE {"heldCommit"})
         \cup (IF res[KeyOf(a)] # a /\ Contended(a) THEN {"contested"} ELSE {})
         \cup (IF \E f \in Effects \ {a} :
                    /\ KeyOf(f) = KeyOf(a) /\ st[f] = "unknown"
                    /\ ~(ReissueOf(a) = f /\ world["u"] = "1")
               THEN {"unchosen"} ELSE {})

----------------------------------------------------------------------------
Init ==
    /\ world = [k \in {"x", "y", "z", "u"} |-> "0"]
    /\ runs = [c \in Cases |-> <<>>]
    /\ base = [c \in Cases |-> 0]
    /\ sseal = [run |-> 0, out |-> "-"]
    /\ decl = {}
    /\ kid = FALSE
    /\ st = [a \in All |-> "none"]
    /\ natt = [a \in All |-> 0]
    /\ hasAtt = {}
    /\ expired = {}
    /\ conf = <<>>
    /\ res = [k \in Keys |-> "none"]
    /\ up = TRUE
    /\ inv = [c \in Cases |-> IdleInv]
    /\ slr = [c \in Cases |-> [s \in Slots |-> IdleTask]]
    /\ fresh = {}
    /\ clean = {}
    /\ applied = [a \in All |-> 0]
    /\ sent = {}
    /\ dirty = {}
    /\ wasValid = [c \in Cases |-> {}]
    /\ bad = {}
    /\ flips = 0 /\ crashes = 0 /\ losts = 0 /\ ufails = 0 /\ resolves = 0

----------------------------------------------------------------------------
(* The environment.                                                            *)

\* The history of valid runs, kept by every step.
Hist == wasValid' = [c \in Cases |-> wasValid[c] \cup (IF ValidNow(c)' THEN {Top(c)'} ELSE {})]

\* An input changes.
Flip(k) ==
    /\ flips < MaxFlips
    /\ world' = [world EXCEPT ![k] = Other(world[k])]
    /\ flips' = flips + 1
    /\ UNCHANGED <<durable, outbox, res, up, memory, applied, sent, dirty, bad,
                   crashes, losts, ufails, resolves>>
    /\ Hist

\* The idempotency window of e closes. It is measured from the first
\* `attempting` row since the last release. It does not close between a
\* passed window check and the delivery of the request (assumption H5). The
\* window of an effect in a final state is not modelled: no step reads it.
Expire(e) ==
    /\ e \notin NonIdem /\ e \in hasAtt /\ e \notin expired /\ e \notin fresh
    /\ st[e] \in MidFlight
    /\ expired' = expired \cup {e}
    /\ UNCHANGED <<world, durable, st, natt, hasAtt, conf, res, up, memory, applied, sent,
                   dirty, bad, counts>>
    /\ Hist

\* An operator chooses to reissue "e", which is `unknown`. The decision is a
\* fact: it is never taken back.
Permit ==
    /\ MaxPermits > 0 /\ world["u"] = "0"
    /\ "e" \in Effects /\ st["e"] = "unknown"
    /\ world' = [world EXCEPT !["u"] = "1"]
    /\ UNCHANGED <<durable, outbox, res, up, memory, applied, sent, dirty, bad, counts>>
    /\ Hist

\* An operator resolves a conflict on a key.
Resolve(k, e) ==
    /\ resolves < MaxResolves
    /\ KeyOf(e) = k /\ res[k] = "none"
    /\ res' = [res EXCEPT ![k] = e]
    /\ resolves' = resolves + 1
    /\ UNCHANGED <<world, durable, outbox, up, memory, applied, sent, dirty, bad,
                   flips, crashes, losts, ufails>>
    /\ Hist

\* The process dies. What it held in memory is gone. An attempt it had
\* written and not seen answered is uncertain from here on.
Crash ==
    /\ up /\ crashes < MaxCrashes
    /\ up' = FALSE
    /\ crashes' = crashes + 1
    /\ inv' = [c \in Cases |-> IdleInv]
    /\ slr' = [c \in Cases |-> [s \in Slots |-> IdleTask]]
    /\ dirty' = dirty \cup fresh
    /\ fresh' = {}
    /\ clean' = {}
    /\ UNCHANGED <<world, durable, outbox, res, applied, sent, bad, flips, losts, ufails, resolves>>
    /\ Hist

\* A new process starts. Recovery is the loops themselves: every loop reads
\* the durable state it acts on.
Start ==
    /\ ~up
    /\ up' = TRUE
    /\ UNCHANGED <<world, durable, outbox, res, memory, applied, sent, dirty, bad, counts>>
    /\ Hist

----------------------------------------------------------------------------
(* K1 Record. The Invoker.                                                     *)

\* The read transaction: one read_at, the case is due, and the snapshot.
Begin(c) ==
    /\ up /\ inv[c].st = "idle" /\ Len(runs[c]) < MaxRuns
    /\ Due(c) \/ (StaleDispatch /\ Live(c) /\ ~Finished(c))
    /\ LET v == world[InKey(c)]
           ss == IF ~HasStep(c) THEN "none" ELSE IF sseal.run # 0 THEN sseal.out ELSE "absent"
           aw == Awaited(c, v)
           oc == IF aw = "none" THEN "-" ELSE Outcome(aw)
       IN  inv' = [inv EXCEPT ![c] =
                      [st |-> "run", v |-> v, ss |-> ss,
                       y |-> IF ss = "absent" THEN world["y"] ELSE "none",
                       oc |-> oc,
                       d |-> IF Asks(c, v, oc) THEN world["u"] ELSE "-"]]
    /\ UNCHANGED <<world, durable, outbox, res, up, slr, fresh, clean, applied, sent, dirty,
                   bad, counts>>
    /\ Hist

\* The write transaction: the run, its intents, and the rows of the two
\* declarer tables. It reads nothing and accepts nothing. `late` is history:
\* the run is recorded after its case sealed, or after S sealed with an
\* output it did not use.
Record(c) ==
    /\ up /\ inv[c].st = "run"
    /\ LET t == inv[c]
           r == [v |-> t.v, ss |-> t.ss, y |-> t.y, oc |-> t.oc, d |-> t.d,
                 gone |-> FALSE, late |-> FALSE]
           late == Finished(c) \/ (HasStep(c) /\ sseal.run # 0 /\ Sout(c, r) # sseal.out)
       IN  /\ runs' = [runs EXCEPT ![c] = Append(@, [r EXCEPT !.late = late])]
           /\ decl' = decl \cup {<<e, c>> : e \in Names(c, r)}
           /\ kid' = (kid \/ Spawns(c, r))
           /\ base' = IF ~On("A2") /\ ~Finished(c) /\ Status(c, r) = "done"
                       THEN [base EXCEPT ![c] = Len(runs[c]) + 1] ELSE base
    /\ inv' = [inv EXCEPT ![c] = IdleInv]
    /\ UNCHANGED <<world, sseal, outbox, res, up, slr, fresh, clean, applied, sent,
                   dirty, bad, counts>>
    /\ Hist

----------------------------------------------------------------------------
(* K7 Acceptance and the step seal. The Settler, one handler per case.         *)

SlotOf(job) == IF job = "step" THEN "step" ELSE "case"

\* The recheck: one read, strictly after the run was recorded. The verdict
\* is held in memory.
Check(c, job) ==
    /\ up /\ slr[c][SlotOf(job)].job = "idle"
    /\ On("B2") => \A s \in Slots : slr[c][s].job = "idle"
    /\ Offered(c, job)
    /\ slr' = [slr EXCEPT ![c][SlotOf(job)] =
                  [job |-> job, run |-> Latest(c),
                   out |-> IF job = "step" THEN LRun(c).y ELSE "-"]]
    /\ UNCHANGED <<world, durable, outbox, res, up, inv, fresh, clean, applied, sent, dirty,
                   bad, counts>>
    /\ Hist

\* The write. It reads nothing. The acceptance of a run that asked to end the
\* case is the case seal.
Write(c, s) ==
    /\ up /\ slr[c][s].job # "idle"
    /\ LET t == slr[c][s]
       IN  /\ base' = IF t.job = "accept" THEN [base EXCEPT ![c] = t.run] ELSE base
           /\ sseal' = IF t.job = "step" /\ sseal.run = 0 THEN [run |-> t.run, out |-> t.out] ELSE sseal
    /\ slr' = [slr EXCEPT ![c][s] = IdleTask]
    /\ UNCHANGED <<world, runs, decl, kid, outbox, res, up, inv, fresh, clean, applied, sent, dirty,
                   bad, counts>>
    /\ Hist

\* Maintenance deletes one stale run.
Maintain(c, i) ==
    /\ up /\ Stale(c, i)
    /\ runs' = [runs EXCEPT ![c][i].gone = TRUE]
    /\ UNCHANGED <<world, base, sseal, decl, kid, outbox, res, up, memory, applied, sent,
                   dirty, bad, counts>>
    /\ Hist

----------------------------------------------------------------------------------------------------------------------------------------------------
(* K5 Gate. One handler per key. Every step reads the outbox state it acts on. *)
(* K6 Compensate. The undo of an orphan is an effect and takes the same steps. *)

\* Reserve: an `admitted` row takes the key.
Reserve(e) ==
    /\ up /\ Eligible(e)
    /\ st' = [st EXCEPT ![e] = "admitted"]
    /\ UNCHANGED <<world, durable, natt, hasAtt, expired, conf, res, up, memory, applied,
                   sent, dirty, bad, counts>>
    /\ Hist

Release(e) ==
    /\ st' = [st EXCEPT ![e] = "released"]
    /\ natt' = [natt EXCEPT ![e] = 0]
    /\ hasAtt' = hasAtt \ {e}
    /\ expired' = expired \ {e}

\* Recheck, strictly after the reservation, by the handler or after a
\* restart: the reservation stands and becomes the first `attempting` row, or
\* it is released.
Recheck(e) ==
    /\ up /\ st[e] = "admitted"
    /\ IF RecheckOK(e)
       THEN /\ st' = [st EXCEPT ![e] = "attempting"]
            /\ natt' = [natt EXCEPT ![e] = 1]
            /\ hasAtt' = hasAtt \cup {e}
            /\ fresh' = fresh \cup {e}
            /\ bad' = bad \cup Breaks(e)
            /\ UNCHANGED expired
       ELSE Release(e) /\ UNCHANGED <<fresh, bad>>
    /\ UNCHANGED <<world, durable, conf, res, up, inv, slr, clean, applied, sent, dirty, counts>>
    /\ Hist

\* The request reaches the target and its answer is recorded, or is lost.
\* The target of an Idempotent action that already wrote, inside the window,
\* writes nothing and replays ok. Bodies classify honestly (assumption H5).
\* An undo that confirms compensates its target in the same transaction.
Act(e) ==
    /\ up /\ st[e] = "attempting" /\ e \in fresh
    /\ sent' = sent \cup {e}
    /\ fresh' = fresh \ {e}
    /\ LET dedup == e \notin NonIdem /\ applied[e] > 0 /\ e \notin expired
           unc == e \in dirty
           left == natt[e] < MaxAttempts
           \* A clean refusal. Those of the undos are bounded.
           refused == /\ ~dedup
                      /\ e \in Undos => ufails < MaxUndoFails
                      /\ ufails' = IF e \in Undos THEN ufails + 1 ELSE ufails
       IN  \/ /\ applied' = IF dedup THEN applied ELSE [applied EXCEPT ![e] = Bump(@)]
              /\ st' = IF e \in Undos
                       THEN [st EXCEPT ![e] = "confirmed", ![Target(e)] = "compensated"]
                       ELSE [st EXCEPT ![e] = "confirmed"]
              /\ conf' = IF e \in Undos THEN conf ELSE Append(conf, e)
              /\ UNCHANGED <<dirty, losts, clean, ufails, bad>>
           \/ /\ refused
              /\ IF unc
                 THEN st' = (IF left THEN st ELSE [st EXCEPT ![e] = "unknown"])
                      /\ UNCHANGED <<clean, bad>>
                 ELSE IF left
                 THEN /\ IF e \in Undos /\ ~On("UR")
                         THEN st' = [st EXCEPT ![e] = "failed"] /\ UNCHANGED clean
                         ELSE IF RuleOn(e, "F6", "UF6")
                         THEN st' = [st EXCEPT ![e] = "retryable"] /\ UNCHANGED clean
                         ELSE clean' = clean \cup {e} /\ UNCHANGED st
                      /\ bad' = IF st'[e] = "failed" THEN bad \cup {"earlyFail"} ELSE bad
                 ELSE st' = [st EXCEPT ![e] = "failed"] /\ UNCHANGED <<clean, bad>>
              /\ UNCHANGED <<applied, conf, dirty, losts>>
           \/ /\ refused
              /\ st' = [st EXCEPT ![e] = IF unc THEN "unknown" ELSE "failed"]
              /\ UNCHANGED <<applied, conf, dirty, losts, clean, bad>>
           \/ /\ losts < MaxLost
              /\ losts' = losts + 1
              /\ dirty' = dirty \cup {e}
              /\ applied' \in IF dedup THEN {applied} ELSE {applied, [applied EXCEPT ![e] = Bump(@)]}
              /\ UNCHANGED <<st, conf, clean, ufails, bad>>
    /\ UNCHANGED <<world, durable, natt, hasAtt, expired, res, up, inv, slr,
                   flips, crashes, resolves>>
    /\ Hist

\* A retry after a clean refusal rechecks `admissible` first (F2). An effect
\* that is no longer admissible is released: it is known not to have run.
Retry(e) ==
    /\ up
    /\ st[e] = "retryable" \/ (st[e] = "attempting" /\ e \in clean)
    /\ clean' = clean \ {e}
    /\ IF RuleOn(e, "F2", "UF2") /\ ~Admissible(e)
       THEN Release(e) /\ UNCHANGED <<fresh, bad>>
       ELSE /\ st' = [st EXCEPT ![e] = "attempting"]
            /\ natt' = [natt EXCEPT ![e] = @ + 1]
            /\ fresh' = fresh \cup {e}
            /\ bad' = bad \cup (IF Admissible(e) THEN {} ELSE {"staleRetry"}) \cup Breaks(e)
            /\ UNCHANGED <<hasAtt, expired>>
    /\ UNCHANGED <<world, durable, conf, res, up, inv, slr, applied, sent, dirty, counts>>
    /\ Hist

\* An uncertain attempt of an Idempotent effect is sent again inside its
\* window, whatever its attempt count (F3). The window check and the request
\* are one step (assumption H5 with slack).
Resend(e) ==
    /\ up /\ st[e] = "attempting" /\ e \notin fresh /\ e \notin clean
    /\ e \notin NonIdem /\ e \notin expired
    /\ RuleOn(e, "F3", "UF3") \/ natt[e] < MaxAttempts
    /\ fresh' = fresh \cup {e}
    /\ natt' = [natt EXCEPT ![e] = IF @ < MaxAttempts THEN @ + 1 ELSE @]
    /\ bad' = IF e \in dirty \/ Admissible(e) THEN bad ELSE bad \cup {"staleResume"}
    /\ UNCHANGED <<world, durable, st, hasAtt, expired, conf, res, up, inv, slr, clean,
                   applied, sent, dirty, counts>>
    /\ Hist

\* An uncertain attempt that may not be sent again ends `unknown`.
Unknown(e) ==
    /\ up /\ st[e] = "attempting" /\ e \notin fresh /\ e \notin clean
    /\ e \in NonIdem \/ e \in expired \/ (~RuleOn(e, "F3", "UF3") /\ natt[e] >= MaxAttempts)
    /\ st' = [st EXCEPT ![e] = "unknown"]
    /\ UNCHANGED <<world, durable, natt, hasAtt, expired, conf, res, up, memory, applied,
                   sent, dirty, bad, counts>>
    /\ Hist

----
InvokerStep(c) == Begin(c) \/ Record(c)
SettlerStep(c) == (\E job \in {"accept", "step"} : Check(c, job)) \/ (\E s \in Slots : Write(c, s))
GateStep(e) == Reserve(e) \/ Recheck(e) \/ Act(e) \/ Retry(e) \/ Resend(e) \/ Unknown(e)

Next ==
    \/ \E k \in FlipKeys : Flip(k)
    \/ \E a \in All : Expire(a) \/ GateStep(a)
    \/ \E e \in Effects : Resolve(KeyOf(e), e)
    \/ Permit \/ Crash \/ Start
    \/ \E c \in Cases : InvokerStep(c) \/ SettlerStep(c) \/ (\E i \in 1..Len(runs[c]) : Maintain(c, i))

Spec == Init /\ [][Next]_vars

\* Every loop of the runtime takes its next step, and a dead runtime restarts.
\* The environment, the operator, crashes and maintenance are not fair.
Fair ==
    /\ WF_vars(Start)
    /\ \A c \in Cases : WF_vars(Begin(c)) /\ WF_vars(Record(c)) /\ WF_vars(SettlerStep(c))
    /\ \A a \in All : WF_vars(GateStep(a))
LiveSpec == Spec /\ Fair

----------------------------------------------------------------------------
(* Safety.                                                                     *)

TypeOK ==
    /\ world \in [{"x", "y", "z", "u"} -> Vals]
    /\ \A c \in Cases : Len(runs[c]) <= MaxRuns /\ base[c] \in 0..Len(runs[c])
    /\ st \in [All -> Open \cup MidFlight \cup Final \cup {"compensated"}]
    /\ fresh \subseteq All /\ up \in BOOLEAN

\* S1. A seal never changes: a finished case stays finished with the same
\* sealed run and output, and the seal of S keeps its run and output.
SealFinal ==
    [][/\ \A c \in Cases : Finished(c) =>
            /\ base'[c] = base[c]
            /\ [runs'[c][base[c]] EXCEPT !.gone = FALSE] = [runs[c][base[c]] EXCEPT !.gone = FALSE]
       /\ sseal.run # 0 => sseal' = sseal]_vars

\* The base of a case only advances.
BaseAdvances == [][\A c \in Cases : base'[c] >= base[c]]_vars

\* S2. The owning run of a finished case is its sealed run, and no other.
CaseSealOwns == \A c \in Cases : Finished(c) => OwningRuns(c) = {base[c]}

\* S3. No effect of a sealed run is an orphan.
SealedEffectsKept ==
    \A c \in Cases : Finished(c) => \A e \in Names(c, runs[c][base[c]]) : ~Orphaned(e)

\* S4. A finished case stands, exists, and the effects that may commit for it
\* are those of its sealed run.
SealedRunIsLive ==
    \A c \in Cases : Finished(c) =>
        Stands(c) /\ Live(c) /\ Names(c, LRun(c)) = Names(c, runs[c][base[c]])

\* The levels nest: decided, stands, settled, exists.
LevelsNest == \A c \in Cases : (Decided(c) => Stands(c)) /\ (Stands(c) => Settled(c)) /\ (Settled(c) => Live(c))

\* S5. A run recorded after a seal it does not agree with never stands.
NoLateOwner == \A c \in Cases : Latest(c) # 0 /\ LRun(c).late => RolledBack(c)

\* S6. The run that stands for P computed with the sealed output of S.
StepSealRespected ==
    (UseStep /\ sseal.run # 0 /\ Latest("P") # 0 /\ ~RolledBack("P"))
        => Sout("P", LRun("P")) = sseal.out

\* S7. A case seal names a run that was valid, done, latest and settled.
SealedWasValid == \A c \in Cases : Finished(c) => base[c] \in wasValid[c]

\* O1. An accepted run was valid, done, latest and settled at some instant.
\* Every accepted run is the base when it is accepted, and `wasValid` only
\* grows, so the invariant covers every acceptance.
AcceptedWasValid == \A c \in Cases : base[c] # 0 => base[c] \in wasValid[c]

\* O2. Withdrawal is a decision: an orphan that a live case declared was
\* dropped by a run of that case that was valid, with every later run.
WithdrawalDecided ==
    \A e \in Effects : Orphaned(e) =>
        \A c \in Cases : (Live(c) /\ <<e, c>> \in decl) =>
            \E j \in Vis(c) : /\ j \in wasValid[c]
                              /\ \A i \in Vis(c) : i >= j => e \notin Names(c, runs[c][i])

\* O3. A child that no longer exists was dropped by a valid run of its parent.
ChildDropDecided ==
    (kid /\ ~Live("C")) =>
        \E j \in Vis("P") : /\ j \in wasValid["P"]
                            /\ \A i \in Vis("P") : i >= j => ~Spawns("P", runs["P"][i])

\* O4 (K4). No effect passes its recheck unless the newest run of a live
\* settled case names it, is current and did not fail.
NoHeldCommit == "heldCommit" \notin bad

\* O5 (K4). No undo passes its recheck while a live case that asked for its
\* target, itself or through a child, is undecided.
NoUndoWhileUndecided == "undoUndecided" \notin bad

\* G1. A write happened only for an effect the outbox knows was attempted.
AppliedIsRecorded == \A e \in All : applied[e] > 0 => st[e] \notin Open \cup {"admitted"}

\* G2, G3. At most once, for either class.
NonIdemAppliedOnce == \A e \in All \cap NonIdem : applied[e] <= 1
IdemAppliedOnce == \A e \in All \ NonIdem : applied[e] <= 1

\* An `unknown` effect whose reissue has taken the key. The operator who chose
\* the reissue accepted that both may have written.
Replaced(f) == st[f] = "unknown" /\ \E e \in Effects : ReissueOf(e) = f /\ st[e] \notin Open

\* G4. The key is a lock: one effect of a key holds it at a time.
KeyExclusive ==
    \A k \in Keys :
        Cardinality({e \in Effects : /\ KeyOf(e) = k /\ ~Replaced(e)
                                     /\ st[e] \in MidFlight \cup {"confirmed", "unknown"}}) <= 1

\* G5. Of the effects of one key, at most one is written and not compensated.
OneWritePerKey ==
    \A k \in Keys :
        Cardinality({e \in Effects : /\ KeyOf(e) = k /\ ~Replaced(e)
                                     /\ applied[e] > 0 /\ st[e] # "compensated"}) <= 1

\* G6. The recorded outcome is true.
OutcomeTruth ==
    \A e \in All : /\ st[e] \in {"confirmed", "compensated"} => applied[e] >= 1
                   /\ st[e] = "failed" => applied[e] = 0

\* G7. A final state is final. `confirmed` changes only to `compensated`.
FinalIsStable ==
    [][\A e \in All :
          /\ st[e] \in {"failed", "unknown", "compensated"} => st'[e] = st[e]
          /\ st[e] = "confirmed" => st'[e] \in {"confirmed", "compensated"}]_vars

\* G8. `unknown` only after an attempt whose outcome the runtime did not see as clean.
UnknownIsHonest == \A e \in All : st[e] = "unknown" => e \in dirty

\* G9. At least once, Idempotent: a final state only after a request, or a closed window.
IdemFinalWasSent == \A e \in All \ NonIdem : st[e] \in Final => e \in sent \/ e \in expired

\* G10. No retry and no resume is sent for an effect or an undo known not to
\* have run and no longer admissible.
NoStaleRetry == "staleRetry" \notin bad
NoStaleResume == "staleResume" \notin bad

\* G11. No effect passes its recheck while a live case wants another version
\* of its key that has not been through the gate, unless an operator chose it.
NoContestedCommit == "contested" \notin bad

\* G12. A `failed` or `unknown` effect is never offered, reserved or sent
\* again, whether or not it gave its key to a reissue.
GivenUpIsDead ==
    [][\A e \in All : st[e] \in {"failed", "unknown"} =>
          /\ ~Eligible(e) /\ st'[e] = st[e] /\ e \notin fresh' /\ applied'[e] = applied[e]]_vars

\* G13. A request starts for an effect while another effect of its key is
\* `unknown` only if it is the reissue of that effect and an operator chose it.
UnknownReissueIsChosen == "unchosen" \notin bad

\* G14. A clean `retryable` refusal with an attempt left never ends an effect
\* or an undo `failed`.
RetryableIsRetried == "earlyFail" \notin bad

\* U1. Newest first: no undo request starts while an orphan one case declared
\* with its target is in flight or was confirmed later.
UndoNewestFirst == "undoOrder" \notin bad

\* U2. Only a confirmed effect is undone. Its target is compensated exactly
\* when the undo is confirmed.
UndoOnlyConfirmed ==
    /\ \A u \in Undos : /\ st[u] # "none" => st[Target(u)] \in {"confirmed", "compensated"}
                        /\ st[u] = "confirmed" <=> st[Target(u)] = "compensated"
    /\ \A e \in Effects \ HasUndo : st[e] # "compensated"

\* M1. Maintenance is invisible: deleting a stale run changes no derived relation.
Derived ==
    <<[c \in Cases |-> <<Live(c), Settled(c), Stands(c), Decided(c), Owned(c), RolledBack(c), Due(c),
                         Acceptable(c), SealableStep(c), Latest(c), Finished(c)>>],
      [e \in Effects |-> <<Orphaned(e), UndoAdmissible(e), ValidDecl(e)>>],
      [a \in All |-> <<Admissible(a), Eligible(a)>>]>>
GoneSet == {<<c, i>> \in Cases \X (1..MaxRuns) : i <= Len(runs[c]) /\ runs[c][i].gone}
MaintenanceInvisible == [][GoneSet' # GoneSet => Derived' = Derived]_vars

----------------------------------------------------------------------------
(* Liveness, under LiveSpec.                                                   *)

RunsLeft(c) == Len(runs[c]) < MaxRuns
Entitled(e) ==
    /\ \E c \in Cases : Stands(c) /\ e \in Names(c, LRun(c))
    /\ ~Conflict(e) /\ st[e] \in Open
    /\ \A f \in Effects \ {e} : KeyOf(f) = KeyOf(e) =>
          st[f] \in Open \cup {"compensated"} \/ (st[f] \in {"failed", "unknown"} /\ ReissueOf(e) = f)

\* The runtime has nothing left to do.
Stable ==
    /\ up
    /\ \A c \in Cases :
        /\ inv[c].st = "idle" /\ \A s \in Slots : slr[c][s].job = "idle"
        /\ ~(Due(c) /\ RunsLeft(c)) /\ ~Acceptable(c) /\ ~SealableStep(c)
    /\ \A a \in All : ~Eligible(a) /\ st[a] \notin MidFlight

\* L1. Once the environment is quiet, every loop runs out of work.
Converges == <>[]Stable

\* L2. Reactivity: the newest run of every live unfinished case becomes current.
Reactive ==
    \A c \in Cases :
        <>[]((Live(c) /\ ~Finished(c) /\ RunsLeft(c)) => (Top(c) # 0 /\ Current(c, runs[c][Top(c)])))

\* L3. A done, current run of a settled case is accepted, and its case ends
\* if it asked to. A run that executed a step afresh and agrees with the seal
\* another run's execution got is re-run once first (B1), so the property
\* speaks of cases that have a run left.
DoneIsDecided ==
    \A c \in Cases :
        <>[]((ValidNow(c) /\ RunsLeft(c)) => (base[c] = Top(c) /\ ~Ends(c, runs[c][Top(c)])))

\* L4. No effect and no undo stays in flight.
Settles == \A a \in All : <>[](st[a] \notin MidFlight)

\* L5. An effect that is wanted, uncontested and whose key is free, or held
\* only by the failed or unknown effect it reissues, is admitted.
EntitledIsAdmitted == \A e \in Effects : <>[]~Entitled(e)

\* L6. An orphan with an undo whose askers are decided is compensated, unless
\* its undo ended `failed` or `unknown`.
OrphanIsUndone ==
    \A e \in Effects \cap HasUndo :
        <>[]~(UndoWanted(e) /\ Quiet(e) /\ st[UndoOf(e)] \notin {"failed", "unknown"})

----------------------------------------------------------------------------
(* Witnesses. Each is the negation of a behavior the model must be able to     *)
(* reach, so each must be violated. `check.sh` does not run them.              *)

W_Compensated == \A e \in All : st[e] # "compensated"
W_ChildSealed == ~Finished("C")
W_ParentSealed == ~Finished("P")
W_StepSealed == sseal.run = 0
W_Unknown == \A e \in Effects : st[e] # "unknown"
W_Failed == \A e \in Effects : st[e] # "failed"
W_Released == \A e \in Effects : st[e] # "released"
W_ReissueConfirmed == st["r"] # "confirmed"
W_BothConfirmed == ~(st["f"] \in {"confirmed", "compensated"} /\ st["e"] = "confirmed")
W_TwoCompensated == Cardinality({e \in Effects : st[e] = "compensated"}) < 2
W_Maintained == GoneSet = {}
W_UndoWithdrawn == [][\A u \in Undos : ~(st[u] = "admitted" /\ st'[u] = "released")]_vars
W_UndoRetryWithdrawn == [][\A u \in Undos : ~(st[u] = "retryable" /\ st'[u] = "released")]_vars
W_UndoRetried == [][\A u \in Undos : ~(st[u] = "retryable" /\ st'[u] = "attempting")]_vars
W_UndoRetriedDone == \A u \in Undos : ~(st[u] = "confirmed" /\ natt[u] > 1)
W_UndoFailed == \A u \in Undos : st[u] # "failed"
W_UndoUnknown == \A u \in Undos : st[u] # "unknown"
W_UndoResent == \A u \in Undos : ~(u \in dirty /\ st[u] = "confirmed")
W_FinishedDropped ==
    ~(Finished("C") /\ Decided("P") /\ ~Spawns("P", LRun("P"))
      /\ \E e \in Names("C", runs["C"][base["C"]]) : st[e] = "confirmed")
W_UnknownReissued == ~("e" \in Effects /\ "r" \in Effects /\ st["e"] = "unknown" /\ st["r"] = "confirmed")
W_BothWritten == ~("e" \in Effects /\ "r" \in Effects /\ applied["e"] > 0 /\ applied["r"] > 0)
W_FailedReissued == ~("e" \in Effects /\ "r" \in Effects /\ st["e"] = "failed" /\ st["r"] = "confirmed")
W_ConflictSeen == \A e \in Effects : ~(ValidDecl(e) /\ st[e] \in Open /\ Contended(e))
W_UndoWaits == \A e \in Effects : ~(UndoWanted(e) /\ ~Quiet(e))
W_HeldOwned == \A e \in Effects : ~(OwnedAny(e) /\ ~ValidDecl(e) /\ st[e] = "confirmed")
W_Unsettled == ~(Live("C") /\ ~Settled("C"))
W_StandsUndecided == \A c \in Cases : ~(Stands(c) /\ ~Decided(c) /\ Status(c, LRun(c)) = "pending")
W_AcceptedOpen == \A c \in Cases : ~(Decided(c) /\ ~Finished(c))
W_Reaccepted == [][\A c \in Cases : ~(base[c] # 0 /\ base'[c] > base[c])]_vars
W_Resolved == \A k \in Keys : res[k] = "none"
=============================================================================
