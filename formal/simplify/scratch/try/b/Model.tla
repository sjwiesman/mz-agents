------------------------------- MODULE Model -------------------------------
(* The execution model of mz-agents derived from its properties, defined in    *)
(* MODEL.md in this directory.                                                 *)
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
(*    its `attempting` rows.                                                   *)
(*  - A read followed by a write that depends on nothing else is one step      *)
(*    wherever a change between the two has the same effect as a change after  *)
(*    the write. The two places where it does not, the Settler's check and     *)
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

\* "A1":  a finished case is its sealed run: nothing recorded after is read
\* "A2":  only an accepted run moves the base of its case
\* "A4":  a finished case exists and is settled whatever its parent declares
\* "B1":  a run that executed a sealed step the seal does not name is rolled back
\* "B2":  one Settler handler per case
\* "C1":  an undo waits until every live case that asked for its target is decided
\* "C2":  a declaration row outlives the run that wrote it
\* "C3":  the undo wait covers every case that declared a declarer of the target
\* "D1":  a conflict counts what every live case wants, valid or not
\* "F1":  a failed effect gives up its key to its reissue
\* "F2":  a retry after a clean refusal passes the admission check
\* "F3":  an uncertain Idempotent effect is sent again whatever its attempt count
\* "F6":  a clean refusal with an attempt left is a durable `retryable` row
\* "F8":  an unknown effect gives up its key to its reissue
\* "F9":  an effect that has been through the gate is never eligible again
\* "F10": a failed or unknown effect gives up its key to its reissue alone
\* "UR":  a clean `retryable` refusal of an undo with an attempt left is retried
\* "UF2", "UF3", "UF6": the rules F2, F3 and F6 for an undo
On(n) == n \notin Off

VARIABLES
    world,      \* input key -> value
    runs,       \* case -> sequence of recorded runs
    acc,        \* case -> the newest accepted run, 0 when none. The acceptance of a
                \*   run that asked to end its case is the case seal
    sseal,      \* the seal of P's step S: [run, out], run 0 when not sealed
    decl,       \* table declared: <<declaration, case, version>>, insert only. A
                \*   declaration is an effect, or "C" for the child
    st,         \* effect or undo -> outbox state
    natt,       \* effect or undo -> its `attempting` rows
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
                \*   a function of the outbox: an `attempting` row that is neither the newest
                \*   row nor followed by a `retryable` row
    wasValid,   \* history: case -> runs that were, at some instant after their record,
                \*   the latest run, done, current and of a live settled case
    bad,        \* history: names of the rule violations seen, see the properties
    flips, crashes, losts, ufails, resolves

durable == <<runs, acc, sseal, decl>>
outbox == <<st, natt, expired, conf>>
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

\* An open effect is known not to have run: it has no row, or its newest row
\* is a clean refusal with an attempt left.
Open == {"none", "retryable"}
Final == {"confirmed", "failed", "unknown"}

IdleInv == [st |-> "idle", v |-> "-", ss |-> "-", y |-> "-", oc |-> "-", d |-> "-"]
IdleTask == [job |-> "idle", run |-> 0, out |-> "-"]
Slots == {"case", "step"}

----------------------------------------------------------------------------
(* The body, as functions of a run's snapshot. A run is [v, ss, y, oc, d] plus *)
(* the flags `gone` (deleted by maintenance) and `late` (history). v is the    *)
(* value of the case's input key. ss is what `sealed:S` held: "absent", an     *)
(* output, or "none" without a step. y is the value of y read inside S,        *)
(* "none" when S did not execute. oc is the outcome read by the await, "-"     *)
(* when the body awaited nothing. d is the operator's decision on reissuing    *)
(* "e", "-" when the body did not read it.                                     *)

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
\* Every declaration of the run: its effects, and "C" for the child.
Declares(c, r) == Names(c, r) \cup (IF Spawns(c, r) THEN {"C"} ELSE {})
Ends(c, r) == Status(c, r) = "done" /\ c \notin KeepOpen

\* The outcome key of an effect.
Outcome(e) == IF st[e] \in Final \cup {"compensated"} THEN st[e] ELSE "absent"

----------------------------------------------------------------------------
(* The derived relations of MODEL.md.                                          *)

\* The case seal is the acceptance of a run that asked to end the case. The
\* acceptance row carries the flag.
Finished(c) == acc[c] # 0 /\ Ends(c, runs[c][acc[c]])
Kept(c) == {i \in 1..Len(runs[c]) : ~runs[c][i].gone}

\* latest: the sealed run of a finished case, else the newest run.
Top(c) == Len(runs[c])
Latest(c) == IF Finished(c) /\ On("A1") THEN acc[c] ELSE Top(c)
LRun(c) == runs[c][Latest(c)]

\* base: the newest accepted run. Without A2, the newest done run.
Base(c) ==
    IF On("A2") THEN acc[c]
    ELSE LET D == {i \in 1..Len(runs[c]) : Status(c, runs[c][i]) = "done"}
         IN  IF D = {} THEN 0 ELSE Max(D)
\* The versions whose declarations the case owns: from its base to its latest
\* run. For a finished case the two are the sealed run.
Window(c) ==
    IF Finished(c) /\ On("A1") THEN {acc[c]}
    ELSE (IF Base(c) = 0 THEN 1 ELSE Base(c))..Len(runs[c])
\* A row of the declared table. Without C2 the row dies with its run.
Row(d, c, v) == <<d, c, v>> \in decl /\ (On("C2") \/ v \in Kept(c))
Own(c) == {d \in Effects \cup {"C"} : \E v \in Window(c) : Row(d, c, v)}

\* rollback: a live read of the latest run differs from the key's current
\* value. Reads of a finished case are not live. Reads made in a sealed scope
\* are not live. The read of the scope's own seal is live: a run that read
\* it absent is rolled back by the seal of any other run (B1).
RolledBack(c) ==
    /\ Latest(c) # 0
    /\ ~Finished(c)
    /\ LET l == LRun(c)
       IN  \/ l.v # world[InKey(c)]
           \/ l.oc # "-" /\ l.oc # Outcome(Awaited(c, l.v))
           \/ l.d # "-" /\ l.d # world["u"]
           \/ Executed(c, l) /\ sseal.run = 0 /\ l.y # world["y"]
           \/ On("B1") /\ Executed(c, l) /\ sseal.run \notin {0, Latest(c)}

\* cases: P is a root. A finished case is a root (A4). C exists while P owns
\* a declaration of it.
Rooted(c) == c = "P" \/ (Finished(c) /\ On("A4"))
Live(c) == Rooted(c) \/ "C" \in Own("P")

\* settled: a root, or a child the latest run of its settled parent declares,
\* that run neither failed nor rolled back.
Settled(c) ==
    \/ Rooted(c)
    \/ /\ Latest("P") # 0
       /\ Status("P", LRun("P")) # "failed"
       /\ ~RolledBack("P")
       /\ Spawns("P", LRun("P"))

\* owned: the effects a case that exists owns, held or not.
Owned(c) == IF Live(c) THEN Own(c) \cap Effects ELSE {}
OwnedAny(e) == \E c \in Cases : e \in Owned(c)

\* The latest run of a settled case that exists stands: neither failed nor
\* rolled back.
Stands(c) == Live(c) /\ Settled(c) /\ Latest(c) # 0 /\ ~RolledBack(c) /\ Status(c, LRun(c)) # "failed"
ValidDecl(e) == \E c \in Cases : Stands(c) /\ e \in Names(c, LRun(c))

\* What a case wants for a key: what its latest run names for it, else what
\* it still holds.
Wants(c, k) ==
    IF ~Live(c) \/ Latest(c) = 0 THEN {}
    ELSE LET now == {e \in Names(c, LRun(c)) : KeyOf(e) = k}
         IN  IF now # {} THEN now ELSE {e \in Owned(c) : KeyOf(e) = k}
WantsNow(c, k) ==
    IF ~Live(c) \/ Latest(c) = 0 THEN {} ELSE {e \in Names(c, LRun(c)) : KeyOf(e) = k}

\* A version contends for its key while it is open.
Contended(e) ==
    \E c \in Cases : \E e2 \in Wants(c, KeyOf(e)) \ {e} : st[e2] \in Open
ContendedNow(e) ==
    \E c \in Cases : \E e2 \in WantsNow(c, KeyOf(e)) \ {e} : st[e2] \in Open
ContendedValid(e) ==
    \E e2 \in Effects \ {e} : KeyOf(e2) = KeyOf(e) /\ ValidDecl(e2) /\ st[e2] \in Open
Conflict(e) ==
    /\ res[KeyOf(e)] # e
    /\ \/ res[KeyOf(e)] # "none"
       \/ ContendedNow(e)

\* The key is a lock. An effect holds it from its first attempt until it is
\* compensated. A failed or an unknown effect f yields it to its reissue, and
\* to no other effect (F1, F8, F10). Without F10 it yields to every effect
\* while a valid run declares a reissue.
Reissued(f) == \E r \in Effects : ReissueOf(r) = f /\ ValidDecl(r)
GaveUp(f) == (st[f] = "failed" /\ On("F1")) \/ (st[f] = "unknown" /\ On("F8"))
Yields(f, e) == GaveUp(f) /\ (IF On("F10") THEN ReissueOf(e) = f ELSE Reissued(f))
Blocks(f, e) ==
    f # e /\ KeyOf(f) = KeyOf(e) /\ st[f] \notin Open \cup {"compensated"} /\ ~Yields(f, e)
KeyFree(e) == \A f \in All : ~Blocks(f, e)

\* orphaned: past the gate and no case that exists owns it, held declarations
\* included.
Orphaned(e) == st[e] \in {"attempting", "confirmed"} /\ ~OwnedAny(e)

\* Two effects are related when one case declared both.
Declarers(e) == {c \in Cases : \E v \in 1..Len(runs[c]) : Row(e, c, v)}
Related(a, b) == Declarers(a) \cap Declarers(b) # {}
Pos(e) == CHOOSE i \in 1..Len(conf) : conf[i] = e
Later(n, o) == Pos(n) > Pos(o)

\* The undo case of an orphan: confirmed, with a declared undo, and no related
\* orphan with an undo is in flight or was confirmed later.
UndoWanted(e) ==
    /\ st[e] = "confirmed" /\ e \in HasUndo /\ Orphaned(e)
    /\ \A n \in Effects \ {e} :
        (n \in HasUndo /\ Orphaned(n) /\ Related(n, e)) => (st[n] = "confirmed" /\ ~Later(n, e))

\* A case is decided when it is settled and its latest run is accepted and not
\* rolled back.
Decided(c) == Settled(c) /\ Latest(c) # 0 /\ ~RolledBack(c) /\ acc[c] = Latest(c)
\* Every case that asked for the effect, itself or through a child (C3). The
\* table is read whole: `Asked` ignores C2.
Asked(e) == {c \in Cases : \E v \in 1..Len(runs[c]) : <<e, c, v>> \in decl}
Askers(e) ==
    Asked(e) \cup (IF "C" \in Asked(e) /\ \E v \in 1..Len(runs["P"]) : <<"C", "P", v>> \in decl
                   THEN {"P"} ELSE {})
Quiet(e) == \A c \in Askers(e) : Live(c) => Decided(c)
UndoWait(e) == \A c \in (IF On("C3") THEN Askers(e) ELSE Asked(e)) : Live(c) => Decided(c)
UndoAdmissible(e) == UndoWanted(e) /\ (On("C1") => UndoWait(e))

\* eligible: the one admission check, for a first attempt and for a retry. An
\* undo is an effect: its case exists and stands while `UndoAdmissible` holds
\* for its target. An effect that has been through the gate is never eligible
\* again (F9). With F9 off only its own claim on the key keeps it out.
Wanted(a) == IF a \in Undos THEN UndoAdmissible(Target(a)) ELSE ValidDecl(a) /\ ~Conflict(a)
Eligible(a) ==
    /\ KeyFree(a) /\ Wanted(a)
    /\ IF On("F9") THEN st[a] \in Open
       ELSE st[a] \in Open \/ (st[a] \in {"failed", "unknown"} /\ GaveUp(a) /\ Reissued(a))

\* The agenda. The acceptance of a run that asked to end is the case seal.
Due(c) == Live(c) /\ ~Finished(c) /\ (Latest(c) = 0 \/ RolledBack(c))
Acceptable(c) == Stands(c) /\ ~Finished(c) /\ Status(c, LRun(c)) = "done" /\ acc[c] # Latest(c)
SealableStep(c) ==
    /\ HasStep(c) /\ Live(c) /\ Settled(c) /\ ~Finished(c) /\ Latest(c) # 0
    /\ sseal.run = 0 /\ Executed(c, LRun(c)) /\ LRun(c).y = world["y"]
Offered(c, job) == IF job = "accept" THEN Acceptable(c) ELSE SealableStep(c)

\* stale_runs: every run but the latest. No relation reads one.
Stale(c, i) == i \in Kept(c) /\ i # Latest(c)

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
        IF Finished(c) THEN e \in Names(c, runs[c][acc[c]])
        ELSE /\ Live(c) /\ Settled(c) /\ Top(c) # 0
             /\ Current(c, runs[c][Top(c)])
             /\ Status(c, runs[c][Top(c)]) # "failed"
             /\ e \in Names(c, runs[c][Top(c)])
OutOfOrder(e) ==
    \E n \in Effects \ {e} :
        /\ Orphaned(n) /\ n \in HasUndo
        /\ Asked(n) \cap Asked(e) # {}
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
    /\ acc = [c \in Cases |-> 0]
    /\ sseal = [run |-> 0, out |-> "-"]
    /\ decl = {}
    /\ st = [a \in All |-> "none"]
    /\ natt = [a \in All |-> 0]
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
\* `attempting` row after the newest `retryable` row: no write happened
\* before that row. It does not close between a passed window check and the
\* delivery of the request (assumption H5). The window of an effect in a
\* final state is not modelled: no step reads it.
Expire(e) ==
    /\ e \notin NonIdem /\ st[e] = "attempting" /\ e \notin expired /\ e \notin fresh
    /\ expired' = expired \cup {e}
    /\ UNCHANGED <<world, durable, st, natt, conf, res, up, memory, applied, sent,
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
(* Record. The Invoker.                                                        *)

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

\* The write transaction: the run with its reads, and one row of the declared
\* table per declaration, at the run's version. It reads nothing. `late` is
\* history: the run is recorded after its case sealed, or after S sealed with
\* an output it did not use.
Record(c) ==
    /\ up /\ inv[c].st = "run"
    /\ LET t == inv[c]
           r == [v |-> t.v, ss |-> t.ss, y |-> t.y, oc |-> t.oc, d |-> t.d,
                 gone |-> FALSE, late |-> FALSE]
           late == Finished(c) \/ (HasStep(c) /\ sseal.run # 0 /\ Sout(c, r) # sseal.out)
       IN  /\ runs' = [runs EXCEPT ![c] = Append(@, [r EXCEPT !.late = late])]
           /\ decl' = decl \cup {<<d, c, Len(runs[c]) + 1>> : d \in Declares(c, r)}
    /\ inv' = [inv EXCEPT ![c] = IdleInv]
    /\ UNCHANGED <<world, acc, sseal, outbox, res, up, slr, fresh, clean, applied, sent,
                   dirty, bad, counts>>
    /\ Hist

----------------------------------------------------------------------------
(* Settle. One handler per case accepts the latest run or seals a step.        *)

SlotOf(job) == IF job = "step" THEN "step" ELSE "case"

\* The check: one read, strictly after the run was recorded. The verdict is
\* held in memory.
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

\* The write. It reads nothing.
Write(c, s) ==
    /\ up /\ slr[c][s].job # "idle"
    /\ LET t == slr[c][s]
       IN  /\ acc' = IF t.job = "accept" THEN [acc EXCEPT ![c] = t.run] ELSE acc
           /\ sseal' = IF t.job = "step" /\ sseal.run = 0 THEN [run |-> t.run, out |-> t.out] ELSE sseal
    /\ slr' = [slr EXCEPT ![c][s] = IdleTask]
    /\ UNCHANGED <<world, runs, decl, outbox, res, up, inv, fresh, clean, applied, sent, dirty,
                   bad, counts>>
    /\ Hist

\* Maintenance deletes one stale run.
Maintain(c, i) ==
    /\ up /\ Stale(c, i)
    /\ runs' = [runs EXCEPT ![c][i].gone = TRUE]
    /\ UNCHANGED <<world, acc, sseal, decl, outbox, res, up, memory, applied, sent,
                   dirty, bad, counts>>
    /\ Hist

----------------------------------------------------------------------------
(* Gate. One handler per key. Every step reads the outbox state it acts on.    *)
(* The undo of an orphan is an effect and takes the same steps.                *)

\* Admit: one read of `eligible`, then the `attempting` row, which takes the
\* key. The first attempt and every retry after a clean refusal take this
\* step. Without F2 a retry skips the check. Without F6 the refusal is in
\* memory and the effect still has its key.
Admit(e) ==
    /\ up
    /\ \/ Eligible(e)
       \/ st[e] = "retryable" /\ ~RuleOn(e, "F2", "UF2")
       \/ st[e] = "attempting" /\ e \in clean /\ (RuleOn(e, "F2", "UF2") => Wanted(e))
    /\ st' = [st EXCEPT ![e] = "attempting"]
    /\ natt' = [natt EXCEPT ![e] = IF @ < MaxAttempts THEN @ + 1 ELSE @]
    /\ fresh' = fresh \cup {e}
    /\ clean' = clean \ {e}
    /\ bad' = bad \cup Breaks(e)
                  \cup (IF st[e] # "none" /\ ~(Wanted(e) /\ KeyFree(e)) THEN {"staleRetry"} ELSE {})
    /\ UNCHANGED <<world, durable, expired, conf, res, up, inv, slr, applied, sent, dirty, counts>>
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
    /\ UNCHANGED <<world, durable, natt, expired, res, up, inv, slr,
                   flips, crashes, resolves>>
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
    /\ bad' = IF e \in dirty \/ Wanted(e) THEN bad ELSE bad \cup {"staleResume"}
    /\ UNCHANGED <<world, durable, st, expired, conf, res, up, inv, slr, clean,
                   applied, sent, dirty, counts>>
    /\ Hist

\* An uncertain attempt that may not be sent again ends `unknown`.
Unknown(e) ==
    /\ up /\ st[e] = "attempting" /\ e \notin fresh /\ e \notin clean
    /\ e \in NonIdem \/ e \in expired \/ (~RuleOn(e, "F3", "UF3") /\ natt[e] >= MaxAttempts)
    /\ st' = [st EXCEPT ![e] = "unknown"]
    /\ UNCHANGED <<world, durable, natt, expired, conf, res, up, memory, applied,
                   sent, dirty, bad, counts>>
    /\ Hist

----
InvokerStep(c) == Begin(c) \/ Record(c)
SettlerStep(c) == (\E job \in {"accept", "step"} : Check(c, job)) \/ (\E s \in Slots : Write(c, s))
GateStep(e) == Admit(e) \/ Act(e) \/ Resend(e) \/ Unknown(e)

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
    /\ \A c \in Cases : Len(runs[c]) <= MaxRuns /\ acc[c] \in 0..Len(runs[c])
    /\ st \in [All -> Open \cup Final \cup {"attempting", "compensated"}]
    /\ fresh \subseteq All /\ up \in BOOLEAN
    \* The declared table holds the declarations of every recorded run.
    /\ decl = {<<d, c, v>> \in (Effects \cup {"C"}) \X Cases \X (1..MaxRuns) :
                  v <= Len(runs[c]) /\ d \in Declares(c, runs[c][v])}

\* S1. A seal never changes.
SealFinal ==
    [][/\ \A c \in Cases : Finished(c) => acc'[c] = acc[c]
       /\ sseal.run # 0 => sseal' = sseal]_vars

\* S2. A finished case owns the declarations of its sealed run, and no other.
CaseSealOwns == \A c \in Cases : Finished(c) => Own(c) = Declares(c, runs[c][acc[c]])

\* S3. No effect of a sealed run is an orphan.
SealedEffectsKept ==
    \A c \in Cases : Finished(c) => \A e \in Names(c, runs[c][acc[c]]) : ~Orphaned(e)

\* S4. The effects that may commit for a finished case are those of its sealed run.
SealedRunIsLive ==
    \A c \in Cases : Finished(c) => Stands(c) /\ Names(c, LRun(c)) = Names(c, runs[c][acc[c]])

\* S5. A run recorded after a seal it does not agree with never stands.
NoLateOwner == \A c \in Cases : Latest(c) # 0 /\ LRun(c).late => RolledBack(c)

\* S6. The run that stands for P computed with the sealed output of S.
StepSealRespected ==
    (UseStep /\ sseal.run # 0 /\ Latest("P") # 0 /\ ~RolledBack("P"))
        => Sout("P", LRun("P")) = sseal.out

\* S7. A case seal names a run that was valid, done, latest and settled.
SealedWasValid == \A c \in Cases : Finished(c) => acc[c] \in wasValid[c]

\* O1. An accepted run was valid, done, latest and settled at some instant.
\* `acc` moves one run at a time, so this covers every run ever accepted.
AcceptedWasValid == \A c \in Cases : acc[c] # 0 => acc[c] \in wasValid[c]

\* The runs of a case the properties speak of: every run recorded, deleted or
\* not. For a finished case, the sealed run.
Seen(c) == IF Finished(c) /\ On("A1") THEN {acc[c]} ELSE 1..Len(runs[c])

\* O2. Withdrawal is a decision: an orphan that a live case declared was
\* dropped by a run of that case that was valid, with every later run.
WithdrawalDecided ==
    \A e \in Effects : Orphaned(e) =>
        \A c \in Cases : (Live(c) /\ c \in Asked(e)) =>
            \E j \in Seen(c) : /\ j \in wasValid[c]
                               /\ \A i \in Seen(c) : i >= j => e \notin Names(c, runs[c][i])

\* O3. A child that no longer exists was dropped by a valid run of its parent.
ChildDropDecided ==
    ("P" \in Asked("C") /\ ~Live("C")) =>
        \E j \in Seen("P") : /\ j \in wasValid["P"]
                             /\ \A i \in Seen("P") : i >= j => ~Spawns("P", runs["P"][i])

\* O4. No request starts for an effect unless the newest run of a live
\* settled case names it, is current and did not fail.
NoHeldCommit == "heldCommit" \notin bad

\* O5. No request starts for an undo while a live case that asked for its
\* target, itself or through a child, is undecided.
NoUndoWhileUndecided == "undoUndecided" \notin bad

\* G1. A write happened only for an effect the outbox knows was attempted and
\* not refused cleanly.
AppliedIsRecorded == \A e \in All : applied[e] > 0 => st[e] \notin Open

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
                                     /\ st[e] \in {"attempting", "confirmed", "unknown"}}) <= 1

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
\* have run and no longer eligible.
NoStaleRetry == "staleRetry" \notin bad
NoStaleResume == "staleResume" \notin bad

\* G11. No request starts for an effect while a live case wants another
\* version of its key that is open, unless an operator chose it.
NoContestedCommit == "contested" \notin bad

\* G12. A `failed` or `unknown` effect is never offered or sent again,
\* whether or not it gave its key to a reissue.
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
    <<[c \in Cases |-> <<Live(c), Settled(c), Owned(c), RolledBack(c), Due(c), Finished(c),
                         Acceptable(c), SealableStep(c), Latest(c), Decided(c)>>],
      [e \in Effects |-> <<Orphaned(e), UndoAdmissible(e), ValidDecl(e), Conflict(e)>>],
      [a \in All |-> Eligible(a)]>>
GoneSet == {<<c, i>> \in Cases \X (1..MaxRuns) : i <= Len(runs[c]) /\ runs[c][i].gone}
MaintenanceInvisible == [][GoneSet' # GoneSet => Derived' = Derived]_vars

----------------------------------------------------------------------------
(* Liveness, under LiveSpec.                                                   *)

RunsLeft(c) == Len(runs[c]) < MaxRuns
Entitled(e) ==
    /\ ValidDecl(e) /\ ~Conflict(e) /\ st[e] \in Open
    /\ \A f \in Effects \ {e} : KeyOf(f) = KeyOf(e) =>
          st[f] \in Open \cup {"compensated"} \/ (st[f] \in {"failed", "unknown"} /\ ReissueOf(e) = f)

\* The runtime has nothing left to do.
Stable ==
    /\ up
    /\ \A c \in Cases :
        /\ inv[c].st = "idle" /\ \A s \in Slots : slr[c][s].job = "idle"
        /\ ~(Due(c) /\ RunsLeft(c)) /\ ~Acceptable(c) /\ ~SealableStep(c)
    /\ \A a \in All : ~Eligible(a) /\ st[a] # "attempting"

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
        <>[]((ValidNow(c) /\ RunsLeft(c)) => (acc[c] = Top(c) /\ ~Ends(c, runs[c][Top(c)])))

\* L4. No effect and no undo stays in flight, and no retry stays owed.
Settles == \A a \in All : <>[](st[a] # "attempting" /\ ~(st[a] = "retryable" /\ Eligible(a)))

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
\* An effect refused cleanly and withdrawn before its retry.
W_Released == \A e \in Effects : ~(st[e] = "retryable" /\ ~Wanted(e))
W_ReissueConfirmed == st["r"] # "confirmed"
W_BothConfirmed == ~(st["f"] \in {"confirmed", "compensated"} /\ st["e"] = "confirmed")
W_TwoCompensated == Cardinality({e \in Effects : st[e] = "compensated"}) < 2
W_Maintained == GoneSet = {}
\* An undo that was offered and is withdrawn before its first attempt.
W_UndoWithdrawn == [][\A u \in Undos : ~(st[u] = "none" /\ Eligible(u) /\ st'[u] = "none" /\ ~Eligible(u)')]_vars
\* An undo that was refused cleanly and is withdrawn before its retry.
W_UndoRetryWithdrawn ==
    [][\A u \in Undos : ~(st[u] = "retryable" /\ Eligible(u) /\ st'[u] = "retryable" /\ ~Eligible(u)')]_vars
W_UndoRetried == [][\A u \in Undos : ~(st[u] = "retryable" /\ st'[u] = "attempting")]_vars
W_UndoRetriedDone == \A u \in Undos : ~(st[u] = "confirmed" /\ natt[u] > 1)
W_UndoFailed == \A u \in Undos : st[u] # "failed"
W_UndoUnknown == \A u \in Undos : st[u] # "unknown"
W_UndoResent == \A u \in Undos : ~(u \in dirty /\ st[u] = "confirmed")
W_FinishedDropped ==
    ~(Finished("C") /\ Latest("P") # 0 /\ ~RolledBack("P") /\ acc["P"] = Latest("P") /\ ~Spawns("P", LRun("P"))
      /\ \E e \in Names("C", runs["C"][acc["C"]]) : st[e] = "confirmed")
W_UnknownReissued == ~("e" \in Effects /\ "r" \in Effects /\ st["e"] = "unknown" /\ st["r"] = "confirmed")
W_BothWritten == ~("e" \in Effects /\ "r" \in Effects /\ applied["e"] > 0 /\ applied["r"] > 0)
W_FailedReissued == ~("e" \in Effects /\ "r" \in Effects /\ st["e"] = "failed" /\ st["r"] = "confirmed")
W_ConflictSeen == \A e \in Effects : ~(ValidDecl(e) /\ st[e] \in Open /\ Contended(e))
W_UndoWaits == \A e \in Effects : ~(UndoWanted(e) /\ ~Quiet(e))
W_HeldOwned == \A e \in Effects : ~(OwnedAny(e) /\ ~ValidDecl(e) /\ st[e] = "confirmed")
W_Unsettled == ~(Live("C") /\ ~Settled("C"))
W_Resolved == \A k \in Keys : res[k] = "none"
\* An accepted run that is not a seal, and a run accepted while not the newest.
W_AcceptedOpen == \A c \in Cases : ~(acc[c] # 0 /\ ~Finished(c))
W_Retried == \A e \in Effects : ~(st[e] = "confirmed" /\ natt[e] > 1)
=============================================================================
