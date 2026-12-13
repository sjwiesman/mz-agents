------------------------------- MODULE Replay -------------------------------
(***************************************************************************)
(* Reuse of recorded transitions of a reactive loop (DD42).                *)
(*                                                                         *)
(* A loop of four transitions over two input keys, `a` and `b`, and a key  *)
(* `c` read by a loop nested in transition 1. A key's value is 0, 1 or     *)
(* absent. Transition 0 sets the state's bit from `a`, transition 1 flips  *)
(* it by `c` (in its nested loop) and proposes an effect when `b` is 1,    *)
(* transition 2 reads `a` again and passes the state on, and transition 3  *)
(* peeks (it is forced) and stops. The decision is the final state: its    *)
(* bit, and whether it proposes.                                           *)
(*                                                                         *)
(* A worker pins the current values, evaluates the loop reusing every      *)
(* recorded leaf whose position, input state and dependencies hold, and    *)
(* the runtime records the leaves later, after writes may have landed.     *)
(* The engine admits a recorded run only while every leaf, nested reads    *)
(* included, still holds, and only an admitted decision sends its effect.  *)
(* A parent scope can seal the decision, and maintenance deletes leaves no *)
(* root reaches.                                                           *)
(*                                                                         *)
(* `Off` names the rules switched off, for the mutation configs.           *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    MaxWrites,      \* writes of a, b or c
    MaxDrops,       \* runs whose caller omits the loop
    Off             \* rules switched off: ABSENT CUTOFF CHILD EARLY SEALROOT LIVEROOT FORCED

On(n) == n \notin Off

Keys == {"a", "b", "c"}
NONE == 2  \* an absent value
Vals == {0, 1, NONE}
V(x) == IF x = NONE THEN 0 ELSE x

Init0 == [bit |-> 0, prop |-> FALSE]
Undecided == [bit |-> 2, prop |-> FALSE]
Idle == [on |-> FALSE, snap |-> [k \in Keys |-> NONE], leaves |-> << >>]

(* What transition i reads and returns under world w from state s.         *)
(* A leaf: its position, input, own dependencies, nested dependencies,     *)
(* output, stop and force. Dependencies are sets of <<key, value>>.        *)
Deps(ks, w) == { <<k, w[k]>> : k \in { x \in ks : On("ABSENT") \/ w[x] # NONE } }

Leaf(i, s, w) ==
    CASE i = 0 -> [idx |-> 0, in |-> s, deps |-> Deps({"a"}, w), child |-> {},
                   out |-> [bit |-> V(w["a"]), prop |-> s.prop], stop |-> FALSE, force |-> FALSE]
      [] i = 1 -> [idx |-> 1, in |-> s, deps |-> Deps({"b"}, w), child |-> Deps({"c"}, w),
                   out |-> [bit |-> (s.bit + V(w["c"])) % 2, prop |-> V(w["b"]) = 1],
                   stop |-> FALSE, force |-> FALSE]
      [] i = 2 -> [idx |-> 2, in |-> s, deps |-> Deps({"a"}, w), child |-> {},
                   out |-> s, stop |-> FALSE, force |-> FALSE]
      [] i = 3 -> [idx |-> 3, in |-> s, deps |-> {}, child |-> {},
                   out |-> s, stop |-> TRUE, force |-> TRUE]

Holds(l, w) ==
    /\ \A d \in l.deps : w[d[1]] = d[2]
    /\ On("CHILD") => \A d \in l.child : w[d[1]] = d[2]
    /\ ~On("FORCED") => ~l.force

(* The state a recorded leaf must have as input to be reused.              *)
SameIn(l, s) == IF On("CUTOFF") THEN l.in = s ELSE l.in.bit = s.bit

(* Cold evaluation and incremental evaluation from recorded leaves `old`.  *)
Cold(w) ==
    LET l0 == Leaf(0, Init0, w)
        l1 == Leaf(1, l0.out, w)
        l2 == Leaf(2, l1.out, w)
    IN << l0, l1, l2, Leaf(3, l2.out, w) >>

Pick(old, i, s, w) ==
    IF /\ i < Len(old)
       /\ SameIn(old[i + 1], s)
       /\ ~old[i + 1].force
       /\ Holds(old[i + 1], w)
    THEN old[i + 1]
    ELSE Leaf(i, s, w)

Incr(old, w) ==
    LET l0 == Pick(old, 0, Init0, w)
        l1 == Pick(old, 1, l0.out, w)
        l2 == Pick(old, 2, l1.out, w)
    IN << l0, l1, l2, Pick(old, 3, l2.out, w) >>

Final(ls) == ls[Len(ls)].out
Outputs(ls) == [ j \in 1..Len(ls) |-> <<ls[j].idx, ls[j].out, ls[j].stop>> ]
LeavesOf(ls) == { ls[j] : j \in 1..Len(ls) }
Valid(ls, w) == Len(ls) > 0 /\ \A j \in 1..Len(ls) : Holds(ls[j], w)

VARIABLES
    cur,        \* current values
    att,        \* the attempt in flight: its pinned snapshot and leaves, `on` when there is one
    rec,        \* the recorded used prefix of the latest run
    admitted,   \* the decision the gate admitted, or Undecided
    everAdmitted,
    sent,       \* bits of the effects sent
    sealed, sealedRec,
    store,      \* leaves stored
    writes, drops

vars == << cur, att, rec, admitted, everAdmitted, sent, sealed, sealedRec, store, writes, drops >>

Init ==
    /\ cur = [k \in Keys |-> NONE]
    /\ att = Idle
    /\ rec = << >>
    /\ admitted = Undecided
    /\ everAdmitted = {}
    /\ sent = {}
    /\ sealed = FALSE
    /\ sealedRec = << >>
    /\ store = {}
    /\ writes = 0
    /\ drops = 0

Write(k, v) ==
    /\ writes < MaxWrites
    /\ cur[k] # v
    /\ cur' = [cur EXCEPT ![k] = v]
    /\ writes' = writes + 1
    /\ UNCHANGED << att, rec, admitted, everAdmitted, sent, sealed, sealedRec, store, drops >>

(* A worker pins the current values and evaluates, reusing stored leaves.  *)
Begin ==
    /\ ~att.on
    /\ ~sealed
    /\ LeavesOf(rec) \subseteq store
    /\ att' = [on |-> TRUE, snap |-> cur, leaves |-> Incr(rec, cur)]
    /\ sent' = IF ~On("EARLY") /\ Final(Incr(rec, cur)).prop
               THEN sent \union {Final(Incr(rec, cur)).bit} ELSE sent
    /\ UNCHANGED << cur, rec, admitted, everAdmitted, sealed, sealedRec, store, writes, drops >>

(* The runtime records the attempt with the values it witnessed.           *)
Record ==
    /\ att.on
    /\ rec' = att.leaves
    /\ store' = store \union LeavesOf(att.leaves)
    /\ att' = Idle
    /\ UNCHANGED << cur, admitted, everAdmitted, sent, sealed, sealedRec, writes, drops >>

(* The gate rechecks the recorded run against current values.              *)
Admit ==
    /\ ~sealed
    /\ Valid(rec, cur)
    /\ admitted # Final(rec)
    /\ admitted' = Final(rec)
    /\ everAdmitted' = everAdmitted \union {Final(rec)}
    /\ sent' = IF Final(rec).prop THEN sent \union {Final(rec).bit} ELSE sent
    /\ UNCHANGED << cur, att, rec, sealed, sealedRec, store, writes, drops >>

Seal ==
    /\ ~sealed
    /\ Valid(rec, cur)
    /\ admitted = Final(rec)
    /\ sealed' = TRUE
    /\ sealedRec' = rec
    /\ UNCHANGED << cur, att, rec, admitted, everAdmitted, sent, store, writes, drops >>

(* A run whose caller no longer reaches the loop: no current use.          *)
Drop ==
    /\ ~sealed
    /\ drops < MaxDrops
    /\ ~att.on
    /\ rec' = << >>
    /\ drops' = drops + 1
    /\ UNCHANGED << cur, att, admitted, everAdmitted, sent, sealed, sealedRec, store, writes >>

(* Maintenance keeps what a root reaches: the latest run and the seal.     *)
Maintain ==
    LET roots == (IF On("LIVEROOT") \/ ~sealed THEN LeavesOf(rec) ELSE {})
                 \union (IF On("SEALROOT") THEN LeavesOf(sealedRec) ELSE {})
                 \union LeavesOf(att.leaves)
    IN /\ store' = store \intersect roots
       /\ store' # store
       /\ UNCHANGED << cur, att, rec, admitted, everAdmitted, sent, sealed, sealedRec, writes, drops >>

Next ==
    \/ \E k \in Keys, v \in Vals : Write(k, v)
    \/ Begin \/ Record \/ Admit \/ Seal \/ Drop \/ Maintain

Spec == Init /\ [][Next]_vars

LiveSpec == Spec /\ WF_vars(Begin) /\ WF_vars(Record) /\ WF_vars(Admit)

(***************************************************************************)
(* Properties.                                                             *)
(***************************************************************************)

(* An evaluation that reuses recorded leaves returns what a cold one does. *)
ReplayEquivalence == att.on => Outputs(att.leaves) = Outputs(Cold(att.snap))

(* The forest covers [0,1), [1,2), [2,4). Reusing the final pair also
   preserves the dependencies of its nested and enclosing leaves. *)
Forest(ls) == <<ls[1], ls[2], <<ls[3], ls[4]>>>>
SameForest == att.on => Forest(att.leaves) = Forest(Cold(att.snap))

(* A reused leaf continues the state exactly: equal input, not equal text. *)
CutoffSound ==
    att.on =>
        /\ att.leaves[1].in = Init0
        /\ \A j \in 1..(Len(att.leaves) - 1) : att.leaves[j + 1].in = att.leaves[j].out

(* What the gate admits is what a cold evaluation of current values decides. *)
NoStaleGate == [][admitted' # admitted => admitted' = Final(Cold(cur))]_vars

(* Only an admitted decision sends an effect.                              *)
ProposalsArePrivate == \A b \in sent : \E d \in everAdmitted : d.prop /\ d.bit = b

(* A seal keeps its leaves through maintenance.                            *)
SealedKept == sealed => LeavesOf(sealedRec) \subseteq store

(* Maintenance never removes a leaf the latest run uses.                   *)
PruneInvisible == LeavesOf(rec) \subseteq store

(* With finitely many changes, the decision settles on the cold one.       *)
Progress == <>[](sealed \/ admitted = Final(Cold(cur)))

=============================================================================
