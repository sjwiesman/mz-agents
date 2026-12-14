----------------------------- MODULE Journal -----------------------------
EXTENDS Naturals, FiniteSets
CONSTANT Split
VARIABLES records, pending
vars == <<records, pending>>
Requests == {1, 2, 3}
Bound(i) == \E r \in records : r.id = i
Init == records = {} /\ pending = [i \in Requests |-> 0]

\* Splitting the head read from append allows two contenders to win.
Prepare(i) ==
    /\ Split /\ ~Bound(i) /\ pending[i] = 0
    /\ pending' = [pending EXCEPT ![i] = Cardinality(records) + 1]
    /\ UNCHANGED records
Append(i) ==
    /\ ~Bound(i) /\ (~Split \/ pending[i] > 0)
    /\ records' = records \cup {
        [id |-> i, pos |-> IF Split THEN pending[i] ELSE Cardinality(records) + 1]}
    /\ UNCHANGED pending
Next == \E i \in Requests : Prepare(i) \/ Append(i)
Spec == Init /\ [][Next]_vars
Prefix == {r.pos : r \in records} = 1..Cardinality(records)
OneWinner == Cardinality({r \in records : r.pos = 1}) <= 1
UniqueID == Cardinality({r.id : r \in records}) = Cardinality(records)
=============================================================================
