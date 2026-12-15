------------------------------- MODULE Quota --------------------------------
\* All three proposals can pin before any close. A and B contend on lane 1,
\* B and C on lane 2. Refunds are reductions of active usage only.
EXTENDS Naturals, FiniteSets
CONSTANT Off
Ops == 1..3
Lanes == 1..2
Uses(i, k) == i = 2 \/ (i = 1 /\ k = 1) \/ (i = 3 /\ k = 2)
Cost(i,k) == IF Uses(i,k) THEN 1 ELSE 0
VARIABLES pending, quotes, closed, winners, released, total, frozen
vars == <<pending, quotes, closed, winners, released, total, frozen>>
Active(k) == Cardinality({i \in winners \ released : Uses(i,k)})
Debits(k) == Cardinality({i \in winners : Uses(i,k)})
Init ==
    /\ pending = {} /\ closed = {} /\ winners = {} /\ released = {}
    /\ quotes = [i \in Ops |-> [k \in Lanes |-> 0]]
    /\ total = [k \in Lanes |-> 0] /\ frozen = FALSE
Pin(i) ==
    /\ i \notin (pending \cup closed)
    /\ \A k \in Lanes : Active(k) + Cost(i,k) <= 1
    /\ pending' = pending \cup {i}
    /\ quotes' = [quotes EXCEPT ![i] = [k \in Lanes |-> total[k] + 1 - Active(k)]]
    /\ UNCHANGED <<closed, winners, released, total, frozen>>
Fits(i) == \A k \in Lanes : Uses(i,k) => total[k] + 1 <= quotes[i][k]
Close(i) ==
    /\ i \in pending
    /\ pending' = pending \ {i}
    /\ closed' = closed \cup {i}
    /\ LET win == Fits(i) \/ "capacity" \in Off
       IN /\ winners' = IF win THEN winners \cup {i} ELSE winners
          /\ total' = [k \in Lanes |-> total[k] + (IF win \/ "partial" \in Off THEN Cost(i,k) ELSE 0)]
    /\ UNCHANGED <<quotes, released, frozen>>
Refund(i) ==
    /\ i \in winners \ released
    /\ released' = released \cup {i}
    /\ UNCHANGED <<pending, quotes, closed, winners, total, frozen>>
Compact ==
    /\ ~frozen /\ frozen' = TRUE
    /\ total' = [k \in Lanes |-> IF "forget" \in Off THEN Active(k) ELSE total[k]]
    /\ UNCHANGED <<pending, quotes, closed, winners, released>>
Next == Compact \/ (\E i \in Ops : Pin(i) \/ Close(i) \/ Refund(i))
Spec == Init /\ [][Next]_vars
Capacity == \A k \in Lanes : Active(k) <= 1
Atomic == \A k \in Lanes : total[k] = Debits(k)
=============================================================================
