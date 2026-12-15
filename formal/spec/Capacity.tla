----------------------------- MODULE Capacity -----------------------------
EXTENDS Integers, FiniteSets
CONSTANT Off
Ops == 1..4
Keys == 1..2
\* Transfer, overlapping purchase, self-transfer and independent purchase.
Need == << <<1, 0>>, <<1, 1>>, <<1, 0>>, <<0, 1>> >>
Change == << <<1, -1>>, <<1, 1>>, <<0, 0>>, <<0, 1>> >>
VARIABLES pending, closed, total, taken, quote, generation, seen, correct
vars == <<pending, closed, total, taken, quote, generation, seen, correct>>

\* Independent reference counts successful business outcomes. Revaluation
\* lowers capacity on the first lane without changing cumulative totals.
Used(k) == IF k = 1 THEN Cardinality(taken \cap {1, 2})
           ELSE Cardinality(taken \cap {2, 4}) - Cardinality(taken \cap {1})
Price(k) == IF k = 1 THEN 2 + generation ELSE 1
Limit(k) == IF k = 1 THEN 2 ELSE 1
Room(k) == (Limit(k) \div Price(k)) - Used(k)

Init ==
    /\ pending = {} /\ closed = {} /\ taken = {}
    /\ generation = 0 /\ total = <<0, 0>> /\ correct = TRUE
    /\ seen = [i \in Ops |-> 0]
    /\ quote = [i \in Ops |-> <<0, 0>>]

Pin(i) ==
    /\ i \notin pending \cup closed
    /\ pending' = pending \cup {i}
    /\ seen' = [seen EXCEPT ![i] = generation]
    /\ quote' = [quote EXCEPT ![i] = [k \in Keys |->
          total[k] + Room(k) - (IF "net" \in Off THEN Change[i][k] ELSE Need[i][k]) + Change[i][k]]]
    /\ UNCHANGED <<closed, total, taken, generation, correct>>

Revalue ==
    /\ generation = 0
    /\ generation' = 1
    /\ UNCHANGED <<pending, closed, total, taken, quote, seen, correct>>

Close(i) ==
    /\ i \in pending
    /\ pending' = pending \ {i}
    /\ closed' = closed \cup {i}
    /\ LET fresh == generation = seen[i]
           fits == \A k \in Keys : Need[i][k] = 0 \/ total[k] + Change[i][k] <= quote[i][k]
           ok == fresh \/ "stale" \in Off
           win == ok /\ fits
           ref == \A k \in Keys : Need[i][k] = 0 \/ (Used(k) + Need[i][k]) * Price(k) <= Limit(k)
       IN /\ correct' = (correct /\ (ok = fresh) /\ (fresh => (fits = ref)))
          /\ taken' = IF win THEN taken \cup {i} ELSE taken
          /\ total' = [k \in Keys |-> total[k] +
               (IF (win \/ "partial" \in Off) /\ (Change[i][k] >= 0 \/ "credit" \notin Off)
                THEN Change[i][k] ELSE 0)]
    /\ UNCHANGED <<generation, seen, quote>>

Next == Revalue \/ (\E i \in Ops : Pin(i) \/ Close(i))
Spec == Init /\ [][Next]_vars
Serial == correct
Atomic == \A k \in Keys : Used(k) = total[k]
==========================================================================
