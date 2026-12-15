----------------------------- MODULE Journal -------------------------------
\* Each ticket is a distinct body. The first two share an epoch. A request
\* is scoped by its stream, and every append uses pin zero.
EXTENDS Naturals, FiniteSets
CONSTANT Off
VARIABLES request, last
vars == <<request, last>>
Epoch(i) == IF i = 1 THEN 1 ELSE i-1
Init ==
    /\ request \in [1..4 -> ({"a","b"} \X {1,2})]
    /\ last = 0
Close == /\ last < 4 /\ last' = IF last = 0 THEN 2 ELSE last+1
         /\ UNCHANGED request
Spec == Init /\ [][Close]_vars
Stream(i) == request[i][1]
Same(i,j) == request[i] = request[j] \/
             ("scope" \in Off /\ request[i][2] = request[j][2])
First(i) == \A j \in 1..last :
    Same(i,j) => (IF "replace" \in Off THEN j <= i ELSE i <= j)
Heads == {i \in 1..last : First(i)}
Earlier(i,j) == Epoch(i) < Epoch(j) \/
    (Epoch(i) = Epoch(j) /\ i < j /\ "tie" \notin Off)
Rank(i) == 1 + Cardinality({j \in Heads : Stream(j) = Stream(i) /\ Earlier(j,i)})
Entries == {<<request[i],i,Rank(i)>> : i \in Heads}
Bindings == {request[i] : i \in Heads} = {request[i] : i \in 1..last}
Prefix == \A s \in {"a","b"} :
    LET rows == {i \in Heads : Stream(i) = s}
    IN {Rank(i) : i \in rows} = 1..Cardinality(rows)
Stable == [][Entries \subseteq Entries']_vars
=============================================================================
