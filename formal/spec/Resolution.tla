----------------------------- MODULE Resolution ------------------------------
EXTENDS Integers
CONSTANT Off
VARIABLES submitted, closed, binding, mark, units, held, cut
vars == <<submitted, closed, binding, mark, units, held, cut>>
\* A pending admission can see an unknown label, a same-time tie
\* ordered by the application, and two later replacements. These
\* positive deltas can all precede the relay's first publication.
Epoch == <<1,2,2,3,4>>
Eligible == {2,3,4,5}
Accept == {2,4}
Winner(S) == IF S = {} THEN 0 ELSE CHOOSE i \in S : \A j \in S : i <= j
First == Winner({i \in submitted \cap Eligible : Epoch[i] <= closed})
\* A gross three-unit reservation includes a deferred credit of one.
\* Pending units retain their entry price. Conversion grants the credit.
Consumed == 3
Credited == 1
Entry == 2
Position(v,m) == IF v = 0 THEN Consumed * Entry
                 ELSE IF v \in Accept THEN (Consumed - Credited) * m ELSE 0
Init == /\ submitted = {} /\ closed = 0 /\ binding = 0
        /\ mark = Entry /\ units = 0 /\ held = Consumed * Entry /\ cut = 0
Send(i) == /\ i \notin submitted /\ Epoch[i] > closed
           /\ submitted' = submitted \cup {i}
           /\ UNCHANGED <<closed,binding,units,held,mark,cut>>
Close ==
    /\ closed < 4 /\ closed' = closed + 1
    /\ LET candidates == IF "unknown" \in Off THEN submitted ELSE submitted \cap Eligible
           batch == {i \in candidates : Epoch[i] = closed+1}
           pick == Winner(batch)
           advance == pick # 0 /\ (binding = 0 \/ "twice" \in Off)
       IN /\ binding' = IF advance THEN pick ELSE binding
          /\ units' = IF advance /\ pick \in Accept THEN units + Consumed - Credited ELSE units
          /\ held' = IF advance /\ "leak" \notin Off THEN held - Consumed * Entry ELSE held
    /\ UNCHANGED <<submitted,mark,cut>>
Reprice == /\ mark = 2 /\ mark' = 5
           /\ UNCHANGED <<closed,submitted,cut,binding,units,held>>
Compact == /\ cut < closed /\ cut' = closed
           /\ binding' = IF "forget" \in Off THEN 0 ELSE binding
           /\ UNCHANGED <<submitted,closed,mark,units,held>>
Next == Close \/ Compact \/ Reprice \/ (\E i \in 1..5 : Send(i))
Spec == Init /\ [][Next]_vars
Correct == binding = First /\ units * mark + held = Position(First,mark)
=============================================================================
