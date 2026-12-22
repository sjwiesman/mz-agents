----------------------------- MODULE Resolution ------------------------------
EXTENDS Integers
CONSTANT Off
VARIABLES submitted, closed, binding, mark, units, held, cut, end
vars == <<submitted, closed, binding, mark, units, held, cut, end>>
\* A pending admission can see an unknown label, a same-time tie
\* ordered by the application, and two later replacements. These
\* positive deltas can all precede the relay's first publication.
Epoch == <<1,2,2,3,4>>
Eligible == {2,3,4,5}
Accept == {2,4}
Winner(S) == IF S = {} THEN 0 ELSE CHOOSE i \in S : \A j \in S : i <= j
\* A review can end at a set time, or never at 9. It then expires, even if a
\* label arrives at that same time.
Expired == 6
First == LET vote == Winner({i \in submitted \cap Eligible : Epoch[i] <= closed /\ Epoch[i] < end})
         IN IF vote = 0 /\ end <= closed THEN Expired ELSE vote
\* A gross three-unit reservation includes a deferred credit of one.
\* Pending units retain their entry price. Conversion grants the credit.
Consumed == 3
Credited == 1
Entry == 2
Position(v,m) == IF v = 0 THEN Consumed * Entry
                 ELSE IF v \in Accept THEN (Consumed - Credited) * m ELSE 0
Init == /\ submitted = {} /\ closed = 0 /\ binding = 0
        /\ mark = Entry /\ units = 0 /\ held = Consumed * Entry /\ cut = 0
        /\ end \in {2,3,9}
Send(i) == /\ i \notin submitted /\ Epoch[i] > closed
           /\ submitted' = submitted \cup {i}
           /\ UNCHANGED <<closed,binding,units,held,mark,cut,end>>
Close ==
    /\ closed < 4 /\ closed' = closed + 1
    /\ LET candidates == IF "unknown" \in Off THEN submitted ELSE submitted \cap Eligible
           batch == {i \in candidates : Epoch[i] = closed+1}
           due == closed+1 >= end
           vote == Winner(batch)
           pick == IF due /\ "timeout" \notin Off /\ (vote = 0 \/ "tie" \notin Off) THEN Expired ELSE vote
           advance == pick # 0 /\ (binding = 0 \/ "twice" \in Off)
       IN /\ binding' = IF advance THEN pick ELSE binding
          /\ units' = IF advance /\ pick \in Accept THEN units + Consumed - Credited ELSE units
          /\ held' = IF advance /\ "leak" \notin Off THEN held - Consumed * Entry ELSE held
    /\ UNCHANGED <<submitted,mark,cut,end>>
Reprice == /\ mark = 2 /\ mark' = 5
           /\ UNCHANGED <<closed,submitted,cut,binding,units,held,end>>
Compact == /\ cut < closed /\ cut' = closed
           /\ binding' = IF "forget" \in Off THEN 0 ELSE binding
           /\ UNCHANGED <<submitted,closed,mark,units,held,end>>
Next == Close \/ Compact \/ Reprice \/ (\E i \in 1..5 : Send(i))
Spec == Init /\ [][Next]_vars
Correct == binding = First /\ units * mark + held = Position(First,mark)
=============================================================================
