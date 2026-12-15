----------------------------- MODULE Resolution ------------------------------
EXTENDS Integers
CONSTANT Off
VARIABLES submitted, closed, binding, mark, usage, cut
vars == <<submitted, closed, binding, mark, usage, cut>>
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
Excluded(v) == IF v \in Accept THEN Credited ELSE Consumed
Position(v,m) == (Consumed - Excluded(v)) * m +
                 (IF v = 0 THEN Consumed * Entry ELSE 0)
Init == /\ submitted = {} /\ closed = 0 /\ binding = 0
        /\ mark = Entry /\ usage = Consumed * Entry /\ cut = 0
Send(i) == /\ i \notin submitted /\ Epoch[i] > closed
           /\ submitted' = submitted \cup {i}
           /\ UNCHANGED <<closed,binding,usage,mark,cut>>
Close ==
    /\ closed < 4 /\ closed' = closed + 1
    /\ LET candidates == IF "unknown" \in Off THEN submitted ELSE submitted \cap Eligible
           batch == {i \in candidates : Epoch[i] = closed+1}
           pick == Winner(batch)
           win == IF binding = 0 \/ "twice" \in Off THEN pick ELSE binding
       IN /\ binding' = IF pick = 0 THEN binding ELSE win
          /\ usage' = IF pick = 0 \/ win # pick THEN usage
                      ELSE IF pick \in Accept THEN (Consumed - Credited) * mark
                      ELSE IF "leak" \in Off THEN usage ELSE 0
    /\ UNCHANGED <<submitted,mark,cut>>
Reprice == /\ mark = 2 /\ mark' = 5
           /\ usage' = IF binding \in Accept THEN (Consumed - Credited) * mark' ELSE usage
           /\ UNCHANGED <<closed,submitted,cut,binding>>
Compact == /\ cut < closed /\ cut' = closed
           /\ binding' = IF "forget" \in Off THEN 0 ELSE binding
           /\ UNCHANGED <<submitted,closed,mark,usage>>
Next == Close \/ Compact \/ Reprice \/ (\E i \in 1..5 : Send(i))
Spec == Init /\ [][Next]_vars
Correct == binding = First /\ usage = Position(First,mark)
=============================================================================
