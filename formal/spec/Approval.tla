----------------------------- MODULE Approval ------------------------------
EXTENDS Integers
CONSTANT Off
VARIABLES submitted, closed, answer, mark, usage, cut
vars == <<submitted, closed, answer, mark, usage, cut>>
\* The first two votes tie just before the deadline. A late approval
\* at the deadline competes with a due timer. The relay can lag both.
Epoch == <<1,1,2,3>>
Deadline == 2
Winner(S) == IF S = {} THEN 0 ELSE CHOOSE i \in S : \A j \in S : i <= j
First == Winner({i \in submitted : Epoch[i] <= closed})
\* A gross three-unit reservation includes a deferred credit of one.
\* Pending units retain their entry price. Conversion grants the credit.
Consumed == 3
Credited == 1
Entry == 2
Excluded(v) == IF v = 1 THEN Credited ELSE Consumed
Position(v,m) == (Consumed - Excluded(v)) * m +
                 (IF v = 0 THEN Consumed * Entry ELSE 0)
Init == /\ submitted = {} /\ closed = 0 /\ answer = 0
        /\ mark = Entry /\ usage = Consumed * Entry /\ cut = 0
Send(i) == /\ i \notin submitted /\ Epoch[i] > closed
           /\ submitted' = submitted \cup {i}
           /\ UNCHANGED <<closed,answer,usage,mark,cut>>
Close ==
    /\ closed < 3 /\ closed' = closed + 1
    /\ LET batch == {i \in submitted : Epoch[i] = closed+1}
           pick == Winner(batch)
           win == IF answer = 0 \/ "twice" \in Off THEN pick ELSE answer
           timely == IF "equal" \in Off THEN closed+1 <= Deadline ELSE closed+1 < Deadline
       IN /\ answer' = IF pick = 0 THEN answer ELSE win
          /\ usage' = IF pick = 0 \/ win # pick THEN usage
                      ELSE IF timely /\ pick \in {1,3} THEN (Consumed - Credited) * mark
                      ELSE IF "leak" \in Off THEN usage ELSE 0
    /\ UNCHANGED <<submitted,mark,cut>>
Reprice == /\ mark = 2 /\ mark' = 5
           /\ usage' = IF answer = 1 THEN (Consumed - Credited) * mark' ELSE usage
           /\ UNCHANGED <<closed,submitted,cut,answer>>
Compact == /\ cut < closed /\ cut' = closed
           /\ answer' = IF "forget" \in Off THEN 0 ELSE answer
           /\ UNCHANGED <<submitted,closed,mark,usage>>
Next == Close \/ Compact \/ Reprice \/ (\E i \in 1..4 : Send(i))
Spec == Init /\ [][Next]_vars
Correct == answer = First /\ usage = Position(First,mark)
=============================================================================
