------------------------------ MODULE Timeline -----------------------------
\* A worker was assigned and a local allocation settled at time 1.
\* The receipt enters at 2 and a timer is due at 3. Progress can jump
\* across either time. 6 denotes no edit or cancellation through time 5.
EXTENDS Naturals
CONSTANT Off
VARIABLES upper, fence, stamp, edit, cancel, wakes, receipts, verdict
vars == <<upper, fence, stamp, edit, cancel, wakes, receipts, verdict>>
Init == /\ upper = 2 /\ fence = 0 /\ stamp = 0
        /\ edit \in 2..6 /\ cancel \in 2..6
        /\ wakes = {} /\ receipts = {} /\ verdict = "waiting"

\* The subscription may still be behind the read following the reply.
Reply == /\ fence = 0 /\ upper <= 5
         /\ fence' \in 1..5
         /\ UNCHANGED <<upper, stamp, edit, cancel, wakes, receipts, verdict>>

Advance ==
    /\ upper < 6 /\ upper' \in (upper + 1)..6
    /\ upper <= edit => upper' <= edit + 1
    /\ upper <= cancel => upper' <= cancel + 1
    /\ LET closed == upper..(upper' - 1)
           t == upper' - 1
           ready == fence # 0 /\ stamp = 0 /\ (fence <= t \/ "fence" \in Off)
           due == IF "equality" \in Off THEN 3 <= cancel ELSE 3 < cancel
           arrival == IF "jump" \in Off THEN t ELSE 3
           changed == edit < 2 \/ (edit = 2 /\ "receipt" \notin Off)
       IN /\ wakes' = IF 3 \in closed /\ due THEN {arrival} ELSE wakes
          /\ receipts' = IF 2 \in closed THEN {<<2,changed>>} ELSE receipts
          /\ stamp' = IF ready THEN t ELSE stamp
          /\ verdict' = IF ready THEN
                IF edit < t \/ (edit = t /\ "tie" \notin Off)
                THEN "retry" ELSE "accept"
             ELSE verdict
    /\ UNCHANGED <<fence, edit, cancel>>
Spec == Init /\ [][Reply \/ Advance]_vars
Fresh == verdict = "accept" => edit > fence /\ edit > stamp
Closed == stamp = 0 \/ (1 < stamp /\ stamp < upper)
ExactWake == wakes = IF upper > 3 /\ cancel > 3 THEN {3} ELSE {}
Together == receipts = IF upper > 2 THEN {<<2,edit = 2>>} ELSE {}
=============================================================================
