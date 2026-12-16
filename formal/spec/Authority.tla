---------------------------- MODULE Authority -----------------------------
\* A live leaf reading 0 or 2 yields the same reviewed terms. A late
\* worker may repair the leaf from a different cut. Input 3 denotes a
\* confirmed withdrawal. An unready source cannot prove withdrawal.
EXTENDS Naturals
CONSTANT Off
VARIABLES input, leaf, ready, status, hold, charged, now, due, broken
vars == <<input, leaf, ready, status, hold, charged, now, due, broken>>
Init ==
    /\ input = 0 /\ leaf = 0 /\ ready = TRUE
    /\ now = 0 /\ due = 0
    /\ status = "open" /\ hold = FALSE /\ charged = FALSE /\ broken = FALSE

Match(i,l,r) == r /\ i = l /\ i \in {0,2}
Changed(i,l,r) == r /\ (i = 3 \/ (i = l /\ i = 1))
Terminal == {"booked", "released"}

\* A ticket either has an absolute deadline of 2 or starts a one-tick
\* timer at admission. Several cuts can share a timestamp. A source
\* frontier can jump across the deadline even without a response.
Close ==
    /\ input' \in 0..3 /\ leaf' \in 0..2 /\ ready' \in BOOLEAN
    /\ now' \in now..3
    /\ \E event \in {"ticket", "approve", "reject", "idle"}, relative \in BOOLEAN :
       LET fresh == Match(input', leaf', ready')
           veto == Changed(input', leaf', ready')
           valid == IF "previous" \in Off THEN Match(input, leaf, ready) ELSE fresh
           ticket == status = "open" /\ event = "ticket" /\ (valid \/ "late" \in Off)
           deadline == IF relative THEN now' + 1 ELSE 2
           take == ticket /\ now' < deadline
           timeout == status = "pending" /\
                      (IF "tie" \in Off THEN now' > due ELSE now' >= due)
           pay == status = "pending" /\ event = "approve" /\ valid /\ ~timeout
           drop == status = "pending" /\ (timeout \/ event = "reject" \/ veto \/ ("gap" \in Off /\ ~fresh))
       IN /\ status' = CASE take -> "pending" [] pay -> "booked"
                           [] drop \/ (ticket /\ ~take) -> "released" [] OTHER -> status
          /\ due' = IF ticket THEN deadline ELSE due
          /\ hold' = (take \/ (hold /\ ~pay /\ ~drop))
          /\ charged' = (charged \/ pay)
          /\ broken' = (broken \/ ((ticket \/ pay) /\ ~fresh)
                         \/ (drop /\ event # "reject" /\ ~timeout /\ ~veto)
                         \/ (status \in Terminal /\ status' # status))
Spec == Init /\ [][Close]_vars
Fresh == ~broken
InTime == (hold => now < due)
Exclusive == /\ hold = (status = "pending") /\ charged = (status = "booked")
             /\ ~(hold /\ charged)
=============================================================================
