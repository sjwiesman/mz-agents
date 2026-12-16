---------------------------- MODULE Authority -----------------------------
\* A live leaf reading 0 or 2 yields the same reviewed terms. A late
\* worker may repair the leaf from a different cut. Input 3 denotes a
\* confirmed withdrawal. An unready source cannot prove withdrawal.
EXTENDS Naturals
CONSTANT Off
VARIABLES input, leaf, ready, status, hold, charged, broken
vars == <<input, leaf, ready, status, hold, charged, broken>>
Init ==
    /\ input = 0 /\ leaf = 0 /\ ready = TRUE
    /\ status = "open" /\ hold = FALSE /\ charged = FALSE /\ broken = FALSE

Match(i,l,r) == r /\ i = l /\ i \in {0,2}
Changed(i,l,r) == r /\ (i = 3 \/ (i = l /\ i = 1))
Terminal == {"booked", "released"}

Close ==
    /\ input' \in 0..3 /\ leaf' \in 0..2 /\ ready' \in BOOLEAN
    /\ \E event \in {"ticket", "approve", "expire", "idle"} :
       LET fresh == Match(input', leaf', ready')
           veto == Changed(input', leaf', ready')
           valid == IF "previous" \in Off THEN Match(input, leaf, ready) ELSE fresh
           take == status = "open" /\ event = "ticket" /\ (valid \/ "late" \in Off)
           pay == status = "pending" /\ event = "approve" /\ valid
           drop == status = "pending" /\ (event = "expire" \/ veto \/ ("gap" \in Off /\ ~fresh))
       IN /\ status' = CASE take -> "pending" [] pay -> "booked"
                           [] drop -> "released" [] OTHER -> status
          /\ hold' = (take \/ (hold /\ ~pay /\ ~drop))
          /\ charged' = (charged \/ pay)
          /\ broken' = (broken \/ ((take \/ pay) /\ ~fresh)
                         \/ (drop /\ event # "expire" /\ ~veto)
                         \/ (status \in Terminal /\ status' # status))
Spec == Init /\ [][Close]_vars
Fresh == ~broken
Exclusive == /\ hold = (status = "pending") /\ charged = (status = "booked")
             /\ ~(hold /\ charged)
=============================================================================
