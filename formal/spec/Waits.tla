------------------------------- MODULE Waits ---------------------------------
\* Three positions at one group site. A refusal is terminal. A later
\* settlement or expiry can invalidate a decision but cannot rewrite it.
EXTENDS Naturals
CONSTANT Off
VARIABLES phase, current, pinned, disclosed, waits, consumed
vars == <<phase,current,pinned,disclosed,waits,consumed>>
Members == 1..3
Answers == [Members -> {"pending","ok","refused"}]
Missing(a) == {i \in Members : a[i] = "pending"}
Ready(a) == Members \ Missing(a)
Init == /\ phase = 0 /\ current \in Answers /\ pinned = current
        /\ disclosed = {} /\ waits = {} /\ consumed = {}
Fetch == /\ phase = 0 /\ phase' = 1
         /\ pinned' = current
         /\ disclosed' = IF "hide" \in Off THEN Ready(current)
                         ELSE IF Missing(current) = {} THEN Members ELSE {}
         /\ UNCHANGED <<current,waits,consumed>>
Advance == /\ phase = 1 /\ current' \in Answers
           /\ UNCHANGED <<phase,pinned,disclosed,waits,consumed>>
Finish == LET a == IF "pin" \in Off THEN current ELSE pinned
          IN /\ phase = 1 /\ phase' = 2
             /\ waits' = Missing(a)
             /\ consumed' = IF "group" \in Off THEN Ready(a)
                            ELSE IF Missing(a) = {} THEN Members ELSE {}
             /\ UNCHANGED <<pinned,current,disclosed>>
Spec == Init /\ [][Fetch \/ Advance \/ Finish]_vars
Disclosure == phase = 0 \/ disclosed = (IF Missing(pinned) = {} THEN Members ELSE {})
Dependencies == phase # 2 \/ (waits = Missing(pinned) /\ consumed = disclosed)
=============================================================================
