------------------------------ MODULE Dispatch ------------------------------
\* One slot, three successive assignments. Duplicate replies can arrive
\* at any time. A changed owner cannot revoke an already sent operation.
EXTENDS Naturals
CONSTANT Off
VARIABLES last, busy, settled
vars == <<last,busy,settled>>
Init == /\ last = 0 /\ busy = 0 /\ settled = {}
Assign == /\ busy = 0 /\ last < 3
          /\ last' = last + 1 /\ busy' = last + 1
          /\ UNCHANGED settled
Reply(e) == /\ busy # 0 /\ (busy = e \/ "epoch" \in Off)
            /\ busy' = 0 /\ settled' = settled \cup {e}
            /\ UNCHANGED last
Next == Assign \/ (\E e \in 1..last : Reply(e))
Spec == Init /\ [][Next]_vars
Exact == settled = (1..last) \ {busy}
=============================================================================
