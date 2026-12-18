------------------------------- MODULE Stream -------------------------------
\* Two successive assignments on a single slot. The helper and root can
\* arrive at separate cuts or with the finish. Only finish publishes.
EXTENDS Naturals, Sequences
CONSTANT Off
VARIABLES pin, pending, accepted, decision
vars == <<pin, pending, accepted, decision>>
Batch(e) == {<<>>, <<2*e>>, <<2*e+1>>, <<2*e,2*e+1>>}
Init == /\ pin = 1 /\ pending = <<>> /\ accepted = 0 /\ decision = <<>>
Stage(e,b) ==
    /\ e = pin /\ Len(pending) + Len(b) <= 2
    /\ pending' = pending \o b
    /\ UNCHANGED <<pin,accepted,decision>>
Finish(e,b) ==
    LET facts == pending \o b
        valid == (e = pin \/ "exact" \in Off)
                 /\ (facts = <<2*pin,2*pin+1>> \/ "complete" \in Off)
    IN /\ pin' = IF e = pin THEN pin + 1 ELSE pin
       /\ pending' = IF e = pin THEN <<>> ELSE pending
       /\ decision' = IF valid THEN facts ELSE decision
       /\ accepted' = IF valid THEN e ELSE accepted
Abort ==
    /\ pin' = pin + 1
    /\ pending' = IF "discard" \in Off THEN pending ELSE <<>>
    /\ UNCHANGED <<accepted,decision>>
Next == /\ pin <= 2
        /\ (Abort \/ \E e \in 1..pin : \E b \in Batch(e) : Stage(e,b) \/ Finish(e,b))
Spec == Init /\ [][Next]_vars
Whole == IF accepted = 0 THEN decision = <<>>
         ELSE decision = <<2*accepted,2*accepted+1>> /\ accepted < pin
Local == \A i \in DOMAIN pending : pending[i] \in {2*pin,2*pin+1}
=============================================================================
