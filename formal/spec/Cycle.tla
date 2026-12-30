------------------------------- MODULE Cycle --------------------------------
\* Two owners have each proposed a different operation from the same pin
\* with one available budget unit. Close processes the winning prefix in
\* arbitrary order. Revoke models input invalidation or expiration.
EXTENDS Naturals, FiniteSets
CONSTANT Off
Ops == {1, 2}
VARIABLES state, live, admitted, calls, meter, seen, published
vars == <<state, live, admitted, calls, meter, seen, published>>

Init ==
    /\ state = [i \in Ops |-> "pending"]
    /\ live = Ops /\ admitted = {} /\ published = {}
    /\ calls = [i \in Ops |-> 0]
    /\ meter = 0 /\ seen = [i \in Ops |-> 0]

\* Winning the unit and permission to send are one step. An operation that
\* nobody wants by then takes nothing. One that is revoked later has gone out.
Close(i) ==
    /\ state[i] = "pending"
    /\ LET win == admitted = {} \/ "capacity" \in Off
           wanted == i \in live \/ "stale" \in Off
           send == wanted /\ (win \/ "early" \in Off)
       IN /\ state' = [state EXCEPT ![i] = IF send THEN "sent" ELSE IF wanted THEN "lost" ELSE "withdrawn"]
          /\ admitted' = IF send /\ win THEN admitted \cup {i} ELSE admitted
          /\ calls' = [calls EXCEPT ![i] = IF send THEN @ + 1 ELSE @]
    /\ UNCHANGED <<live, meter, seen, published>>

Revoke(i) ==
    /\ i \in live /\ live' = live \ {i}
    /\ published' = published \ {i}
    /\ UNCHANGED <<state, admitted, calls, meter, seen>>

\* The reply remains bound to operation i. One independent provider
\* transaction may advance the shared meter after the reply was pinned. Settlement
\* advances the resource regardless of the shared meter.
Prepare(i) ==
    /\ state[i] = "sent"
    /\ state' = [state EXCEPT ![i] = "prepared"]
    /\ seen' = [seen EXCEPT ![i] = meter]
    /\ UNCHANGED <<live, admitted, calls, meter, published>>

Bump ==
    /\ meter = 0 /\ meter' = 1
    /\ UNCHANGED <<state, live, admitted, calls, seen, published>>

Settle(i) ==
    /\ state[i] = "prepared"
    /\ i \in live \/ "owner" \notin Off
    /\ LET stale == seen[i] # meter
       IN /\ state' = [state EXCEPT ![i] = "settled"]
          /\ calls' = [calls EXCEPT ![i] = IF stale /\ "resend" \in Off THEN @ + 1 ELSE @]
    /\ UNCHANGED <<live, admitted, meter, seen, published>>

Publish(i) ==
    /\ i \in live \ published
    /\ state[i] = "settled" \/ ("receipt" \in Off /\ state[i] = "prepared")
    /\ published' = published \cup {i}
    /\ UNCHANGED <<state, live, admitted, calls, meter, seen>>

Next == Bump \/ (\E i \in Ops : Close(i) \/ Revoke(i) \/ Prepare(i) \/ Settle(i) \/ Publish(i))
Spec == Init /\ [][Next]_vars /\ WF_vars(Next)

Capacity == Cardinality(admitted) <= 1
Once == \A i \in Ops : calls[i] <= 1
Closed == \A i \in Ops : calls[i] > 0 => i \in admitted
Evidence == \A i \in published : i \in live /\ state[i] = "settled"
Authorized == [][\A i \in Ops : calls'[i] > calls[i] => i \in live]_vars
Drains == <> (\A i \in Ops : state[i] \in {"lost", "withdrawn", "settled"})
=============================================================================
