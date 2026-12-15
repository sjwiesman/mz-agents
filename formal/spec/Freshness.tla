---------------------------- MODULE Freshness -------------------------------
\* The prefix guard precedes one observation. Settlement starts its TTL.
\* A proof watches the encoded payload, so a refresh can restore its validity.
EXTENDS Naturals
CONSTANT Off
VARIABLES now, expires, payload, guard, expected, sealed
vars == <<now, expires, payload, guard, expected, sealed>>
Init ==
    /\ now = 0 /\ expires = 0 /\ payload = 0
    /\ guard = TRUE /\ expected = 0 /\ sealed = 0
Fresh == now < expires
Visible == Fresh \/ ("boundary" \in Off /\ now = expires /\ payload # 0)
Current == guard /\ Visible /\ expected = payload
Tick ==
    /\ now < 4 /\ now' = now+1
    /\ UNCHANGED <<expires, payload, guard, expected, sealed>>
Edit ==
    /\ guard' = ~guard
    /\ UNCHANGED <<now, expires, payload, expected, sealed>>
Refresh ==
    /\ ~Visible /\ (guard \/ "prefix" \in Off)
    /\ payload' \in {1,2} /\ expires' = now+2
    /\ UNCHANGED <<now, guard, expected, sealed>>
Read ==
    /\ guard /\ Visible /\ expected' = payload
    /\ UNCHANGED <<now, expires, payload, guard, sealed>>
Seal ==
    /\ expected # 0 /\ sealed = 0
    /\ Current \/ "check" \in Off
    /\ sealed' = expected
    /\ UNCHANGED <<now, expires, payload, guard, expected>>
Next == Tick \/ Edit \/ Refresh \/ Read \/ Seal
Spec == Init /\ [][Next]_vars
Matches == Current = (guard /\ Fresh /\ expected = payload)
Demanded == [][Refresh => guard /\ ~Fresh]_vars
Authorized == [][sealed' # sealed => guard /\ Fresh /\ sealed' = payload]_vars
=============================================================================
