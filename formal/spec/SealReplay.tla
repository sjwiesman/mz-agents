----------------------------- MODULE SealReplay -----------------------------
\* A call at position 1 proposes a seal. Position 0 can use the same
\* helper independently. The driver guard precedes both calls.
EXTENDS Naturals
CONSTANT Off
VARIABLES guard, shared, stale, sealed
vars == <<guard, shared, stale, sealed>>
Init ==
    /\ guard = TRUE /\ shared \in BOOLEAN
    /\ stale = FALSE /\ sealed = FALSE
Next ==
    \/ /\ guard' = ~guard /\ UNCHANGED <<shared, stale, sealed>>
    \/ /\ stale' = ~stale /\ UNCHANGED <<shared, guard, sealed>>
    \/ /\ guard /\ ~stale /\ ~sealed /\ sealed' = TRUE
       /\ UNCHANGED <<shared, guard, stale>>
Spec == Init /\ [][Next]_vars
Uses == IF shared THEN {0, 1} ELSE {1}
Suppressed == IF ~sealed \/ "slot" \in Off THEN {}
              ELSE IF "all" \in Off THEN Uses ELSE {1}
Descend == stale /\ Uses \ Suppressed # {}
Replay == sealed /\ ~Descend /\ (guard \/ "guard" \in Off)
Prefix == Replay => guard /\ ~(shared /\ stale)
Ready == (guard /\ sealed /\ ~shared) => Replay
=============================================================================
