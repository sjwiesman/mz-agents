----------------------------- MODULE SealReplay -----------------------------
\* A call at position 1 proposes a seal. Position 0 can use the same
\* helper independently. The driver guard precedes both calls. The helper may
\* have had no answer yet when position 1 asked, and another caller sealed it.
EXTENDS Naturals
CONSTANT Off
VARIABLES guard, shared, early, stale, sealed
vars == <<guard, shared, early, stale, sealed>>
Init ==
    /\ guard = TRUE /\ shared \in BOOLEAN /\ early \in BOOLEAN
    /\ stale = FALSE /\ sealed = FALSE
Next ==
    \/ /\ guard' = ~guard /\ UNCHANGED <<shared, early, stale, sealed>>
    \/ /\ stale' = ~stale /\ UNCHANGED <<shared, early, guard, sealed>>
    \/ /\ guard /\ ~stale /\ ~sealed /\ sealed' = TRUE
       /\ UNCHANGED <<shared, early, guard, stale>>
Spec == Init /\ [][Next]_vars
Uses == IF shared THEN {0, 1} ELSE {1}
Suppressed == IF ~sealed \/ "slot" \in Off \/ ("early" \in Off /\ early) THEN {}
              ELSE IF "all" \in Off THEN Uses ELSE {1}
Descend == stale /\ Uses \ Suppressed # {}
Replay == sealed /\ ~Descend /\ (guard \/ "guard" \in Off)
Prefix == Replay => guard /\ ~(shared /\ stale)
Ready == (guard /\ sealed /\ ~shared) => Replay
=============================================================================
