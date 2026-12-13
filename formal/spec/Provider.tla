----------------------------- MODULE Provider ------------------------------
\* Two competing keys share a rolling business unit. Refresh generation,
\* authorization and time can all change between proposal and publication.
EXTENDS Naturals, FiniteSets
CONSTANT Off
VARIABLES now, allowed, generation, expiry, proposed, sealed, paid, attempted, retry
vars == <<now, allowed, generation, expiry, proposed, sealed, paid, attempted, retry>>
Keys == {1, 2}
Init == /\ now = 0 /\ allowed = TRUE /\ generation = 0 /\ expiry = 0
        /\ proposed = 0 /\ sealed = 0 /\ paid = [k \in Keys |-> 0]
        /\ attempted = 0 /\ retry = FALSE

Time == /\ now < 4 /\ now' = now + 1
        /\ UNCHANGED <<allowed, generation, expiry, proposed, sealed, paid, attempted, retry>>
Revoke == /\ allowed' = ~allowed
          /\ UNCHANGED <<now, generation, expiry, proposed, sealed, paid, attempted, retry>>
Answer(g) ==
    /\ allowed /\ now >= expiry
    /\ g = generation + 1 \/ "generation" \in Off
    /\ generation' = g /\ expiry' = now + 2
    /\ UNCHANGED <<now, allowed, proposed, sealed, paid, attempted, retry>>
Fresh == allowed /\ now < expiry
Propose == /\ Fresh /\ proposed' = generation
           /\ UNCHANGED <<now, allowed, generation, expiry, sealed, paid, attempted, retry>>
Seal == /\ sealed = 0 /\ proposed > 0
        /\ (Fresh /\ proposed = generation) \/ "prefix" \in Off
        /\ sealed' = proposed
        /\ UNCHANGED <<now, allowed, generation, expiry, proposed, paid, attempted, retry>>

Active == {k \in Keys : now < paid[k]}
Admit(k) ==
    /\ allowed /\ (now < expiry \/ ("boundary" \in Off /\ now = expiry /\ generation > 0))
    /\ paid[k] = 0 /\ (Active = {} \/ "capacity" \in Off)
    /\ paid' = [paid EXCEPT ![k] = now + 2]
    /\ UNCHANGED <<now, allowed, generation, expiry, proposed, sealed, attempted, retry>>
\* For key 1 the original-result guarantee expires three ticks after
\* admission. A retry takes one tick. Uncertainty may last indefinitely.
Retry ==
    /\ paid[1] > 0 /\ ~retry
    /\ now + 1 < paid[1] + 1 \/ "window" \in Off
    /\ retry' = TRUE /\ attempted' = now
    /\ UNCHANGED <<now, allowed, generation, expiry, proposed, sealed, paid>>

Next == Time \/ Revoke \/ Propose \/ Seal \/ Retry
        \/ (\E k \in Keys : Admit(k) \/ Answer(k))
Spec == Init /\ [][Next]_vars
Capacity == Cardinality(Active) <= 1
WithinWindow == retry => attempted + 1 < paid[1] + 1
SealCurrent == [][sealed' # sealed => (Fresh /\ sealed' = generation /\ sealed = 0)]_vars
Successor == [][expiry' # expiry => generation' = generation + 1]_vars
AdmissionFresh == [][paid' # paid => Fresh]_vars
=============================================================================
