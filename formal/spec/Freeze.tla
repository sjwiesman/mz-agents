------------------------------- MODULE Freeze -------------------------------
\* A freeze has read the published proof and resource at version 0.
\* The corresponding external source can go stale independently.
\* A hidden predecessor may change a transitive producer, the root or
\* the resource. It becomes visible only when the batch is resolved.
EXTENDS Naturals
CONSTANT Off
VARIABLES live, earlier, phase, atCheck, frozen, saved
vars == <<live, earlier, phase, atCheck, frozen, saved>>
Init ==
    /\ live = TRUE /\ earlier = "none" /\ phase = "prepared"
    /\ atCheck = FALSE /\ frozen = FALSE /\ saved = FALSE
Pending(k) ==
    /\ phase = "prepared" /\ earlier = "none"
    /\ earlier' = k
    /\ UNCHANGED <<live, phase, atCheck, frozen, saved>>
Change ==
    /\ phase # "done"
    /\ live' = ~live
    /\ UNCHANGED <<earlier, phase, atCheck, frozen, saved>>
Read ==
    /\ phase = "prepared" /\ phase' = "checked" /\ atCheck' = live
    /\ UNCHANGED <<live, earlier, frozen, saved>>
Resolve ==
    /\ phase = "checked" /\ phase' = "closed"
    /\ frozen' = ((atCheck \/ "check" \in Off)
                   /\ (earlier = "none" \/ earlier \in Off))
    /\ UNCHANGED <<live, earlier, atCheck, saved>>
\* A delivery after publication can still observe cancellation.
Dispatch ==
    /\ phase = "closed" /\ phase' = "done"
    /\ saved' = (live /\ earlier = "none")
    /\ UNCHANGED <<live, earlier, atCheck, frozen>>
Next == Change \/ Read \/ Resolve \/ Dispatch \/
        (\E k \in {"producer","resource","root"} : Pending(k))
Spec == Init /\ [][Next]_vars
Authorized == frozen => (atCheck /\ earlier = "none")
SameOutcome == phase = "done" => frozen = saved
Stable == (phase = "done" /\ atCheck = live) => frozen = saved
=============================================================================
