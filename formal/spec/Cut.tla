------------------------------- MODULE Cut -----------------------------------
EXTENDS Naturals
CONSTANT Off
VARIABLES phase, sweep, removed, cut, old
vars == <<phase, sweep, removed, cut, old>>
Init ==
    /\ phase = "new"
    /\ sweep = "idle"
    /\ removed = FALSE /\ cut = FALSE /\ old = FALSE
Pin ==
    /\ phase = "new"
    /\ phase' = "private"
    /\ old' = ~removed
    /\ UNCHANGED <<sweep, removed, cut>>
Start ==
    /\ sweep = "idle"
    /\ sweep' = "waiting"
    /\ UNCHANGED <<phase, removed, cut, old>>
Prune ==
    /\ sweep = "waiting"
    /\ phase \notin {"writing","published"} \/ "drain" \in Off
    /\ sweep' = "pruned" /\ removed' = TRUE
    /\ UNCHANGED <<phase, cut, old>>
Finish ==
    /\ sweep = "pruned" /\ cut' = TRUE /\ sweep' = "done"
    /\ UNCHANGED <<phase, removed, old>>
Validate ==
    /\ phase = "private"
    /\ sweep \in {"idle","done"} \/ "entrance" \in Off
    /\ ~cut \/ ~old \/ "cut" \in Off
    /\ phase' = "writing"
    /\ UNCHANGED <<sweep, removed, cut, old>>
Publish ==
    /\ phase = "writing"
    /\ phase' = "published"
    /\ UNCHANGED <<sweep, removed, cut, old>>
Next == Pin \/ Start \/ Prune \/ Finish \/ Validate \/ Publish
Spec == Init /\ [][Next]_vars
NoRevival == ~(old /\ removed /\ phase = "published")
==============================================================================
