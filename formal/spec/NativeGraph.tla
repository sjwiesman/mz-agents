---------------------------- MODULE NativeGraph -----------------------------
\* Two root batches compete from an empty prefix. Each contains a private
\* leaf with witness 0. The return is parity, so 0 and 2 compare equal
\* while carrying different evidence. A pause truncates the active tree.
EXTENDS Naturals
CONSTANT Off
Tickets == {1,2}
VARIABLES closed, winner, cache, input, leaf, pin, paused, passive
vars == <<closed, winner, cache, input, leaf, pin, paused, passive>>

Init ==
    /\ closed = {} /\ winner = 0 /\ cache = {}
    /\ input = 0 /\ leaf = 0 /\ pin = 3
    /\ paused = FALSE /\ passive = FALSE

Close(t) ==
    /\ t \in Tickets \ closed
    /\ closed' = closed \cup {t}
    /\ winner' = IF winner = 0 THEN t ELSE winner
    /\ cache' = IF winner = 0 \/ "loser" \in Off THEN cache \cup {t} ELSE cache
    /\ UNCHANGED <<input, leaf, pin, paused, passive>>

Edit ==
    /\ input' \in {0,1,2} \ {input}
    /\ UNCHANGED <<closed, winner, cache, leaf, pin, paused, passive>>

Pause ==
    /\ winner # 0 /\ ~paused
    /\ paused' = TRUE /\ passive' = ("drop" \notin Off)
    /\ pin' = 3
    /\ UNCHANGED <<closed, winner, cache, input, leaf>>

Resume ==
    /\ paused /\ paused' = FALSE /\ passive' = FALSE
    /\ UNCHANGED <<closed, winner, cache, input, leaf, pin>>

Prepare ==
    /\ winner # 0 /\ ~paused /\ pin = 3 /\ leaf # input
    /\ pin' = input
    /\ UNCHANGED <<closed, winner, cache, input, leaf, paused, passive>>

Repair ==
    /\ pin # 3 /\ pin' = 3
    /\ leaf' = IF "equal" \in Off /\ leaf % 2 = pin % 2 THEN leaf ELSE pin
    /\ UNCHANGED <<closed, winner, cache, input, paused, passive>>

Next == (\E t \in Tickets : Close(t)) \/ Edit \/ Pause \/ Resume \/ Prepare \/ Repair
Spec == Init /\ [][Next]_vars

Visible == winner # 0 /\ (~paused \/ "passive" \in Off)
           /\ (leaf = input \/ "stale" \in Off)
OnlySurvivors == cache = IF winner = 0 THEN {} ELSE {winner}
RetainsSuffix == paused => passive
CurrentAuthority == Visible => (~paused /\ leaf = input)
Rebound == [][Repair => leaf' = pin]_vars
=============================================================================
