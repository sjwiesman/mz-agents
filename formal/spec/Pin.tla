------------------------------- MODULE Pin ---------------------------------
\* Two reads of a correlated source, one accepted producer, one downstream reader.
EXTENDS Naturals
CONSTANT Off
VARIABLES input, first, second, phase, published, consumed
vars == <<input, first, second, phase, published, consumed>>
Init == /\ input = 0 /\ first = 0 /\ second = 0 /\ phase = "idle"
        /\ published = 0 /\ consumed = 0
Change == /\ input' = 1 - input
          /\ UNCHANGED <<first, second, phase, published, consumed>>
Begin == /\ phase = "idle" /\ phase' = "pin" /\ first' = input
         /\ UNCHANGED <<input, second, published, consumed>>
Fetch == /\ phase = "pin" /\ phase' = "recorded"
         /\ second' = IF "pin" \in Off THEN input ELSE first
         /\ UNCHANGED <<input, first, published, consumed>>
\* Acceptance is linearized at the final read, contingent on a successful append.
Accept == /\ phase = "recorded" /\ phase' = "idle"
          /\ published' = IF second = input \/ "check" \in Off THEN second ELSE published
          /\ UNCHANGED <<input, first, second, consumed>>
Lose == /\ phase' = "idle"
        /\ UNCHANGED <<input, first, second, published, consumed>>
Read == /\ published = input /\ consumed' = published
        /\ UNCHANGED <<input, first, second, phase, published>>
Next == Change \/ Begin \/ Fetch \/ Accept \/ Lose \/ Read
Spec == Init /\ [][Next]_vars
Consistent == phase = "recorded" => first = second
Current == consumed = published /\ (published = input \/ "edge" \in Off)
NoStaleReader == Current => consumed = input
\* A stale attempt must have no effect on the previous publication.
NoStalePublish == [][(Accept /\ second # input) => published' = published]_vars
=============================================================================
