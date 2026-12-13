---------------------------- MODULE Admission ------------------------------
\* A root waits for A and B and also declares C. A terminal outcome includes
\* refusal. An attempt without an answer may stay unresolved indefinitely.
EXTENDS Naturals
CONSTANT Off
VARIABLES current, phase, admitted, terminal, duplicate
vars == <<current, phase, admitted, terminal, duplicate>>
Waits == {"A","B"}
Keys == Waits \cup {"C"}
Init == /\ current = TRUE /\ phase = "waiting"
        /\ admitted = {} /\ terminal = {} /\ duplicate = FALSE
Change == /\ current' = ~current
          /\ UNCHANGED <<phase, admitted, terminal, duplicate>>
Admit(k) ==
    /\ current \/ "gate" \in Off
    /\ phase = "accepted" \/ k \in Waits \/ "scope" \in Off
    /\ k \notin admitted \/ ("unknown" \in Off /\ k \notin terminal)
    /\ admitted' = admitted \cup {k}
    /\ duplicate' = (duplicate \/ k \in admitted)
    /\ UNCHANGED <<current, phase, terminal>>
Answer(k) ==
    /\ k \in admitted \ terminal
    /\ terminal' = terminal \cup {k}
    /\ UNCHANGED <<current, phase, admitted, duplicate>>
Resume ==
    /\ current /\ phase = "waiting"
    /\ Waits \subseteq terminal \/ ("partial" \in Off /\ terminal # {})
    /\ phase' = "returned"
    /\ UNCHANGED <<current, admitted, terminal, duplicate>>
Accept ==
    /\ current /\ phase = "returned"
    /\ phase' = "accepted"
    /\ UNCHANGED <<current, admitted, terminal, duplicate>>
Next == Change \/ Resume \/ Accept \/ (\E k \in Keys : Admit(k) \/ Answer(k))
Spec == Init /\ [][Next]_vars
NoRetry == ~duplicate
OnlyAwaited == phase # "accepted" => admitted \subseteq Waits
AllTerminal == phase # "waiting" => Waits \subseteq terminal
Fresh == [][admitted' # admitted => current]_vars
=============================================================================
