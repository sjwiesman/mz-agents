-------------------------- MODULE Publication --------------------------
EXTENDS Integers, FiniteSets
CONSTANT Off
Keys == {"plain", "nul", "replacement"}
Allowed(k) == k # "nul" \/ "validate" \in Off
Public(k) == IF k = "nul" \/ (k = "plain" /\ "rewrite" \in Off) THEN "replacement" ELSE k

VARIABLES ledger, heads
vars == <<ledger, heads>>
Init == /\ ledger = [k \in Keys |-> 0] /\ heads = ledger
Next == \E k \in Keys, n \in 0..2 :
    /\ Allowed(k)
    /\ ledger' = [ledger EXCEPT ![k] = n]
    /\ heads' = [heads EXCEPT ![Public(k)] = n]
Spec == Init /\ [][Next]_vars
Faithful == heads = ledger
=============================================================================
