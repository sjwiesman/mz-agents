-------------------------------- MODULE Pool -------------------------------
EXTENDS Naturals, FiniteSets
CONSTANT Off
VARIABLES owner, checked, charged, cleaning
vars == <<owner, checked, charged, cleaning>>
Workers == {1, 2}
Keys == {1, 2}
Busy == {w \in Workers : owner[w] # 0}
Init == /\ owner = [w \in Workers |-> 0]
        /\ checked = {}
        /\ charged = {}
        /\ cleaning = FALSE

\* The owner stays exclusive from the first pin through reply or loss.
Start(w, k) ==
    /\ w \notin Busy /\ ~cleaning
    /\ "owner" \in Off \/ \A v \in Busy : owner[v] # k
    /\ owner' = [owner EXCEPT ![w] = k]
    /\ UNCHANGED <<checked, charged, cleaning>>

\* Two independent requests may both have seen the final free unit.
Hint(w) ==
    /\ w \in Busy /\ charged = {}
    /\ checked' = checked \cup {w}
    /\ UNCHANGED <<owner, charged, cleaning>>
Reserve(w) ==
    /\ w \in checked
    /\ "capacity" \in Off \/ charged = {}
    /\ charged' = charged \cup {owner[w]}
    /\ checked' = checked \ {w}
    /\ UNCHANGED <<owner, cleaning>>

\* A missing reply does not free the charge. Expiry is outside this window.
Leave(w) ==
    /\ w \in Busy
    /\ owner' = [owner EXCEPT ![w] = 0]
    /\ checked' = checked \ {w}
    /\ UNCHANGED <<charged, cleaning>>
Clean ==
    /\ cleaning \/ Busy = {} \/ "barrier" \in Off
    /\ cleaning' = ~cleaning
    /\ UNCHANGED <<owner, checked, charged>>
Next == Clean \/ \E w \in Workers :
    Hint(w) \/ Reserve(w) \/ Leave(w) \/ \E k \in Keys : Start(w, k)

Spec == Init /\ [][Next]_vars
SingleOwner == \A a,b \in Busy : a # b => owner[a] # owner[b]
Bound == Cardinality(charged) <= 1
NoActivePrune == cleaning => Busy = {}
=============================================================================
