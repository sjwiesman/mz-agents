------------------------------- MODULE Node --------------------------------
\* One owner and a hold. A and B return equal values with different declarations.
\* Each proof records its route. A wait explicitly requests the hold.
\* tick makes a publish that incorrectly retained the old proof observable.
CONSTANT Off
VARIABLES tick, route, ready, attempt, accepted, applied, retained
vars == <<tick, route, ready, attempt, accepted, applied, retained>>
Routes == {"A", "B", "absent"}
Proofs == Routes \cup {"wait"}
Value(p) == IF p \in {"A", "B"} THEN "ok" ELSE p
Live == ready /\ attempt = route
Standing == Live /\ accepted = attempt
Waiting == ready /\ attempt = "wait" /\ route = "A"
CanSet == ~applied /\ ((Standing /\ accepted = "A") \/ Waiting)
CanClear == applied /\ accepted # "A" /\
            (Standing \/ "clear" \in Off)
Keep == {attempt, accepted} \cap Proofs

Init == /\ tick = FALSE /\ route = "A" /\ ready = TRUE /\ applied = TRUE
        /\ attempt = "A" /\ accepted = "A" /\ retained = {"A"}
Input == /\ route' \in Routes /\ ready' \in BOOLEAN
         /\ UNCHANGED <<tick, attempt, accepted, applied, retained>>
Record == /\ ready
          /\ attempt' \in (IF route = "A" THEN {"A", "wait"} ELSE {route})
          /\ retained' = retained \cup {attempt'}
          /\ UNCHANGED <<tick, route, ready, accepted, applied>>
Publish == /\ Live /\ tick' = ~tick
           /\ accepted' = IF "proof" \in Off /\ Value(attempt) = Value(accepted)
                          THEN accepted ELSE attempt
           /\ UNCHANGED <<route, ready, attempt, applied, retained>>
Act == /\ CanSet \/ CanClear
       /\ applied' = ~applied
       /\ UNCHANGED <<tick, route, ready, attempt, accepted, retained>>
Collect == /\ retained' = IF "retain" \in Off THEN {attempt} ELSE Keep
           /\ UNCHANGED <<tick, route, ready, attempt, accepted, applied>>
Next == Input \/ Record \/ Publish \/ Act \/ Collect
Spec == Init /\ [][Next]_vars

RootsRetained == Keep \subseteq retained
ClearIsAuthorized == CanClear => (ready /\ attempt = route /\ accepted = route /\ route # "A")
\* If acceptance were based on the return alone, a repair could lose B's proof.
PublishBindsProof == [][(Live /\ accepted # attempt /\ Publish) => accepted' = attempt]_vars
=============================================================================
