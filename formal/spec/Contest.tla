------------------------------ MODULE Contest ------------------------------
\* Three owners want one resource and a fourth request wants something else.
\* All of them take units from one pool of three. A cut goes through them in
\* order. Whoever goes ahead keeps its units.
\*
\*   1, 2, 3   one resource, asked for again at every cut until it is taken
\*   4         a decision that is final once it is refused
\*
\* An owner that comes too late starts over. It must leave no trace, because
\* request 4 cannot take back an answer that rested on units nobody has.
EXTENDS Integers, FiniteSets
CONSTANT Off
Reqs == 1..4
Rivals == 1..3
Limit == 3
VARIABLES take, turn, state, units, reserved, taken, fair
vars == <<take, turn, state, units, reserved, taken, fair>>

Init ==
    /\ take \in [Reqs -> 1..4] /\ turn = 1 /\ state = [r \in Reqs |-> "new"]
    /\ units = 0 /\ reserved = 0 /\ taken = FALSE /\ fair = TRUE

Decide(r) ==
    /\ turn = r /\ turn' = r + 1 /\ UNCHANGED take
    /\ IF state[r] = "granted" \/ (r = 4 /\ state[r] = "refused")
       THEN UNCHANGED <<state, units, reserved, taken, fair>>
       ELSE LET late == r \in Rivals /\ taken /\ "prize" \notin Off
                fits == units + reserved + take[r] <= Limit
                next == IF late THEN "late" ELSE IF fits THEN "granted" ELSE "refused"
            IN /\ state' = [state EXCEPT ![r] = next]
               /\ units' = units + (IF next = "granted" THEN take[r] ELSE 0)
               /\ reserved' = reserved + (IF late /\ "trace" \in Off THEN take[r] ELSE 0)
               /\ taken' = (taken \/ (r \in Rivals /\ (next = "granted" \/ (next = "refused" /\ "refusal" \in Off))))
               /\ fair' = (fair /\ (next = "refused" => units + take[r] > Limit))
Close == turn = 5 /\ turn' = 1 /\ reserved' = 0 /\ UNCHANGED <<take, state, units, taken, fair>>
Next == Close \/ \E r \in Reqs : Decide(r)
Spec == Init /\ [][Next]_vars /\ WF_vars(Next)

OneWinner == Cardinality({r \in Rivals : state[r] = "granted"}) <= 1
Bounded == units <= Limit
\* A refusal rests on units that somebody has.
Fair == fair
\* An owner that asks for too much does not keep the resource from the others.
Drains == <>((\E r \in Rivals : state[r] = "granted") \/ (\A r \in Rivals : units + take[r] > Limit))
===========================================================================
