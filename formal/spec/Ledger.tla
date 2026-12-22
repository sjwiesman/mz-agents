------------------------------ MODULE Ledger ------------------------------
\* One wallet starts empty. Its balance counts what is used, so a deposit is
\* negative and the balance must never pass zero.
\*
\*   1   deposit 1, held until someone confirms it
\*   2   deposit 1 at once
\*   3   pay 1 at once
\*   4   pay 1, held until a reply or a timeout
\*   5   go ahead if at least one payment is final
\*
\* A payment also requires that the payer has no strike. Being short adds
\* one. A decision is one step here. Lean covers the rounds inside a cut.
EXTENDS Integers, FiniteSets
CONSTANT Off
Reqs == 1..5
Pays == {3,4}
Holds == {1,4}
VARIABLES state, balance, final, strikes, short
vars == <<state, balance, final, strikes, short>>
Units(i) == CASE i \in {1,2} -> -1 [] i \in Pays -> 1 [] OTHER -> 0
Held == {i \in Holds : state[i] = "held"}

\* The high side counts every held payment and no held deposit. The low side
\* of the payment count includes no held payment.
High == balance + (IF 4 \in Held /\ "high" \notin Off THEN 1 ELSE 0)
                - (IF 1 \in Held /\ "credit" \in Off THEN 1 ELSE 0)
Paid == Cardinality(final \cap Pays) + (IF 4 \in Held /\ "low" \in Off THEN 1 ELSE 0)

Init ==
    /\ state = [i \in Reqs |-> "new"] /\ balance = 0
    /\ final = {} /\ strikes = {} /\ short = {}

Decide(i) ==
    /\ state[i] = "new"
    /\ LET lacks == i \in Pays /\ High + 1 > 0
           cooling == i \in Pays /\ strikes # {}
           ok == ~lacks /\ ~cooling /\ (i = 5 => Paid >= 1)
           now == ok /\ i \notin Holds
       IN /\ state' = [state EXCEPT ![i] = IF ~ok THEN "refused" ELSE IF now THEN "done" ELSE "held"]
          /\ balance' = balance + (IF now THEN Units(i) ELSE 0)
          /\ final' = IF now THEN final \cup {i} ELSE final
          /\ short' = IF lacks THEN short \cup {i} ELSE short
          /\ strikes' = IF lacks \/ (cooling /\ "penalty" \in Off) THEN strikes \cup {i} ELSE strikes

\* The first settlement wins. A reply after the timeout changes nothing.
Settle(i, keep) ==
    /\ state[i] = "held" \/ ("late" \in Off /\ i \in Holds /\ state[i] = "done")
    /\ state' = [state EXCEPT ![i] = "done"]
    /\ balance' = balance + (IF keep THEN Units(i) ELSE 0)
    /\ final' = IF keep THEN final \cup {i} ELSE final
    /\ UNCHANGED <<strikes, short>>
Timeout == "timeout" \notin Off /\ state[4] = "held" /\ Settle(4, TRUE)
Forgive(i) == i \in strikes /\ strikes' = strikes \ {i} /\ UNCHANGED <<state, balance, final, short>>

Next == Timeout \/ \E i \in Reqs : Decide(i) \/ Forgive(i) \/ (\E keep \in BOOLEAN : Settle(i, keep))
Spec == Init /\ [][Next]_vars /\ WF_vars(Timeout)

Bounded == balance <= 0
Accounting == balance = Cardinality(final \cap Pays) - Cardinality(final \cap {1,2})
Proof == state[5] = "done" => final \cap Pays # {}
\* Only being short adds a strike. Trying again during the cooldown does not.
Blame == strikes \subseteq short
\* A payment does not stay held even if its reply is lost.
Drains == state[4] = "held" ~> state[4] # "held"
===========================================================================
