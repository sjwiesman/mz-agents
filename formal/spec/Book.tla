------------------------------- MODULE Book -------------------------------
\* Four proposals decide two business keys against one pool of four. Units
\* are valued at a live price that can also be missing.
\*
\*   1   key A   take 2 at once
\*   2   key A   take 1, held until a review
\*   3   key B   take 3 at once, with a strike if the pool is short
\*   4   key B   take 1 at once, after reading that A has no answer yet
\*
\* Only the first decision about a key counts. A later proposal starts over
\* and must leave no trace. Lean covers the order inside a cut.
EXTENDS Integers, FiniteSets
CONSTANT Off
Reqs == 1..4
Limit == 4
Key(r) == IF r \in {1,2} THEN "A" ELSE "B"
Take(r) == CASE r = 1 -> 2 [] r = 3 -> 3 [] OTHER -> 1
VARIABLES state, price, units, held, cost, strikes, safe, known, fresh
vars == <<state, price, units, held, cost, strikes, safe, known, fresh>>
Took == {"granted", "approved"}
Decided == Took \cup {"held", "refused", "dropped"}
Bound(k) == \E r \in Reqs : Key(r) = k /\ state[r] \in Decided
\* An answer under review has its key but nobody can read it.
Readable(k) == \E r \in Reqs : Key(r) = k /\ state[r] \in Decided \ {"held"}

Init ==
    /\ state = [r \in Reqs |-> "new"] /\ price \in 0..2
    /\ units = 0 /\ held = 0 /\ cost = 0 /\ strikes = 0
    /\ safe = TRUE /\ known = TRUE /\ fresh = TRUE

\* A price of zero stands for a missing row.
Decide(r) ==
    /\ state[r] = "new"
    /\ price # 0 \/ "unknown" \in Off
    /\ LET clash == \/ Bound(Key(r)) /\ "claim" \notin Off
                    \/ r = 4 /\ Readable("A") /\ "absence" \notin Off
           gross == Take(r) * price
           fits == units * price + (IF "hold" \in Off THEN 0 ELSE held) + gross <= Limit
           next == IF clash THEN "conflicted" ELSE IF ~fits THEN "refused"
                   ELSE IF r = 2 THEN "held" ELSE "granted"
       IN /\ state' = [state EXCEPT ![r] = next]
          /\ units' = units + (IF next = "granted" THEN Take(r) ELSE 0)
          /\ held' = held + (IF next = "held" THEN gross ELSE 0)
          /\ cost' = IF next = "held" THEN gross ELSE cost
          /\ strikes' = strikes + (IF r = 3 /\ ~fits /\ (~clash \/ "quiet" \in Off) THEN 1 ELSE 0)
          /\ safe' = (safe /\ (next \in {"granted","held"} => units' * price + held' <= Limit))
          /\ known' = (known /\ (next = "conflicted" \/ price # 0))
          /\ fresh' = (fresh /\ (r = 4 /\ next \in Decided => ~Readable("A")))
    /\ UNCHANGED price

\* Approval keeps the terms of the original decision, so it needs no test.
\* The hold leaves and the units join the pool at today's price.
Review(yes) ==
    /\ state[2] = "held"
    /\ state' = [state EXCEPT ![2] = IF yes THEN "approved" ELSE "dropped"]
    /\ held' = held - (IF "reprice" \in Off THEN Take(2) * price ELSE cost)
    /\ cost' = 0 /\ units' = units + (IF yes THEN Take(2) ELSE 0)
    /\ UNCHANGED <<price, strikes, safe, known, fresh>>
Quote(p) == price # p /\ price' = p /\ UNCHANGED <<state, units, held, cost, strikes, safe, known, fresh>>

Next == (\E r \in Reqs : Decide(r)) \/ (\E y \in BOOLEAN : Review(y)) \/ (\E p \in 0..2 : Quote(p))
Spec == Init /\ [][Next]_vars

OneAnswer == \A r,s \in Reqs : r # s /\ Key(r) = Key(s) => ~(state[r] \in Decided /\ state[s] \in Decided)
Accounting ==
    /\ units = Cardinality({<<r,n>> \in Reqs \X (1..3) : state[r] \in Took /\ n <= Take(r)})
    /\ held = cost
Bounded == safe
Known == known
Fresh == fresh
Quiet == strikes = IF state[3] = "refused" THEN 1 ELSE 0
\* False. A price move can put an approved position over the limit.
NeverOver == units * price + held <= Limit
===========================================================================
