------------------------------ MODULE Contest ------------------------------
\* Three requests share one pool of three units. Some of them also want the same
\* thing, which only one can have. It stands for a resource, or for a business key
\* that one request claims or read as missing. A cut goes through them in order,
\* and whoever goes ahead keeps its units.
\*
\*   hold     wants the thing. If it is short it asks again at the next cut.
\*   waiter   wants the thing. If it is short it reserves what it needs, unless it can never fit.
\*   commit   wants the thing. A refusal is final and closes the contest.
\*   call     takes its units only if it finds a worker.
\*   racer    a call that wants the thing. It has it for this cut, and keeps it if it finds a worker.
\*   booker   a racer that a rule can refuse. A refusal is final and closes the contest.
\*   sale     a decision that is final once it is refused
\*
\* A final refusal cannot be taken back, so it must rest on units that somebody
\* has, or on the place of a request that is still in line. Units in use when
\* the first cut opens are gone at the second.
EXTENDS Integers, FiniteSets
CONSTANT Off
Reqs == 1..3
Limit == 3
Wants == {"hold", "waiter", "commit", "racer", "booker"}
Final == {"commit", "booker"}
Calls == {"call", "racer", "booker"}
VARIABLES kind, take, turn, state, busy, units, maybe, reserved, winner, closed, fair
vars == <<kind, take, turn, state, busy, units, maybe, reserved, winner, closed, fair>>

RECURSIVE Sum(_,_)
Sum(f, S) == IF S = {} THEN 0 ELSE LET i == CHOOSE x \in S : TRUE IN f[i] + Sum(f, S \ {i})
Rivals == {r \in Reqs : kind[r] \in Wants}
Waiting == {r \in Reqs : state[r] = "waits"}

Init ==
    /\ kind \in [Reqs -> Wants \cup {"call", "sale"}] /\ take \in [Reqs -> {0, 2, 3}]
    /\ busy \in {0, 2} /\ turn = 1 /\ state = [r \in Reqs |-> "new"]
    /\ units = 0 /\ maybe = 0 /\ reserved = [r \in Reqs |-> 0]
    /\ winner = 0 /\ closed = FALSE /\ fair = TRUE

Settled(r) == state[r] \in {"granted", "refused"} \/ (r \in Rivals /\ state[r] = "late")

Decide(r) ==
    /\ turn = r /\ turn' = r + 1 /\ UNCHANGED <<kind, take, busy, closed>>
    /\ IF Settled(r) THEN UNCHANGED <<state, units, maybe, reserved, winner, fair>>
       ELSE LET late == r \in Rivals /\ winner # 0 /\ "prize" \notin Off
                seen == busy + units + Sum(reserved, Reqs) + take[r]
                fits == seen + maybe <= Limit
                sure == seen + (IF "maybe" \in Off THEN maybe ELSE 0) > Limit
                next == IF late THEN "late"
                        ELSE IF fits THEN IF kind[r] \in Calls THEN "cleared" ELSE "granted"
                        ELSE IF kind[r] = "waiter" /\ units + take[r] <= Limit THEN "waits"
                        ELSE IF kind[r] \in Final \cup {"sale"} /\ sure THEN "refused"
                        ELSE "again"
                \* A win leaves nothing for those who wait. So does a refusal that ends the contest.
                wins == r \in Rivals /\ (next = "granted" \/ (next = "cleared" /\ "racer" \notin Off))
                over == wins \/ (next = "refused" /\ kind[r] \in Final)
                out == IF over THEN {j \in Waiting : j < r} ELSE {}
                \* A place counts only while its owner is in line.
                real == busy + units + Sum(take, Waiting) + take[r]
            IN /\ state' = [j \in Reqs |-> IF j = r THEN next ELSE IF j \in out THEN "late" ELSE state[j]]
               /\ units' = units + (IF next = "granted" THEN take[r] ELSE 0)
               /\ maybe' = maybe + (IF next = "cleared" THEN take[r] ELSE 0)
               /\ reserved' = [j \in Reqs |->
                    IF j = r /\ (next = "waits" \/ (late /\ "trace" \in Off)) THEN take[r]
                    ELSE IF j \in out /\ "place" \notin Off THEN 0 ELSE reserved[j]]
               /\ winner' = IF wins THEN r
                            ELSE IF next = "refused" /\ r \in Rivals /\ "refusal" \in Off THEN r ELSE winner
               /\ fair' = (fair /\ (next = "refused" => real > Limit))

\* Some workers take calls that were cleared. The others took nothing.
Close ==
    /\ turn = 4 /\ turn' = 1 /\ busy' = 0 /\ maybe' = 0 /\ reserved' = [r \in Reqs |-> 0]
    /\ LET cleared == {r \in Reqs : state[r] = "cleared"}
       IN \E run \in SUBSET cleared :
            /\ (run = {} => cleared = {})
            /\ winner' = IF winner \in cleared \ run THEN 0
                        ELSE IF run \cap Rivals # {} THEN CHOOSE r \in run \cap Rivals : TRUE ELSE winner
            /\ closed' = (closed \/ (winner' = 0 /\ \E r \in Reqs : kind[r] \in Final /\ state[r] = "refused"))
            /\ units' = units + Sum(take, run)
            /\ state' = [r \in Reqs |->
                IF r \in run THEN "granted"
                ELSE IF Settled(r) THEN state[r]
                ELSE IF r \in Rivals /\ (winner' # 0 \/ closed') THEN "late" ELSE "new"]
    /\ UNCHANGED <<kind, take, fair>>
Next == Close \/ \E r \in Reqs : Decide(r)
Spec == Init /\ [][Next]_vars /\ WF_vars(Next)

OneWinner == Cardinality({r \in Rivals : state[r] = "granted"}) <= 1
Bounded == busy + units <= Limit
Fair == fair
\* An owner that asks for too much does not keep the thing from the others.
Drains == <>(closed \/ (\E r \in Rivals : state[r] = "granted") \/ (\A r \in Rivals : units + take[r] > Limit))
===========================================================================
