--------------------------- MODULE Claims ---------------------------
\* Two dispatches share a rolling meter, an attempt allowance and a
\* concurrent slot. A final decision competes for the SAME meter.
EXTENDS Naturals, FiniteSets, TLC
CONSTANT Off
Jobs == {1,2}
VARIABLES live, charged, attempts, booked, done, now
vars == <<live, charged, attempts, booked, done, now>>
InWindow(xs) == {i \in Jobs : xs[i] > now}
Used == 2 * Cardinality(live) + Cardinality(InWindow(charged)) + (IF booked > now THEN 1 ELSE 0)
Init == /\ live = {} /\ done = {} /\ now = 0 /\ booked = 0
        /\ charged = [i \in Jobs |-> 0] /\ attempts = charged
Book == /\ booked = 0 /\ (Used + 1 <= 2 \/ "split" \in Off)
        /\ booked' = now+1 /\ UNCHANGED <<live, charged, attempts, done, now>>
Start(i) ==
    /\ i \notin live \cup done
    /\ Used + 2 <= 2
    /\ Cardinality(InWindow(attempts)) + Cardinality(live) < 1 \/ "partial" \in Off
    /\ live' = live \cup {i}
    /\ UNCHANGED <<charged, attempts, booked, done, now>>
Finish(i, sent) ==
    /\ i \in live
    /\ live' = live \ {i}
    /\ done' = done \cup {i}
    /\ charged' = [charged EXCEPT ![i] = IF sent \/ "skip" \in Off THEN now+1 ELSE 0]
    /\ attempts' = [attempts EXCEPT ![i] = IF sent THEN now+2 ELSE 0]
    /\ UNCHANGED <<now, booked>>
Advance ==
    /\ now < 3 /\ now' = now+1
    /\ UNCHANGED <<live, charged, attempts, booked, done>>
Next == Advance \/ Book \/ (\E i \in Jobs : Start(i) \/ Finish(i,TRUE) \/ Finish(i,FALSE))
Spec == Init /\ [][Next]_vars
Shared == Used <= 2
AllFit == Cardinality(live) + Cardinality(InWindow(attempts)) <= 1
NoPhantom == InWindow(charged) \subseteq InWindow(attempts)
====================================================================
