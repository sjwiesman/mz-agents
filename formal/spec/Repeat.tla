------------------------------ MODULE Repeat ------------------------------
\* The engine sends an idempotent operation again until it has an answer. An
\* earlier request can still be under way when a repeat arrives or a person
\* settles the operation.
\*
\*   running -> done | failed
\*      |-> doubt -> running | done | failed
\*
\* out counts requests under way. made counts what the service really did, and
\* said is the answer that it keeps for the operation.
EXTENDS Naturals
CONSTANT Off
Patience == 3
VARIABLES state, out, made, said, sends
vars == <<state, out, made, said, sends>>

Init == state = "running" /\ out = 1 /\ made = 0 /\ said = "none" /\ sends = 1

\* The service decides once. Every later request gets the same answer.
Arrive ==
    /\ out > 0 /\ out' = out - 1
    /\ \E answer \in (IF said = "none" THEN {"yes", "no"}
                      ELSE IF said = "no" /\ "forget" \in Off THEN {"yes", "no"}
                      ELSE {said}) :
        /\ said' = answer
        /\ made' = (IF answer = "yes" /\ (said # "yes" \/ "twice" \in Off) THEN made + 1 ELSE made)
    /\ UNCHANGED <<state, sends>>

\* Any answer of the service settles the operation, even if older requests are under way.
Reply ==
    /\ state = "running" /\ said # "none"
    /\ state' = (IF said = "yes" THEN "done" ELSE "failed")
    /\ UNCHANGED <<out, made, said, sends>>

\* The service recovers in the end, so not every reply is lost.
Timeout ==
    /\ state = "running" /\ sends < Patience /\ state' = "doubt"
    /\ UNCHANGED <<out, made, said, sends>>
Again ==
    /\ state = "doubt" /\ state' = "running" /\ out' = out + 1 /\ sends' = sends + 1
    /\ UNCHANGED <<made, said>>

\* A person looks at the service. They wait until no lost request can arrive, but
\* they cannot see a repeat that has just left.
Yes ==
    /\ state \in {"doubt", "running"} /\ made > 0 /\ state' = "done"
    /\ UNCHANGED <<out, made, said, sends>>
No ==
    /\ made = 0
    /\ \/ state = "doubt" /\ out = 0
       \/ state = "running" /\ out <= 1 /\ "busy" \in Off
    /\ state' = "failed"
    /\ UNCHANGED <<out, made, said, sends>>

Next == Arrive \/ Reply \/ Timeout \/ Again \/ Yes \/ No
Spec == Init /\ [][Next]_vars /\ WF_vars(Arrive) /\ WF_vars(Reply) /\ WF_vars(Again)

Once == made <= 1
\* A workflow that hears of a refusal can rely on it.
Refused == state = "failed" => made = 0
Confirmed == state = "done" => made > 0
Drains == <>(state \in {"done", "failed"})
\* This is false. A repeat can leave while the first request is still under way.
Alone == out <= 1
===========================================================================
