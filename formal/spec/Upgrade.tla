------------------------------ MODULE Upgrade ------------------------------
\* A new build of the code takes over while work is under way. The build that
\* is active is one more row that every evaluation reads, so activating another
\* build is an edit of that row.
\*
\*   time   active   what happens
\*     1      1      a worker of build 1 starts and reads the row
\*     2      2      build 2 is activated
\*     3      2      the worker finishes. Its answer cites a row that changed
\*
\* A live answer is then stale and runs again. A permanent decision is rejected
\* whole, because the row changed after its pin, and its workflow runs again. A
\* decision that was made before stays. A provider call belongs to its operation
\* and not to a build, so it settles as usual.
EXTENDS Naturals
CONSTANT Off
Builds == 1..2
None == [build |-> 0, cites |-> 0, version |-> 0]
VARIABLES final, active, version, running, answer, behind, call, sent, left, old
vars == <<final, active, version, running, answer, behind, call, sent, left, old>>

\* version counts the edits of the row and left bounds them. A final workflow
\* decides once. behind counts the edits between its pin and its decision.
Init == /\ final \in BOOLEAN /\ active = 1 /\ version = 0 /\ running = None /\ answer = None
        /\ behind = 0 /\ call = "new" /\ sent = 0 /\ left = 2 /\ old = FALSE

\* The second activation is a rollback to the first build.
Activate ==
    /\ left > 0 /\ left' = left - 1 /\ active' = 3 - active /\ version' = version + 1
    /\ call' = IF "restart" \in Off /\ call = "sent" THEN "new" ELSE call
    /\ UNCHANGED <<final, running, answer, behind, sent, old>>

\* A decision stays. A live answer counts while the row has the value it cites.
Live == answer # None /\ (final \/ "evidence" \in Off \/ answer.cites = active)

\* Only a worker of the active build gets the job.
Start(b) ==
    /\ running = None /\ ~Live /\ (b = active \/ "match" \in Off)
    /\ running' = [build |-> b, cites |-> active, version |-> version]
    /\ UNCHANGED <<final, active, version, answer, behind, call, sent, left, old>>

\* A finish always frees its worker, even if its build has been retired.
Finish ==
    /\ running # None
    /\ running' = IF "stuck" \in Off /\ running.build # active THEN running ELSE None
    /\ IF final /\ running.version # version /\ "guard" \notin Off
       THEN UNCHANGED <<answer, behind>>
       ELSE answer' = running /\ behind' = IF final THEN version - running.version ELSE 0
    /\ old' = (old \/ running.build # active)
    /\ UNCHANGED <<final, active, version, call, sent, left>>

Send == /\ Live /\ call = "new" /\ call' = "sent" /\ sent' = sent + 1
        /\ UNCHANGED <<final, active, version, running, answer, behind, left, old>>
Settle == /\ call = "sent" /\ call' = "done"
          /\ UNCHANGED <<final, active, version, running, answer, behind, sent, left, old>>

Next == Activate \/ Finish \/ Send \/ Settle \/ \E b \in Builds : Start(b)
Spec == Init /\ [][Next]_vars /\ WF_vars(Finish) /\ WF_vars(\E b \in Builds : Start(b))
        /\ WF_vars(Send) /\ WF_vars(Settle)

\* A live answer comes from the active build.
OneBuild == Live /\ ~final => answer.build = active
\* A decision is made by the build that was active from its pin on.
Decided == behind = 0
OneEffect == sent <= 1
\* Once the activations stop, there is an answer and its call has settled.
Drains == <>[](Live /\ call = "done")
\* These two are false. A rollback revives an answer of the first build, and a
\* retired build can still finish its work.
NoRollback == ~(~final /\ version = 2 /\ Live /\ answer.version = 0)
NoOldFinish == ~old
===========================================================================
