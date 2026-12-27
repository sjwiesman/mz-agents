------------------------------- MODULE Lease -------------------------------
\* One job outlives the workers that run it. A worker can crash, or lose its
\* connection and keep running. The engine hears about either one later.
\*
\*   evaluate   ready -> running -> done | parked
\*   act        ready -> asked -> sent -> done
\*                                  |-> doubt -> done | ready
\*
\* An evaluation publishes nothing before its finish, so it runs again. After
\* Patience losses it is parked. A call asks for authority first. A worker lost
\* before the request was written has done nothing, and the call is offered
\* again. After that nobody knows, so the outcome is in doubt until somebody
\* finds out.
\*
\* link is the connection as it is and slots is what the engine believes. A
\* session that ends never comes back. Its number is not used again.
\*
\* A worker can also ask to leave. bye is "sent" while the engine has not read
\* that. Then it is "heard" and the session gets no other job, but the job that
\* it holds goes on as before. The engine ends the connection once it holds none.
EXTENDS Naturals, FiniteSets
CONSTANT Off
Sessions == 1..4
Last == 4
Patience == 2
VARIABLES kind, link, slots, state, on, losses, request, flying, made, stray, deadgrant, bye
vars == <<kind, link, slots, state, on, losses, request, flying, made, stray, deadgrant, bye>>

Init ==
    /\ kind \in {"evaluate", "act"} /\ link = [s \in Sessions |-> "new"] /\ slots = {}
    /\ state = "ready" /\ on = 0 /\ losses = 0 /\ request = "none" /\ flying = 0 /\ made = 0
    /\ stray = FALSE /\ deadgrant = FALSE /\ bye = [s \in Sessions |-> "no"]

Holds(s) == on = s /\ state \in {"running", "asked", "sent"}

\* Sessions connect in order. Two can be open at once.
Connect(s) ==
    /\ link[s] = "new" /\ \A r \in Sessions : r < s => link[r] # "new"
    /\ Cardinality({r \in Sessions : link[r] = "open"}) < 2
    /\ link' = [link EXCEPT ![s] = "open"] /\ slots' = slots \cup {s}
    /\ UNCHANGED <<kind, state, on, losses, request, flying, made, stray, deadgrant, bye>>

\* dead has no process any more. cut has lost its connection and still runs.
\* The last session survives, so work can finish once the losses stop.
Lose(s) ==
    /\ link[s] = "open" /\ s # Last
    /\ \E end \in {"dead", "cut"} : link' = [link EXCEPT ![s] = end]
    /\ UNCHANGED <<kind, slots, state, on, losses, request, flying, made, stray, deadgrant, bye>>

Ask(s) ==
    /\ link[s] = "open" /\ s # Last /\ bye[s] = "no" /\ bye' = [bye EXCEPT ![s] = "sent"]
    /\ UNCHANGED <<kind, link, slots, state, on, losses, request, flying, made, stray, deadgrant>>
\* A job that was assigned before this counts as one that the session holds.
Release(s) ==
    /\ link[s] = "open" /\ bye[s] = "sent" /\ bye' = [bye EXCEPT ![s] = "heard"]
    /\ slots' = (IF "retain" \in Off THEN slots ELSE slots \ {s})
    /\ UNCHANGED <<kind, link, state, on, losses, request, flying, made, stray, deadgrant>>
Part(s) ==
    /\ link[s] = "open" /\ bye[s] = "heard" /\ "linger" \notin Off
    /\ (~Holds(s) \/ "hurry" \in Off) /\ link' = [link EXCEPT ![s] = "left"]
    /\ UNCHANGED <<kind, slots, state, on, losses, request, flying, made, stray, deadgrant, bye>>

\* The engine can pick a session whose connection has already ended.
Assign(s) ==
    /\ state = "ready" /\ s \in slots
    /\ state' = (IF kind = "act" THEN "asked" ELSE "running") /\ on' = s
    /\ UNCHANGED <<kind, link, slots, losses, request, flying, made, stray, deadgrant, bye>>

\* The request is written. It leads to something only if a worker reads it.
Grant ==
    /\ state = "asked" /\ (on \in slots \/ (bye[on] = "heard" /\ link[on] # "gone"))
    /\ state' = "sent" /\ request' = "written"
    /\ deadgrant' = (deadgrant \/ link[on] # "open")
    /\ UNCHANGED <<kind, link, slots, on, losses, flying, made, stray, bye>>
Read ==
    /\ state = "sent" /\ request = "written" /\ link[on] = "open"
    /\ request' = "read" /\ flying' = flying + 1
    /\ UNCHANGED <<kind, link, slots, state, on, losses, made, stray, deadgrant, bye>>

\* The worker can lose its connection first and act afterwards.
Arrive ==
    /\ flying > 0 /\ flying' = flying - 1 /\ made' = made + 1
    /\ UNCHANGED <<kind, link, slots, state, on, losses, request, stray, deadgrant, bye>>
Reply ==
    /\ state = "sent" /\ link[on] = "open" /\ request = "read" /\ flying = 0 /\ state' = "done"
    /\ UNCHANGED <<kind, link, slots, on, losses, request, flying, made, stray, deadgrant, bye>>

\* stray records an answer from a session that no longer holds the job.
Finish(s) ==
    /\ kind = "evaluate" /\ state = "running"
    /\ \/ s = on /\ link[s] = "open"
       \/ link[s] = "gone" /\ "late" \in Off
    /\ state' = "done" /\ stray' = (stray \/ link[s] # "open")
    /\ UNCHANGED <<kind, link, slots, on, losses, request, flying, made, deadgrant, bye>>

\* The engine hears once that a session ended.
Hear(s) ==
    /\ link[s] \in {"dead", "cut"} /\ link' = [link EXCEPT ![s] = "gone"]
    /\ slots' = (IF "retract" \in Off THEN slots ELSE slots \ {s})
    /\ LET mine == on = s
           parks == losses + 1 >= Patience /\ "park" \notin Off
       IN /\ state' = CASE mine /\ "forget" \in Off -> state
                        [] mine /\ state = "running" -> (IF parks THEN "parked" ELSE "ready")
                        [] mine /\ state = "asked" -> (IF "unsent" \in Off THEN "doubt" ELSE "ready")
                        [] mine /\ state = "sent" -> (IF "resend" \in Off THEN "ready" ELSE "doubt")
                        [] OTHER -> state
          /\ losses' = IF mine /\ state = "running" THEN losses + 1 ELSE losses
    /\ UNCHANGED <<kind, on, request, flying, made, stray, deadgrant, bye>>

\* Whoever finds out may say no only once the request can no longer arrive.
Settle ==
    /\ state = "doubt" /\ (made > 0 \/ flying = 0)
    /\ state' = (IF made > 0 THEN "done" ELSE "ready") /\ request' = "none"
    /\ UNCHANGED <<kind, link, slots, on, losses, flying, made, stray, deadgrant, bye>>

Next == Grant \/ Read \/ Arrive \/ Reply \/ Settle
        \/ \E s \in Sessions : Connect(s) \/ Lose(s) \/ Assign(s) \/ Finish(s) \/ Hear(s)
                              \/ Ask(s) \/ Release(s) \/ Part(s)
Spec == /\ Init /\ [][Next]_vars
        /\ WF_vars(Grant) /\ WF_vars(Read) /\ WF_vars(Arrive) /\ WF_vars(Reply) /\ WF_vars(Settle)
        /\ \A s \in Sessions : WF_vars(Connect(s)) /\ WF_vars(Assign(s)) /\ WF_vars(Finish(s)) /\ WF_vars(Hear(s))
                              /\ WF_vars(Release(s)) /\ WF_vars(Part(s))

\* A provider acts at most once for one request.
OneEffect == made + flying <= 1
\* Only the session that holds the job answers for it.
Authority == ~stray
\* An outcome is in doubt only after a request was written.
DoubtKnown == state = "doubt" => request # "none"
Bounded == losses <= Patience
\* Work ends as an answer or as a failure that a person can see. A session that
\* asked to leave gets to go.
Drains ==
    /\ <>(state \in {"done", "parked"})
    /\ \A s \in Sessions : bye[s] = "sent" ~> link[s] # "open"
\* A session that left had answered for everything it got.
CleanLeave == \A s \in Sessions : link[s] = "left" => ~Holds(s)
\* These three are false. A grant can reach a dead session, a provider can act
\* for a worker that the engine has given up on, and a session that is leaving
\* can still get its grant.
NoDeadGrant == ~deadgrant
NoLeavingGrant == ~(state = "sent" /\ bye[on] = "heard")
NoZombie == ~(state = "doubt" /\ flying > 0)
===========================================================================
