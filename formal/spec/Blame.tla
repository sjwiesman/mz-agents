------------------------------- MODULE Blame -------------------------------
\* Who is to blame when a process dies with several jobs? There are one or two
\* processes with two workers each. A poisonous job kills every process that runs
\* it. The others are healthy, and new work for them never ends.
EXTENDS Naturals, FiniteSets
CONSTANT Off
Jobs == 1..3
VARIABLES rooms, poison, room, deaths, strikes, cost, state, edits
vars == <<rooms, poison, room, deaths, strikes, cost, state, edits>>
Rooms == 1..rooms

\* room is the process of a running job, and 0 for all others. deaths counts the
\* processes that died with the job since its last answer. strikes counts the
\* same for the current version of its row. cost is what deaths should be, and no
\* decision reads it.
Init ==
    /\ rooms \in 1..2 /\ cost = [j \in Jobs |-> 0]
    /\ poison \in {P \in SUBSET Jobs : Cardinality(P) \in 1..2}
    /\ room = [j \in Jobs |-> 0] /\ deaths = [j \in Jobs |-> 0] /\ strikes = [j \in Jobs |-> 0]
    /\ state = [j \in Jobs |-> "waits"] /\ edits = 1

In(p) == {j \in Jobs : room[j] = p}
Alone(j) == "alone" \notin Off /\ deaths[j] >= 2
Lone(p) == \E j \in In(p) : Alone(j)
Queue == {j \in Jobs : state[j] = "waits"}
\* The emptiest process gets no other job while one waits to run alone. If a
\* job runs alone already, that is enough.
Emptier(p,q) == Cardinality(In(p)) < Cardinality(In(q)) \/ (Cardinality(In(p)) = Cardinality(In(q)) /\ p <= q)
Kept(p) ==
    /\ "kept" \notin Off
    /\ \E j \in Queue : Alone(j)
    /\ ~\E q \in Rooms : Lone(q)
    /\ \A q \in Rooms : Emptier(p,q)

Start(j) == \E p \in Rooms :
    /\ state[j] = "waits" /\ Cardinality(In(p)) < 2
    /\ IF Alone(j) THEN In(p) = {} ELSE ~Kept(p) /\ ("join" \in Off \/ ~Lone(p))
    /\ state' = [state EXCEPT ![j] = "runs"] /\ room' = [room EXCEPT ![j] = p]
    /\ UNCHANGED <<rooms, poison, deaths, strikes, cost, edits>>
Answer(j) ==
    /\ state[j] = "runs" /\ j \notin poison
    /\ state' = [state EXCEPT ![j] = "done"] /\ room' = [room EXCEPT ![j] = 0]
    /\ deaths' = [deaths EXCEPT ![j] = 0] /\ strikes' = [strikes EXCEPT ![j] = 0]
    /\ cost' = [cost EXCEPT ![j] = 0] /\ UNCHANGED <<rooms, poison, edits>>
Again(j) ==
    /\ state[j] = "done" /\ state' = [state EXCEPT ![j] = "waits"]
    /\ UNCHANGED <<rooms, poison, room, deaths, strikes, cost, edits>>
\* The third loss counts. The job had the process to itself by then.
Limit == IF "early" \in Off THEN 1 ELSE 2
Die(p) ==
    /\ In(p) \cap poison # {}
    /\ deaths' = [j \in Jobs |-> IF j \in In(p) /\ deaths[j] < 2 THEN deaths[j] + 1 ELSE deaths[j]]
    /\ cost' = [j \in Jobs |-> IF j \in In(p) /\ cost[j] < 2 THEN cost[j] + 1 ELSE cost[j]]
    /\ strikes' = [j \in Jobs |-> IF j \in In(p) THEN strikes[j] + 1 ELSE strikes[j]]
    /\ state' = [j \in Jobs |-> IF j \notin In(p) THEN state[j]
                                ELSE IF strikes[j] >= Limit THEN "parked" ELSE "waits"]
    /\ room' = [j \in Jobs |-> IF j \in In(p) THEN 0 ELSE room[j]]
    /\ UNCHANGED <<rooms, poison, edits>>
\* A new version of the row runs again. Its past stays with the job.
Edit(j) ==
    /\ edits > 0 /\ edits' = edits - 1 /\ state[j] \in {"waits", "parked"}
    /\ state' = [state EXCEPT ![j] = "waits"] /\ strikes' = [strikes EXCEPT ![j] = 0]
    /\ deaths' = IF "edit" \in Off THEN [deaths EXCEPT ![j] = 0] ELSE deaths
    /\ UNCHANGED <<rooms, poison, room, cost>>
Next == \/ \E j \in Jobs : Start(j) \/ Answer(j) \/ Again(j) \/ Edit(j)
        \/ \E p \in Rooms : Die(p)
\* Every job ends, and a job that can start again and again starts at last.
Spec == Init /\ [][Next]_vars
    /\ \A j \in Jobs : SF_vars(Start(j)) /\ WF_vars(Answer(j)) /\ WF_vars(Again(j))
    /\ \A p \in 1..2 : WF_vars(Die(p))

\* A healthy job is never given up for its neighbors.
Innocent == \A j \in Jobs : state[j] = "parked" => j \in poison
\* A job that has cost two processes has no company, however often its row changes.
Apart == \A j \in Jobs : room[j] # 0 /\ cost[j] >= 2 => In(room[j]) = {j}
\* Every poisonous job is given up in the end, although new work never ends.
Drains == \A j \in Jobs : j \in poison => <>(state[j] = "parked")
=============================================================================
