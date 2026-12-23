------------------------------ MODULE Unknown ------------------------------
\* One load may have one booking, and two carriers can take it. A request can
\* time out while it is still under way, so nobody knows whether it happened.
\*
\*   new -> running -> done | failed
\*             |-> doubt -> done | failed
\*   done -> undone once nobody wants it
\*
\* made is what the carrier really did and count is what the ledger believes.
\* cited is the evidence that a workflow last ran with, and saw is what it read.
EXTENDS Integers, FiniteSets
CONSTANT Off
Carriers == 1..2
VARIABLES state, flying, made, undone, count, wanted, cited, saw
vars == <<state, flying, made, undone, count, wanted, cited, saw>>
In(S) == {c \in Carriers : state[c] \in S}

Init ==
    /\ state = [c \in Carriers |-> "new"] /\ flying = [c \in Carriers |-> 0]
    /\ made = [c \in Carriers |-> 0] /\ undone = [c \in Carriers |-> 0] /\ count = 0
    /\ wanted = [c \in Carriers |-> TRUE]
    /\ cited = [c \in Carriers |-> "none"] /\ saw = [c \in Carriers |-> "new"]

\* The rule allows no other booking. A running call counts as if it will succeed.
Send(c) ==
    /\ wanted[c]
    /\ \/ state[c] = "new" /\ count + Cardinality(In({"running"})) = 0
       \/ state[c] = "doubt" /\ "resend" \in Off /\ flying[c] + made[c] < 2
    /\ state' = [state EXCEPT ![c] = "running"] /\ flying' = [flying EXCEPT ![c] = @ + 1]
    /\ count' = count - (IF state[c] = "doubt" THEN 1 ELSE 0)
    /\ UNCHANGED <<made, undone, wanted, cited, saw>>

\* The carrier gets to it at some point, whether or not anybody still listens.
Arrive(c) ==
    /\ flying[c] > 0 /\ flying' = [flying EXCEPT ![c] = @ - 1]
    /\ \E books \in {0, 1} : made' = [made EXCEPT ![c] = @ + books]
    /\ UNCHANGED <<state, undone, count, wanted, cited, saw>>

Outcome(c) == IF made[c] > 0 THEN "done" ELSE "failed"
Reply(c) ==
    /\ state[c] = "running" /\ flying[c] = 0
    /\ state' = [state EXCEPT ![c] = Outcome(c)]
    /\ count' = count + (IF Outcome(c) = "done" THEN 1 ELSE 0)
    /\ UNCHANGED <<flying, made, undone, wanted, cited, saw>>

\* An unknown outcome counts as done.
Timeout(c) ==
    /\ state[c] = "running" /\ state' = [state EXCEPT ![c] = "doubt"]
    /\ count' = count + (IF "count" \in Off THEN 0 ELSE 1)
    /\ UNCHANGED <<flying, made, undone, wanted, cited, saw>>

\* Whoever finds out may say no only once the request can no longer arrive.
Settle(c) ==
    /\ state[c] = "doubt" /\ (made[c] > 0 \/ flying[c] = 0 \/ "early" \in Off)
    /\ state' = [state EXCEPT ![c] = Outcome(c)]
    /\ count' = count - (IF Outcome(c) = "failed" /\ "correct" \notin Off THEN 1 ELSE 0)
    /\ UNCHANGED <<flying, made, undone, wanted, cited, saw>>

Withdraw(c) ==
    /\ wanted[c] /\ wanted' = [wanted EXCEPT ![c] = FALSE]
    /\ UNCHANGED <<state, flying, made, undone, count, cited, saw>>
Undo(c) ==
    /\ ~wanted[c] /\ state[c] \in {"done"} \cup (IF "undo" \in Off THEN {"doubt"} ELSE {})
    /\ state' = [state EXCEPT ![c] = "undone"] /\ undone' = [undone EXCEPT ![c] = @ + 1]
    /\ UNCHANGED <<flying, made, count, wanted, cited, saw>>

\* A workflow runs again only if its evidence changed. An operation in doubt is
\* cited differently from the same operation once it is settled.
Evidence(c) == CASE state[c] \in {"done", "failed"} -> "operation"
                 [] state[c] = "doubt" -> IF "cite" \in Off THEN "operation" ELSE "operation:unknown"
                 [] OTHER -> "none"
Rerun(c) ==
    /\ wanted[c] /\ cited[c] # Evidence(c)
    /\ cited' = [cited EXCEPT ![c] = Evidence(c)] /\ saw' = [saw EXCEPT ![c] = state[c]]
    /\ UNCHANGED <<state, flying, made, undone, count, wanted>>

Next == \E c \in Carriers : Send(c) \/ Arrive(c) \/ Reply(c) \/ Timeout(c) \/ Settle(c)
                            \/ Withdraw(c) \/ Undo(c) \/ Rerun(c)
\* An owner may want its booking forever, so nothing forces a withdrawal.
Progress == \E c \in Carriers : Send(c) \/ Arrive(c) \/ Reply(c) \/ Settle(c) \/ Undo(c) \/ Rerun(c)
Spec == Init /\ [][Next]_vars /\ WF_vars(Progress)

OneBooking == made[1] + made[2] <= 1
Accounting == count = Cardinality(In({"doubt", "done", "undone"}))
\* An undo needs the receipt of something that exists.
UndoKnown == \A c \in Carriers : undone[c] <= made[c]
\* Settling an outcome reaches the workflow that stopped for it.
Drains == \A c \in Carriers :
    (state[c] \in {"done", "failed"}) ~> (~wanted[c] \/ saw[c] = state[c])
===========================================================================
