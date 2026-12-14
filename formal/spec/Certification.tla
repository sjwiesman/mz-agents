--------------------------- MODULE Certification ---------------------------
EXTENDS Naturals, FiniteSets
CONSTANT Off
W == {1, 2}
VARIABLES state, saved, writes, sent
vars == <<state, saved, writes, sent>>
Active == {w \in W : state[w] \in {"pending", "valid", "durable", "stalled"}}
Init ==
    /\ state = [w \in W |-> "read"]
    /\ saved = [w \in W |-> 0]
    /\ writes = {}
    /\ sent = {}
Announce(w) ==
    /\ state[w] = "read"
    /\ state' = [state EXCEPT ![w] = "pending"]
    /\ UNCHANGED <<saved, writes, sent>>
Validate(w) ==
    /\ state[w] = "pending"
    /\ Active = {w} \/ "overlap" \in Off
    /\ Cardinality(writes) = saved[w] \/ "stale" \in Off
    /\ state' = [state EXCEPT ![w] = "valid"]
    /\ UNCHANGED <<saved, writes, sent>>
Persist(w) ==
    /\ state[w] = "valid"
    /\ state' = [state EXCEPT ![w] = "durable"]
    /\ writes' = writes \cup {w}
    /\ UNCHANGED <<saved, sent>>
Finish(w) ==
    /\ state[w] = "durable" \/ ("early" \in Off /\ state[w] = "valid")
    /\ sent' = sent \cup {w}
    /\ state' = [state EXCEPT ![w] = "closed"]
    /\ UNCHANGED <<saved, writes>>
Abort(w) ==
    /\ state[w] \in {"pending", "valid", "durable"}
    /\ state' = [state EXCEPT ![w] = "closed"]
    /\ UNCHANGED <<saved, writes, sent>>
Pause(w) ==
    /\ state[w] = "valid"
    /\ state' = [state EXCEPT ![w] = "stalled"]
    /\ UNCHANGED <<saved, writes, sent>>
Resume(w) ==
    /\ state[w] = "stalled"
    /\ state' = [state EXCEPT ![w] = "valid"]
    /\ UNCHANGED <<saved, writes, sent>>
Next == \E w \in W : Announce(w) \/ Validate(w) \/ Persist(w) \/ Finish(w) \/ Abort(w) \/ Pause(w) \/ Resume(w)
Spec == Init /\ [][Next]_vars
OneSuccessor == Cardinality(writes) <= 1
Finality == sent \subseteq writes
=============================================================================
