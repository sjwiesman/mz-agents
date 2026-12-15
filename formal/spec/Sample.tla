------------------------------ MODULE Sample ----------------------------
EXTENDS Integers, FiniteSets
CONSTANT Off
\* Two independent unit purchases are already charged. A physical debit
\* can precede its reply. Two readers may race on the same sample key.
Orders == 1..2
Readers == 1..2
VARIABLES phase, used, balance, covered, visible, reads, published
vars == <<phase, used, balance, covered, visible, reads, published>>
Idle == [state |-> "idle", pin |-> {}, value |-> 0, version |-> {}]
Final == {i \in Orders : phase[i] \in {"settled","refused"}}
Started == {i \in Orders : phase[i] # "new"}
Busy == Started \ Final
Physical == 2 - Cardinality({i \in Orders : phase[i] \in {"applied","settled"}})

Init ==
    /\ phase = [i \in Orders |-> "new"]
    /\ used = 2 /\ balance = 2 /\ covered = {} /\ visible = TRUE
    /\ reads = [r \in Readers |-> Idle] /\ published = {}

Move(i,p,q) ==
    /\ phase[i] = p /\ phase' = [phase EXCEPT ![i] = q]
    /\ UNCHANGED <<used,balance,covered,visible,reads,published>>

Start(r) ==
    /\ reads[r] = Idle /\ r \notin published /\ Busy = {}
    /\ reads' = [reads EXCEPT ![r] =
        [state |-> "pending", pin |-> Final, value |-> 0, version |-> published]]
    /\ UNCHANGED <<phase,used,balance,covered,visible,published>>

Read(r) ==
    /\ reads[r].state = "pending"
    /\ reads' = [reads EXCEPT ![r].state = "sampled", ![r].value = Physical]
    /\ UNCHANGED <<phase,used,balance,covered,visible,published>>

Publish(r) ==
    /\ reads[r].state = "sampled"
    /\ r \notin published
    /\ reads[r].version = published \/ "duplicate" \in Off
    /\ LET pin == reads[r].pin
           previous == UNION {reads[s].pin : s \in reads[r].version}
       IN /\ used' = used - Cardinality(pin \ previous)
          /\ covered' = pin
          /\ visible' = (Started = pin \/ "overlap" \in Off)
    /\ balance' = reads[r].value
    /\ published' = published \cup {r}
    /\ UNCHANGED <<phase,reads>>

Next == (\E i \in Orders : Move(i,"new","open") \/ Move(i,"open","applied")
                         \/ Move(i,"applied","settled") \/ Move(i,"open","refused"))
        \/ (\E r \in Readers : Start(r) \/ Read(r) \/ Publish(r))
Spec == Init /\ [][Next]_vars
Accounting == used = 2 - Cardinality(covered)
Clean == visible => balance = 2 - Cardinality({i \in covered : phase[i] = "settled"})
=========================================================================
