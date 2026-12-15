----------------------------- MODULE History -----------------------------
\* The oracle retains every successful write. The resolver can compact
\* any complete prefix behind the current tail. Pins may precede the cut.
EXTENDS Naturals
CONSTANT Off
VARIABLES full, kept, epoch, cut
vars == <<full, kept, epoch, cut>>
Keys == {"a","b"}
Init == /\ full = {} /\ kept = {} /\ epoch = 0 /\ cut = 0

Valid(log, keys, pin) == \A e \in log : e[1] \in keys => e[2] <= pin
Writes(keys) == {<<k,epoch+1>> : k \in keys}

Append(reads, writes, pin) ==
    /\ epoch < 4
    /\ LET keys == reads \cup writes
           ok == Valid(kept, keys, pin)
           partial == {k \in writes : Valid(kept, {k}, pin)}
       IN /\ full' = IF Valid(full, keys, pin) THEN full \cup Writes(writes) ELSE full
          /\ kept' = IF ok THEN kept \cup Writes(writes)
                     ELSE IF "split" \in Off THEN kept \cup Writes(partial) ELSE kept
    /\ epoch' = epoch+1 /\ UNCHANGED cut

Compact(c) ==
    /\ c > cut /\ c <= epoch
    /\ LET older == {e \in kept : e[2] <= c}
           heads == {e \in older : Valid(older, {e[1]}, e[2])}
           base == IF "drop" \in Off THEN {}
                   ELSE IF "stamp" \in Off THEN {<<e[1],c>> : e \in heads}
                   ELSE heads
           tail == IF "tail" \in Off THEN {} ELSE kept \ older
       IN kept' = base \cup tail
    /\ cut' = c /\ UNCHANGED <<full, epoch>>

Next == (\E r,w \in SUBSET Keys, pin \in 0..epoch : w # {} /\ Append(r,w,pin))
        \/ (\E c \in 1..epoch : Compact(c))
Spec == Init /\ [][Next]_vars
SameVerdicts == \A k \in Keys, pin \in 0..epoch :
                    Valid(full,{k},pin) = Valid(kept,{k},pin)
OneHead == \A a,b \in kept :
    (a[2] <= cut /\ b[2] <= cut /\ a[1] = b[1]) => a = b
=============================================================================
