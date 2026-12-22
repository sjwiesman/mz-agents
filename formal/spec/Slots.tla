------------------------------- MODULE Slots -------------------------------
\* Three provider calls share two pools of three units and one or two workers.
\* They are numbered by their place in line. Each cut clears every call that
\* fits. Free workers then take any of the cleared calls, in any order. Only a
\* call with a worker holds units. The others ask again at the next cut.
EXTENDS Naturals, FiniteSets
CONSTANT Off
Calls == 1..3
Pools == 1..2
Limit == 3
End == 8
Forever == 99
Needs == {<<1,0>>, <<2,1>>, <<0,3>>}
VARIABLES workers, need, lasts, arrival, now, start, cleared, dropped
vars == <<workers, need, lasts, arrival, now, start, cleared, dropped>>

RECURSIVE Sum(_,_)
Sum(f,S) == IF S = {} THEN 0 ELSE LET i == CHOOSE x \in S : TRUE IN f[i] + Sum(f, S \ {i})

\* A call occupies its worker for one cut. Its use lasts longer.
Started(t) == {i \in Calls : start[i] # 0 /\ start[i] < t}
Busy(t) == {i \in Started(t) : t - start[i] < 1}
Used(t,p) == Sum([i \in Calls |-> need[i][p]], {i \in Started(t) : t - start[i] < lasts[i]})
Kept(p) == Sum([i \in Calls |-> need[i][p]], {i \in Started(now + 1) : lasts[i] = Forever})
Asks(t) == {i \in Calls : start[i] = 0 /\ arrival[i] <= t}
Able(i) == \A p \in Pools : need[i][p] = 0 \/ Kept(p) + need[i][p] <= Limit

\* Calls ahead of i that are cleared or can hold a place. A call that lost its
\* place while it waited for a worker no longer counts.
Ahead(t,i) == {j \in Asks(t) : j < i /\ Able(j) /\ ~("place" \in Off /\ j \in cleared)}
Fits(t,i) == \A p \in Pools : need[i][p] = 0 \/
    Used(t,p) + Sum([j \in Calls |-> need[j][p]], Ahead(t,i)) + need[i][p] <= Limit
Clear(t) == {i \in Asks(t) : Fits(t,i)}

Init ==
    /\ workers \in 1..2 /\ need \in [Calls -> Needs] /\ lasts \in [Calls -> {1,3,Forever}]
    /\ arrival \in {a \in [Calls -> 1..3] : \A i \in 1..2 : a[i] <= a[i+1]}
    /\ now = 0 /\ start = [i \in Calls |-> 0] /\ cleared = {} /\ dropped = {}
Next ==
    /\ now < End /\ now' = now + 1
    /\ LET clear == Clear(now')
           free == workers - Cardinality(Busy(now'))
       IN \E run \in SUBSET clear :
            /\ Cardinality(run) = IF Cardinality(clear) < free THEN Cardinality(clear) ELSE free
            /\ start' = [i \in Calls |-> IF i \in run THEN now' ELSE start[i]]
            /\ cleared' = clear \ run
            /\ dropped' = cleared \ clear
    /\ UNCHANGED <<workers, need, lasts, arrival>>
Spec == Init /\ [][Next]_vars

Bounded == \A p \in Pools : Used(now + 1, p) <= Limit
\* A call that was cleared and found no worker stays cleared.
StaysClear == dropped = {}
\* This is false. It shows that a worker can take a later call first.
InOrder == \A i, j \in Calls : i < j /\ start[j] # 0 /\ i \in cleared => FALSE
===========================================================================
