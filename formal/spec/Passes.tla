------------------------------ MODULE Passes ------------------------------
\* A cut decides in passes. Final decisions go first because a provider call
\* can depend on one made in the same cut. A call that has waited since an
\* earlier cut must still keep its place ahead of a new final decision.
\*
\* Three requests are numbered by arrival, then pass. The staged world runs
\* pass 1 before pass 2. The serial world ignores passes and decides in
\* number order. Both must grant every request at the same cut.
EXTENDS Naturals, FiniteSets
CONSTANT Off
Reqs == 1..3
Pools == 1..2
Limit == 2
End == 9
Forever == 99
Needs == {<<1,0>>, <<2,1>>, <<1,2>>, <<0,2>>}
VARIABLES need, lasts, arrival, pass, open, now, serial, staged, stood
vars == <<need, lasts, arrival, pass, open, now, serial, staged, stood>>
Sum(f) == f[1] + f[2] + f[3]

Used(g,t,p,ends) == Sum([j \in Reqs |->
    IF g[j] = 0 \/ (ends /\ lasts[j] # Forever) \/ t - g[j] >= lasts[j]
    THEN 0 ELSE need[j][p]])
Able(g,t,i) == \A p \in Pools : need[i][p] = 0 \/ Used(g,t,p,TRUE) + need[i][p] <= Limit
Waits(g,t,i) == arrival[i] <= t /\ g[i] = 0
\* A call also needs a free worker. The workers connect at one cut.
Slot(t,i) == pass[i] = 1 \/ t >= open

RECURSIVE Serial(_,_,_,_)
Serial(g,t,i,out) ==
    IF i > 3 THEN out
    ELSE IF ~Waits(g,t,i) THEN Serial(g,t,i+1,out)
    ELSE LET ahead(p) == Sum([j \in Reqs |->
                 IF j < i /\ Waits(g,t,j) /\ (out[j] # 0 \/ Able(g,t,j)) THEN need[j][p] ELSE 0])
             fits == \A p \in Pools : need[i][p] = 0 \/ Used(g,t,p,FALSE) + ahead(p) + need[i][p] <= Limit
         IN Serial(g,t,i+1,[out EXCEPT ![i] = IF fits /\ Slot(t,i) THEN t ELSE 0])

\* Requests left over from the last cut count in every pass. Their chance to
\* fit is tested again when the cut opens. Balances already hold any grant
\* made by an earlier pass, whatever its place.
Order == LET first == {i \in Reqs : pass[i] = 1}
             before(i,j) == pass[i] < pass[j] \/ (pass[i] = pass[j] /\ i < j)
         IN CHOOSE s \in [Reqs -> Reqs] : \A a,b \in Reqs : a < b => before(s[a],s[b])
Before(g,t) == [j \in Reqs |-> IF g[j] = t - 1 THEN 0 ELSE g[j]]
RECURSIVE Staged(_,_,_,_,_)
Staged(g,t,n,done,out) ==
    IF n > 3 THEN out
    ELSE LET i == Order[n] IN
    IF ~Waits(g,t,i) THEN Staged(g,t,n+1,done \cup {i},out)
    ELSE LET later(j) == j \notin done /\ j \in stood /\ pass[j] # pass[i] /\ "carry" \notin Off
             reserves(j) == /\ Waits(g,t,j) /\ out[j] = 0
                            /\ (j < i \/ "place" \in Off)
                            /\ (IF later(j) /\ "stale" \in Off THEN Able(Before(g,t),t-1,j) ELSE Able(g,t,j))
                            /\ (j \in done \/ later(j))
             paid(j) == Waits(g,t,j) /\ out[j] # 0 /\ ("balance" \notin Off \/ pass[j] = pass[i])
             ahead(p) == Sum([j \in Reqs |-> IF paid(j) \/ reserves(j) THEN need[j][p] ELSE 0])
             fits == \A p \in Pools : need[i][p] = 0 \/ Used(g,t,p,FALSE) + ahead(p) + need[i][p] <= Limit
         IN Staged(g,t,n+1,done \cup {i},[out EXCEPT ![i] = IF fits /\ Slot(t,i) THEN t ELSE 0])

Init ==
    /\ need \in [Reqs -> Needs] /\ lasts \in [Reqs -> {1,3,Forever}]
    /\ arrival \in {a \in [Reqs -> 1..3] : a[1] <= a[2] /\ a[2] <= a[3]}
    /\ pass \in {s \in [Reqs -> 1..2] : \A i,j \in Reqs : i < j /\ arrival[i] = arrival[j] => s[i] <= s[j]}
    /\ open \in {1,4} /\ now = 0 /\ stood = {}
    /\ serial = [i \in Reqs |-> 0] /\ staged = [i \in Reqs |-> 0]
Next ==
    /\ now < End /\ now' = now + 1
    /\ serial' = Serial(serial, now', 1, serial)
    /\ staged' = Staged(staged, now', 1, {}, staged)
    /\ stood' = {i \in Reqs : arrival[i] <= now' /\ staged'[i] = 0}
    /\ UNCHANGED <<need, lasts, arrival, pass, open>>
Spec == Init /\ [][Next]_vars

Bounded == \A p \in Pools : Used(staged,now,p,FALSE) <= Limit
Same == staged = serial
\* False. A call can wait for a worker even though the pool has room.
NobodyNeedsWorker == \A i \in Reqs : pass[i] = 2 => staged[i] # open \/ arrival[i] = open
===========================================================================
