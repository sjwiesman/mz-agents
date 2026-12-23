------------------------------- MODULE Line -------------------------------
\* Three requests share two pools of two units. They are numbered by their
\* place in line. A request takes its whole bundle at once. Until it fits it
\* waits, and it reserves the bundle against everyone behind it.
\*
\* The same work runs in four worlds. One has every request, two stop after
\* the first or second, and one leaves out requests that could never fit.
EXTENDS Naturals
CONSTANT Off
Reqs == 1..3
Pools == 1..2
Limit == 2
End == 12
Forever == 99
Worlds == [all |-> Reqs, one |-> {1}, two |-> {1,2}, possible |-> Reqs]
Needs == {<<1,0>>, <<2,1>>, <<1,2>>, <<0,2>>, <<3,0>>}
VARIABLES need, lasts, arrival, now, granted
vars == <<need, lasts, arrival, now, granted>>

Possible(i) == \A p \in Pools : need[i][p] <= Limit
In(w,i) == i \in Worlds[w] /\ (w = "possible" => Possible(i))
Sum(f) == f[1] + f[2] + f[3]

\* Zero means not granted. Use ends after a fixed number of cuts or never.
Used(g,t,p,ends) == Sum([j \in Reqs |->
    IF g[j] = 0 \/ (ends /\ lasts[j] # Forever) \/ (t - g[j] >= lasts[j] /\ "lost" \notin Off)
    THEN 0 ELSE need[j][p]])
\* Would it fit once everything temporary is over?
Able(g,t,i) == \A p \in Pools : need[i][p] = 0 \/ Used(g,t,p,TRUE) + need[i][p] <= Limit
Waits(w,g,t,i) == In(w,i) /\ arrival[i] <= t /\ g[i] = 0
Behind(w,g,t,i,p) == Sum([j \in Reqs |->
    IF "ahead" \in Off /\ j > i /\ Waits(w,g,t,j) /\ Able(g,t,j) THEN need[j][p] ELSE 0])

RECURSIVE Cut(_,_,_,_,_,_)
Cut(w,g,t,i,moved,out) ==
    IF i > 3 THEN out
    ELSE IF ~Waits(w,g,t,i) THEN Cut(w,g,t,i+1,moved,out)
    ELSE LET room(p) == Used(g,t,p,FALSE) + moved[p] + Behind(w,g,t,i,p) + need[i][p] <= Limit
             fits == \A p \in Pools : need[i][p] = 0 \/ room(p)
             holds == "reserve" \notin Off /\ (Able(g,t,i) \/ "able" \in Off)
             moves(p) == fits \/ (holds /\ ("bundle" \notin Off \/ ~room(p)))
         IN Cut(w,g,t,i+1,
                [p \in Pools |-> moved[p] + (IF moves(p) THEN need[i][p] ELSE 0)],
                [out EXCEPT ![i] = IF fits THEN t ELSE 0])

Init ==
    /\ need \in [Reqs -> Needs] /\ lasts \in [Reqs -> {1,3,Forever}]
    /\ arrival \in {a \in [Reqs -> 1..3] : a[1] <= a[2] /\ a[2] <= a[3]}
    /\ now = 0 /\ granted = [w \in DOMAIN Worlds |-> [i \in Reqs |-> 0]]
Next ==
    /\ now < End /\ now' = now + 1
    /\ granted' = [w \in DOMAIN Worlds |-> Cut(w, granted[w], now', 1, [p \in Pools |-> 0], granted[w])]
    /\ UNCHANGED <<need, lasts, arrival>>
Spec == Init /\ [][Next]_vars

Bounded == \A w \in DOMAIN Worlds, p \in Pools : Used(granted[w],now,p,FALSE) <= Limit
\* Dropping everyone behind a request leaves its grant alone.
NoDelay == /\ granted.all[1] = granted.one[1]
           /\ \A i \in {1,2} : granted.all[i] = granted.two[i]
\* A request that is too large for the pool delays nobody.
Harmless == \A i \in Reqs : Possible(i) => granted.all[i] = granted.possible[i]
\* If all use ends then everything that can fit is granted.
Served == now = End /\ (\A i \in Reqs : lasts[i] # Forever) =>
    \A i \in Reqs : Possible(i) => granted.all[i] # 0
\* These two are false. They show that requests do wait and do pass.
NobodyWaits == \A i \in Reqs : granted.all[i] = 0 \/ granted.all[i] = arrival[i]
NobodyPasses == ~(granted.all[3] # 0 /\ granted.all[2] = 0 /\ Possible(2) /\ now >= arrival[2])
===========================================================================
