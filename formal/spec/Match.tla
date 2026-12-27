------------------------------- MODULE Match -------------------------------
\* Which free worker takes which job? Try every line and every way in which the
\* slots can be busy, free or gone. Guard.tla follows assignments over time.
EXTENDS Naturals, FiniteSets
CONSTANT Off
Owners == 1..3
Slots == 1..4
Ages == 1..3
\* Slots 1, 2 and 4 belong to one worker process and slot 3 to another.
Home == <<1,1,2,1>>
VARIABLES age, line, free, busy
vars == <<age, line, free, busy>>
Init ==
    /\ age \in [Owners -> Ages] /\ line \in SUBSET Owners
    /\ free \in SUBSET Slots /\ busy \in SUBSET (Slots \ free)
Next == UNCHANGED vars
Spec == Init /\ [][Next]_vars

\* One job at a time. The oldest goes to the process that runs the fewest jobs
\* by then, and to the lowest free slot there. load counts what runs.
Before(i,j) == age[i] < age[j] \/ (age[i] = age[j] /\ i < j)
RECURSIVE Pair(_,_,_)
Pair(q,f,load) ==
    IF q = {} \/ f = {} THEN {} ELSE
    LET i == CHOOSE x \in q : ~\E y \in q : Before(y,x)
        s == CHOOSE x \in f : \A y \in f : \/ load[Home[x]] < load[Home[y]]
                                           \/ load[Home[x]] = load[Home[y]] /\ x <= y
    IN {<<s,i>>} \cup Pair(q \ {i},f \ {s},[load EXCEPT ![Home[s]] = @ + 1])
Serial == Pair(line,free,[p \in 1..2 |-> Cardinality({s \in busy : Home[s] = p})])

\* The program looks at each process once. The place of a free slot is the
\* number of jobs that run in its process before it gets one.
Place(s) ==
    LET load == IF "load" \in Off THEN {} ELSE {r \in busy : Home[r] = Home[s]}
        first == IF "crew" \in Off THEN {} ELSE {r \in free : Home[r] = Home[s] /\ r < s}
    IN Cardinality(load) + Cardinality(first)
Skip(s) == Cardinality({r \in free : \/ Place(r) < Place(s)
                                     \/ Place(r) = Place(s) /\ r < s})

\* The index. A block holds the owners of one age and knows only how many
\* there are. A slot skips as many jobs as there are free slots before it. It
\* passes the blocks that it can skip as a whole, and looks inside one.
Ranked ==
    LET count(b) == Cardinality({j \in line : age[j] = b})
        before(b) == Cardinality({j \in line : age[j] < b})
        inside(i) == Cardinality({j \in line : age[j] = age[i] /\ j < i})
        left(s,b) == IF "skip" \in Off THEN Skip(s) ELSE Skip(s) - before(b)
    IN {p \in free \X line : LET b == age[p[2]] IN
            /\ before(b) <= Skip(p[1]) /\ Skip(p[1]) < before(b) + count(b)
            /\ inside(p[2]) = left(p[1],b)}
Order == Ranked = Serial
=============================================================================
