------------------------------ MODULE Guard --------------------------------
\* Compare whole cuts of guarded owner writes with a serial version check.
\* The serial oracle alone keeps owner heads. Model the source by its last
\* revision, including changes back to an equal value and readiness edits.
EXTENDS Naturals, FiniteSets
CONSTANT Off
Owners == 1..3
Slots == 1..2
VARIABLES epoch, revision, head, owner, pin, age, same
vars == <<epoch, revision, head, owner, pin, age, same>>
Init ==
    /\ epoch = 0 /\ revision = 0
    /\ head = [o \in Owners |-> 0]
    /\ owner = [s \in Slots |-> 0] /\ pin = owner
    /\ age = head /\ same = TRUE

\* The serial matcher removes each chosen pair before picking the next. Nothing
\* here depends on which free slot gets a job. Match.tla does.
Before(a,i,j) == a[i] < a[j] \/ (a[i] = a[j] /\ i < j)
RECURSIVE Pair(_,_,_)
Pair(a,q,f) ==
    IF q = {} \/ f = {} THEN {} ELSE
    LET i == CHOOSE x \in q : ~\E y \in q : Before(a,y,x)
        s == CHOOSE x \in f : \A y \in f : x <= y
    IN {<<s,i>>} \cup Pair(a,q \ {i},f \ {s})

Busy == {s \in Slots : owner[s] # 0}
Close(done,reads,edit,demand) ==
    LET now == epoch + 1
        latest == IF edit THEN now ELSE revision
        seen == IF "opening" \in Off THEN revision ELSE latest
        wins == {s \in done : s \notin reads \/ seen <= pin[s]}
        oracle == {s \in done :
            /\ head[owner[s]] <= pin[s]
            /\ s \notin reads \/ latest <= pin[s]}
        held == Busy \ done
        free == Slots \ held
        q == IF "busy" \in Off THEN demand ELSE demand \ {owner[s] : s \in held}
        a == [o \in Owners |-> IF age[o] = 0 THEN now ELSE age[o]]
        pairs == Pair(a,q,free)
        chosen == {p[1] : p \in pairs}
    IN /\ epoch' = now /\ revision' = latest
       /\ same' = (wins = oracle)
       /\ head' = [o \in Owners |-> IF o \in {owner[s] : s \in oracle} THEN now ELSE head[o]]
       /\ owner' = [s \in Slots |-> IF s \in held THEN owner[s] ELSE
            IF s \in chosen THEN CHOOSE i \in q : <<s,i>> \in pairs ELSE 0]
       /\ pin' = [s \in Slots |-> IF s \in held THEN pin[s] ELSE
            IF s \in chosen THEN (IF "reuse" \in Off THEN pin[s] ELSE now) ELSE 0]
       /\ age' = [o \in Owners |-> IF o \in q \ {p[2] : p \in pairs} THEN a[o] ELSE 0]

\* Dispatch checks the exact assignment before a reply enters done.
\* Any subset can return. Even a withdrawn owner keeps its slot until then.
Next == /\ epoch < 4
        /\ \E done \in SUBSET Busy, edit \in BOOLEAN, demand \in SUBSET Owners :
              \E reads \in SUBSET done : Close(done,reads,edit,demand)
Spec == Init /\ [][Next]_vars
Equivalent == same
Exclusive == Cardinality({owner[s] : s \in Busy}) = Cardinality(Busy)
Bounded == \A s \in Busy : head[owner[s]] <= pin[s] /\ pin[s] <= epoch
=============================================================================
