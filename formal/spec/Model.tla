------------------------------- MODULE Model --------------------------------
\* Four native tickets. The first two share a timestamp. Each close exposes
\* one complete timestamp, and any closed prefix can become the checkpoint.
EXTENDS Naturals, FiniteSets
CONSTANT Off
VARIABLES tx, last, cut, base, removed
vars == <<tx, last, cut, base, removed>>
Keys == {"x", "y"}
Lanes == {"a", "b"}
Epoch(i) == IF i = 1 THEN 1 ELSE i - 1
Request(r,w,q,p) == [reads |-> r, writes |-> w, lanes |-> q, pin |-> p]
Choices(i) == {
    Request({}, {"x"}, {}, 0),
    Request({}, Keys, Lanes, 0),
    Request({"x"}, {"y"}, {"b"}, Epoch(i) - 1),
    Request({}, {"y"}, {"a"}, 0),
    Request({}, {"x"}, Lanes, Epoch(i) - 1),
    Request({}, {"y"}, {}, Epoch(i))}
Empty == [head |-> [k \in Keys |-> 0], spent |-> [k \in Lanes |-> 0], wins |-> {}]

\* The serial oracle tests versions and capacity before applying the whole
\* transaction. Every charge is one unit against a ceiling of one per lane.
RECURSIVE Serial(_)
Serial(n) ==
    IF n = 0 THEN Empty ELSE
    LET prev == Serial(n-1)
        t == tx[n]
        ok == /\ t.pin < Epoch(n)
              /\ \A k \in t.reads \cup t.writes : prev.head[k] <= t.pin
              /\ \A k \in t.lanes : prev.spent[k] + 1 <= 1
    IN IF ~ok THEN prev ELSE
        [head |-> [k \in Keys |-> IF k \in t.writes THEN Epoch(n) ELSE prev.head[k]],
         spent |-> [k \in Lanes |-> prev.spent[k] + (IF k \in t.lanes THEN 1 ELSE 0)],
         wins |-> prev.wins \cup {n}]

\* The recursive view tests all tail tickets simultaneously. Each round
\* settles at least the next ticket because every edge goes backwards.
Tail == (cut+1)..last \ removed
Earlier(i) == {j \in Tail : j < i /\ ("ties" \notin Off \/ Epoch(j) < Epoch(i))}
Eligible(i, candidates) ==
    LET t == tx[i]
        touched == IF "read" \in Off THEN t.writes ELSE t.writes \cup t.reads
        prior == Earlier(i) \cap candidates
        proposed == {j \in Earlier(i) : tx[j].pin < Epoch(j)}
        writers == IF "loser" \in Off THEN proposed ELSE prior
        charged == IF "charge" \in Off THEN proposed ELSE prior
    IN /\ t.pin < Epoch(i) \/ "pin" \in Off
       /\ \A k \in touched :
              /\ base.head[k] <= t.pin
              /\ \A j \in writers : k \in tx[j].writes => Epoch(j) <= t.pin
       /\ \A k \in t.lanes :
              base.spent[k] + Cardinality({j \in charged : k \in tx[j].lanes}) + 1 <= 1
              \/ "quota" \in Off
Round(candidates) == {i \in Tail : Eligible(i, candidates)}
RECURSIVE Iterate(_)
Iterate(n) == IF n = 0 THEN {} ELSE Round(Iterate(n-1))
Survivors == Iterate(Cardinality(Tail))
Winners == base.wins \cup Survivors

Init ==
    /\ tx \in {<<a,b,c,d>> : a \in Choices(1), b \in Choices(2),
                              c \in Choices(3), d \in Choices(4)}
    /\ last = 0 /\ cut = 0 /\ base = Empty /\ removed = {}
Close ==
    /\ last < 4
    /\ last' = IF last = 0 THEN 2 ELSE last+1
    /\ UNCHANGED <<tx, cut, base, removed>>
\* The image contains the original write epochs and monotone lane totals.
\* Keep the winner IDs as auxiliary state for checking earlier decisions.
Latest(k) ==
    LET writes == {i \in Survivors : k \in tx[i].writes}
    IN IF writes = {} THEN base.head[k]
       ELSE Epoch(CHOOSE i \in writes : \A j \in writes : j <= i)
Image ==
    [head |-> [k \in Keys |-> Latest(k)],
     spent |-> [k \in Lanes |-> base.spent[k] + Cardinality({i \in Survivors : k \in tx[i].lanes})],
     wins |-> Winners]
Checkpoint ==
    /\ cut < last
    /\ cut' = last
    /\ base' = IF "forget" \in Off THEN [Empty EXCEPT !.wins = Winners] ELSE Image
    /\ UNCHANGED <<tx, last, removed>>
\* An indexed retirement group contains every access of a ticket. A
\* single consumer can retire it once, after it loses or enters the image.
Retire ==
    /\ \E i \in (1..last) \ removed :
        /\ i <= cut \/ i \notin Winners \/ "live" \in Off
        /\ removed' = removed \cup {i}
    /\ UNCHANGED <<tx, last, cut, base>>
Next == Close \/ Checkpoint \/ Retire
Spec == Init /\ [][Next]_vars
Equivalent == Image = Serial(last)
Converged == Round(Survivors) = Survivors
Final == [][Winners' \cap (1..last) = Winners]_vars
=============================================================================
