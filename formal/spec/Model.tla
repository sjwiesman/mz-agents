------------------------------- MODULE Model --------------------------------
\* Four native tickets. The first two share a timestamp. Each close exposes
\* one complete timestamp, and any closed prefix can become the checkpoint.
EXTENDS Integers, FiniteSets
CONSTANT Off
VARIABLES tx, last, cut, base, removed
vars == <<tx, last, cut, base, removed>>
FinalKeys == {"u", "v"}
Keys == {"x", "y"} \cup FinalKeys
Lanes == {"a", "b"}
\* The serial oracle spends value. The resolver stores whole units.
\* Lane a has no price field. Lane b has a fractional unit of slack.
Price(k) == IF k = "a" THEN 1 ELSE 2
Limit(k) == IF k = "a" THEN 1 ELSE 3
Epoch(i) == IF i = 1 THEN 1 ELSE i - 1
Request(r,w,q,p,local,amount) ==
    [reads |-> r, writes |-> w, lanes |-> q, pin |-> p, action |-> local, delta |-> amount]
\* A resolution binds a final key and signals the lane version in the
\* same ticket. It never reads that version. Quotes read the version.
Signals(t) == IF t.writes = {"u"} THEN {"x"} ELSE {}
Versions(t) == t.writes \cup Signals(t)
Choices(i) == {
    Request({"x"}, FinalKeys, {}, Epoch(i)-1, FALSE, 0),
    Request({}, {"u"}, {}, Epoch(i)-1, FALSE, 0),
    Request({}, {"x"}, {}, 0, FALSE, 0),
    Request({}, {"x", "y"}, Lanes, 0, FALSE, 1),
    Request({"x"}, {"y"}, {"b"}, Epoch(i) - 1, FALSE, 1),
    Request({}, {"y"}, {"a"}, 0, FALSE, 1),
    Request({}, {"x"}, Lanes, Epoch(i) - 1, TRUE, 1),
    Request({}, {"y"}, {"a"}, Epoch(i) - 1, TRUE, -1),
    \* A fresh quantity and its covered release publish in one ticket.
    Request({}, {"x"}, {"a"}, Epoch(i)-1, FALSE, -1),
    Request({}, {"y"}, {}, Epoch(i), TRUE, 0)}
Empty == [head |-> [k \in Keys |-> 0], spent |-> [k \in Lanes |-> 0], wins |-> {}, paid |-> {}]

\* The serial oracle publishes the resource and a negative receipt for
\* local shortages. Only an accepted request changes the signed totals.
RECURSIVE Serial(_)
Serial(n) ==
    IF n = 0 THEN Empty ELSE
    LET prev == Serial(n-1)
        t == tx[n]
        fresh == /\ t.pin < Epoch(n)
                 /\ \A k \in t.writes \cap FinalKeys : prev.head[k] = 0
                 /\ \A k \in t.reads \cup t.writes : prev.head[k] <= t.pin
        fits == t.delta <= 0 \/ (\A k \in t.lanes : (prev.spent[k] + t.delta) * Price(k) <= Limit(k))
    IN IF ~fresh \/ (~fits /\ ~t.action) THEN prev ELSE
        [head |-> [k \in Keys |-> IF k \in Versions(t) THEN Epoch(n) ELSE prev.head[k]],
         spent |-> [k \in Lanes |-> prev.spent[k] + (IF fits /\ k \in t.lanes THEN t.delta ELSE 0)],
         wins |-> prev.wins \cup {n},
         paid |-> IF fits THEN prev.paid \cup {n} ELSE prev.paid]

\* Each recursive round uses only the previous round's guesses for
\* earlier tickets. Refusals are ordinary writers with no lane changes.
Tail == (cut+1)..last \ removed
Earlier(i) == {j \in Tail : j < i /\ ("ties" \notin Off \/ Epoch(j) < Epoch(i))}
Net(charged,k) ==
    Cardinality({j \in charged : k \in tx[j].lanes /\ tx[j].delta = 1}) -
    Cardinality({j \in charged : k \in tx[j].lanes /\ tx[j].delta = -1})
Bound(candidates) == {p[1] : p \in {r \in candidates : r[2] # "skip"}}
Paid(candidates) == {p[1] : p \in {r \in candidates : r[2] = "accept"}}
Decision(i,candidates) ==
    LET t == tx[i]
        bound(k) == IF k \in t.writes \cap FinalKeys /\ "rebind" \notin Off THEN 0 ELSE t.pin
        touched == IF "signal" \in Off THEN Versions(t) \cup t.reads
                   ELSE IF "read" \in Off THEN t.writes ELSE t.writes \cup t.reads
        proposed == {j \in Earlier(i) : tx[j].pin < Epoch(j)}
        writers == IF "loser" \in Off THEN proposed ELSE Earlier(i) \cap Bound(candidates)
        charged == IF "charge" \in Off THEN proposed ELSE Earlier(i) \cap Paid(candidates)
        fresh == /\ t.pin < Epoch(i) \/ "pin" \in Off
                 /\ \A k \in touched :
                      /\ base.head[k] <= bound(k)
                      /\ \A j \in writers : k \in Versions(tx[j]) => Epoch(j) <= bound(k)
        fits == t.delta <= 0 \/ "quota" \in Off \/
                (\A k \in t.lanes : base.spent[k] + Net(charged,k) + t.delta <= Limit(k) \div Price(k))
    IN IF ~fresh THEN "skip" ELSE IF fits THEN "accept"
       ELSE IF t.action /\ "denial" \notin Off THEN "deny" ELSE "skip"
Round(candidates) == {<<i, Decision(i,candidates)>> : i \in Tail}
RECURSIVE Iterate(_)
\* Bind each previous round once before inspecting it for every ticket.
Iterate(n) == IF n = 0 THEN {} ELSE UNION {Round(c) : c \in {Iterate(n-1)}}
Survivors == Iterate(Cardinality(Tail))
Winners == base.wins \cup Bound(Survivors)
Applied == base.paid \cup Paid(Survivors)

Init ==
    /\ tx \in {<<a,b,c,d>> : a \in Choices(1), b \in Choices(2),
                              c \in Choices(3), d \in Choices(4)}
    /\ last = 0 /\ cut = 0 /\ base = Empty /\ removed = {}
Close ==
    /\ last < 4
    /\ last' = IF last = 0 THEN 2 ELSE last+1
    /\ UNCHANGED <<tx, cut, base, removed>>
Latest(k) ==
    LET writes == {i \in Bound(Survivors) : k \in Versions(tx[i])}
    IN IF writes = {} THEN base.head[k]
       ELSE Epoch(CHOOSE i \in writes : \A j \in writes : j <= i)
Image ==
    [head |-> [k \in Keys |-> Latest(k)],
     spent |-> [k \in Lanes |-> base.spent[k] + Net(Paid(Survivors),k)],
     wins |-> Winners, paid |-> Applied]
Checkpoint ==
    /\ cut < last
    /\ cut' = last
    /\ base' = IF "forget" \in Off THEN [Empty EXCEPT !.wins = Winners, !.paid = Applied] ELSE Image
    /\ UNCHANGED <<tx, last, removed>>
Retire ==
    /\ \E i \in (1..last) \ removed :
        /\ i <= cut \/ i \notin Winners \/ "live" \in Off
        /\ removed' = removed \cup {i}
    /\ UNCHANGED <<tx, last, cut, base>>
Next == Close \/ Checkpoint \/ Retire
Spec == Init /\ [][Next]_vars
Equivalent == Image = Serial(last)
Converged == Round(Survivors) = Survivors
Final == [][Winners' \cap (1..last) = Winners /\ Applied' \cap (1..last) = Applied]_vars
=============================================================================
