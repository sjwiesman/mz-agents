------------------------------- MODULE Model --------------------------------
\* Claims.tla specializes this shared fit test to timed and measured settlements.
\* Grant.tla checks protected execution and interval conflicts for the admission experiment.
\* Guard.tla checks the single-owner specialization against this version rule.
\* The full serial rule still applies to overlapping writers and lane charges.
\* Dispatch.tla checks the slot and epoch guard before a settlement enters this prefix.
\* Each close seals one DDIR epoch. Feedback corresponds to taking the
\* checkpoint after every close. A read pin precedes the write epoch even
\* when both epochs share a source clock value.
\* Four tickets. The first two share a timestamp. Each close exposes
\* one complete timestamp, and any closed prefix can become the checkpoint.
EXTENDS Integers, FiniteSets
CONSTANT Off
VARIABLES tx, last, cut, base, removed
vars == <<tx, last, cut, base, removed>>
FinalKeys == {"u", "v"}
Keys == {"x", "y"} \cup FinalKeys
Lanes == {"a", "b"}
\* Live units reprice while pending contributions have a fixed value.
\* Lane a has no price field. Lane b has a fractional unit of slack.
Price(k) == IF k = "a" THEN 1 ELSE 2
Limit(k) == IF k = "a" THEN 1 ELSE 3
Fits(k, units, fixed) == units * Price(k) + fixed <= Limit(k)
Epoch(i) == IF i = 1 THEN 1 ELSE i - 1
Request(r,w,q,p,fallback,amount) ==
    [reads |-> r, writes |-> w, lanes |-> q, pin |-> p,
     alternate |-> fallback, delta |-> amount,
     fixed |-> IF w = {"u"} THEN 1 ELSE 0]
Choices(i) == {
    Request({"x"}, FinalKeys, {}, Epoch(i)-1, {}, 0),
    Request({}, {"u"}, {"a"}, Epoch(i)-1, {"u"}, 0),
    Request({}, {"x"}, {}, 0, {}, 0),
    \* A shortage publishes only x. An unrelated reader of y stays fresh.
    Request({}, {"x", "y"}, Lanes, 0, {"x"}, 1),
    Request({"x"}, {"y"}, {"b"}, Epoch(i) - 1, {}, 1),
    Request({}, {"y"}, {"a"}, 0, {}, 1),
    Request({}, {"x"}, Lanes, Epoch(i) - 1, {"x"}, 1),
    Request({}, {"y"}, {"a"}, Epoch(i) - 1, {"y"}, -1),
    \* A fresh quantity and its covered release publish in one ticket.
    Request({}, {"x"}, {"a"}, Epoch(i)-1, {}, -1),
    Request({}, {"y"}, {}, Epoch(i), {"y"}, 0)}
Empty == [head |-> [k \in Keys |-> 0], spent |-> [k \in Lanes |-> 0], held |-> [k \in Lanes |-> 0], wins |-> {}, paid |-> {}]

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
        fits == t.delta < 0 \/ (\A k \in t.lanes :
            Fits(k, prev.spent[k] + t.delta, prev.held[k] + t.fixed))
    IN IF ~fresh \/ (~fits /\ t.alternate = {}) THEN prev ELSE
        [head |-> [k \in Keys |-> IF k \in (IF fits THEN t.writes ELSE t.alternate) THEN Epoch(n) ELSE prev.head[k]],
         spent |-> [k \in Lanes |-> prev.spent[k] + (IF fits /\ k \in t.lanes THEN t.delta ELSE 0)],
         held |-> [k \in Lanes |-> prev.held[k] + (IF fits /\ k \in t.lanes THEN t.fixed ELSE 0)],
         wins |-> prev.wins \cup {n},
         paid |-> IF fits THEN prev.paid \cup {n} ELSE prev.paid]

\* Each recursive round uses only the previous round's guesses for
\* earlier tickets. Refusals are ordinary writers with no lane changes.
Tail == (cut+1)..last \ removed
Earlier(i) == {j \in Tail : j < i /\ ("ties" \notin Off \/ Epoch(j) < Epoch(i))}
Net(charged,k) ==
    Cardinality({j \in charged : k \in tx[j].lanes /\ tx[j].delta = 1}) -
    Cardinality({j \in charged : k \in tx[j].lanes /\ tx[j].delta = -1})
Fixed(charged,k) == Cardinality({j \in charged : k \in tx[j].lanes /\ tx[j].fixed = 1})
Bound(candidates) == {p[1] : p \in {r \in candidates : r[2] # "skip"}}
Paid(candidates) == {p[1] : p \in {r \in candidates : r[2] = "accept"}}
Published(i,candidates) ==
    IF <<i,"deny">> \in candidates /\ "subset" \notin Off
    THEN tx[i].alternate ELSE tx[i].writes
Decision(i,candidates) ==
    LET t == tx[i]
        bound(k) == IF k \in t.writes \cap FinalKeys /\ "rebind" \notin Off THEN 0 ELSE t.pin
        touched == IF "read" \in Off THEN t.writes ELSE t.writes \cup t.reads
        proposed == {j \in Earlier(i) : tx[j].pin < Epoch(j)}
        writers == IF "loser" \in Off THEN proposed ELSE Earlier(i) \cap Bound(candidates)
        charged == IF "charge" \in Off THEN proposed ELSE Earlier(i) \cap Paid(candidates)
        fresh == /\ t.pin < Epoch(i) \/ "pin" \in Off
                 /\ \A k \in touched :
                      /\ base.head[k] <= bound(k)
                      /\ \A j \in writers : k \in Published(j,candidates) => Epoch(j) <= bound(k)
        fits == t.delta < 0 \/ "quota" \in Off \/
                (\A k \in t.lanes :
                    (base.spent[k] + Net(charged,k) + t.delta) * Price(k) +
                    (IF "held" \in Off THEN 0 ELSE base.held[k] + Fixed(charged,k) + t.fixed) <= Limit(k))
    IN IF ~fresh THEN "skip" ELSE IF fits THEN "accept"
       ELSE IF t.alternate # {} /\ "denial" \notin Off THEN "deny" ELSE "skip"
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
    LET writes == {i \in Bound(Survivors) : k \in Published(i,Survivors)}
    IN IF writes = {} THEN base.head[k]
       ELSE Epoch(CHOOSE i \in writes : \A j \in writes : j <= i)
Image ==
    [head |-> [k \in Keys |-> Latest(k)],
     spent |-> [k \in Lanes |-> base.spent[k] + Net(Paid(Survivors),k)],
     held |-> [k \in Lanes |-> base.held[k] + Fixed(Paid(Survivors),k)],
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
\* Epochs are indivisible. All tickets at an assignment cut see the
\* same prefix even if the source clock advances between their fetches.
ClosedCut == \A i \in 1..last : \A j \in (last+1)..4 : Epoch(i) < Epoch(j)
\* A denial binds its fallback but cannot spend a unit or create a hold.
ChargesRequireBinding == Applied \subseteq Winners
Equivalent == Image = Serial(last)
Converged == Round(Survivors) = Survivors
Final == [][Winners' \cap (1..last) = Winners /\ Applied' \cap (1..last) = Applied]_vars
=============================================================================
