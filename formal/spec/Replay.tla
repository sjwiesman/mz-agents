------------------------------ MODULE Replay --------------------------------
\* Three transitions over two snapshots. Zero denotes an absent row.
\* The middle transition reads a nested child. Equal output states let the
\* suffix rejoin even when the replacement leaf declares a different target.
EXTENDS Naturals, Sequences
CONSTANT Off
VARIABLES before, after
vars == <<before, after>>
Worlds == [1..4 -> 0..2]
Child(w,i) == IF i = 2 THEN w[4] ELSE 0
Leaf(w,i,s) ==
    [input |-> s, row |-> w[i], nested |-> Child(w,i),
     output |-> (s + w[i] + Child(w,i)) % 2, target |-> <<s,w[i],Child(w,i)>>]
Cold(w) ==
    LET first == Leaf(w,1,0)
        middle == Leaf(w,2,first.output)
    IN <<first, middle, Leaf(w,3,middle.output)>>

Pick(old,i,s) ==
    LET leaf == old[i]
        reusable == /\ leaf.input = s \/ "state" \in Off
                    /\ leaf.row = after[i] \/ (leaf.row = 0 /\ "absent" \in Off)
                    /\ leaf.nested = Child(after,i) \/ "child" \in Off
        fresh == Leaf(after,i,s)
    IN IF reusable \/ ("equal" \in Off /\ leaf.output = fresh.output)
       THEN leaf ELSE fresh

RECURSIVE Replay(_)
Replay(i) ==
    IF i = 0 THEN <<>> ELSE
    LET prefix == Replay(i-1)
        state == IF i = 1 THEN 0 ELSE prefix[i-1].output
    IN Append(prefix, Pick(Cold(before),i,state))

Init == before \in Worlds /\ after \in Worlds
Spec == Init /\ [][UNCHANGED vars]_vars
ReplayEquivalence == Replay(3) = Cold(after)
=============================================================================
