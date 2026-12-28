------------------------------ MODULE Required ------------------------------
\* A workflow holds what one row says, and cannot do without that row.
\* Its driver names the key, and can name another one or go away. Rows
\* come, change and go between the pin of an evaluation and its end.
\* Zero is a row or a hold that does not exist.
EXTENDS Naturals
CONSTANT Off
Keys == {1,2}
Values == 0..2
Open == 3
None == [key |-> 0, value |-> 0]
VARIABLES rows, want, run, node, held, seals, edits
vars == <<rows, want, run, node, held, seals, edits>>

\* A saved miss agrees with the input only while there is still no row.
Agrees(n) == rows[n.key] = n.value \/ (n.value = 0 /\ "wake" \in Off)
Current(n) == n.key # 0 /\ n.key = want /\ Agrees(n)

Init ==
    /\ rows = <<0,0>> /\ want = 1 /\ run = None /\ node = None
    /\ held = 0 /\ seals = <<Open,Open>> /\ edits = 0

Edit(k,v) ==
    /\ edits < 5 /\ edits' = edits + 1
    /\ rows[k] # v /\ rows' = [rows EXCEPT ![k] = v]
    /\ UNCHANGED <<want, run, node, held, seals>>

\* Only a driver that is gone lets go.
Drive(k) ==
    /\ edits < 5 /\ edits' = edits + 1
    /\ want # k /\ want' = k
    /\ held' = IF k = 0 THEN 0 ELSE held
    /\ UNCHANGED <<rows, run, node, seals>>

Start ==
    /\ want # 0 /\ run = None /\ ~Current(node)
    /\ run' = [key |-> want, value |-> rows[want]]
    /\ UNCHANGED <<rows, want, node, held, seals, edits>>

Finish ==
    /\ run # None /\ run' = None /\ node' = run
    /\ UNCHANGED <<rows, want, held, seals, edits>>

\* The ledger decides from what is saved, whenever that agrees with the
\* input. An input that changes and changes back makes an old result agree
\* again. A result that found no row decides nothing. It is only kept so
\* that the row can wake the workflow.
Decide ==
    /\ Current(node)
    /\ LET k == node.key
           v == node.value
       IN /\ held' = IF v # 0 \/ "release" \in Off THEN v
                      ELSE IF "resize" \in Off /\ held # 0 THEN 1 ELSE held
          /\ seals' = IF seals[k] = Open /\ (v # 0 \/ "seal" \in Off)
                      THEN [seals EXCEPT ![k] = v] ELSE seals
    /\ UNCHANGED <<rows, want, run, node, edits>>

Next == (\E k \in Keys, v \in Values : Edit(k,v)) \/ (\E k \in {0} \cup Keys : Drive(k))
        \/ Start \/ Finish \/ Decide
Spec == Init /\ [][Next]_vars /\ WF_vars(Start) /\ WF_vars(Finish) /\ WF_vars(Decide)

\* What missing_rows shows. The saved call of an earlier driver still agrees
\* with its input, and nobody asks for it.
Listed == {k \in Keys :
    /\ node.key = k /\ node.value = 0
    /\ (rows[k] = 0 \/ "late" \in Off)
    /\ (k = want \/ "abandoned" \in Off)}
Named == \A k \in Listed : k = want /\ rows[k] = 0
Something == \A k \in Keys : seals[k] # 0
\* Only a row that is there gives the hold another target, and only a driver
\* that is gone lets go of it.
Keeps == [][held' # held =>
    \/ want' = 0 /\ held' = 0
    \/ Current(node) /\ node.value # 0 /\ held' = node.value]_vars
\* Once the inputs rest, the workflow holds what its row says, or says which
\* row it lacks.
Drains == <>[](want # 0 =>
    IF rows[want] = 0 THEN Listed = {want} ELSE held = rows[want])
=============================================================================
