------------------------------- MODULE Split -------------------------------
\* A call that splits its work between two child calls, as the range of a loop
\* does. The left child reads row a and answers with it. The right child gets
\* that answer as an argument, reads row b and answers with both. A left answer
\* of "stop" ends the work.
\*
\* A run executes at most one child. Needing a second leaves a gap, and a later
\* run continues there. Saved children are repaired on their own.
EXTENDS Naturals
CONSTANT Off
VARIABLES a, b, left, right, parent, edits
vars == <<a, b, left, right, parent, edits>>
States == {"stop", "off", "on"}
None == 2

\* left     the row that the saved left answer read, or "none"
\* right    for each argument, the row that its saved answer read, or None
\* parent   the kind of its last run and the answers it used
Init == /\ a \in States /\ b \in 0..1
        /\ left = "none" /\ right = [s \in States |-> None]
        /\ parent = [kind |-> "none", left |-> "none", state |-> "off", right |-> None]
        /\ edits = 0

Edit == /\ edits < 3 /\ edits' = edits + 1
        /\ \/ a' \in States \ {a} /\ b' = b
           \/ b' = 1 - b /\ a' = a
        /\ UNCHANGED <<left, right, parent>>

Stops(s) == s = "stop" /\ "stop" \notin Off
LeftEdge == left = a /\ (parent.left = left \/ "cutoff" \in Off)
RightEdge == right[parent.state] = b /\ parent.right = b
Usable == \/ parent.kind = "done" /\ LeftEdge /\ (Stops(parent.left) \/ RightEdge)
          \/ parent.kind = "gap" /\ LeftEdge /\ "gap" \in Off

\* Repair a saved child that the parent still asks for.
RepairLeft == /\ parent.kind # "none" /\ left # a
              /\ left' = a
              /\ UNCHANGED <<a, b, right, parent, edits>>
RepairRight == /\ parent.kind = "done" /\ ~Stops(parent.left)
               /\ LeftEdge \/ "passive" \in Off
               /\ right[parent.state] # b
               /\ right' = [right EXCEPT ![parent.state] = b]
               /\ UNCHANGED <<a, b, left, parent, edits>>

\* The question to the right child holds the answer of the left one.
Argument == IF "state" \in Off /\ parent.kind = "done" THEN parent.state ELSE a
Needed == \/ parent.kind = "none"
          \/ parent.kind = "gap" /\ "resume" \notin Off
          \/ parent.kind = "done" /\ left = a /\ ~LeftEdge
          \/ parent.kind = "done" /\ LeftEdge /\ ~Stops(parent.left)
             /\ right[parent.state] = b /\ parent.right # b
Run == /\ Needed /\ ~Usable
       /\ left' = a
       /\ LET s == Argument
              spent == left # a
              saved == right[s] = b
          IN IF Stops(a)
             THEN /\ parent' = [kind |-> "done", left |-> a, state |-> s, right |-> None]
                  /\ right' = right
             ELSE IF saved \/ ~spent
             THEN /\ parent' = [kind |-> "done", left |-> a, state |-> s, right |-> b]
                  /\ right' = [right EXCEPT ![s] = b]
             ELSE /\ parent' = [kind |-> "gap", left |-> a, state |-> s, right |-> None]
                  /\ right' = right
       /\ UNCHANGED <<a, b, edits>>

Work == RepairLeft \/ RepairRight \/ Run
Next == Edit \/ Work
Spec == Init /\ [][Next]_vars /\ WF_vars(Work)

Answer == IF Stops(parent.left) THEN <<"stop">> ELSE <<parent.state, parent.right>>
Cold == IF a = "stop" THEN <<"stop">> ELSE <<a, b>>
Current == Usable => Answer = Cold
\* The right child runs only for the answer that the left one gives now.
NoPassiveCall == [][\A s \in States : right'[s] # right[s] => s = a /\ a # "stop"]_vars
Drains == <>[]Usable
=============================================================================
