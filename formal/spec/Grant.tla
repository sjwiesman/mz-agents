------------------------------- MODULE Grant --------------------------------
\* Four indivisible bundles. Requests 1 and 2 overlap. The third
\* starts at the end of the first. All consume one of two units.
EXTENDS Integers, FiniteSets
CONSTANT Off
VARIABLES phase, sent, done, late, bad
vars == <<phase,sent,done,late,bad>>
Ids == {1,2,3,5}
Init == /\ phase = [i \in Ids |-> "wait"]
        /\ sent = {} /\ done = {} /\ late = FALSE /\ bad = FALSE
Active == {i \in Ids : phase[i] \in {"grant","sent","yes","no","booked"}}
Fits(i) == /\ ("count" \in Off \/ Cardinality(Active) < 2)
           /\ ("dock" \in Off \/ \A j \in Active : i+2 <= j \/ j+2 <= i)
Move(i,p) == phase' = [phase EXCEPT ![i] = p]
Quiet(i,p) == Move(i,p) /\ UNCHANGED <<sent,done,late,bad>>
Step(i) ==
  \/ /\ phase[i] = "wait" /\ Fits(i) /\ (~late \/ "deadline" \in Off)
     /\ Move(i,"grant") /\ bad' = late /\ UNCHANGED <<sent,done,late>>
  \/ /\ phase[i] = "wait" /\ late /\ Quiet(i,"expired")
  \/ /\ (phase[i] \in {"grant","wait"} \/ ("withdraw" \in Off /\ phase[i] = "sent"))
     /\ Quiet(i,"canceled")
  \/ /\ phase[i] = "grant" /\ Move(i,"sent")
     /\ sent' = sent \cup {i} /\ UNCHANGED <<done,late,bad>>
  \/ /\ phase[i] = "sent"
     /\ \E g \in {0,i} :
          /\ (g = i \/ "generation" \in Off)
          /\ bad' = (g # i)
          /\ \E outcome \in {"yes","no"} : Move(i,outcome)
     /\ UNCHANGED <<sent,done,late>>
  \/ /\ phase[i] \in {"yes","no"}
     /\ Move(i,IF phase[i] = "yes" THEN "booked" ELSE "rejected")
     /\ done' = done \cup {i} /\ UNCHANGED <<sent,late,bad>>
Next == (\E i \in Ids : Step(i)) \/ (~late /\ late' = TRUE /\ UNCHANGED <<phase,sent,done,bad>>)
Spec == Init /\ [][Next]_vars
Safe == /\ Cardinality(Active) <= 2
        /\ \A i,j \in Active : i = j \/ i+2 <= j \/ j+2 <= i
Protected == (sent \ done) \subseteq Active
Exact == ~bad
=============================================================================
