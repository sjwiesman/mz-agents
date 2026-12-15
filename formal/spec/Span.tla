------------------------------ MODULE Span ------------------------------
\* A two-leaf range. The left snapshot may become stale at any point.
\* The right candidate is retained independently of its current demand.
EXTENDS Naturals
CONSTANT Off
VARIABLES current, pinned, right, published
vars == <<current, pinned, right, published>>
Values == {"wait", "stop", "off", "on"}
Init == /\ current \in Values /\ pinned = "none"
        /\ right = "none" /\ published = <<0, "none">>

Edit == /\ current' \in Values
        /\ UNCHANGED <<pinned, right, published>>
Start == /\ pinned' = current
         /\ right' = "none"
         /\ UNCHANGED <<current, published>>

\* Only a full Continue permits the right question. The private state
\* includes a pending proposal bit even if the visible answer is equal.
Continue(v) == v \in {"off", "on"}
Fresh == pinned = current
Bind(v) ==
    /\ Continue(pinned) \/ ("stop" \in Off /\ pinned = "stop")
    /\ v = pinned \/ "state" \in Off \/ pinned = "stop"
    /\ right' = v
    /\ UNCHANGED <<current, pinned, published>>
Demand == (Fresh /\ Continue(pinned) /\ right = "none")
          \/ ("passive" \in Off /\ pinned = "wait")
Answer == IF pinned = "stop" THEN <<1, "stop">> ELSE <<2, right>>
Publish ==
    /\ (Fresh \/ "gate" \in Off)
    /\ pinned = "stop" \/ (Continue(pinned) /\ right # "none")
    /\ published' = Answer
    /\ UNCHANGED <<current, pinned, right>>

Next == Edit \/ Start \/ Bind("off") \/ Bind("on") \/ Publish
Spec == Init /\ [][Next]_vars
Adjacent == right # "none" => Continue(pinned) /\ right = pinned
NoPassiveCall == Demand => Fresh /\ Continue(current)
Cold(v) == IF v = "stop" THEN <<1, "stop">> ELSE <<2, v>>
CurrentDecision == [][published' # published => published' = Cold(current)]_vars
===========================================================================
