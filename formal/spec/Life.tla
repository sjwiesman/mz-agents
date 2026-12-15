------------------------------- MODULE Life --------------------------------
\* One shared action key. A and B can both request a local transfer.
\* The resource reservation serializes promotion with update and release.
EXTENDS Naturals, Sequences, FiniteSets
CONSTANT Off
VARIABLES denied, attempts, phase, owner, receipt, age, live, omitted, transfer, bad, frozen,
          prefix, stack, refused, reversed, stopped
resource == <<denied, attempts, phase, owner, receipt, age, live, omitted, transfer, bad, frozen>>
saga == <<prefix, stack, refused, reversed, stopped>>
vars == <<resource, saga>>
People == {"A", "B"}
Init ==
    /\ denied = {} /\ attempts = 0
    /\ phase = "absent" /\ owner = "" /\ receipt = 0 /\ age = 0
    /\ live = TRUE /\ omitted = FALSE /\ transfer = "" /\ bad = FALSE /\ frozen = 0
    /\ prefix = 0 /\ stack = <<>> /\ refused = FALSE
    /\ reversed = <<>> /\ stopped = FALSE
Reject(p) ==
    /\ phase = "absent" /\ live /\ ~omitted /\ p \notin denied /\ attempts < 3
    /\ denied' = IF "forget" \in Off THEN {p} ELSE denied \cup {p}
    /\ attempts' = attempts + 1
    /\ UNCHANGED <<phase, owner, receipt, age, live, transfer, bad, frozen, saga>>
Create(p) ==
    /\ p \notin denied /\ denied' = {} /\ attempts' = 0
    /\ phase = "absent" /\ live /\ ~omitted
    /\ owner' = p /\ phase' = "held" /\ age' = 0 /\ receipt' = 1
    /\ UNCHANGED <<transfer, bad, live, frozen, saga>>
Update ==
    /\ UNCHANGED <<denied, attempts>>
    /\ phase = "held" /\ live /\ ~omitted /\ transfer = "" /\ receipt = 1
    /\ receipt' = 2
    /\ UNCHANGED <<phase, owner, age, live, transfer, bad, frozen, saga>>
Tick ==
    /\ UNCHANGED <<denied, attempts>>
    /\ phase = "held" /\ age < 2 /\ age' = age + 1
    /\ UNCHANGED <<phase, owner, receipt, live, transfer, bad, frozen, saga>>
Invalidate ==
    /\ UNCHANGED <<denied, attempts>>
    /\ live' = ~live
    /\ UNCHANGED <<phase, owner, receipt, age, transfer, bad, frozen, saga>>
Release ==
    /\ UNCHANGED <<denied, attempts>>
    /\ (live /\ omitted) \/ "invalid" \in Off
    /\ transfer = ""
    /\ (phase = "held" \/ (phase = "permanent" /\ "release" \in Off))
    /\ phase' = "absent" /\ owner' = "" /\ receipt' = 0 /\ age' = 0
    /\ UNCHANGED <<live, transfer, bad, frozen, saga>>
Reserve(p) ==
    /\ UNCHANGED <<denied, attempts>>
    /\ live /\ ~omitted /\ phase = "held" /\ transfer = ""
    /\ (p = owner \/ "owner" \in Off)
    /\ (age = 2 \/ "early" \in Off)
    /\ transfer' = p
    /\ UNCHANGED <<phase, owner, receipt, age, live, bad, frozen, saga>>
Finish ==
    /\ UNCHANGED <<denied, attempts>>
    /\ transfer # "" /\ transfer' = ""
    /\ LET accept == (live /\ ~omitted) \/ "stale" \in Off
       IN /\ phase' = IF accept THEN "permanent" ELSE phase
          /\ frozen' = IF accept THEN receipt ELSE frozen
          /\ bad' = (accept /\ (~live \/ omitted \/ transfer # owner \/ age < 2))
    /\ UNCHANGED <<owner, receipt, age, live, saga>>
\* Three forward receipts. The second is a reuse by a different command.
Forward ==
    /\ ~refused /\ prefix < 3 /\ prefix' = prefix + 1
    /\ stack' = IF prefix = 1 /\ "foreign" \notin Off THEN stack ELSE <<prefix + 1>> \o stack
    /\ UNCHANGED <<refused, reversed, stopped, resource>>
Fail ==
    /\ ~refused /\ refused' = TRUE
    /\ UNCHANGED <<prefix, stack, reversed, stopped, resource>>
Undo ==
    /\ refused /\ Len(stack) > 0 /\ ~stopped
    /\ reversed' = Append(reversed, Head(stack)) /\ stack' = Tail(stack)
    /\ UNCHANGED <<prefix, refused, stopped, resource>>
Block ==
    /\ refused /\ Len(stack) > 0 /\ ~stopped /\ stopped' = TRUE
    /\ UNCHANGED <<prefix, stack, reversed, refused, resource>>
Decide ==
    /\ live /\ omitted' = ~omitted
    /\ UNCHANGED <<denied, attempts, phase, owner, receipt, age, live, transfer, bad, frozen, saga>>
Change == (\E p \in People : Create(p) \/ Reserve(p) \/ Reject(p))
        \/ Update \/ Tick \/ Invalidate \/ Release \/ Finish
        \/ Forward \/ Fail \/ Undo \/ Block
Next == Decide \/ (Change /\ UNCHANGED omitted)
Withdrawn == [][(phase = "held" /\ phase' = "absent") => (live /\ omitted)]_vars
Spec == Init /\ [][Next]_vars
Authorized == ~bad
NoRepeat == attempts <= Cardinality(People)
Permanent == frozen > 0 => phase = "permanent" /\ receipt = frozen
OwnedReverse == reversed = <<>> \/ (prefix = 3 /\ reversed \in {<<3>>, <<3, 1>>})
                \/ (prefix \in 1..2 /\ reversed = <<1>>)
=============================================================================
