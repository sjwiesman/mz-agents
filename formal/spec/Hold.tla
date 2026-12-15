------------------------------ MODULE Hold ------------------------------
EXTENDS Integers
CONSTANT Off
Clients == 1..2
VARIABLES supply, used, held, wanted, state, safe
vars == <<supply, used, held, wanted, state, safe>>
Open(i) == state[i] \notin {"permanent", "rejected"}
Fits(i) == wanted[i] <= held[i] \/ used + wanted[i] - held[i] <= supply

Init ==
    /\ supply = 1 /\ used = 0 /\ safe = TRUE
    /\ held = <<0,0>> /\ wanted = <<1,1>> /\ state = <<"new","new">>

\* Client input changes can withdraw or resize a reversible allocation.
Request(i,n) ==
    /\ Open(i) /\ wanted[i] # n
    /\ wanted' = [wanted EXCEPT ![i] = n]
    /\ state' = [state EXCEPT ![i] = "new"]
    /\ UNCHANGED <<supply, used, held, safe>>

\* A failed replacement preserves the old receipt. Equal-target
\* promotion spends nothing, even below a reduced limit.
Resolve(i,permanent) ==
    /\ Open(i)
    /\ IF permanent THEN wanted[i] > 0 /\ held[i] \in {0,wanted[i]}
       ELSE state[i] = "new" \/ (state[i] = "waiting" /\ Fits(i) /\ "wake" \notin Off)
    /\ LET ok == Fits(i)
           next == IF ok THEN wanted[i] ELSE held[i]
           charge == IF permanent /\ "twice" \in Off THEN next ELSE next - held[i]
           saved == IF ~ok /\ "forget" \in Off THEN 0 ELSE next
       IN /\ used' = IF next = 0 /\ "leak" \in Off THEN used ELSE used + charge
          /\ held' = [held EXCEPT ![i] = saved]
          /\ state' = [state EXCEPT ![i] =
               IF permanent THEN (IF ok THEN "permanent" ELSE "rejected")
               ELSE (IF ok THEN "matched" ELSE "waiting")]
          /\ safe' = (safe /\ (used' <= used \/ used' <= supply))
    /\ UNCHANGED <<supply, wanted>>

Change(n) ==
    /\ supply # n /\ supply' = n
    /\ UNCHANGED <<used, held, wanted, state, safe>>

Next == (\E n \in 0..2 : Change(n)) \/
        (\E i \in Clients :
           (\E n \in 0..2 : Request(i,n)) \/ (\E p \in BOOLEAN : Resolve(i,p)))
Spec == Init /\ [][Next]_vars /\ (\A i \in Clients : WF_vars(Resolve(i,FALSE)))
Accounting == used = held[1] + held[2]
Bounded == safe
\* If a feasible waiter stays feasible and its intent is stable, weak
\* fairness of dispatch discharges it. Recurring gaps are insufficient.
Drains == \A i \in Clients :
    (state[i] = "waiting" /\ Fits(i)) ~> (state[i] # "waiting" \/ ~Fits(i))
=========================================================================
