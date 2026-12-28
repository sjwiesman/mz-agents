-------------------------------- MODULE Path --------------------------------
\* A workflow needs an open account and then asks a call whether it may go
\* on. The call sleeps or says yes, and freezes a price before it says so.
\* After a yes the workflow declares a shipment and needs one more row.
\* What it saved stays on record while an input changes and changes back.
EXTENDS Naturals
CONSTANT Off
None == [saved |-> FALSE, yes |-> FALSE, price |-> 0]
VARIABLES open, may, price, row, call, passed, sent, sealed, edits
inputs == <<open, may, price, row>>
vars == <<open, may, price, row, call, passed, sent, sealed, edits>>

\* The price is the one that the call saw. A sleeping call has seen none.
Now == [saved |-> TRUE, yes |-> may, price |-> IF may THEN price ELSE 0]
Valid == call = Now
\* Where the workflow stands. Nobody asks the call while the account is closed.
AtCall == open /\ Valid
Asleep == AtCall /\ ~call.yes
AtRoot == AtCall /\ call.yes /\ sealed # 0 /\ passed

Init ==
    /\ open = TRUE /\ may = TRUE /\ price = 0 /\ row = FALSE
    /\ call = None /\ passed = FALSE /\ sent = FALSE /\ sealed = 0 /\ edits = 0
Edit ==
    /\ edits < 5 /\ edits' = edits + 1
    /\ open' \in BOOLEAN /\ may' \in BOOLEAN /\ price' \in 0..2 /\ row' \in BOOLEAN
    /\ inputs' # inputs
    /\ UNCHANGED <<call, passed, sent, sealed>>
\* A run of the call can end after the account closes. It is saved all the same.
RunCall ==
    /\ ~Valid /\ call' = Now
    /\ UNCHANGED <<open, may, price, row, passed, sent, sealed, edits>>
RunRoot ==
    /\ AtCall /\ call.yes /\ sealed # 0 /\ ~passed /\ passed' = TRUE
    /\ UNCHANGED <<open, may, price, row, call, sent, sealed, edits>>
\* The declaration comes after the call. A sleep asks for what came before it.
Send ==
    /\ ~sent /\ sent' = TRUE
    /\ \/ AtRoot /\ row
       \/ "beyond" \in Off /\ Asleep /\ passed
    /\ UNCHANGED <<open, may, price, row, call, passed, sealed, edits>>
Seal ==
    /\ sealed = 0 /\ call.yes /\ call.price # 0 /\ sealed' = call.price
    /\ AtCall \/ ("path" \in Off /\ Valid)
    /\ UNCHANGED <<open, may, price, row, call, passed, sent, edits>>
Next == Edit \/ RunCall \/ RunRoot \/ Send \/ Seal
Spec == Init /\ [][Next]_vars /\ WF_vars(RunCall) /\ WF_vars(RunRoot) /\ WF_vars(Send) /\ WF_vars(Seal)

Sends == [][sent' # sent => open /\ may /\ row]_vars
Seals == [][sealed' # sealed => open /\ may /\ sealed' = price]_vars
Drains == <>[](open /\ may /\ price # 0 /\ row => sent)
=============================================================================
