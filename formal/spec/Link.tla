-------------------------------- MODULE Link --------------------------------
\* Two workers of one process share a connection. Can one of them hold up the
\* other, and does everything arrive that they said?
\*
\*   frames -> begun -> up -> part -> queue -> taken by the engine
\*                credit <- down <- owed  <--'
\*
\* A frame of three pieces is longer than the limit of two. The engine takes
\* only whole frames, so a worker begins one while it has any credit left, and
\* then finishes it. Its credit can become negative.
\*
\* up and down hold one message each. Whoever writes waits for the other side.
EXTENDS Naturals, Integers, Sequences
CONSTANT Off
Workers == 1..2
Other(w) == 3 - w
Limit == 2
Longest == 3
Room == 1
\* The lengths of the frames that a worker has to send. Then it ends.
Lengths == {<<>>, <<1>>, <<1,1>>, <<1,3>>, <<3,1>>, <<3,3>>}
VARIABLES frames, stuck, todo, sent, credit, turn, lag, up, down, part, queue, owed, taken, state
vars == <<frames, stuck, todo, sent, credit, turn, lag, up, down, part, queue, owed, taken, state>>

\* stuck says that the engine never takes what worker 1 sends. The number of
\* pieces that have left of the first frame is in sent. lag counts the pieces of
\* the other worker that left while this one was ready.
Init ==
    /\ frames \in [Workers -> Lengths] /\ stuck \in BOOLEAN /\ todo = frames
    /\ sent = [w \in Workers |-> 0] /\ credit = [w \in Workers |-> Limit] /\ turn = 1
    /\ lag = [w \in Workers |-> 0] /\ up = <<>> /\ down = <<>>
    /\ part = [w \in Workers |-> 0] /\ queue = [w \in Workers |-> <<>>]
    /\ owed = [w \in Workers |-> 0] /\ taken = [w \in Workers |-> 0]
    /\ state = [w \in Workers |-> "open"]

\* The worker's end of the connection
Mid(w) == sent[w] > 0 /\ "within" \notin Off
Ready(w) ==
    /\ state[w] = "open"
    /\ todo[w] = <<>> \/ Mid(w) \/ credit[w] > 0 \/ "limit" \in Off
Turn(w) == IF "turns" \in Off THEN w = 1 \/ ~Ready(1) ELSE w # turn \/ ~Ready(Other(w))
\* An end is a message without a size.
Send(w) ==
    LET ends == todo[w] = <<>>
        size == IF ends THEN 0 ELSE IF "whole" \in Off THEN Head(todo[w]) ELSE 1
        last == ends \/ sent[w] + size = Head(todo[w])
    IN /\ Ready(w) /\ Turn(w) /\ Len(up) < Room
       /\ up' = Append(up, [from |-> w, size |-> size, last |-> last]) /\ turn' = w
       /\ sent' = [sent EXCEPT ![w] = IF last THEN 0 ELSE @ + size]
       /\ todo' = [todo EXCEPT ![w] = IF last /\ ~ends THEN Tail(@) ELSE @]
       /\ credit' = [credit EXCEPT ![w] = @ - size]
       /\ state' = [state EXCEPT ![w] = IF ends THEN "ending" ELSE @]
       /\ lag' = [lag EXCEPT ![w] = 0, ![Other(w)] = IF Ready(Other(w)) THEN @ + size ELSE 0]
       /\ UNCHANGED <<frames, stuck, down, part, queue, owed, taken>>
Hear ==
    /\ down # <<>> /\ ("polite" \in Off => \A w \in Workers : ~Ready(w))
    /\ credit' = [credit EXCEPT ![Head(down).to] = @ + Head(down).size] /\ down' = Tail(down)
    /\ UNCHANGED <<frames, stuck, todo, sent, turn, lag, up, part, queue, owed, taken, state>>

\* The runtime's end. Its reader never waits for the engine or for the writer.
Receive ==
    /\ up # <<>> /\ ("polite" \in Off => \A w \in Workers : owed[w] = 0)
    /\ LET m == Head(up)
           w == m.from
           size == part[w] + m.size
       IN /\ "full" \in Off => queue[w] = <<>>
          /\ up' = Tail(up) /\ part' = [part EXCEPT ![w] = IF m.last THEN 0 ELSE size]
          /\ queue' = [queue EXCEPT ![w] = IF ~m.last THEN @
                                           ELSE IF m.size = 0 /\ "overtake" \in Off THEN <<0>> \o @
                                           ELSE Append(@, size)]
    /\ UNCHANGED <<frames, stuck, todo, sent, credit, turn, lag, down, owed, taken, state>>
Take(w) ==
    /\ queue[w] # <<>> /\ ~(stuck /\ w = 1) /\ queue' = [queue EXCEPT ![w] = Tail(@)]
    /\ IF Head(queue[w]) = 0
       THEN state' = [state EXCEPT ![w] = "over"] /\ UNCHANGED <<owed, taken>>
       ELSE /\ taken' = [taken EXCEPT ![w] = @ + 1] /\ UNCHANGED state
            /\ owed' = IF "forget" \in Off THEN owed ELSE [owed EXCEPT ![w] = @ + Head(queue[w])]
    /\ UNCHANGED <<frames, stuck, todo, sent, credit, turn, lag, up, down, part>>
Give(w) ==
    /\ owed[w] > 0 /\ Len(down) < Room /\ down' = Append(down, [to |-> w, size |-> owed[w]])
    /\ owed' = [owed EXCEPT ![w] = 0]
    /\ UNCHANGED <<frames, stuck, todo, sent, credit, turn, lag, up, part, queue, taken, state>>

Next == Hear \/ Receive \/ \E w \in Workers : Send(w) \/ Take(w) \/ Give(w)
Spec == /\ Init /\ [][Next]_vars /\ WF_vars(Hear) /\ WF_vars(Receive)
        /\ \A w \in Workers : WF_vars(Send(w)) /\ WF_vars(Take(w)) /\ WF_vars(Give(w))

RECURSIVE Sum(_)
Sum(s) == IF s = <<>> THEN 0 ELSE Head(s) + Sum(Tail(s))
\* What one worker can make the runtime keep. The last frame is all that may
\* exceed the limit.
Bounded == \A w \in Workers : part[w] + Sum(queue[w]) <= Limit + Longest - 1
\* A worker that is ready gets every second piece.
Fair == \A w \in Workers : lag[w] <= 1
\* A worker is over only after everything that it said.
Complete == \A w \in Workers : state[w] = "over" => taken[w] = Len(frames[w])
\* Each worker comes to its end, and the second one also while the engine leaves
\* the first one alone.
Drains == \A w \in Workers : w = 2 \/ ~stuck => <>(state[w] = "over")
\* This is false. A frame that has begun goes on without credit.
NoDebt == \A w \in Workers : credit[w] >= 0
=============================================================================
