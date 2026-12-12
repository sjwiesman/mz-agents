---------------------------- MODULE Publication ----------------------------
(***************************************************************************)
(* Event publication (DD43). Producers submit events to one stream of one *)
(* case; a submission is accepted at the clock's current tick. The         *)
(* runtime, the single writer of positions, publishes each producer's      *)
(* events in the order the producer sent them, at the end of the stream,   *)
(* linearizing concurrent producers in either order. A crash between       *)
(* writing a position and acknowledging it is recovered by reading the     *)
(* published stream and publishing only what is missing.                   *)
(*                                                                         *)
(* A race on the stream against a deadline compares the stream's `since`,  *)
(* the acceptance time of the event at position 0, with the deadline,      *)
(* strictly. One serialized handler closes the race once: for the event    *)
(* when the stream is visible with `since` before the deadline, or for the *)
(* timeout once the clock has reached it and nothing accepted is still     *)
(* unpublished (the `publishing_cases` barrier).                           *)
(*                                                                         *)
(* `Off` names the rules switched off, for the mutations:                  *)
(*   ORDER:   an event is placed by its acceptance time, before events     *)
(*            already published with a later one                           *)
(*   BARRIER: the timeout closes while an accepted event is unpublished    *)
(*   ONCE:    recovery publishes again an event already published          *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    Producers,      \* who sends events
    PerProducer,    \* events each producer sends
    MaxNow,         \* the last tick of the logical clock
    Deadline,       \* the deadline of the race on the stream
    Off

On(n) == n \notin Off

VARIABLES
    inbox,    \* the accepted events: [p, seq, at]
    stream,   \* the published events, in order: [p, seq, at]
    now,      \* the logical clock
    raced     \* how the race was closed: "none", "event" or "timeout"

vars == << inbox, stream, now, raced >>

Id(e) == [p |-> e.p, seq |-> e.seq]
Published == { Id(stream[i]) : i \in 1..Len(stream) }
Accepted == { Id(e) : e \in inbox }
Unpublished == { e \in inbox : Id(e) \notin Published }
Since == stream[1].at

Init == inbox = {} /\ stream = << >> /\ now = 0 /\ raced = "none"

Submit(p) ==
    LET n == Cardinality({ e \in inbox : e.p = p }) + 1
    IN /\ n <= PerProducer
       /\ inbox' = inbox \union { [p |-> p, seq |-> n, at |-> now] }
       /\ UNCHANGED << stream, now, raced >>

\* The position an event accepted at `t` takes when ORDER is off.
Slot(t) == Len(SelectSeq(stream, LAMBDA x : x.at <= t)) + 1
InsertAt(s, i, x) == SubSeq(s, 1, i - 1) \o << x >> \o SubSeq(s, i, Len(s))

Publish(p) ==
    \E e \in Unpublished :
        /\ e.p = p
        /\ \A f \in Unpublished : f.p = p => e.seq <= f.seq
        /\ stream' = IF On("ORDER") THEN Append(stream, e) ELSE InsertAt(stream, Slot(e.at), e)
        /\ UNCHANGED << inbox, now, raced >>

\* Recovery after an uncertain commit. With ONCE off it appends again an event
\* whose position was written but not acknowledged.
Recover ==
    /\ ~On("ONCE")
    /\ Len(stream) > 0
    /\ stream' = Append(stream, stream[Len(stream)])
    /\ UNCHANGED << inbox, now, raced >>

Tick == now < MaxNow /\ now' = now + 1 /\ UNCHANGED << inbox, stream, raced >>

WinEvent ==
    /\ raced = "none"
    /\ Len(stream) > 0
    /\ Since < Deadline
    /\ raced' = "event"
    /\ UNCHANGED << inbox, stream, now >>

CloseTimeout ==
    /\ raced = "none"
    /\ now >= Deadline
    /\ IF Len(stream) = 0 THEN TRUE ELSE Since >= Deadline
    /\ On("BARRIER") => Unpublished = {}
    /\ raced' = "timeout"
    /\ UNCHANGED << inbox, stream, now >>

Next ==
    \/ \E p \in Producers : Submit(p) \/ Publish(p)
    \/ Recover \/ Tick \/ WinEvent \/ CloseTimeout

Spec == Init /\ [][Next]_vars
LiveSpec == Spec /\ \A p \in Producers : WF_vars(Publish(p))

----------------------------------------------------------------------------
TypeOK ==
    /\ inbox \subseteq [p : Producers, seq : 1..PerProducer, at : 0..MaxNow]
    /\ now \in 0..MaxNow
    /\ raced \in {"none", "event", "timeout"}

\* PrefixStable. A published prefix never changes: the stream only grows at its end.
PrefixStable == [][Len(stream') >= Len(stream) /\ SubSeq(stream', 1, Len(stream)) = stream]_stream

\* An accepted event has one position, and each producer's events are in the order it sent them.
OncePublished == \A i, j \in 1..Len(stream) : i # j => Id(stream[i]) # Id(stream[j])
ProducerOrder ==
    \A i, j \in 1..Len(stream) : i < j /\ stream[i].p = stream[j].p => stream[i].seq < stream[j].seq

\* RaceFinal. A closed race stays closed, and the stream never contradicts it: a timeout
\* is never followed by a stream whose `since` is before the deadline.
RaceFinal == [][raced # "none" => raced' = raced]_raced
RaceAgrees == raced = "timeout" => IF Len(stream) = 0 THEN TRUE ELSE Since >= Deadline

\* Every accepted event is published.
AllPublished == <>[](Accepted \subseteq Published)
=============================================================================
