---------------------------- MODULE Publication ----------------------------
(***************************************************************************)
(* Event publication. Producers submit events to one stream of one case.   *)
(* The runtime, the single writer of positions (H2), publishes them: it    *)
(* appends each unpublished event to the stream, stamped with the logical  *)
(* clock. A body reads the published stream; a race on it is won by the    *)
(* first event whose stamp is before the deadline, else lost once the      *)
(* clock reaches the deadline.                                             *)
(*                                                                         *)
(* `Off` names the rules switched off, for the mutations:                  *)
(*   "PUB": an event is visible from its submission, ordered and stamped   *)
(*          by the producer's own clock, as `Client.send` once wrote it    *)
(*   "PST": publication is in order, but an event keeps the producer's     *)
(*          stamp, which can be older than the clock at publication        *)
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
    inbox,    \* the submitted events: [p, seq, stamp]
    stream,   \* the published events, in order: [p, seq, at]
    now,      \* the logical clock
    raced,    \* history: the first outcome a race read, "none" before
    bad       \* history: names of the rule violations seen

vars == <<inbox, stream, now, raced, bad>>

Events == {[p |-> p, seq |-> s] : p \in Producers, s \in 1..PerProducer}
Id(e) == [p |-> e.p, seq |-> e.seq]
Published == {Id(stream[i]) : i \in 1..Len(stream)}
Submitted == {Id(e) : e \in inbox}

Init ==
    /\ inbox = {} /\ stream = << >> /\ now = 0 /\ raced = "none" /\ bad = {}

\* The position before which an event stamped `t` goes, ordered by stamp.
Slot(t) == Len(SelectSeq(stream, LAMBDA x : x.at <= t)) + 1
InsertAt(s, i, x) == SubSeq(s, 1, i - 1) \o <<x>> \o SubSeq(s, i, Len(s))

\* A producer submits its next event, stamped by a clock that may lag the
\* logical one. With "PUB" off it is visible at once, in stamp order.
Submit(p) ==
    \E t \in 0..now :
        LET n == Cardinality({e \in inbox : e.p = p}) + 1
            e == [p |-> p, seq |-> n, stamp |-> t]
        IN /\ n <= PerProducer
           /\ inbox' = inbox \cup {e}
           /\ stream' = IF On("PUB") THEN stream
                        ELSE InsertAt(stream, Slot(t), [p |-> p, seq |-> n, at |-> t])
           /\ UNCHANGED <<now, raced, bad>>

\* The runtime publishes the oldest unpublished event of one producer, at the
\* end of the stream, stamped with the clock (or, with "PST" off, its stamp).
Publish(p) ==
    /\ On("PUB")
    /\ \E e \in inbox :
        /\ e.p = p /\ Id(e) \notin Published
        /\ \A f \in inbox : f.p = p /\ Id(f) \notin Published => e.seq <= f.seq
        /\ stream' = Append(stream, [p |-> p, seq |-> e.seq, at |-> IF On("PST") THEN now ELSE e.stamp])
    /\ UNCHANGED <<inbox, now, raced, bad>>

Tick == now < MaxNow /\ now' = now + 1 /\ UNCHANGED <<inbox, stream, raced, bad>>

\* A body reads the race: the event if one was published with a stamp before the
\* deadline, a timeout once the clock reached it, else nothing yet.
RaceNow ==
    IF \E i \in 1..Len(stream) : stream[i].at < Deadline THEN "event"
    ELSE IF now >= Deadline THEN "timeout" ELSE "none"

ReadRace ==
    /\ RaceNow /= "none" /\ RaceNow /= raced
    /\ raced' = IF raced = "none" THEN RaceNow ELSE raced
    /\ bad' = IF raced = "none" THEN bad ELSE bad \cup {"race"}
    /\ UNCHANGED <<inbox, stream, now>>

Next ==
    \/ \E p \in Producers : Submit(p) \/ Publish(p)
    \/ Tick
    \/ ReadRace

Spec == Init /\ [][Next]_vars
LiveSpec == Spec /\ \A p \in Producers : WF_vars(Publish(p))

----------------------------------------------------------------------------
TypeOK ==
    /\ inbox \subseteq [p : Producers, seq : 1..PerProducer, stamp : 0..MaxNow]
    /\ now \in 0..MaxNow

\* PrefixStable. A published prefix never changes: the stream only grows at its end.
PrefixStable ==
    [][Len(stream') >= Len(stream) /\ SubSeq(stream', 1, Len(stream)) = stream]_stream

\* An event is published once, and each producer's events in the order it sent them.
OncePublished == \A i, j \in 1..Len(stream) : i /= j => Id(stream[i]) /= Id(stream[j])
ProducerOrder ==
    \A i, j \in 1..Len(stream) : i < j /\ stream[i].p = stream[j].p => stream[i].seq < stream[j].seq

\* RaceFinal. Every read of a race returns the same outcome: an event published
\* after a body saw the timeout does not win it.
RaceFinal == "race" \notin bad

\* Every submitted event is published.
AllPublished == <>[](Submitted \subseteq Published)
=============================================================================
