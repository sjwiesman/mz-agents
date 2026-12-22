------------------------------ MODULE Waiting ------------------------------
\* Two workflows each want the only seat. A worker reads a row and proposes
\* an answer. The engine keeps an answer that has to wait as a bid, drops it
\* when the row it read changes, and runs the worker again. At a deadline it
\* settles for the fallback answer.
EXTENDS Integers, FiniteSets
CONSTANT Off
Owners == 1..2
End == 6
None == -1
\* rev counts the edits of what each worker reads. job and bid hold the
\* revision that was read. since is the engine's place in line. first is the
\* true time of the first bid since the row appeared.
VARIABLES now, seat, row, rev, job, bid, since, first, answer, limit, fair, fresh
vars == <<now, seat, row, rev, job, bid, since, first, answer, limit, fair, fresh>>

Init == /\ now = 0 /\ seat = FALSE /\ row = [o \in Owners |-> TRUE] /\ rev = [o \in Owners |-> 0]
        /\ job = [o \in Owners |-> 0] /\ bid = [o \in Owners |-> None]
        /\ since = [o \in Owners |-> 0] /\ first = [o \in Owners |-> 0]
        /\ answer = [o \in Owners |-> "none"] /\ limit \in [Owners -> {0,4}]
        /\ fair = TRUE /\ fresh = TRUE

Cut(edits, gone, back, replies, opens) ==
    LET t == now + 1
        r == [o \in Owners |-> IF o \in edits \cup gone \cup back THEN rev[o] + 1 ELSE rev[o]]
        here == [o \in Owners |-> (row[o] /\ o \notin gone) \/ o \in back]
        current(o, pin) == pin # None /\ (pin = r[o] \/ "stale" \in Off)
        kept == [o \in Owners |-> IF current(o, bid[o]) THEN bid[o]
                    ELSE IF o \in replies /\ job[o] = r[o] /\ here[o] THEN job[o] ELSE None]
        place(old) == [o \in Owners |-> IF kept[o] # None /\ old[o] = 0 THEN t ELSE old[o]]
        line == place(since)
        true == place(first)
        over == {o \in Owners : kept[o] # None /\ limit[o] # 0 /\ t >= limit[o] /\ "deadline" \notin Off}
        able == {o \in Owners : kept[o] # None} \ over
        before(a, b) == line[a] < line[b] \/ (line[a] = line[b] /\ a < b)
        wins == IF seat \/ opens THEN {o \in able : \A p \in able \ {o} : before(o, p)} ELSE {}
        ends == over \cup wins
        waits == [o \in Owners |-> IF o \in ends THEN None ELSE kept[o]]
        settled == [o \in Owners |-> IF o \in wins THEN "seat" ELSE IF o \in over THEN "fallback" ELSE answer[o]]
        idle(o) == here[o] /\ settled[o] = "none" /\ (waits[o] = None \/ "twice" \in Off)
    IN /\ now' = t /\ rev' = r /\ row' = here
       /\ seat' = ((seat \/ opens) /\ wins = {})
       /\ bid' = waits /\ answer' = settled
       /\ job' = [o \in Owners |-> IF ~idle(o) THEN None
                    ELSE IF job[o] = None \/ o \in replies THEN r[o] ELSE job[o]]
       /\ since' = [o \in Owners |-> IF (~here[o] /\ "ghost" \notin Off) \/ ("place" \in Off /\ waits[o] = None)
                    THEN 0 ELSE line[o]]
       /\ first' = [o \in Owners |-> IF here[o] THEN true[o] ELSE 0]
       /\ fresh' = (fresh /\ \A o \in ends : kept[o] = r[o])
       /\ fair' = (fair /\ \A o \in wins, p \in able : true[o] <= true[p])
       /\ UNCHANGED limit
Next == /\ now < End
        /\ \E edits \in SUBSET {o \in Owners : row[o] /\ rev[o] < 2},
              gone \in SUBSET {o \in Owners : row[o] /\ rev[o] < 2},
              back \in SUBSET {o \in Owners : ~row[o]},
              replies \in SUBSET {o \in Owners : job[o] # None}, opens \in BOOLEAN :
              /\ edits \cap gone = {} /\ (opens => ~seat) /\ Cut(edits, gone, back, replies, opens)
Spec == Init /\ [][Next]_vars

\* No answer rests on a row that has changed since the worker read it.
Fresh == fresh
\* The seat goes to whoever has waited longest, however often the worker ran.
Fair == fair
\* Nobody is still waiting at the deadline.
OnTime == \A o \in Owners : bid[o] # None /\ limit[o] # 0 => now < limit[o]
\* An undecided workflow has a worker or a bid, and never both.
OneOfTwo == now > 0 => \A o \in Owners : row[o] /\ answer[o] = "none" => (job[o] = None) # (bid[o] = None)
\* These two are false. Answers do wait, and a rerun does keep its place.
NobodyWaits == \A o \in Owners : bid[o] = None \/ since[o] = now
NobodyReruns == \A o \in Owners : ~(job[o] # None /\ since[o] # 0)
=============================================================================
