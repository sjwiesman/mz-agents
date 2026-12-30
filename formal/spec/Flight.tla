------------------------------- MODULE Flight ------------------------------
\* The engine commits cuts before it has the results of earlier ones.
\* sent is the last cut it committed and seen the last one whose results
\* it has. The dataflow gives a job to the only slot at a cut, and the
\* engine learns of it with the results. leaving is the cut that takes the
\* slot away, or 0. No lookup before floor is possible any more.
EXTENDS Naturals
CONSTANTS Off, Last, Ahead
VARIABLES sent, seen, job, leaving, gone, floor, settled
vars == <<sent, seen, job, leaving, gone, floor, settled>>
Init == /\ sent = 0 /\ seen = 0 /\ job = 0 /\ leaving = 0
        /\ gone = FALSE /\ floor = 0 /\ settled = FALSE

Known == job # 0 /\ job <= seen

Commit ==
    /\ ~settled /\ sent < Last /\ sent - seen < Ahead
    /\ sent' = sent + 1
    /\ \/ UNCHANGED <<job, leaving>>
       \/ leaving = 0 /\ job = 0 /\ job' = sent + 1 /\ UNCHANGED leaving
       \/ leaving = 0 /\ leaving' = sent + 1 /\ UNCHANGED job
    /\ UNCHANGED <<seen, gone, floor, settled>>

\* One report can answer for several cuts.
Results == \E t \in (seen + 1)..sent :
    /\ seen' = t
    /\ floor' = IF job # 0 /\ job <= t THEN job
                ELSE IF "floor" \in Off THEN sent ELSE t
    /\ gone' = (leaving # 0 /\ (leaving <= t \/ "retire" \in Off))
    /\ UNCHANGED <<sent, job, leaving, settled>>

Finish == /\ Known /\ job' = 0
          /\ UNCHANGED <<sent, seen, leaving, gone, floor, settled>>

\* The answer to a drain: nothing is left to do.
Settle == /\ ~Known /\ (sent = seen \/ "drain" \in Off)
          /\ settled' = TRUE
          /\ UNCHANGED <<sent, seen, job, leaving, gone, floor>>

Spec == Init /\ [][Commit \/ Results \/ Finish \/ Settle]_vars
Readable == job # 0 => floor <= job
Hosted == gone => job <= seen
Quiet == settled => job = 0
=============================================================================
