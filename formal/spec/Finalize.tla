-------------------------- MODULE Finalize -------------------------------
EXTENDS Integers
CONSTANT Off
VARIABLES revision, page, pin, ready, published
vars == <<revision, page, pin, ready, published>>
Keys(p) == IF p = 1 THEN {"a","b"} ELSE {"c"}
Init ==
    /\ revision = 0 /\ page = 1 /\ pin = -1 /\ ready = TRUE /\ published = {}
Change ==
    /\ revision < 2 /\ revision' = revision + 1
    /\ UNCHANGED <<page, pin, ready, published>>
Invoke ==
    /\ page <= 2 /\ ready
    /\ pin' = revision /\ ready' = FALSE
    /\ UNCHANGED <<revision, page, published>>
Close ==
    /\ pin >= 0 /\ pin' = -1
    /\ IF pin = revision \/ "guard" \in Off
       THEN /\ published' = published \cup (IF "partial" \in Off THEN {"a"} ELSE Keys(page))
            /\ page' = page + 1
            /\ ready' = (page = 1 /\ "owner" \notin Off)
       ELSE /\ UNCHANGED <<published, page>>
            /\ ready' = ("retry" \notin Off)
    /\ UNCHANGED revision
Spec == Init /\ [][Change \/ Invoke \/ Close]_vars /\ WF_vars(Invoke) /\ WF_vars(Close)
Exact == published = UNION {Keys(i) : i \in 1..(page-1)}
Valid == [][published' # published => pin = revision]_vars
Drains == <>(page = 3)
==========================================================================
