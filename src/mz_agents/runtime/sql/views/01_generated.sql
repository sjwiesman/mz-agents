-- Relations generated from the manifests: the step graph, which actions have
-- checks, which steps have revisit handlers, budgets, and conflict policies.

-- (workflow, step, after): one row per declared step; after is NULL for the root.
CREATE VIEW steps AS
/*@STEPS@*/;

-- (workflow, step, anc_step, depth): every step with each of its upstream steps.
CREATE VIEW step_ancestors AS
/*@STEP_ANCESTORS@*/;

-- Actions with checks (generated): (action, kind), kind hold.
CREATE VIEW checked_actions AS
/*@CHECKED_ACTIONS@*/;

-- Steps with a revisit handler, per workflow (generated).
CREATE VIEW revisit_handlers AS
/*@REVISIT_HANDLERS@*/;

-- Budgets per action (generated): (action, rate_count, rate_ms, value_limit, value_ms).
CREATE VIEW budgets AS
/*@BUDGETS@*/;

-- Actions whose conflicts go to the version declared first (generated): (action).
CREATE VIEW first_actions AS
/*@FIRST_ACTIONS@*/;
