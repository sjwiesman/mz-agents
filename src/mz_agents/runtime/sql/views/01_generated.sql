-- Relations generated from the manifests: the step graph, which actions have
-- checks or failure handlers, which steps have revisit handlers, and budgets.

-- (workflow, step, after): one row per declared step; after is NULL for the root.
CREATE VIEW steps AS
/*@STEPS@*/;

-- (workflow, step, anc_step, depth): every step with each of its upstream steps.
CREATE VIEW step_ancestors AS
/*@STEP_ANCESTORS@*/;

-- Actions with checks (generated): (action, kind), kind confirm or hold.
CREATE VIEW checked_actions AS
/*@CHECKED_ACTIONS@*/;

-- Steps with a revisit handler, and actions with an on_effect_failed handler, per
-- workflow (generated).
CREATE VIEW revisit_handlers AS
/*@REVISIT_HANDLERS@*/;

CREATE VIEW failure_handlers AS
/*@FAILURE_HANDLERS@*/;

-- Budgets per action (generated): (action, rate_count, rate_ms, value_limit, value_ms).
CREATE VIEW budgets AS
/*@BUDGETS@*/;
