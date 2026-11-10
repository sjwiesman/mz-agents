-- Relations generated from the manifests: each workflow's step, which actions
-- have checks, which workflows have revisit handlers, budgets, and conflict
-- policies.

-- (workflow, step, after): one row per workflow, its body as step `run`, after NULL.
CREATE VIEW steps AS
/*@STEPS@*/;

-- (workflow, step, anc_step, depth): every step with each of its upstream steps.
-- Empty, since a workflow has one step.
CREATE VIEW step_ancestors AS
/*@STEP_ANCESTORS@*/;

-- Actions with checks (generated): (action, kind), kind hold.
CREATE VIEW checked_actions AS
/*@CHECKED_ACTIONS@*/;

-- Workflows with a revisit handler, and the handler workflow (generated):
-- (workflow, handler).
CREATE VIEW revisit_handlers AS
/*@REVISIT_HANDLERS@*/;

-- Budgets per action (generated): (action, rate_count, rate_ms, value_limit, value_ms).
CREATE VIEW budgets AS
/*@BUDGETS@*/;

-- Actions whose conflicts go to the version declared first (generated): (action).
CREATE VIEW first_actions AS
/*@FIRST_ACTIONS@*/;
