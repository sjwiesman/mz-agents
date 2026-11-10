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
-- (workflow, handler). A workflow derived from one with a handler maps to that
-- handler too.
CREATE VIEW revisit_handlers AS
/*@REVISIT_HANDLERS@*/;

-- Workflows the SDK derives from another workflow's steps (generated):
-- (workflow, kind, parent). Returning seals their cases with a step seal.
CREATE VIEW derived_workflows AS
/*@DERIVED_WORKFLOWS@*/;

-- Budgets per action (generated): (action, rate_count, rate_ms, value_limit, value_ms).
CREATE VIEW budgets AS
/*@BUDGETS@*/;

-- Actions whose conflicts go to the version declared first (generated): (action).
CREATE VIEW first_actions AS
/*@FIRST_ACTIONS@*/;

-- Actions that declare an undo, and the undo action (generated): (action, undo).
CREATE VIEW undo_actions AS
/*@UNDO_ACTIONS@*/;
