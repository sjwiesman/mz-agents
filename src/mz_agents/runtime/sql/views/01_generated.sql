-- Relations generated from the manifests: the workflows, which actions
-- have checks, which workflows have revisit handlers, budgets, and conflict
-- policies.

-- (workflow): every workflow some manifest declares. Only their cases are due.
CREATE VIEW workflows AS
/*@WORKFLOWS@*/;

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

-- Actions that declare an undo, and the undo action (generated): (action, undo).
CREATE VIEW undo_actions AS
/*@UNDO_ACTIONS@*/;
