-- Relations generated from the manifests: the workflows, the rows of their
-- case relations and their grace, which actions have checks, budgets, and
-- conflict policies.

-- (workflow): every workflow some manifest declares. Only their cases are due.
CREATE VIEW workflows AS
/*@WORKFLOWS@*/;

-- Actions with checks (generated): (action, kind), kind hold.
CREATE VIEW checked_actions AS
/*@CHECKED_ACTIONS@*/;

-- Every row of every case relation (generated): (workflow, row_key).
CREATE VIEW case_rows AS
/*@CASE_ROWS@*/;

-- How long a row may be gone from its workflow's case relation before its
-- stay ends (generated): (workflow, grace_ms), for every workflow with one.
CREATE VIEW graces AS
/*@GRACES@*/;

-- Budgets per action (generated): (action, rate_count, rate_ms, value_limit, value_ms).
CREATE VIEW budgets AS
/*@BUDGETS@*/;

-- Actions whose conflicts go to the version declared first (generated): (action).
CREATE VIEW first_actions AS
/*@FIRST_ACTIONS@*/;

-- Actions that declare an undo, and the undo action (generated): (action, undo).
CREATE VIEW undo_actions AS
/*@UNDO_ACTIONS@*/;

-- Actions that declare an update, and the update action (generated): (action, update).
CREATE VIEW update_actions AS
/*@UPDATE_ACTIONS@*/;

-- The args fields of each action that are no part of an effect's identity (generated): (action, field).
CREATE VIEW detail_fields AS
/*@DETAIL_FIELDS@*/;
