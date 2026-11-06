-- mz-agents engine: durable state.
--
-- `mz-agents deploy` creates these tables if they are missing and never drops
-- them. All decision logic lives in the views (`views/`), which deploy can drop and
-- rebuild at any time without losing state.
--
-- Write discipline: rows are only ever inserted, never updated. Views read the
-- newest row per identity. The maintenance deletes in maintenance.sql rely on that.

-- One row per run of one step for one case.
CREATE TABLE IF NOT EXISTS runs (
    run_id       text,
    workflow     text,
    case_id      text,
    step         text,
    version      int,           -- 1, 2, 3, ... per (workflow, case, step)
    status       text,          -- done | pending | failed
    finished     bool,          -- the step called ctx.finish(): the case is over
    output       jsonb,         -- the step's return value (done only)
    error        text,
    reason       text,          -- why this run happened, from due.reason
    approvals    jsonb,         -- [{fingerprint, name, queue, show, material}]
    read_at      mz_timestamp,
    at           mz_timestamp,
    code_version text
);

CREATE TABLE IF NOT EXISTS intents (
    run_id   text,
    kind     text,              -- read | write | effect | child
    key      text,              -- read, write: the protocol key; effect: effect:<id>; child: child:<wf>/<case>
    val      jsonb,             -- read: value seen, SQL NULL if absent; write: predicted value;
                                -- effect: {action, key, args, issue, supersedes, value};
                                -- child: {workflow, case_id, input}
    ref      text,              -- write, effect: effect_id; race read: the raced key
    fire_at  mz_timestamp,      -- after:, before:, race: reads
    ready_at mz_timestamp       -- effect: end of its settle window, kept from the previous run while the
                                -- same effect is emitted continuously
);

CREATE TABLE IF NOT EXISTS calls (
    workflow     text,
    fingerprint  text,
    kind         text,          -- model | tool
    request      jsonb,         -- {case, ...the call request}
    at           mz_timestamp,
    code_version text
);

CREATE TABLE IF NOT EXISTS results (
    fingerprint text,
    result      jsonb,
    error       text,
    at          mz_timestamp,
    expires_at  mz_timestamp    -- a tool's fresh_for_ms: the call reopens at this instant
);

CREATE TABLE IF NOT EXISTS started (workflow text, case_id text, input jsonb, at mz_timestamp);

CREATE TABLE IF NOT EXISTS events (workflow text, case_id text, name text, payload jsonb, at mz_timestamp);

-- States: admitted | released | attempting | executed | confirmed | failed | unknown.
-- `admitted` is a reservation until the runtime's recheck passes, and `released`
-- withdraws it and frees the key. `executed` means the action returned ok but its
-- confirmed check has not yet seen the evidence.
CREATE TABLE IF NOT EXISTS outbox (
    workflow     text,
    effect_id    text,
    action       text,
    key          text,
    args         jsonb,
    state        text,
    error        text,
    at           mz_timestamp,
    code_version text
);

CREATE TABLE IF NOT EXISTS pauses (workflow text, action text);

CREATE TABLE IF NOT EXISTS conflict_resolutions (
    action    text,
    key       text,
    effect_id text,
    resolver  text,
    at        mz_timestamp
);

-- Predicted writes, written only after admission's recheck passes. `snapshot` is
-- the world value the prediction was based on.
CREATE TABLE IF NOT EXISTS admitted_writes (
    effect_id     text,
    key           text,
    snapshot      jsonb,
    val           jsonb,
    admitted_at   mz_timestamp,
    observe_until mz_timestamp
);

CREATE TABLE IF NOT EXISTS approval_responses (
    fingerprint text,
    outcome     text,           -- approved | rejected | edited
    note        text,
    approver    text,
    shown       jsonb,
    edited      jsonb,
    at          mz_timestamp
);

CREATE TABLE IF NOT EXISTS rollout (
    workflow       text,
    live           text,
    canary         text,
    canary_percent int,
    drain          bool,
    at             mz_timestamp
);

-- ctx.log entries, one row each, written with the run that logged them.
CREATE TABLE IF NOT EXISTS logs (
    run_id   text,
    workflow text,
    case_id  text,
    step     text,
    level    text,
    msg      text,
    fields   jsonb,
    at       mz_timestamp
);

-- Claims on in-flight invocations (per step). The runtime does not write it.
CREATE TABLE IF NOT EXISTS leases (workflow text, case_id text, step text, holder text, until mz_timestamp);

CREATE INDEX IF NOT EXISTS runs_run_id ON runs (run_id);
CREATE INDEX IF NOT EXISTS runs_case ON runs (workflow, case_id);
CREATE INDEX IF NOT EXISTS intents_run_id ON intents (run_id);
CREATE INDEX IF NOT EXISTS intents_key ON intents (key);
CREATE INDEX IF NOT EXISTS logs_case ON logs (workflow, case_id);
CREATE INDEX IF NOT EXISTS outbox_effect_id ON outbox (effect_id);
CREATE INDEX IF NOT EXISTS outbox_action_key ON outbox (action, key);
CREATE INDEX IF NOT EXISTS admitted_writes_effect_id ON admitted_writes (effect_id);
CREATE INDEX IF NOT EXISTS admitted_writes_key ON admitted_writes (key);
