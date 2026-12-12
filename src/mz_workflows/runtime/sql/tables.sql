-- mz-workflows engine: durable state.
--
-- `mz-workflows deploy` creates these tables if they are missing and never drops
-- them. All decision logic lives in the views (`views/`), which deploy can drop and
-- rebuild at any time without losing state.
--
-- Write discipline: rows are only ever inserted, never updated. Views read the
-- newest row per identity. The maintenance deletes in maintenance.sql rely on that.
-- Maintenance moves a sealed case's rows to the `archive_` tables, which no view
-- reads.

-- One row per run of a case.
CREATE TABLE IF NOT EXISTS runs (
    run_id       text,
    workflow     text,
    case_id      text,
    version      int,           -- 1, 2, 3, ... per (workflow, case)
    status       text,          -- done | pending | failed
    finished     bool,          -- done, and the case may seal
    output       jsonb,         -- the body's return value (done only)
    error        text,
    reason       text,          -- why this run happened, from due.reason
    suspended_on jsonb,         -- pending only: the keys the body waits on, as a JSON array
    read_at      mz_timestamp,
    at           mz_timestamp,
    code_version text,
    sleeps_until mz_timestamp   -- a timed wait only: the least deadline of the timers it waits on
);

-- Acceptances that are not seals. Scope '': the runtime's Sealer accepted the run, a timed wait, as its
-- case's decision, after a recheck strictly after the run's record found it the latest run, current, of
-- a settled unfinished case. Inserted once per run and never changed; maintenance deletes a case's rows
-- when it archives the case.
CREATE TABLE IF NOT EXISTS accepted (
    run_id text,
    scope  text,
    at     mz_timestamp
);

-- Every effect and child each case has declared in any run, recorded with the run and kept when
-- maintenance deletes the run: `kind` is `effect` (`ref` the effect ID) or `child` (`ref`
-- `<workflow>/<case>` of the child). Undo order and the undo wait read it. Maintenance deletes a case's
-- rows when it archives the case.
CREATE TABLE IF NOT EXISTS declared (
    workflow text,
    case_id  text,
    kind     text,
    ref      text
);

CREATE TABLE IF NOT EXISTS intents (
    run_id   text,
    kind     text,              -- read | peek | effect | child | scope
    key      text,              -- read and peek: the protocol key (a peek is a `row:` key that is no premise); effect: effect:<id>; child: child:<wf>/<case>;
                                -- scope: scope:<scope>
    val      jsonb,             -- read and peek: value seen, SQL NULL if absent;
                                -- effect: {action, key, args, issue, value};
                                -- child: {workflow, case_id, input};
                                -- scope: {output, input} of a step or iteration that ended in the run
    ref      text,              -- effect: effect_id; race read: the raced key
    fire_at  mz_timestamp,      -- after: and race: reads
    ready_at mz_timestamp,      -- effect: end of its settle window, kept from the previous run while the
                                -- same effect is emitted continuously
    scope    text               -- the step or iteration it was made in, SQL NULL for the body itself
);

-- Questions a run asks: of an observable or a person. A person's request is
-- written again when what the reviewer is shown changes, and the newest row
-- per fingerprint is the one shown.
CREATE TABLE IF NOT EXISTS requests (
    workflow     text,
    fingerprint  text,
    kind         text,          -- observe | person
    request      jsonb,         -- observe: {case, ...the call request}
                                -- person: {case, name, queue, show, material}
    at           mz_timestamp,
    code_version text
);

CREATE TABLE IF NOT EXISTS results (
    fingerprint text,
    result      jsonb,
    error       text,
    at          mz_timestamp,
    expires_at  mz_timestamp    -- an observable's expire_after_ms: the call reopens at this instant
);

-- What applications and operators tell a case, stamped with logical times:
--   start   the case exists, with `payload` as its input (SQL NULL for none)
--   stop    the case ends as if its row left, unless it already ended with
--           `ctx.end`: the effects it and the children only it reaches
--           declared and did not commit are orphans
-- `name` is unused.
CREATE TABLE IF NOT EXISTS facts (
    workflow text,
    case_id  text,
    kind     text,              -- start | stop
    name     text,
    payload  jsonb,
    at       mz_timestamp
);

-- Events sent to a case, as their senders wrote them. An event is identified
-- by (producer, seq): `producer` names one sender and `seq` counts its events
-- from 1, so a sender's events are ordered by `seq`. `at` is when it was sent.
-- No body reads this table: an event is read once it is published.
CREATE TABLE IF NOT EXISTS event_inbox (
    workflow text,
    case_id  text,
    name     text,
    producer text,
    seq      bigint,
    payload  jsonb,
    at       mz_timestamp
);

-- The published events, written by the runtime alone. `n` is the event's
-- position in the stream (workflow, case_id, name), counted from 1 with no
-- gaps, and `at` is when it was published. A stream only grows at its end, and
-- its positions are stamped in the order they were written.
CREATE TABLE IF NOT EXISTS event_positions (
    workflow text,
    case_id  text,
    name     text,
    producer text,
    seq      bigint,
    n        bigint,
    at       mz_timestamp
);

-- Immutable objects by content ID (protocol §3.4), as runs report them: the
-- nodes and roots of the Histories workflows store. `body` is the object's
-- exact JSON text, references in wire form. An ID has one body, so a row
-- written twice is the same row.
CREATE TABLE IF NOT EXISTS objects (
    oid  text,
    body text,
    at   mz_timestamp
);

-- The references of each object, for maintenance: an object is kept while a
-- kept owner reaches it.
CREATE TABLE IF NOT EXISTS object_edges (
    parent text,
    child  text
);

-- The objects a run or a request references directly: `owner` is a run ID or
-- a request fingerprint.
CREATE TABLE IF NOT EXISTS object_roots (
    owner text,
    oid   text
);

-- The transition records of each `ctx.fold` a run reached: `oid` is the root
-- of a History of them. The next run of the case is sent its newest run's, and
-- may reuse them. Rooted in `object_roots` under the run.
CREATE TABLE IF NOT EXISTS run_folds (
    run_id text,
    fold   text,
    oid    text
);

-- The stays of the rows of case relations, one row per event, written by the
-- runtime from `stay_changes`: `arrive` when a row enters its relation (stay
-- n, numbered from 0 per row), `leave` when it leaves, `back` when it returns
-- before its workflow's grace has passed, `depart` once the grace passed.
CREATE TABLE IF NOT EXISTS stays (
    workflow text,
    row_key  text,
    n        int,
    event    text,              -- arrive | leave | back | depart
    at       mz_timestamp
);

-- Committed effects, and nothing else makes an effect committed. The runtime
-- writes a row when the gate admits an effect a standing run declares with
-- `ctx.commit`, and for each `commit_due` row: a conversion, or a maintained
-- effect whose commit time passed.
CREATE TABLE IF NOT EXISTS commitments (
    effect_id    text,
    obligation   text,          -- the commit's obligation, SQL NULL for a commit time
    issue        int,           -- which issue of the obligation it is
    effect_issue int,           -- the effect's own issue, as its ID was computed
    at           mz_timestamp
);

-- States: admitted | released | attempting | confirmed | failed | unknown |
-- compensated. `admitted` is a reservation until the runtime's recheck passes,
-- and `released` withdraws it and frees the key. `compensated` is written for an
-- effect when the effect that `compensates` it confirms, and frees its key too.
-- `owner` is the runtime that wrote the row. A `released` row ends only the
-- reservation of its own owner. `retired` marks the row maintenance writes for
-- a `confirmed` or `failed` effect once every case that declared it is
-- archived: a copy of its newest row that keeps its outcome readable, frees
-- its key (its cases ended), and is never an orphan. Its earlier rows move to the archive.
CREATE TABLE IF NOT EXISTS outbox (
    workflow     text,
    effect_id    text,
    action       text,
    key          text,
    args         jsonb,
    state        text,
    error        text,
    result       jsonb,         -- confirmed and compensated: what the action body returned
    compensates  text,          -- the effect ID this effect undoes, on every row of a compensating effect
    owner        text,
    at           mz_timestamp,
    code_version text,
    retired      bool,
    replaces     text,          -- first `attempting` row of an update: the effect it replaces
    ended        jsonb          -- first `attempting` row: the ended effects of its (action, key) at admission
);

-- Seals. Scope '' is the case seal: `reserved` by the runtime's Sealer, then
-- `sealed` with the finishing run's output and the case's input once a strictly later recheck finds
-- that run still valid, else `released`. A sealed case is over for good. A scope that names a step or
-- iteration (`step:...`, `each:...`, nested ones joined by `/`) is sealed the same way, with the
-- output and identity input of the run that ended it, once a later recheck finds the reads made in
-- it still current. It holds while some run of the case reaches it. Scope
-- `timer:<read key>` is a deadline, `sealed` with its `fire_at` when a run first
-- records the timed read, and again whenever a run records a different one. A
-- case seal of a child that every parent declares with `retain=` has
-- `expires_at`: from then on its `result:case:` key is absent, and maintenance
-- archives the case.
CREATE TABLE IF NOT EXISTS seals (
    workflow text,
    case_id  text,
    scope    text,
    run_id   text,
    output   jsonb,
    input    jsonb,             -- case scope: the case's input as the sealed run read it; step or
                                -- iteration: the input its identity was checked against
    state    text,              -- reserved | sealed | released
    owner    text,              -- the runtime that wrote the row
    fire_at  mz_timestamp,      -- timer scopes only
    at       mz_timestamp,
    expires_at mz_timestamp     -- sealed case scope of a retained child only
);

CREATE TABLE IF NOT EXISTS pauses (workflow text, action text);

CREATE TABLE IF NOT EXISTS conflict_resolutions (
    action    text,
    key       text,
    effect_id text,
    resolver  text,
    at        mz_timestamp
);

-- Operators' decisions on `unknown` effects, written once by `Client.decide`
-- while the effect is `unknown`. `choice` is `done` (the write is at the
-- target, with the `result` the action would have returned), `reissue` (send
-- it again under its next issue, which the key is yielded to) or `abandon`.
CREATE TABLE IF NOT EXISTS decisions (
    effect_id  text,
    choice     text,           -- done | reissue | abandon
    result     jsonb,
    decided_by text,
    note       text,
    at         mz_timestamp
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
    level    text,
    msg      text,
    fields   jsonb,
    at       mz_timestamp
);

-- Cold storage: the rows of archived cases, each with the time maintenance
-- moved it. No view reads these tables.
CREATE TABLE IF NOT EXISTS archive_runs (
    run_id       text,
    workflow     text,
    case_id      text,
    version      int,
    status       text,
    finished     bool,
    output       jsonb,
    error        text,
    reason       text,
    suspended_on jsonb,
    read_at      mz_timestamp,
    at           mz_timestamp,
    code_version text,
    sleeps_until mz_timestamp,
    archived_at  mz_timestamp
);

CREATE TABLE IF NOT EXISTS archive_intents (
    run_id      text,
    kind        text,
    key         text,
    val         jsonb,
    ref         text,
    fire_at     mz_timestamp,
    ready_at    mz_timestamp,
    scope       text,
    archived_at mz_timestamp
);

CREATE TABLE IF NOT EXISTS archive_outbox (
    workflow     text,
    effect_id    text,
    action       text,
    key          text,
    args         jsonb,
    state        text,
    error        text,
    result       jsonb,
    compensates  text,
    owner        text,
    at           mz_timestamp,
    code_version text,
    retired      bool,
    replaces     text,
    ended        jsonb,
    archived_at  mz_timestamp
);

CREATE TABLE IF NOT EXISTS archive_seals (
    workflow    text,
    case_id     text,
    scope       text,
    run_id      text,
    output      jsonb,
    input       jsonb,
    state       text,
    owner       text,
    fire_at     mz_timestamp,
    at          mz_timestamp,
    expires_at  mz_timestamp,
    archived_at mz_timestamp
);

-- Every manifest ever deployed, one row per manifest hash. The hash covers the
-- build, so two builds of one code version are two rows.
CREATE TABLE IF NOT EXISTS deployed_manifests (
    hash         text,
    code_version text,
    manifest     text,          -- the manifest as JSON
    at           mz_timestamp
);

-- The deployed set after each deploy or retire: the hashes of the manifests
-- whose workers the runtime accepts. The newest row is the current set.
CREATE TABLE IF NOT EXISTS deployed_sets (
    hashes jsonb,               -- an array of manifest hashes
    at     mz_timestamp
);

-- The format of this engine's tables, written by the first deploy. Code reads
-- an engine only in its own format (ENGINE_FORMAT in runtime/deploy.py).
CREATE TABLE IF NOT EXISTS engine_format (
    format int,
    at     mz_timestamp
);

CREATE INDEX IF NOT EXISTS runs_run_id ON runs (run_id);
CREATE INDEX IF NOT EXISTS runs_case ON runs (workflow, case_id);
CREATE INDEX IF NOT EXISTS intents_run_id ON intents (run_id);
CREATE INDEX IF NOT EXISTS intents_key ON intents (key);
CREATE INDEX IF NOT EXISTS logs_case ON logs (workflow, case_id);
CREATE INDEX IF NOT EXISTS declared_ref ON declared (ref);
CREATE INDEX IF NOT EXISTS requests_fingerprint ON requests (fingerprint);
CREATE INDEX IF NOT EXISTS outbox_effect_id ON outbox (effect_id);
CREATE INDEX IF NOT EXISTS outbox_action_key ON outbox (action, key);
CREATE INDEX IF NOT EXISTS event_inbox_stream ON event_inbox (workflow, case_id, name);
CREATE INDEX IF NOT EXISTS objects_oid ON objects (oid);
CREATE INDEX IF NOT EXISTS run_folds_run ON run_folds (run_id);
CREATE INDEX IF NOT EXISTS event_positions_stream ON event_positions (workflow, case_id, name);
