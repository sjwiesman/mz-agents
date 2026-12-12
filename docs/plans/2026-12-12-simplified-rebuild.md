# A simplified rebuild: agents as transactions in the data plane

Status: proposal. This document designs a smaller successor to mz-workflows. It keeps the idea that worked (a decision is a function of live, consistent data, and its actions are kept in line with it) and drops most of the machinery we built around it.

Three directions shape it:

1. **Data is the only input.** Applications do not send messages to agents: no approvals, signals, events, starts, stops or cancels. An agent's cases and everything it reads come from relations in Materialize.
2. **A static engine.** The engine is a fixed set of tables and views, written once and versioned with the runtime. Nothing is generated from manifests. Changing agent code never changes SQL.
3. **Transaction processing in the data plane.** We follow Frank McSherry's [Transaction Processing in the Data Plane](https://materialize.com/blog/transaction-processing-in-the-data-plane) as closely as we can. A run of an agent is a transaction with a read set and a write set, recorded as rows of an `intents` table. Views decide which runs still hold, what each case wants, and which effects may be sent. The runtime is a sequencer and an I/O executor. It decides nothing.

## 1. What we learned

Each lesson below comes from the history in `PLAN.md`, `docs/sql-deltas.md` and `formal/MODEL.md`, and each one leads to a decision in this design.

| What we built | What it cost | Decision |
|---|---|---|
| Engine SQL generated from manifests (`schema.py`: 12 template markers, `world` arms per relation and column) | A new workflow, action or relation meant a deploy. A deploy drops every view, ends every `SUBSCRIBE`, stops the runtime and rehydrates. Code and schema were coupled, and the generated SQL was hard to review. | Static SQL. Agent-specific inputs come from two **contract views** the user owns, with fixed shapes. Agent-specific configuration is **rows**, not SQL (§4). |
| Messages to cases: `facts` (start, event, stop), signals, `approval_responses`, cancels, operator decisions | They made a second source of truth next to the data. They needed stays, grace, stop semantics, approval fingerprints, queues that showed stale requests (F2, D2), and ordering rules between messages and data. | Dropped. A person's decision is a row in a table the application owns, which the agent reads like any other data (§9). |
| Scopes: steps, `each`, `loop`, checkpoints, `first`, children, retained children | Four kinds of seal, a Sealer loop, `events_since:`, D10, D17 and D18, and most of the formal model's state space. | Dropped. Memoized observations, model turns included, give a re-run most of what steps gave it. Composing agents happens through data: one agent's outputs view can feed another's cases (§9). |
| Ownership, hold, base, acceptance, decided, stands (K3, K4, K7) | 29 derived relations, several of them subtle. Each fix brought a new mutation config. | One rule: a case wants what its **newest done run** declares. Sending something new needs that run to be the latest run and still current (§5.3). |
| The gate: reservations, owners, `released`, `key_holders`, budgets, pauses, `hold_while`, `update=`, conflict resolutions, operator decisions, 9 and then 5 outbox states | Most of the gate's code and proofs. D1 was needed because `INSERT … SELECT` cannot reach `mz_now()` (F1). | Claims and verdicts, decided by a view (§6). Actions must be idempotent under the effect's key. No budgets, pauses, update or operator decisions in v1. |
| Six subscription loops, a sweep and a maintenance timer, each with its own queue and recheck | The latency per hop stayed near 0.5 s after phase 16. Work was done one case at a time. | One **epoch loop**: read a batch at one timestamp, do the I/O, write the batch in one transaction (§7). Frank's numbers come from batching. |
| Rollout, canary, code-version pinning, `rollout plan` | A table, a planner and a read on every run | The code version is a key every run reads. A new version re-runs every open case. Canary is out of scope. |
| Archive tables, export, retention | Four `archive_` tables nobody read | Maintenance deletes. Export is a `SUBSCRIBE` the operator runs. |
| Two engines (SQL and ddir) | Every semantic change was made twice | SQL only. Static SQL makes a later port simpler, because there is one fixed program. |

What we keep, because it was right:

- Every read in a run happens at one timestamp. The run records the value it saw for each key, and a view compares those values with the current ones. That is Frank's `reads.val IS DISTINCT FROM reads.red`, and it was always the core of mz-workflows.
- `maintain` (held while wanted, undone when no longer wanted) and `commit` (sent once, never taken back).
- Observations memoized by (observable, version, arguments), so a re-run asks no model twice for the same thing.
- A stateless endpoint running user code, with the runtime as the only process that talks to Materialize.
- Inserts only. Rows leave only through maintenance deletes, which views define.
- The formal model, much smaller (§10).

## 2. What is dropped

| Dropped | Replacement, if any |
|---|---|
| `Client.start`, `send`, `signal`, `cancel`, `ctx.signal`, `ctx.events`, `Events` | Insert into your own table and read it through the cases or world view |
| `ctx.approval`, approval queues, `Approval` agent entry, LangChain interrupts | An approvals table the application owns, read by the agent (§9) |
| `ctx.step`, `ctx.each`, `ctx.loop`, `ctx.first`, `ctx.child`, `retain=` | Observations for expensive work. Data for composition. |
| `ctx.end`, `keep_open`, case seals, stays, grace, `stop` | A case exists while its row is in the cases view. Debouncing is a temporal filter in that view. |
| `settle=`, `commit_after=`, `commit_at=` | Temporal filters in user views. `commit` for permanence. |
| `update=`, budgets, pauses, `hold_while`, `confirmed`, `revisit`, conflict resolution, `Client.decide` | Undo then redo. Business rules in the body or in views. |
| Non-idempotent actions, the `unknown` operator flow | Actions are idempotent under the effect ID. `unknown` is retried with the same key. |
| Rollout, canary, rollout planner | A new code version re-runs every open case |
| Archive tables, export, `ctx.log` | Maintenance deletes, `SUBSCRIBE`, OpenTelemetry |
| ddir engine, `comparisons/` | Not in v1 |

## 3. The model

**Agent.** A named async function over a `Ctx`, served by an endpoint.

**Case.** A row of the `cases` view: `(agent, case_id, input)`. A case exists while its row exists. When the row leaves, the case wants nothing, and what it maintained is undone. If the row returns, it is the same case again.

**Key.** Everything a body can read is the current value of a text key. Absent is SQL `NULL`.

| Key | Current value |
|---|---|
| `case:<agent>/<case_id>` | The case's input, from `cases` |
| `w:<name>` | A row of the `world` view |
| `obs:<fingerprint>` | An observation's answer, `{ok}` or `{error}` |
| `outcome:<effect_id>` | An effect's outcome once known: `confirmed` with a result, or `failed` with an error |
| `code:<agent>` | The code version serving the agent |
| `time:<ms>` | `true` once logical time reaches `<ms>`, absent before |

**Run.** One execution of the body for a case at one timestamp `read_at`. A run is a transaction in Frank's sense:

- its **read set** is the keys it read with the values it saw (`kind = 'read'`),
- its **write set** is the effects it declares (`kind = 'effect'`) and the observations it asks for (`kind = 'observe'`).

A run ends `done` (it returned), `waiting` (it read a key that is absent and must be present to go on: an observation not yet answered, an outcome not yet known, a time not yet reached), or `failed` (it raised).

**Validity.** A run is *current* while every value in its read set equals the current value of its key. A case is *due* when it has no run, or its latest run is not current. This is the only reason anything re-runs: new data, a new answer, a new outcome, a deadline passed, new code.

**What a case wants.** The effects declared by its newest `done` run. A waiting or failed run declares nothing and withdraws nothing, so a failure leaves standing what the case last decided. This is the safe default the current SDK rules ask for, reduced to one sentence.

**Standing.** A case *stands* when its newest done run is also its latest run and is current. New effects are sent only for standing cases. An effect a case wants but does not stand on is *held*: it is kept, not sent, and not undone.

## 4. The static engine

### 4.1 Contract views (user-owned)

The engine reads user data through two views with fixed names and shapes in the engine schema. The user creates them before `deploy` and may replace them at any time. They are the only place agent-specific SQL lives, and nothing generates it.

```sql
-- One row per case. Membership, debouncing and filtering are ordinary SQL.
CREATE VIEW agents.cases (agent, case_id, input) AS
    SELECT 'refunds', t.ticket_id::text, to_jsonb(t)
    FROM support.tickets t
    WHERE t.status = 'open'
    UNION ALL
    SELECT 'recall_holds', o.order_id::text, jsonb_build_object('sku', o.sku)
    FROM shop.orders o JOIN shop.recalls r USING (sku)
    WHERE mz_now() <= r.lifted_at + INTERVAL '10 minutes';  -- debounce, formerly grace

-- Everything else an agent may read, as key and value.
CREATE VIEW agents.world (key, val) AS
    SELECT 'payments/' || order_id, jsonb_build_object('open_chargeback', open_chargeback)
    FROM billing.payments
    UNION ALL
    SELECT 'approvals/' || ticket_id, jsonb_build_object('outcome', outcome, 'by', approver)
    FROM support.refund_approvals;
```

The SDK's `view(name, key=..., row=...)` declares how the body reads `w:<name>/<key>` and parses the value. `mz-agents contract` prints a starting point for the two views from the endpoint's declarations. It prints them and does not deploy them, so the user owns and reviews the SQL.

Cost: the `world` view turns rows into JSON. The engine joins it with live reads on `key`, so only keys that some live run read take part in the comparison, but the union is still arranged by key. Keep the values narrow: project the columns the agents read, or publish a hash. §11 lists the open question.

### 4.2 Configuration as rows

What the old generator compiled into SQL is now data the runtime writes from the manifest when it starts.

```sql
CREATE TABLE deployments (agent text, code_version text, endpoint text, at mz_timestamp);
CREATE TABLE actions     (action text, undoable bool, at mz_timestamp);
```

### 4.3 Tables

All are insert-only. `at` is a logical timestamp the runtime read before writing. There is one runtime (§7), so stamps are in commit order. This is our version of Frank's monotone transaction IDs.

```sql
CREATE TABLE runs (
    run_id   text,
    agent    text,
    case_id  text,
    seq      bigint,        -- 1, 2, 3, ... per case: the transaction order within a case
    status   text,          -- done | waiting | failed
    output   jsonb,
    error    text,
    read_at  mz_timestamp,
    at       mz_timestamp
);

-- The read set and write set of every run, as in Frank's `intents`.
CREATE TABLE intents (
    run_id  text,
    kind    text,           -- read | effect | observe
    key     text,           -- read: the key; effect: effect:<digest>; observe: obs:<fingerprint>
    val     jsonb           -- read: the value seen (NULL when absent)
                            -- effect: {action, key, args, mode}
                            -- observe: the request
);

CREATE TABLE answers (key text, val jsonb, error text, at mz_timestamp);

-- Effect lifecycle. A row of `claimed` asks the engine for the key; `released` gives it back;
-- `sent` marks that a request may have reached the target.
CREATE TABLE outbox (
    effect_id text,         -- effect:<digest>#<issue>, or undo:<effect_id>
    action    text,
    key       text,
    args      jsonb,
    state     text,         -- claimed | released | sent | confirmed | failed
    result    jsonb,
    error     text,
    claimant  text,         -- agent/case_id that claimed it
    at        mz_timestamp
);
```

### 4.4 Views

The views are a fixed program. These sketches show their shape. The final SQL is fixed in the first phase and checked against the formal model.

```sql
CREATE VIEW latest AS
    SELECT DISTINCT ON (agent, case_id) * FROM runs ORDER BY agent, case_id, seq DESC;

CREATE VIEW decided AS                      -- the newest done run: what the case wants
    SELECT DISTINCT ON (agent, case_id) * FROM runs WHERE status = 'done'
    ORDER BY agent, case_id, seq DESC;

CREATE VIEW live_reads AS                   -- read sets of latest runs of live cases
    SELECT l.agent, l.case_id, l.run_id, i.key, i.val
    FROM latest l
    JOIN agents.cases c USING (agent, case_id)
    JOIN intents i ON i.run_id = l.run_id AND i.kind = 'read';

CREATE VIEW current AS
    SELECT 'case:' || agent || '/' || case_id AS key, input AS val FROM agents.cases
    UNION ALL SELECT 'w:' || key, val FROM agents.world
    UNION ALL SELECT key, val FROM latest_answers
    UNION ALL SELECT 'outcome:' || effect_id, outcome FROM effect_outcomes
    UNION ALL SELECT 'code:' || agent, to_jsonb(code_version) FROM latest_deployments
    UNION ALL SELECT key, 'true'::jsonb FROM live_reads           -- deadlines, by a temporal filter
              WHERE key LIKE 'time:%' AND mz_now() >= substr(key, 6)::numeric::mz_timestamp;

CREATE VIEW stale AS                        -- Frank: reads.val IS DISTINCT FROM reads.red
    SELECT DISTINCT r.agent, r.case_id
    FROM live_reads r LEFT JOIN current c ON c.key = r.key
    WHERE r.val IS DISTINCT FROM c.val;

CREATE VIEW due AS
    SELECT agent, case_id FROM agents.cases c
    WHERE NOT EXISTS (SELECT FROM latest l WHERE l.agent = c.agent AND l.case_id = c.case_id)
    UNION
    SELECT agent, case_id FROM stale;

CREATE VIEW standing AS
    SELECT d.agent, d.case_id, d.run_id
    FROM decided d
    JOIN latest l USING (agent, case_id)
    JOIN agents.cases USING (agent, case_id)
    WHERE d.run_id = l.run_id
      AND NOT EXISTS (SELECT FROM stale s WHERE s.agent = d.agent AND s.case_id = d.case_id);

CREATE VIEW wanted AS                       -- every effect a live case wants, standing or held
    SELECT d.agent, d.case_id, i.key AS digest, i.val,
           EXISTS (SELECT FROM standing s WHERE s.run_id = d.run_id) AS standing
    FROM decided d
    JOIN agents.cases USING (agent, case_id)
    JOIN intents i ON i.run_id = d.run_id AND i.kind = 'effect';

CREATE VIEW open_observations AS            -- answered by the runtime
    SELECT DISTINCT i.key, i.val AS request
    FROM latest l JOIN agents.cases USING (agent, case_id)
    JOIN intents i ON i.run_id = l.run_id AND i.kind = 'observe'
    WHERE NOT EXISTS (SELECT FROM answers a WHERE a.key = i.key);
```

The effect views (`effect_state`, `holders`, `claimable`, `verdicts`, `orphans`) are in §6. Then come the operator views: `conflicts` (two live cases want different effects for one key), `held` (effects wanted and not sent, with the first reason), `failing` (cases whose latest run failed), and `retrying` (effects sent and not yet answered). Last come the maintenance views: `deletable_runs`, `deletable_intents`, `deletable_answers` and `deletable_outbox`.

There are about 20 views in all, against 55 today, and none of them is generated.

## 5. Effects

### 5.1 Declaring

```python
@action(key=lambda r: r.order_id, undo=reverse_refund)
async def refund(r: Refund) -> RefundResult: ...

ctx.maintain(refund, Refund(order_id=..., amount_cents=...))   # held while wanted, undone after
ctx.commit(email, Email(...))                                   # sent once, never undone
```

The SDK writes one `effect` intent per declaration, with key `effect:<digest>`. The digest is a hash of `(action, business key, canonical args, mode)`. The issue is not part of what the SDK computes. The engine numbers the issues (§5.4), so the SDK does not need to know the effect's history.

`ctx.outcome(handle)` reads `outcome:<effect_id>`. A body that needs the result waits on it like any other absent key.

### 5.2 Effect identity and idempotency

The effect ID is `effect:<digest>#<issue>`, and it is the idempotency key sent to the target. An action must be idempotent under it: sending the same ID twice has the effect of sending it once. That is what makes `unknown` unnecessary. A request with no answer is sent again with the same ID, with backoff, until the target answers `confirmed` or `failed`. An action that cannot be idempotent is out of scope for v1.

### 5.3 The rules

1. **Send.** An effect is sent only when a standing case wants it, its key has no other holder, and the runtime's claim for it holds (§6).
2. **Hold.** An effect a live case wants, standing or not, is never undone.
3. **Undo.** A `maintain` effect that is `confirmed`, wanted by no live case, and whose action is undoable is an *orphan*. Its undo `undo:<effect_id>` may be claimed when its claimant case is gone or stands. A standing claimant has decided, at current data, that it no longer wants the effect. An orphan with no undo stays, and is listed.
4. **Commit.** A `commit` effect, once `sent`, is never undone, and its key stays held.
5. **Replace.** Maintaining other args for the same business key is a new digest. It waits for the old effect to be undone, then takes the key. `update=` (change in place) is an open question.

### 5.4 Issues

When the undo of `effect:<d>#<n>` confirms and some live case still wants digest `<d>` (it changed its mind back), the engine offers `effect:<d>#<n+1>`. The issue is the count of confirmed undos of the digest. It is computed in a view from `outbox`, so nothing in the SDK or the protocol carries it.

## 6. The gate in the data plane

`INSERT … SELECT` cannot reach `mz_now()` (F1), so the verdict cannot be read inside the write. As in Frank's design, the write is an intent, and a view decides what it means:

1. **Claim.** In epoch *k*'s write transaction, the runtime inserts a `claimed` row for each effect in `claimable`, a view of the effects that pass rule 1 with no claim yet.
2. **Verdict.** `verdicts` is a view. A claim holds when its effect is still claimable apart from its own claim, and it is the earliest live claim on its `(action, key)`, ordered by `(at, effect_id)`. The order is in the data, so two contenders cannot both win.
3. **Send.** In epoch *k+1*'s read, at a timestamp strictly after the claim committed, the runtime reads `verdicts` for its claims. It writes `sent` and calls `/act` for each claim that holds. For each that does not, it writes `released`.
4. **Answer.** The `/act` answer is written as `confirmed` or `failed` in the next write. No answer means the effect stays `sent` and is retried with the same ID.

Holders of a key are the effects whose newest row is `claimed`, `sent` or `confirmed`, whose undo has not confirmed, and that are not ended. Ended means the effect is `confirmed` or `failed`, and wanted by no live case and claimed by none: its case went away without an undo, or it was committed. Like the old D1, the only window between verdict and send is in the runtime, and it lasts milliseconds. Unlike D1, nothing about who holds a key is decided in the runtime.

## 7. The runtime: one epoch loop

The runtime keeps one `SUBSCRIBE` on a small `work` view: the union of the counts of `due`, `open_observations`, `claimable`, pending claims and `orphans`. It uses the subscription only to wake up. Each wakeup runs one epoch:

```
epoch:
  READ   at one timestamp T (one read transaction, held for the epoch):
         - due cases, up to a batch size, with the current values of the keys
           their latest runs read (the prefetch snapshot)
         - open observations
         - claims written last epoch, with their verdicts
         - claimable effects and undos
  I/O    in parallel, bounded:
         - POST /invoke for the due cases, batched. A body that reads a key outside its
           snapshot returns `needs`, and the runtime reads those keys at T in the same
           held transaction and invokes again (F3)
         - POST /observe for open observations
         - POST /act for claims whose verdict holds
  WRITE  one write transaction:
         - runs and intents
         - answers
         - outbox rows: sent, confirmed, failed, released, and new claims
```

Properties:

- **Batching.** One snapshot timestamp per epoch, one write per epoch. This is where Frank's throughput comes from, and it replaces six loops, each with its own queue, recheck and backoff.
- **Pipelining.** Observations answered in epoch *k* make cases due in epoch *k+1*. A runtime that sees more work right after a write starts the next epoch at once. The old `eager_calls` becomes the default behaviour, not a special case.
- **A single sequencer.** One runtime per engine schema, as today (H2), so stamps are monotone (H6). Several runtimes would need Frank's epoch IDs with a watermark. §11 has the open question.
- **Crash safety.** Memory holds only the epoch in flight. A crash before the write loses nothing but work. A crash after `sent` and before the answer retries with the same ID.

## 8. Endpoint protocol

| Route | Purpose |
|---|---|
| `GET /manifest` | Agents, views (name and parsing only), observables (name, version), actions (name, undoable), code version |
| `POST /invoke` | A batch of `(agent, case_id, read_at, snapshot)`. Each answer is `done`, `waiting`, `failed` or `needs`, with the read set, effects and observation requests |
| `POST /observe` | A batch of observation requests |
| `POST /act` | One effect or undo, with its effect ID as the idempotency key |

What it removes from protocol 1: approvals, children, scopes, events, timers beyond `time:`, `suspended_on`, issue keys, decisions, the rollout keys, and the `before:`, `after:`, `race:`, `events_since:` and `undoable:` keys.

## 9. SDK surface

```python
agent = Agent("refunds")
payments = view("payments", key=str, row=Payment)
approvals = view("approvals", key=str, row=ApprovalRow)

@agent.run
async def handle(ctx: Ctx, ticket: Ticket) -> Remedy:
    if ctx.read(payments, ticket.order_id).open_chargeback:
        return Remedy(kind="reply_only")
    remedy = await ctx.observe(choose_remedy, ticket)          # a model, memoized
    if remedy.kind == "refund":
        ok = ctx.read(approvals, ctx.case_id)                   # a person's answer is data
        if ok is None:
            ctx.commit(ask_for_approval, ApprovalAsk(ticket=ctx.case_id, remedy=remedy))
            return remedy                                       # re-runs when the row appears
        if ok.outcome == "approved":
            ctx.maintain(refund, Refund(order_id=ticket.order_id, amount_cents=remedy.amount_cents))
    return remedy
```

The whole surface:

| Group | Names |
|---|---|
| Declaring | `Agent`, `view`, `observable`, `action`, `Endpoint`, `serve` |
| In a body | `ctx.read`, `ctx.observe`, `ctx.maintain`, `ctx.commit`, `ctx.outcome`, `ctx.now`, `ctx.wait_until`, `ctx.case_id` |
| Errors | `MzAgentsError`, `UsageError`, `ObservableError`, `EffectFailedError`, `RetryableError`, `PermanentError` |
| Testing | `run_once` (in memory), `check_stable`, `Simulation` (real engine, scratch database) |

**Approvals without messages.** The approval request is a `commit` effect, an action that writes a row or opens a ticket in the application's system. The answer arrives as a row in the application's own table, published through `agents.world`. The engine knows nothing about approvals. An approval that no longer applies is no longer read, so it cannot be acted on, and the queue is the application's to show. This replaces the old D2 fix and approval fingerprints.

**Composing agents.** An `outputs` view gives each case's newest done output. Another agent can take its cases from it through `agents.cases`, or read it through `agents.world`. This replaces children. Cycles between agents through data are the user's responsibility, as with any recursive views.

**Agents library.** `run_agent` with `Read`, `Observe`, `Maintain` and `Commit`, built only on the primitives above, as today. Every model turn is an observation, so a re-run replays from recorded turns up to the first turn whose request changed. `Approval` and `Peek` go. `Policy` stays if it can be written as reads. The Anthropic and OpenAI adapters carry over. The LangChain, OpenAI Agents SDK and MCP integrations come back only as needed, without interrupts.

## 10. Formal model

The current model has eight rules, 41 properties and 34 mutation configs, mostly for scopes, seals, ownership levels, the operator, and update. The new model has:

- **State:** `runs`, `intents`, `answers`, `outbox`, the cases relation, the world.
- **Derived:** `latest`, `decided`, `current`, `stale`, `standing`, `wanted`, `holders`, `verdicts`, `orphans`.
- **Rules:** record (a run's write is never refused), send (§5.3 rule 1 with the verdict), answer, undo, maintenance.
- **Properties to keep:** at most one holder per business key; nothing is sent for a case that does not stand; a wanted effect is never undone; a committed effect is never undone; every orphan with an undo is eventually undone; a stable state has no due case and no claimable effect.

We write `MODEL.md`, the TLA+ spec and the Lean file fresh, with mutations for each rule. We do not port the old ones. The record of the old bugs stays in git history.

## 11. Open questions

1. **The world view's cost.** Arranging every row as JSON by key is the price of a static join. Options: require a narrow projection; let `world` publish `(key, version)` and have the runtime fetch values from a second view only for snapshots; or accept per-relation world views as rows of a registry the runtime reads (still static SQL, but one `SUBSCRIBE` per relation). Measure before choosing.
2. **Several runtimes.** Frank's control plane gives out monotone IDs and closes epochs. A shared `epochs` table with one leader could do the same for claims. v1 stays with one runtime.
3. **`update=`.** Undo then redo is simple and correct, but some targets prefer an update in place. Add it only when an example needs it, as a third action method under the same verdict.
4. **Timers.** `time:` keys need a temporal filter over `live_reads`, which reaches `mz_now()`. That is fine in views, but the runtime must never write through a view that reaches one (F1). Check the plan cost.
5. **Hot keys.** Frank's post measures one winner per epoch on a hot key. Our contention is per business key, and is low by design: one case per key. Measure on `examples/` with many cases.
6. **Maintenance of `intents`.** Frank deletes the read sets of committed transactions. Ours are needed while the run is latest. Read sets of superseded runs, and runs older than `decided`, are deleted. Check that no view reads them.

## 12. Plan

| Phase | Deliverable | Exit |
|---|---|---|
| 0 | This design reviewed. The formal model of §10 in TLA+ with mutations | TLC passes, every mutation is violated |
| 1 | `sql/tables.sql`, `sql/views.sql`, `sql/maintenance.sql`, static. Engine tests that write runs and intents by hand, as in Phase 1 of `PLAN.md` | Engine tests pass. Hydration and the cost of `current` are measured |
| 2 | SDK and endpoint (§8, §9), `run_once` and `check_stable` | Protocol vectors and in-memory tests pass |
| 3 | The epoch runtime, `deploy`, `run`, `dev`, `maintain` | `Simulation` tests for re-run on change, undo on leave, commit stays, idempotent retry |
| 4 | Port `refunds`, `entitlements` and `agents/invoices` (approval as data) | Demos pass. Latency per hop and throughput measured against phase 17 |
| 5 | Agents library and model adapters | `run_agent` examples pass on a real model |

Code that can carry over with little change: canonical JSON and fingerprints (`protocol/`), the HTTP endpoint shell, the model adapters, the in-memory test harness, and the shape of the engine test harness.
