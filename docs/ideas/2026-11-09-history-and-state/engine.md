# The engine angle: make the expensive things cheap underneath

The losses in the comparison (S5, S6, S7, and the S2 policy hazard) are blamed on the model: every read is a premise, and a step replays from the top. Half of that cost is not the model. It is how the engine stores read sets, ships snapshots, drives chains of dependent calls, and forgets. This proposal keeps the five-sentence model and attacks the engine. Where an exception to the model is needed, it is expressed through a mechanism the engine already has (`frozen`), so the exception costs no new machinery.

Baseline numbers used throughout. S6 at 200 pages of 20 invoices: one page as `current` renders it (`{"result": {"invoices": [...], "next_cursor": "..."}, "error": null}`) is about 1.3 KB. Figures in parentheses are for 20 KB pages, the size NOTES.md used. Today's measured run: 202 runs, 20,705 intent rows, 149 s, about 0.7 s per page.

What today costs for S6, derived from `invoker.py` and `tables.sql`:

| Quantity | Today |
|---|---|
| Runs | 202 |
| Intent rows | 20,705 |
| Bytes written to `intents` (run k records k-1 page values) | 20,100 pages x 1.3 KB = 26 MB (400 MB) |
| Bytes fetched from `current` by `_fetch` (every warm key, every run) | 26 MB (400 MB) |
| Bytes shipped to the endpoint in snapshots | 26 MB (400 MB) |
| Page folds executed in the endpoint | 20,100 |
| Resident in Materialize arrangements until maintenance deletes stale runs | up to 26 MB (400 MB) |

Three of those rows are engine overhead with no semantic content. The read values in `intents` are copies of values `current` already holds. The warm fetch re-reads keys whose values the engine knows have not changed, because `rollback` is literally that comparison. The snapshot ships them again.

## Materialize facts the ideas rest on

- Every index, `DISTINCT ON`, `GROUP BY` and join input is an arrangement held in memory on the cluster. Rows cost memory until they are deleted from the base table, not until a view stops selecting them. `latest` arranges every row of `runs`, `effect_state` every row of `outbox`.
- Temporal filters (`mz_now() >= col`) may appear only in `WHERE`, so time enters views as predicates, never as values. The engine already uses this for timers, settle, budgets and observe windows.
- `WITH MUTUALLY RECURSIVE` is available and bounded by iteration count. The engine uses it for `cases`, `ancestors` and `rollback`.
- A transaction may read or write, not both. Every reserve-then-recheck and every "fetch then insert" in the runtime has a window, and the design already lives with it.
- `SUBSCRIBE` is for a few global views, not one per case.
- Table functions such as `jsonb_array_elements` work in `FROM` with lateral references, jsonb path operators (`#>`, `#>>`) accept a `text[]` from a column, and `digest(text, 'sha256')` is available. A cast error inside a view errors the whole view, so every cast on user data needs a `jsonb_typeof` guard.
- `RETAIN HISTORY` is not used.

## Considered first: incremental re-execution

The brief asks whether a step could resume after the first changed read rather than from the top. For opaque Python the answer is no, and it is worth being precise about why, because the sound version is one of the ideas below.

A coroutine's state at an `await` cannot be serialized. The only durable form of "where the step was" is a value: the result of everything computed so far. Three ways exist to record such a value.

1. **Memo a derived value.** `ctx.tool(fold_step, acc, page)` already does this today: the tool body is a pure function, its result is recorded under a content hash, and no round trip repeats it. It shrinks what a replay computes but not what it reads. Run k still touches k memo keys to find the chain's end, so rows stay quadratic. Bytes shrink from page size to accumulator size.
2. **Split the step at awaits into sub-steps.** Steps are static, pagination is dynamic. Rejected in NOTES.md for the right reason.
3. **Let the engine resolve the chain.** When the next key is a function of the previous value and the function is declared (a path into the result), Materialize can walk the chain itself, as `open_calls` already finds the next unanswered call. The step then reads one key, the head of the chain. This is idea B.

So "re-run only the suffix" becomes "make the prefix one key". The rest of the replay cost (CPU on a warm snapshot) is already cheap, as the paper's §7 says. What is not cheap is the snapshot, the intent rows and the fetch, which idea A addresses.

## Idea A. Read sets as deltas, snapshots as deltas

### Concept

A (case, step)'s read set is a relation keyed by (workflow, case, step, key), maintained by delta, not a fresh copy per run. Recorded reads carry a digest of the value, not the value, when the value is larger than a threshold. Validation, the warm fetch and the snapshot delivery are one join, `warm`, so Materialize computes what changed and the runtime moves only that.

### API

No user-facing change. S6 keeps its loop and gets the numbers below. S5 keeps its shape. The only visible effect is the removal of the `ReadSetTooLarge` cliff for steps with many small reads, since rows and bytes no longer grow with the number of runs.

```python
@wf.step
async def build(ctx: Ctx, req: StatementRequest) -> Statement:
    await ctx.sleep_until(month_end(req.month), name="month-closed")
    totals: dict[str, int] = defaultdict(int)
    cursor: str | None = None
    while True:
        page = await ctx.tool(list_page, req.customer_id, cursor)   # unchanged
        ...
```

### Engine

**Intents.** `intents` gains `digest bytea`. A `read` row is written only when the key is new to the (case, step) or its digest differs from the newest recorded row for that key. A key the previous run read and this run did not gets a tombstone row of kind `unread`. Rows carry `workflow, case_id, step, version` so the newest row per key needs no join through `runs`.

```sql
-- The latest run's read set, reconstructed from deltas: the newest row per key up to that run.
CREATE VIEW read_set AS
SELECT * FROM (
    SELECT DISTINCT ON (i.workflow, i.case_id, i.step, i.key) i.*, l.run_id AS live_run
    FROM intents i
    JOIN latest l USING (workflow, case_id, step)
    WHERE i.kind IN ('read', 'unread') AND i.version <= l.version
    ORDER BY i.workflow, i.case_id, i.step, i.key, i.version DESC)
WHERE kind = 'read';

-- One join serves validation, the due reason and the snapshot delta.
CREATE VIEW warm AS
SELECT rs.workflow, rs.case_id, rs.step, rs.live_run AS run_id, rs.key, rs.val AS seen,
       eff.val AS val,
       CASE WHEN rs.digest IS NOT NULL
            THEN rs.digest IS DISTINCT FROM digest(eff.val::text, 'sha256')
            ELSE rs.val IS DISTINCT FROM eff.val END AS changed
FROM read_set rs
LEFT JOIN effective eff          -- frozen, else current: the own-writes plan's effective value
       ON (eff.workflow, eff.case_id, eff.step, eff.key) = (rs.workflow, rs.case_id, rs.step, rs.key);

CREATE INDEX warm_step ON warm (workflow, case_id, step);

CREATE VIEW rollback AS SELECT DISTINCT run_id FROM warm WHERE changed;
```

`due`'s reason arm becomes `SELECT ... FROM warm WHERE changed`, which removes the duplicated `CASE` expression that `03_current.sql` and `04_agenda.sql` carry today. The digest is computed on the `current` side inside the join, so no arrangement grows by 32 bytes per world row. If profiling shows the digest dominating, move it into `current` as a column.

**Runtime.** `_fetch` reads `SELECT key, val FROM warm WHERE (workflow, case_id, step) = (...) AND (changed OR val IS NULL)` at `read_at`, plus input keys and `wants`. Unchanged keys are not fetched. `_record` diffs the response's read keys against the previous read set's digests (it has the snapshot text, and digests are cheap) and writes only deltas and tombstones.

**Protocol.** The invoke request carries `base: <read-set digest of the previous invocation of this (case, step)>`, `values` for changed and new keys, and `same: [keys]` for the rest. The endpoint keeps a bounded content-addressed cache keyed by (workflow, case, step) holding the last snapshot it saw. A cache miss, including a cold endpoint, answers `needs: all`, which is one extra round, and then the runtime sends the full snapshot. The cache is never authority. The runtime's `read_at` values and digests are. The endpoint stays stateless in the sense that matters: losing the cache costs a round, never correctness.

### S6 numbers under A

| Quantity | Today | A |
|---|---|---|
| Runs | 202 | 202 |
| Intent rows | 20,705 | about 410 (per page: one key goes absent to present, one new absent key) |
| Bytes written to `intents` | 26 MB (400 MB) | about 50 KB |
| Bytes fetched from Materialize | 26 MB (400 MB) | about 0.5 MB (8 MB): two changed rows per run |
| Bytes shipped to the endpoint | 26 MB (400 MB) | about 0.3 MB (4 MB) |
| Wall time | 149 s | about the same |

Wall time does not move. The 0.7 s per page is two cycles (a Caller cycle and an invocation cycle) through subscriptions, HTTP and a write transaction, not bytes. A is a constant-factor fix for every scenario, and it is a prerequisite for anything that re-runs often with a large read set. It does not change S6's shape.

### Solves and does not solve

Solves: snapshot bytes, intent bytes, warm-fetch bytes, the duplicated validation expression, and the quadratic storage in S5's current design (each `converse` run rewrites every child intent today, so a 50-message conversation writes about 12 MB of child intents over its life, under A it writes each once).

Does not solve: run counts, latency, the S2 policy hazard, S7.

### Costs, breaks, risks

- `read_set` is a `DISTINCT ON` over `intents`, the same arrangement shape as today's `live_intents` join, so memory is the same order and smaller in bytes.
- Digest comparison changes "recorded reads are exact" to "exact up to a sha256 collision". The `frozen` path still stores values, because it must serve them.
- `stale_runs` maintenance changes: a superseded run's delta rows are needed by `read_set` until a newer row for the same key exists. Maintenance deletes a read row when a newer row for its (case, step, key) exists, instead of deleting by run.
- The endpoint cache is new protocol surface and a new way for an SDK in another language to be wrong. The conformance vectors need a delta case.
- Risk: medium-low. The pieces are mechanical, and the read-rounds plan already argued for `warm`.

## Idea B. Scans: the engine walks chains and maintains folds

### Concept

A **scan** is a chain of tool calls where each call's argument is a declared path into the previous result, plus a **fold** over the results, maintained by Materialize as a view. The step declares the scan once and reads one key, `scan:<id>`, which is absent until the chain ends and then holds the fold's value. The engine's `open_calls` view finds the next page the way it finds any unanswered call. Each page is fetched once, recorded once, and never shipped to the step.

The scan is an instance of the paper's table in §3.4: a key, a writer (the Caller), and a rule for when it changes (once, when the chain ends). No new sentence in the model.

### API

```python
pages = wf.scan("invoices", tool=list_page, next="next_cursor",
                fold=Sum(over="invoices", value="total_cents", by="currency"))

@wf.step
async def build(ctx: Ctx, req: StatementRequest) -> Statement:
    await ctx.sleep_until(month_end(req.month), name="month-closed")
    result = await ctx.scan(pages, req.customer_id, start=None)      # one key, present when the chain ends
    lines = "\n".join(f"{cur}: {cents / 100:.2f}" for cur, cents in sorted(result.acc.items()))
    ctx.act(send_mail, Email(ref=ctx.key, purpose="statement", customer_id=req.customer_id,
                             subject=f"Your statement for {req.month}", body=lines))
    ctx.finish()
    return Statement(pages=result.pages, totals_cents=result.acc)
```

`wf.scan` is a declaration, so it is in the manifest. `ctx.scan` declares an instance with concrete arguments, identified by `H("scan", {workflow, case, name, args, start})`, memoized per case like a call. The tool's last positional argument is the cursor. `next` is a path into the result. `None` at that path ends the chain. The reducer family is closed and data driven: `Sum`, `Count`, `Min`, `Max`, `Last`, `Collect`, each over a path, optionally grouped by a path. A step that wants partial results reads `scan:<id>/progress`, which is present from the first page and changes per page, and re-runs per page by choice.

For the second scenario, S5, the fold is over events rather than tool results. The transcript is the accumulator and Materialize maintains it as it already maintains `events:` (a `jsonb_agg` over an append-only table). A step may declare an event on a case, provisionally like every declaration, and a finished case's declarations are fixed:

```python
@chat.step
async def converse(ctx: Ctx, convo: Conversation) -> int:
    asked = ctx.events("message")                    # user messages, from Client.send
    answered = ctx.events("reply")                   # assistant replies, declared by turns
    if len(answered) < len(asked):                   # one turn in flight at a time
        i = len(answered)
        await ctx.child(turn, f"{ctx.key}#{i}", TurnInput(conversation=ctx.key, customer_id=convo.customer_id, index=i))
    return len(answered)

@turn.step
async def answer(ctx: Ctx, t: TurnInput) -> TurnResult:
    asked = ctx.events("message", case=(chat, t.conversation))[: t.index + 1]
    answered = ctx.events("reply", case=(chat, t.conversation))[: t.index]
    history = [SYSTEM, *interleave(asked, answered)]
    ...  # the model loop as today
    ctx.emit(chat, t.conversation, "reply", {"index": t.index, "text": reply})
    ctx.act(send_mail, ...)
    ctx.finish()
    return TurnResult(reply=reply)
```

The child's input is three scalars. History is stored once, as events, and the `events:` key is the fold. A message that arrives while a turn is in flight changes the key, the child re-runs, slices the same prefix, hits the ledger for every model call and records one cheap run. Idea C removes even that.

### Engine

**Tables.** `scan_pages(scan_id, n, cursor jsonb, result jsonb, error text, at)`, append-only, written by the Caller. `intents` gets kind `scan` with `key = 'scan:<id>'`, `ref = scan_id`, `val = {name, tool, args, start, next, fold}`. For S5, kind `event` with `val = {workflow, case_id, name, payload}`, and the `events:` arm unions `events` rows with `event` intents of latest done or pending runs.

**Views.**

```sql
CREATE VIEW live_scans AS
SELECT i.ref AS scan_id, i.workflow, i.case_id, i.step, i.val ->> 'tool' AS tool, i.val -> 'args' AS args,
       i.val -> 'start' AS start, (i.val ->> 'next')::text[] AS next_path, i.val -> 'fold' AS fold
FROM live_intents i WHERE i.kind = 'scan';

-- The newest page of each live scan and the cursor it points at.
CREATE VIEW scan_frontier AS
SELECT DISTINCT ON (p.scan_id) p.scan_id, p.n, p.error, p.result #> s.next_path AS next
FROM scan_pages p JOIN live_scans s USING (scan_id)
ORDER BY p.scan_id, p.n DESC;

-- The one page each unfinished scan needs. An arm of open_calls, kind 'page'.
CREATE VIEW open_pages AS
SELECT s.scan_id, s.workflow, s.tool, s.args, 0 AS n, s.start AS cursor
FROM live_scans s
WHERE NOT EXISTS (SELECT FROM scan_pages p WHERE p.scan_id = s.scan_id)
UNION ALL
SELECT s.scan_id, s.workflow, s.tool, s.args, f.n + 1, f.next
FROM scan_frontier f JOIN live_scans s USING (scan_id)
WHERE f.error IS NULL AND f.next IS NOT NULL AND jsonb_typeof(f.next) <> 'null';

-- Reducers are data driven: one view per kind, paths from the declaration. Guards keep
-- a bad element from erroring the view.
CREATE VIEW scan_sum AS
SELECT p.scan_id, e.elem #>> (s.fold ->> 'by')::text[] AS grp,
       sum(CASE WHEN jsonb_typeof(e.elem #> (s.fold ->> 'value')::text[]) = 'number'
                THEN (e.elem #> (s.fold ->> 'value')::text[])::numeric END) AS total
FROM scan_pages p
JOIN live_scans s USING (scan_id)
CROSS JOIN LATERAL jsonb_array_elements(p.result #> (s.fold ->> 'over')::text[]) AS e(elem)
WHERE s.fold ->> 'kind' = 'sum' AND p.error IS NULL
GROUP BY p.scan_id, grp;

-- current_base arms. The scan key appears once, when the chain ends or a page fails.
UNION ALL SELECT 'scan:' || f.scan_id,
                 jsonb_build_object('pages', f.n + 1, 'acc', a.acc, 'error', f.error), NULL::mz_timestamp
          FROM scan_frontier f
          LEFT JOIN (SELECT scan_id, jsonb_object_agg(grp, total) AS acc FROM scan_sum GROUP BY scan_id) a
                 USING (scan_id)
          WHERE f.error IS NOT NULL OR f.next IS NULL OR jsonb_typeof(f.next) = 'null'
UNION ALL SELECT 'scan:' || f.scan_id || '/progress', jsonb_build_object('pages', f.n + 1, 'acc', a.acc), NULL
          FROM scan_frontier f LEFT JOIN (...) a USING (scan_id);
```

**Runtime.** The Caller handles `open_pages` rows: call the tool with `args` plus the cursor, insert one `scan_pages` row. A crash between the call and the insert repeats the call, under assumption 4 (tools are safe to repeat), exactly as a tool call is repeated today. Nothing else changes. The Invoker sees a step pending on `scan:<id>` and re-runs it when the key appears.

**Maintenance.** `scan_pages` of a scan no live run declares and whose case is finished are deleted with the case. A scan the step stopped declaring (different arguments on a re-run) leaves `open_pages` at once and its pages are deleted after the case retires.

**Tier 2, if needed later.** A Python fold `(acc, page) -> acc` run by the Caller through a `/fold` route, pure and memoized by (scan_id, n), with the accumulator recorded per page. It generalizes to any reducer, costs one route and a second insert per page, and lets raw pages be dropped once folded. The seven scenarios do not need it.

### S6 numbers under B

| Quantity | Today | B |
|---|---|---|
| Runs | 202 | 3 (pending on the timer, pending on the scan, done) |
| Intent rows | 20,705 | about 12 |
| Bytes written to `intents` | 26 MB (400 MB) | about 2 KB |
| Bytes shipped to the endpoint | 26 MB (400 MB) | about 3 KB |
| Pages stored | 200 in `results`, 260 KB (4 MB) | 200 in `scan_pages`, 260 KB (4 MB) |
| Folds executed in the endpoint | 20,100 | 0 |
| Materialize arrangement memory per in-flight scan | 26 MB of stale intents until maintenance | about 0.6 MB: the pages arrangement for the frontier, plus the reducer's input (4,000 elements at about 80 B) |
| Wall time | 149 s | about half, estimated: one Caller cycle per page instead of a Caller cycle plus an invocation cycle. The chain is inherently sequential. |

At 1,000 concurrent in-flight statements the reducer input arrangements hold about 600 MB. That is the honest limit of a view-maintained fold over raw elements. Tier 2 reduces it to 200 partial rows per scan.

### Solves and does not solve

Solves: S6's shape (difficulty 3 to 1, and the code is shorter than DBOS's), "accumulators cannot be checkpointed" (the accumulator is a view, nothing to checkpoint), the snapshot-size cliff for scans, and S5's quadratic child input (history as events).

Does not solve: S2, S7, own writes. A scan over a cursor API whose next cursor is not a path into the result (for example, a computed offset) needs Tier 2 or a tool wrapper that returns the cursor. Partial results are opt-in and cost a re-run per page.

### Costs, breaks, risks

- Reactive strengths are untouched. A re-run that declares the same scan continues it. A re-run that declares a different one withdraws the old chain inside a Caller cycle.
- Guarantees are untouched. The scan key is an immutable recorded result like `result:<fp>`. The at-least-once tool call on a crash is the existing assumption 4.
- New surface: one table, one intent kind, five views, a Caller arm, a protocol declaration with its hash in the conformance vectors, `wf.scan`, `ctx.scan`, and for S5, `ctx.emit` with `event` intents in the `events:` arm.
- The reducer family is closed. That is the point. A fold Materialize cannot express is Tier 2.
- Casts on user data inside views must be guarded. One unguarded cast and the view errors for every scan on the cluster. Deploy should refuse a reducer declaration without a typed path.
- Risk: medium. The SQL is ordinary. The protocol and SDK work is the bulk.

## Idea C. Validate only what matters: three grades of read

### Concept

A read today has one grade: validate the whole value, forever. Two more grades fit the existing effective-value mechanism from the own-writes plan without new views.

- **Predicate read.** The step records a decision-relevant projection of the value, a comparison from a closed family, and validation compares the projection. A policy limit moving from 500 to 450 re-runs only the cases whose amount lies between.
- **Pinned read.** The step declares that a read, once present, is fixed for this (case, step): at first read (`pin=True`) or when this step's first effect is admitted (`pin="acted"`). The engine writes a `frozen` row, the same row admission writes for `Writes` keys. The step re-reads the pinned value and validation compares against it, so the read never rolls back. "Acted" is the S2 contract: live while deciding, fixed once money moved.

The paper's last sentence changes by one clause: "for keys its own effects changed, or that it pinned, it keeps reading what it decided on."

### API

S2 under C, `decide` only:

```python
@wf.step
async def decide(ctx: Ctx, t: Ticket) -> Outcome:
    if need(ctx.read(payment_state, t.order_id, into=Chargeback)).open_chargeback:   # live, by design
        return out("chargeback")
    order = need(ctx.read(orders, t.order_id, into=OrderRow, pin="acted"))          # fixed once refunded
    remedy = await ctx.model(remedy_prompt(t, order), output=Remedy)
    if remedy.kind != "refund" or not 0 < remedy.amount_cents <= order.total_cents:
        return out("reply_only")
    # Live until the refund is admitted, so a policy change still re-decides waiting cases.
    # Re-runs only when the comparison flips, not on every edit to the row.
    over_limit = ctx.where(policy, None, "auto_limit_cents", "<", remedy.amount_cents, pin="acted")
    if over_limit:
        decision = await ctx.approval(...)
        if decision.outcome != "approved":
            return out("declined", remedy.amount_cents)
    try:
        await ctx.confirmed(ctx.act(refund, Refund(order_id=t.order_id, amount_cents=remedy.amount_cents)))
    except EffectFailedError:
        return out("refund_failed", remedy.amount_cents)
    return out("refunded", remedy.amount_cents)
```

Lowering the limit during the 120-day window no longer re-asks approval for a paid refund, and a chargeback still reaches the step through the live flag. The 1,000 waiting cases of the S1 rollout question still re-run on a limit change, but only those whose amount crosses the new limit.

S5 under C: the single looping step from `examples/assistant` becomes safe, with no child per message. Pins carry a tag so each turn fixes its own view of the order:

```python
@chat.step
async def converse(ctx: Ctx, convo: Conversation) -> int:
    history = [SYSTEM]
    for i, m in enumerate(ctx.events("message")):
        history.append(ChatMessage(role="user", content=m["text"]))
        reply = FALLBACK
        for _ in range(MAX_TURNS):
            step = await ctx.model(history, output=ModelTurn)         # ledger hit on every replay
            if step.answer is not None:
                reply = step.answer
                break
            if step.tool == "lookup_order" and step.tool_arg:
                row = ctx.read(orders, step.tool_arg, into=OrderSummary, pin=f"turn:{i}")   # as of this turn
                result = row.model_dump_json() if row and row.customer_id == convo.customer_id else "no such order"
            elif step.tool == "track_shipment" and step.tool_arg:
                result = await ctx.tool(track_shipment, step.tool_arg)   # kept for the case already
            else:
                result = "unknown tool"
            history.append(ChatMessage(role="tool", content=result))
        ctx.act(send_mail, Email(ref=ctx.key, purpose=f"reply:{i}", customer_id=convo.customer_id,
                                 subject="Re: your question", body=reply))
        history.append(ChatMessage(role="assistant", content=reply))
    return len(history) // 2
```

One case, one step, no children, storage linear in messages. Each new message re-runs the step, replays every earlier turn from the ledger, and declares every earlier mail again under the same effect ID, which is continuous declaration. With idea A the replay records O(1) intent rows per run.

### Engine

**Pinned.** The response marks reads with `pin: null | "now" | "acted"` and an optional `tag`. The runtime writes `frozen_reads(workflow, case_id, step, key, tag, val, at, source)` for `now` pins when the value is present, and `Effects._record_writes` adds the run's `acted` pins to the keys it freezes at admission. The `frozen` view, `_fetch`, `rollback` and `due` already consume it. An absent key is never pinned, the same rule tool freezes follow, so a pinned read of a row not yet ingested stays live until the row appears.

**Predicate.** The intent row gets `op text` and `rhs jsonb`, and `val` holds the boolean seen. One total expression, inlined where `rollback` compares, evaluates the family:

```sql
CASE WHEN rd.op IS NULL THEN cur.val IS DISTINCT FROM rd.val
     WHEN jsonb_typeof(cur.val) = 'number' AND jsonb_typeof(rd.rhs) = 'number' THEN
          to_jsonb(CASE rd.op WHEN '<'  THEN cur.val::numeric <  rd.rhs::numeric
                              WHEN '<=' THEN cur.val::numeric <= rd.rhs::numeric
                              WHEN '='  THEN cur.val = rd.rhs
                              WHEN '>=' THEN cur.val::numeric >= rd.rhs::numeric
                              WHEN '>'  THEN cur.val::numeric >  rd.rhs::numeric END) IS DISTINCT FROM rd.val
     WHEN rd.op = '=' THEN to_jsonb(cur.val = rd.rhs) IS DISTINCT FROM rd.val
     ELSE true END                                   -- a type mismatch re-runs, which is the safe direction
```

With idea A this lives once, in `warm.changed`. The snapshot serves the raw value and the SDK evaluates the predicate in the endpoint with the same family, so both sides agree by construction and the runtime can verify the reported boolean against the snapshot.

### Solves and does not solve

Solves: the S2 policy hazard (finding 2 in COMPARISON.md), the child-per-message workaround in S5 (finding 3, the read-once half), the fan-out burst of §7 for threshold reads, and the "chargeback clears after reversal" case partially (the step may now read `refunded_cents` pinned on act, which is the own-writes freeze by another route).

Does not solve: code-version changes. A pinned read fixes data, not prompts. A rollout that rewords the S5 prompt re-asks every turn and may want different mails under keys already confirmed, which is a conflict for an operator. `rollout(drain=True)` is the answer for conversational workflows. Does not touch S6 or S7.

### Costs, breaks, risks

- Pinned reads are the one deliberate exception to "every read is a live premise". They are opt-in, per read, and visible in the code. The engine mechanism is the one the own-writes plan already needs.
- The predicate family is closed and total. Anything outside it is a plain read.
- A pin is an author's claim that a value cannot change the decision after a point. Nothing checks it. The `self_reversals` view idea from the own-writes plan (option F) is the right operator tool for pins that were wrong.
- Risk: low for pins, medium-low for predicates (the expression must be total and agree with the SDK's evaluation).

## Idea D. Lifetimes: results, retention as identity, and garbage collection

### Concept

Every durable thing the engine creates gets an explicit lifetime, and the lifetime is part of its identity where identity is shared. An action records what it returned. A business key's claim lapses after a declared `retain`, and the effect ID carries an epoch that counts lapses, so a legitimate repeat next year is a new effect. Children lapse the same way. Deadlines live in their own table for the life of the case. Finished cases leave a tombstone so their rows can be deleted. None of this changes the five sentences. It fixes two bugs and an unbounded leak.

### API

S7 under D, `book` only. The booking reference comes from the outbox:

```python
@wf.step
async def book(ctx: Ctx, trip: Trip) -> Booked:
    refs: dict[str, str] = {}
    for kind in ORDER:
        try:
            done = await ctx.confirmed(ctx.act(BOOK[kind], Booking(trip_id=trip.trip_id)))
        except EffectFailedError:
            return Booked(trip_id=trip.trip_id, traveller_id=trip.traveller_id, refs=refs, failed=kind)
        refs[kind] = done.result                     # recorded with the confirmed outbox row
    return Booked(trip_id=trip.trip_id, traveller_id=trip.traveller_id, refs=refs)
```

The `booking_ref` tool and its 24-hour assumption are gone, 11 lines and a provider contract. S3's tracking number follows the same route. The saga's shape is unchanged. That is a model question for another angle.

S2 under D:

```python
@action("payments.refund", key=("order_id",), settle=timedelta(seconds=30),
        idempotency=Idempotent(ttl=timedelta(hours=24)),
        retain=timedelta(days=180),                  # the key's claim lapses 180 days after the final state
        ...)
```

A second $40 refund on the same order a year later is epoch 1, a new effect, admitted on its own. Within 180 days it is the same effect, which is the S4 deduplication the comparison praised. `retain` must be at least the idempotency `ttl`, and deploy checks it. For S4's review, `ctx.child(fraud_review, customer_id, ..., retain=timedelta(days=90))` gives the verdict a shelf life.

The approval clock bug needs no API. Deadlines are recorded once per (case, step, name) and carried from the table, not from the previous run.

### Engine

**Results.** `outbox.result jsonb`, written on the `executed` or `confirmed` row. The `outcome:` arm becomes `jsonb_build_object('state', s.state, 'result', s.result)`. `ctx.confirmed` returns a handle with `.result`. Results above 64 KB are refused by the runtime with a `permanent` classification, so a result cannot become a snapshot problem.

**Retention and epochs.**

```sql
-- actions(action, retain_ms) is generated from the manifest like budgets.
CREATE VIEW lapsed_effects AS
SELECT s.effect_id, s.action, s.key
FROM effect_state s JOIN actions a USING (action)
WHERE s.state IN ('confirmed', 'failed', 'unknown')
  AND mz_now() >= s.at::timestamptz + a.retain_ms * INTERVAL '1 millisecond'
  -- No live declarer of any effect on this key. A live declarer's epoch read must not move.
  AND NOT EXISTS (SELECT FROM live_intents i
                  WHERE i.kind = 'effect' AND i.val ->> 'action' = s.action AND i.val ->> 'key' = s.key);

-- claims and orphans both add: AND NOT EXISTS (SELECT FROM lapsed_effects l WHERE l.effect_id = s.effect_id)

-- current_base arm. Absent means epoch 0.
UNION ALL SELECT 'epoch:' || action || '/' || key, to_jsonb(count(*)), NULL::mz_timestamp
          FROM lapsed_effects GROUP BY action, key
```

The SDK reads `epoch:<action>/<key>` from the snapshot inside `ctx.act` (a `needs` round the first time, warm after) and hashes it into the effect ID. The runtime recomputes the ID from the request, as it does today. Because a lapse requires no live declarer on the key, a run that declared the effect can never see its epoch move, and a run that read the epoch and took another branch re-runs harmlessly if it does.

Children get `lapsed_cases` with the same shape over `finishes`, an `epoch:case:<wf>/<key>` arm, and a case ID of `<key>@<epoch>` for epochs above 0.

**Deadlines.** `deadlines(workflow, case_id, step, name, fire_at)`, inserted by `_record` for a timed read whose name has no row. The invoker passes every row for the (case, step) as `timers`. A run that returned early on a chargeback no longer forgets the approval's deadline.

**Garbage collection.** The planned `finishes(workflow, case_id, run_id, output, at)` from the validated-finish fix is the tombstone. `finished` and `result:case:` read it, not `runs`. Then maintenance may delete, for a case finished more than `retain_case` ago (default 7 days): its `runs`, `intents`, `logs`, `calls`, `results`, `scan_pages`, `frozen_reads`, `deadlines`, and the `outbox` rows and effect intents of its lapsed effects. `orphans` cannot misfire on a deleted declarer, because a lapsed effect is excluded before its rows go. The `finishes` row goes when the case's child identity lapses or after a long retention.

### Numbers

Today nothing of a finished case is ever deleted except non-effect intents and, after 7 days, calls, results, logs and events. `runs`, effect intents and `outbox` grow forever, and `latest`, `live_intents` and `effect_state` arrange all of them. At 10,000 S1-like cases a day, about 3.5 KB of such rows per case (three runs, two effect intents, six outbox rows): 35 MB a day, 12.8 GB a year, resident in arrangements. Under D with 7-day case retention and 30-day effect retain: roughly 250 MB of case rows plus 300,000 effects at about 2 KB each (intents and outbox) for 600 MB, under 1 GB steady state. Live cases are cheap either way. S2's 120-day case holds eight read rows, one timer row and two runs, about 2 KB, so 100,000 open S2 cases are about 200 MB.

### Solves and does not solve

Solves: finding 1 (results discarded, S3 and S7), the forever identity of effects and children (S4's shelf life, the collapsed repeat refund), finding 4 (the restarted approval clock), and unbounded growth, which no scenario measured and production would hit first.

Does not solve: the saga's shape, S6, S5, the S2 policy hazard.

### Costs, breaks, risks

- Deduplication across cases now has a window. Within it, identical to today. The window is per action and must cover the provider's idempotency window.
- Revisit edge: a handler that awaits an orphan's `outcome:` loses the key if the effect lapses mid-handler. Retain is days and handlers are seconds, and the handler can re-run and see the orphan gone. Worth a test.
- `epoch:` adds one key per acted business key to a step's read set, and one `needs` round on the first act.
- Case deletion relies on `finishes` existing, so D is sequenced after the validated-finish work or B2 of the simplification plan.
- Risk: low for results and deadlines (a column and a table), medium for epochs (identity changes need conformance vectors and careful statement of when a lapse can happen), low for GC once tombstones exist.

## Ranking and the recommendation

By leverage:

1. **B, scans and folds.** The only idea that changes a complexity class. S6 goes from 202 runs, 20,705 rows and 26 MB to 3 runs, 12 rows and 3 KB, with the fold in Materialize and zero folds in the endpoint. S5's history becomes a view. It adds no exception to the model: the scan key is a recorded immutable result, like a model answer, and the step still re-derives from the top. It uses Materialize for what it is good at, a frontier and a fold over an append-only table, and it has an honest memory limit (about 0.6 MB per in-flight scan) with a known mitigation.
2. **D, lifetimes.** Two bugs and a leak. Not a design choice so much as a debt, and small. It should ship regardless of the rest.
3. **A, deltas.** Constant factor, every scenario, engine-only, and it unifies `rollback`, `due` and `_fetch` into one `warm` join. It makes B's remaining re-runs and C's replays nearly free. It changes no behavior.
4. **C, grades of read.** Fixes S2 and S5 directly and cheaply, because `frozen` already exists. It is the one exception to the model, so it belongs to the model angle to argue. From the engine side the cost is a table column and a flag.

**Recommendation: build B.** It is the idea with the most leverage that is pure engine work. It removes the comparison's clearest loss, "S6 is quadratic", without touching the model or the guarantees, and it turns "accumulators cannot be checkpointed" into "accumulators are views", which is the sentence this framework should be able to say. Build D alongside as bug fixes. Take A when any scenario's snapshot or intent volume shows up in a profile, and give the model angle C with the note that its engine cost is nearly zero.
