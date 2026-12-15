# Materialized workflows on Materialize

Rewrite proposal · revised 13 December 2026 · prototype at `0e0ca45` on `incremental-loops-design`

**Materialize maintains a graph of computations. Python supplies stateless functions.** Each row of a driving view demands a root computation. A workflow body, computed helper, loop iteration, range of iterations and nested agent share one internal representation, a **node**. SQL maintains which evidence is current, which work is needed, what can be reused, what to publish and which operations may run.

A workflow adds two rules to the computation graph. Publish a validated root's return as a materialized view. Reconcile its declarations with the external world. Removing the driver withdraws maintained effects. An admitted commit survives. Authors use `ctx.compute` to give a read-only function its own reactive boundary and `ctx.step` to freeze an answer. They never construct nodes or manage a cache.

Three requirements shape the rewrite. [Workflow outputs are materialized views](#workflow-outputs-are-materialized-views) that SQL and other workflows can consume. [Loop execution must be incremental](#the-loop-cost-contract) through the SQL engine, wire and SDK. [Subagents](#subagents) must work on the same primitives. The [open questions](#8-open-questions) identify which parts of those designs still need proof.

Start with a new schema, SDK and wire format. Keep the prototype as a source of counterexamples and test fixtures. The first end-to-end test should change an invoice receipt between two WebSocket fetches, then again before admission. Build this before implementing a model adapter.

## 1. What an author writes

Illustrative Python. The application defines narrow, keyed projections in SQL. Here `open_invoices` supplies the work, `receipts` contains totals per purchase order, and `vendor_terms` supplies the current terms.

```python
async def fully_received(ctx, po_id, required_qty):
    received = ctx.rows(receipts).get(po_id)
    return received is not None and received.qty >= required_qty

@workflow(over=open_invoices)
async def review(ctx, invoice):
    if await ctx.compute(fully_received, invoice.po_id, invoice.qty):
        return "matched"

    ctx.maintain(hold_payment, Hold(invoice.id))
    await ctx.sleep_until(invoice.remind_at)

    terms = ctx.rows(vendor_terms).get(invoice.vendor_id)
    if terms is not None and terms.allow_reminders:
        ctx.commit(send_reminder, Reminder(invoice.id, invoice.vendor_id))
    return "short"
```

The hold is keyed by invoice. The reminder is keyed by invoice and reminder purpose, both defined by the action author. The terms lookup is a dependency only after the deadline. A missing receipt is a real read. Recording an empty decision on the first branch releases the hold.

| Change | Result |
| --- | --- |
| Invoice arrives short, before the deadline | Accept the declarations up to the timer. Set the hold and schedule a wakeup. |
| Received quantity rises from 4 to 5 of 10, still before the deadline | Run only `fully_received`. It still returns `False`. Repair the evidence and keep the hold and deadline. |
| Receipt arrives in full | The helper now returns `True`. Re-enter `review`, accept an empty decision, clear the hold and drop the timer. |
| Instead the deadline passes while short | Re-evaluate at a new snapshot. Keep the existing hold. Request one reminder if permitted. |
| Permission changes before admission | Block the stale send and re-evaluate. |
| Invoice disappears after admission, then returns short | Clear any outstanding hold on departure. Reconcile the hold again on return. Never send the same committed reminder again. |

The application owns membership, aggregation, human decisions and ordering. A reviewed invoice can join a review view. To process every message, expose durable rows keyed by message ID. For an ordered conversation expose the next ready turn and its predecessor in application data. A transient change may coalesce before a decision. There is no promise to deliver every intermediate state.

### Keep the authoring surface small

The SDK has seven primitives. `ctx.loop`, `ctx.all` and `run_agent` compose them. The loop also gives Materialize a known structure for skipping whole ranges of work.

| Operation | Contract |
| --- | --- |
| `ctx.rows(view).get(key)` | Read a declared projection at the invocation timestamp, including absence. Indexing with `[key]` requires presence. A collection query belongs in an upstream view. |
| `await ctx.observe(fn, *args)` | Read a recorded, repeatable external observation. A miss suspends and requests it. The next invocation reads its result. |
| `await ctx.compute(fn, *args)` | Track a read-only function independently. Its result stays live while the caller depends on it. Equal answers let SQL repair the caller without invoking it again. |
| `await ctx.step(fn, *args)` | Freeze a successful computation for this workflow key, step name, version and exact arguments. Changes to its private reads then cease to matter. |
| `await ctx.sleep_until(when)` | Wait until an absolute timezone-aware deadline. A future deadline publishes the declarations so far. A changed input can move the deadline. |
| `ctx.maintain(action, value)` | Declare desired state and return an awaitable handle. Awaiting returns the typed result of the matching applied version. Removing the declaration requests cleanup. |
| `ctx.commit(action, value)` | Declare one irreversible operation and return an awaitable handle. Awaiting returns its recorded typed result. Admission fixes the obligation. |

Use `await ctx.loop(name, init=…, inputs=…, transition=…)` for an incremental sequence. Transitions inherit the caller's capabilities. A workflow transition can read views, observe, compute, maintain and commit, including awaiting results.

Calling an action declares it in either the workflow body or a transition. **Await when the decision needs the result.** Awaiting adds a tracked read and lets the engine pursue that particular action before the function finishes. It never changes the action's lifetime. A later accepted decision that omits an awaited maintain requests cleanup, just as for an unawaited maintain. A reused loop iteration still contributes its declarations. A pending or failed replacement cannot withdraw them. An admitted commit survives omission.

A return or future timer publishes the complete set reached so far, including an empty set. Before that point only explicitly awaited actions can start. An unawaited declaration adds no outcome dependency. For example, a workflow declaring 1,000 entitlements can withdraw obsolete grants without waiting for every new provider receipt. Awaiting all 1,000 would make the decision depend on the slowest one.

### Choose between a helper, compute and step

Consider three ways to call the same read-only function. Assume the only change is a receipt adjustment from 4 to 5 units on an order for 10.

| Call inside `review` | Who watches the receipt? | Python work after the adjustment |
| --- | --- | --- |
| `await fully_received(ctx, po_id, qty)` | The enclosing function records the read directly. | Run `review`, including the helper. |
| `await ctx.compute(fully_received, po_id, qty)` | The helper records the read. The caller depends on its Boolean answer. | Run the helper alone. If the receipt later reaches 10, also run `review`. |
| `await ctx.step(fully_received, po_id, qty)` | After sealing, the caller reads only the immutable answer. | Neither function runs. Even a delivery of all 10 units would leave the sealed answer false for this identity. |

Use an ordinary helper when it is cheap to rerun the caller. Choose `compute` when a function reads changing inputs and often returns the same answer, or when its result can be reused across changes elsewhere in the caller. Pass only the inputs the function needs. Returning the whole receipt here would make every quantity change visible to the parent. A fully reactive version must produce the same decision as evaluating the helper inline from scratch.

Reserve `step` for decisions that intentionally preserve a past answer. For example, `await ctx.step(classify, invoice.id, invoice.revision)` fixes a classification for one revision. Supply a new revision to classify again. Check live permissions and eligibility outside the step before acting.

### Wait for independent results with the SDK

```python
hotel, flight = await ctx.all(
    ctx.maintain(book_hotel, hotel_request),
    ctx.maintain(book_flight, flight_request),
)
await ctx.commit(send_itinerary, Itinerary(hotel, flight))
```

Both bookings may proceed independently. The itinerary depends on both receipts. If sending it requires no further decision, omit the final `await` to let the workflow finish without waiting for delivery.

`ctx.all` is an SDK helper over the same awaitables used individually. It works inside loop transitions too. It can combine observations and action handles. Use sequential awaits when one result determines whether another operation is safe. A policy check and the write it authorizes must never be siblings in `all`.

- Resolve every argument at the same pinned timestamp. Batch unknown keys into `Fetch` before publishing work. Deduplicate requests by exact identity while preserving the argument positions of repeated handles.
- Collect outstanding keys into one ordinary suspension, following [the prototype SDK's collector](https://github.com/sjwiesman/mz-agents/blob/9372e89a04118508f52bc589cbd4f46e50a7e95c/src/mz_workflows/sdk/_pending.py). A single await uses the same mechanism with one key. The engine needs no `all` opcode, group ID, dedicated view or worker task per child.
- Return a tuple in argument order, regardless of completion order. An empty call returns `()`. Once all outcomes are terminal, raise the first definitive error in argument order if any. An uncertain outcome keeps the wait open. A failure never cancels or compensates siblings automatically. Each operation has its own gate, budget and retry history.

### Delete whole mechanisms

| Remove from the rewrite | What remains |
| --- | --- |
| Client, start/send/signal/stop/cancel, approvals, inbox, event positions, stays, grace, end and parent/child lifecycles | Membership in one keyed view. Use nested agent calls within a decision and keyed workflow outputs across decisions. Application data can include a generation when the same natural key means new work. |
| Peek and hold rules for individual reads, races, relative timers, explicit undo, sagas, check workflows, per-scope effect ownership | Tracked reads, one standing decision per key, sealed values and automatic reconciliation. |
| Sealed Python iterators, `each`, event cursors, generation repair, dynamic replay of arbitrary Python blocks | One explicit reactive transition. Wrap a read-only computation in a step when its result must be final. |
| Shared effect arbitration, winner policies, automatic conversion from maintain to commit, reissue flags | One writer per resource. Use a SQL projection to combine competing claims before invoking the workflow. |
| ddir, backend interfaces, multi-version routing, rollout previews, protocol negotiation for old clients, framework bridges | One Materialize schema, one active runtime, one deployed build, many stateless workers, one native agent harness. |

Awaiting results supports ordered bookings. If a later booking fails, the author can catch the refusal and decide how to proceed. A commit cannot be rolled back. Automatic conversion of a reversible booking remains outside this design. Do not emulate conversion by sending the same write twice.

## 2. One computation graph maintained in SQL

Take [Frank McSherry's data-plane approach](https://github.com/frankmcsherry/blog/blob/master/posts/2025-04-27.md) to recording evidence and deriving validity, work and retirement in SQL. Our question is which decisions hold now. We do not need a global serial order for independent workflow keys. Use [Salsa's early cutoff](https://salsa-rs.github.io/salsa/reference/algorithm.html) when a repaired child returns an equal result and [Adapton's demand-driven evaluation](https://matthewhammer.org/adapton/) to avoid executing abandoned branches.

```text
driver rows + current inputs + recorded evaluations
                     |
          Materialize indexed views
          |         |             |
      compute    publish       reconcile
          |         |             |
   due_nodes     workflow_outputs  eligible operations
   needed_calls  standing roots    unresolved outcomes
          |         |             |
          +---------+-------------+
                    |
          SUBSCRIBE and keyed reads
                    |
           runtime transport  <-->  stateless workers
                    |
            append verified facts
```

| Component | Responsibility |
| --- | --- |
| Materialize | Maintain validity, demand, exact reuse, parent repair, waits, work queues, acceptance eligibility, output validity, desired effects, budgets and retirement. Every durable work item must be explainable by a view. |
| Runtime | Pin reads, route rows over WebSockets, enforce credits and leases, verify identities and evidence, serialize conflicting admissions and append the facts selected by SQL. Carry no authoritative graph, scheduling policy or workflow state in process memory. |
| Worker | On `Invoke`, evaluate the requested function against supplied values. Return evidence, child references, declarations and either a value or a suspension or failure. Separate `Observe` and `Act` invocations perform external I/O. Any matching worker can take the next item. |

### Node identity and evidence

A node is a deterministic function applied to explicit inputs. Its **key** identifies the question, its **evaluation** records how one invocation answered, and its **value** is what a caller consumed. These identities must stay separate.

| Identity | Definition |
| --- | --- |
| `root_key` | Stable `(workflow, row_key)` owning publication and maintained resources across input changes. |
| `node_key` | Function and build, codec, scoped call identity and exact explicit inputs. Include owner and authorization scope. For a workflow include the driver value. For a transition include seed, position and incoming state. Unrelated driver fields stay out of a child's inputs. |
| `evaluation_id` | One immutable trace of that node, including direct witnesses, ordered child uses, local declarations and outcome. Several evaluations may answer the same key. |
| `value_id` | Canonical typed result, including all caller-visible control tags. Equal values can have different evidence. Verify exact contents on a digest collision. |

A node key is internal. Never derive a business obligation or provider idempotency key from a cached evaluation. Store node arguments by immutable reference so a registered function can run on a fresh worker. Register independently callable functions by build and function ID. Re-enter a local helper through the nearest registered caller if it cannot be reconstructed from explicit arguments. Never serialize a Python closure or suspended coroutine.

**A computed helper is a child node.** Resolve `fn` to a registered function for this build. Key it by the owning root, authorization and call scope, function identity, codec and exact arguments. Record dynamic reads on that child. Record the child reference and the typed value consumed at the caller's ordinal. Keep a direct read made separately by the parent on the parent too. A computed value has no independent driver, publication, budget or effect ownership. When the caller drops the branch, demand ends. Use a workflow output view for a result with independent consumers.

**Two outputs travel separately.** The caller consumes a value. The root also collects declarations from the exact evaluations it used, analogous to [Salsa accumulators](https://salsa-rs.github.io/salsa/tutorial/accumulators.html). A proposal the caller can inspect belongs in the value. A local declaration the engine reconciles belongs to the trace. An awaited receipt becomes a witness. Equal values can cut off Python execution even when a declaration changed.

**Four independent questions.** Is the evidence valid at this timestamp? Is the computation demanded on the current path? Does it contribute to a standing decision? Must it be retained? A cached suffix can be retained and still support the last accepted decision while a replacement waits elsewhere. Its presence in storage gives it no authority to refresh an observation, wake the workflow or issue a new action.

### Workflow outputs are materialized views

A workflow's typed return value is a data product. Publish it through an indexed `CREATE MATERIALIZED VIEW` in Materialize. Both ordinary SQL and other workflows can consume it without a worker RPC, a client or a second copy written by the runtime. Start with one static `workflow_outputs` materialized view keyed by `(workflow, row_key)`. Application SQL can project typed columns and use the resulting relation as a driver or a keyed lookup.

```sql
CREATE VIEW invoice_categories AS
SELECT row_key AS invoice_id, value ->> 'category' AS category
FROM workflow_outputs
WHERE workflow = 'classify_invoice';

CREATE INDEX invoice_categories_by_id ON invoice_categories (invoice_id);
```

For example, a classifier returns a category per invoice. A review workflow looks up that category with `ctx.rows` while a reporting query groups the same results by category. The classifier can run once for many consumers. Consumers see its published return at their own `read_at`. They do not inherit the timestamp of the classifier's earlier computation.

**Proposed publication contract.** Derive the last accepted return from durable evaluation and acceptance facts, including explicit departure. Never expose a tentative return. Distinguish a successful null from no return. A timer may publish effects before any return exists. Keep decision sequence, build and timestamps available for diagnosis, outside the value projection so an equal result need not invalidate its readers.

Keep the last published value distinct from its current validity. A pending or failed replacement may leave a value useful for reporting but unsafe for new actions. A downstream decision must track the producer's validity as well as the value. Block admission and cleanup on unavailable evidence. Test the difference between an unavailable producer and a confirmed departure, including when its output drives downstream membership. Resolve the exact visibility rules in question 1.

Build the output materialized view from stored facts before installing the generated input adapter. Derive live validity separately. This allows the adapter to read published values without a circular SQL definition. Prove how invalidity reaches downstream consumers before allowing a chain of workflows to authorize actions.

### One generated relation

Generate only a typed `UNION ALL` that projects registered input views into `input_rows(source_id, row_key, payload)`. One arm per distinct projection, including drivers. Use non-null stable keys with a type-preserving encoding and one canonical typed payload per projection. Use simple scalar keys first. Validate field types and exact decimal round trips. Quote identifiers and bind values. A projection ID identifies its schema and column selection. Register two narrow projections when two functions depend on different columns. No per-field expansion of the whole database.

```sql
-- Illustrative generated adapter for two projections with text keys.
CREATE VIEW input_rows AS
SELECT 'invoices'::text AS source_id, invoice_id AS row_key,
       jsonb_build_object('po_id', po_id, 'qty', qty) AS payload
FROM app.invoice_inputs
UNION ALL
SELECT 'receipts'::text, po_id, jsonb_build_object('qty', qty)
FROM app.receipt_totals;

-- Static from here on.
CREATE INDEX input_by_key ON input_rows (source_id, row_key);
CREATE VIEW input_counts AS
SELECT source_id, row_key, count(*) AS cardinality
FROM input_rows GROUP BY source_id, row_key;
CREATE VIEW current_inputs AS
SELECT c.source_id, c.row_key, c.cardinality, i.payload
FROM input_counts c
LEFT JOIN input_rows i
  ON c.source_id = i.source_id AND c.row_key = i.row_key AND c.cardinality = 1;
CREATE INDEX current_by_key ON current_inputs (source_id, row_key);
CREATE VIEW driving_keys AS
SELECT w.workflow, i.row_key, i.payload
FROM workflow_sources w JOIN current_inputs i ON w.source_id = i.source_id
WHERE i.cardinality = 1;
CREATE INDEX driver_by_key ON driving_keys (workflow, row_key);
```

Count multiplicity per key, including identical duplicates. Return one payload only for count one. Zero rows means absent. More than one means invalid. Expose invalid keys separately, quarantine affected decisions, block sends **and clears**, and wake on repair. Require non-null keys and block the projection on a null-key violation. Test departure against `current_inputs`, since absence from `driving_keys` alone could also mean a duplicate. Preserve present-null, missing, false, zero and empty values distinctly.

Load `workflow_sources`, action definitions, observation policies and limits as immutable deployment rows. No templates for budgets, time, identity, compensation, maintenance or workflow-specific views. Compare the static SQL byte for byte across two different apps in CI. This replaces the substitutions in [schema.py](https://github.com/sjwiesman/mz-agents/blob/9372e89a04118508f52bc589cbd4f46e50a7e95c/src/mz_workflows/runtime/schema.py). Measure the memory cost of materializing narrow projections up front before considering demand-filtered inputs. A first dynamic lookup must work even when nobody previously watched the key.

### Durable facts and indexed interfaces

Use one insert-only trace schema for all functions. The following are logical relations. Keys and references are non-null, with explicit tags for absent inputs, successful nulls and incomplete results. Store large values once. Only maintenance deletes facts selected by eligibility views.

```text
nodes         (node_key, function_id, build, scope, args_id)
evaluations   (evaluation_id, node_key, status, result_ref, trace_ref)
witnesses     (evaluation_id, ordinal, input_key, presence, expected_value_id)
children      (evaluation_id, ordinal, child_evaluation_id, expected_value_id)
declarations  (evaluation_id, ordinal, mode, action, business_key, args_id)
waits         (evaluation_id, ordinal, request_key)
root_attempts (root_key, seq, evaluation_id, read_at)
acceptances   (root_key, seq, evaluation_id)
```

Ordinals preserve execution order across witness reads, child calls and waits. A completed child edge binds the exact proof and value consumed. A suspended child has an explicit unfinished edge with no value to consume. A trace may share immutable records with earlier traces. Record a new binding by reference when repairing one edge. Avoid copying a large unchanged payload or list of siblings.

| Inputs | Indexed views | Lookup or subscription key |
| --- | --- | --- |
| Deployment and application projections | `current_inputs`, `driving_keys`, `invalid_inputs`, `policy` | projection and row key, root key, policy ID |
| Nodes, traces and immutable objects | `direct_mismatches`, `invalid_evaluations`, `reusable`, `objects_by_id` | input key to witness, child to parent, evaluation ID, exact node key, object ID |
| Latest root attempts and ordered edges | `demanded`, `due_nodes`, `repairable`, `pending`, `publishable` | root key, node key, parent and ordinal, request key |
| Acceptances and declarations | `standing`, `desired`, `decision_status`, `workflow_outputs` | root key, action and business key |
| Observation requests, answers and step seals | `needed_calls`, `current_answers`, `sealable`, `step_values` | fingerprint and generation, step identity |
| Operations, attempts, outcomes and charges | `await_demand`, `eligible`, `operation_head`, `effect_results`, `confirmed_state`, `budget_usage`, `unresolved` | resource, operation ID, budget partition |
| Retained references | `retire_*` | distinct immutable delete IDs per table |

Index both directions of child edges. Use per-root attempt sequences and per-resource operation sequences, with immutable IDs to recover ambiguous inserts. A timestamp alone cannot order ties.

All runtime reads, including warmup, time, recovery, diagnostics, replay lookups, rechecks and maintenance selection, target **indexed views on the serving cluster**. Private SQL definitions can compose intermediate views over tables. A table is never a runtime query endpoint. Index the exact lookup keys, including reverse dependency edges. Bind a finite list of query shapes. Verify them with [EXPLAIN PLAN](https://materialize.com/docs/sql/explain-plan/) including the real parameterized form. A full scan of an index for a one-key lookup fails the test. Inspect subscription plans too. Initial snapshots enumerate outstanding work only. Avoid global aggregates that change on every insert, historical self-joins and one giant JSON intent relation.

## 3. Validate, repair and publish

### Propagate invalidity up and demand down

Maintain `direct_mismatches` by keyed left joins of witnesses to current inputs, answers, receipts, seals and time conditions. Compare presence and typed value separately. Expiry, unknown readiness and revoked permissions also block use. A missing awaited result is a wait, not a negative witness. Compute the transitive invalid set over exact child edges with [WITH MUTUALLY RECURSIVE](https://materialize.com/docs/sql/select/#recursive-ctes) (WMR).

```sql
CREATE VIEW invalid_evaluations AS
WITH MUTUALLY RECURSIVE
    bad (evaluation_id text) AS (
        SELECT evaluation_id
        FROM direct_mismatches

        UNION

        SELECT c.evaluation_id
        FROM children c
        JOIN bad b ON c.child_evaluation_id = b.evaluation_id
    )
SELECT evaluation_id
FROM bad;

CREATE INDEX invalid_by_id ON invalid_evaluations (evaluation_id);
```

Use ordinary joins, reductions and antijoins around this closure. Reject cycles, missing references and mismatched child values before recording a trace. Children must exist or arrive in the same verified batch. Fail closed on a recursion error. Never use a truncated fixed point. A successfully completed, authorized evaluation outside the invalid set can answer an exact `reusable(node_key)` lookup. Select one deterministically. Exclude suspended traces from reuse.

Drive repair from current drivers and latest attempts. Maintain the first affected ordinal per evaluation from mismatched reads, invalid child edges and unfinished work. Follow just the path justified by the unchanged prefix. The following are rules for views over recorded facts. New bindings feed back through inserts.

1. If a driver changes, demand the root for its new arguments. If a local read changes, re-enter the function that made it. A changed guard can skip a later child entirely. Never refresh a later observation or run a specialist just because an old edge is invalid.
2. If the prefix still reaches a child, demand that child with its recorded inputs. Try exact reuse first. SQL composes structural nodes. Only demanded function misses appear in `due_nodes`. Block work on unavailable or unauthorized inputs. An expired observation can instead request a refresh through `needed_calls`.
3. If a repaired child has the same `value_id`, `repairable` supplies a new parent binding with the replacement edge. Retain the parent's local trace and result. Recheck the remaining slots in order. A partial repair is private until all required evidence is valid. Never mutate the old evaluation or mark its stale child valid.
4. If the value changed, recompute the dependent composition in SQL or invoke the nearest affected Python function. A suspended caller has no completed answer to preserve. Re-enter its function when the awaited value becomes available. Continue until a root can publish, waits, or fails.

For example, an effectful loop transition reads rule A, returns `Continue(True)` and declares a hold. A routing change makes it read B, still return `Continue(True)` and omit the hold. SQL can bind the parent to the new child without invoking the parent. The new accepted root watches B and releases the hold. Changing A alone no longer wakes it. If B changes before acceptance, that repair cannot publish or clear anything.

**Runnable check.** Run [the node repair fixture](data/2026-12-13-node-repair.sql) in an empty scratch schema with `psql -X -v ON_ERROR_STOP=1`. On Materialize v26.47.0 the indexed work view selected the root when both the guard and child changed. Restoring the guard selected the child. An equal answer selected a new binding and a change to B withdrew that binding before acceptance. Only accepting the replacement removed the hold from desired state. A later change to A caused no work. The fixture supplies the verified traces and acceptance by hand. It exercises one ordered edge and no external operations.

### Invoke stateless functions

1. Subscribe to indexed work views with an initial snapshot and subsequent diffs. Treat notifications as hints. Serialize conflicting work per root, re-read eligibility and route the selected row. A repair or departure needs no worker. Any work queue in memory can be discarded.
2. For a function miss, open a strict serializable read-only transaction. The first indexed lookup confirms the demanded node and obtains `mz_now()` as `read_at`. Keep engine endpoints in one schema and time domain. Materialize's [transaction rules](https://materialize.com/docs/sql/begin/) make the first read determine the timestamp and accessible schemas.
3. Send `Invoke(id, build, root_key, node_key, args, read_at, warm_values)`. Include the driver as mandatory root evidence. A missing variable triggers `Fetch(id, keys)` and `Values(id, read_at, present, absent)` from the same transaction. Restart the pure function with the expanded map. Only reads on the final path count. An unrequested key is unknown. Fetch receipts the same way. Use `Lookup/Found` for exact reusable node references at the same pin.
4. Keep protobuf over WebSocket, request IDs, credits, leases, cancellation and size limits from the [protocol](../protocol.md). Require an exact build match. Batch misses and bound restarts. On pin loss discard values, private intermediate work and reuse authority. Only key hints can survive.
5. Verify `RoundResult` against the invocation's supplied values and authorized references. Derive witnesses from the runtime's ledger. Each wait must match a missing outcome and an exact request on the executed path. Reject forged reads, invalid action bindings, duplicate declarations and unknown handles. Close the pin. Append new traces, objects, edge bindings and the associated attempt atomically in a separate insert-only transaction. Correlate replies to the expected demand and attempt so a late result cannot supersede a newer root. Resolve ambiguous inserts by ID. Never hold a pin across provider I/O.
6. Re-read indexed `publishable` in a fresh strict transaction under the key lock. Append an acceptance only for the latest valid proposal. Apply the same validation to step seals and call eligibility. Source-backed views cannot drive [INSERT … SELECT](https://materialize.com/docs/sql/insert/). Keep the read and append distinct.
7. Before a first external attempt, independently recheck the current decision, inputs, operation key and budgets. The successful final check is the logical decision point, conditional on the durable append succeeding. A change after this check can race a send. It requests reconciliation for maintain and cannot recall an admitted commit. There is no atomic transaction with the provider.

For example, a worker fetching a receipt after another connection changes it still sees the old receipt at `read_at`. The later mismatch prevents publication. If an already accepted reminder waits for budget while the receipt changes, the second gate blocks it even before Python runs again.

### What wakes work

Keep the latest **root attempt** for demand and the last **accepted decision** for ownership. A suspended attempt records completed siblings, the open child path and its waits. It can replace the dependency set without replacing the decision. Child repairs by themselves have no publication authority.

```text
latest(k)       = greatest recorded evaluation sequence for k, including departure
standing(k)     = greatest accepted sequence for k, including accepted empty sets
valid(e)        = driver matches AND all recorded evidence is current through child edges
publishable(e)  = latest AND valid AND (return OR future timer OR departure) AND unaccepted
may_diff(k)     = standing(k) exists AND standing(k) = latest(k) AND valid(latest(k))
desired(k)      = declarations reachable from the exact accepted evaluation in standing(k)
to_clear(k)     = confirmed resources of k missing from desired(k), filtered by may_diff(k)
pending(e)      = suspended_on(e) minus keys with matching current terminal outcomes
await_demand(k) = declarations matching pending effect keys of the valid latest evaluation
requested(k)    = (desired(k) filtered by may_diff(k)) UNION await_demand(k)
eligible(k)     = (requested differences UNION to_clear) passing all admission checks
```

Keep awaited keys separate from ordinary negative reads. An absent receipt that the function is waiting for is expected to change. Each terminal result retracts only its own pending row. The suspended path becomes eligible to resume when the last pending key resolves. A changed driver, ordinary witness or child proof invalidates the evaluation immediately, even mid-wait, and blocks all remaining stale requests. This lets SQL absorb partial completions without replaying the whole function for each answer. Results the function already consumed remain ordinary witnesses.

The placement of the filter in `to_clear` matters. Filtering stale declarations out of `desired` would turn a failed replacement into a mass release. Departure records a synthetic evaluation witnessing absence. Keep its accepted empty head until all older heads are gone. On restart, subscribe to publishable proposals and sealable steps as well as due nodes, repairs, missing calls and eligible operations. A crash between proposal and acceptance must not strand a clean proposal.

| State | Next work | Can a new operation start? |
| --- | --- | --- |
| Driver present with no evaluation, changed evidence, or return after departure | Reuse, repair or invoke the demanded node | No |
| Waiting for one or more results | Issue missing observations and expose unresolved awaited effects. Wake when all are ready or a premise changes. | Only explicitly awaited effects, each through the same gate |
| Completed unsealed step | Validate, append its value once, then resume | No |
| Failed or over limit | Hold. Retry transient failures on bounded backoff, otherwise wake on changed evidence or a repaired build. | No |
| Valid return or future timer | Accept once. A timer becoming due invalidates that wait. | Only for the current accepted evaluation |
| Driver absent with outstanding state | Recheck absence and accept an empty decision without Python. Stop observation demand. | Only cleanup while absence remains current |

A stale or failed replacement **freezes** the last applied external state. It cannot authorize a new set, send or clear from either evaluation. An operation already past admission follows its recovery contract. Keep pending read sets live. Avoid retry loops on unchanged bad input. On reappearance, evaluate afresh before authorizing any further action. A disappearance and return never observed by the engine can coalesce. Step seals and commit identities persist for the same key. Put a new business generation in the relevant keys if the application needs a fresh identity.

### Computations and seals

Both `compute` and `step` run a deterministic read-only function with `rows`, `observe`, nested `compute` and read-only loops. Enforce that restriction through every nested call, tool and replayed reference. Reject `maintain`, `commit`, `sleep_until`, nested `step` and direct I/O. Check scope and capabilities when verifying the returned trace, including reused children. A function can return a typed proposal for its caller to authorize. A model observation still consumes the enclosing budget.

1. **Compute.** On reaching the call, use `Lookup/Found` for the exact node at the caller's `read_at`. A hit supplies the value and proof reference. On a miss the worker may run the function inline at the same pin and return both traces together. A missing observation records the open path and suspends the caller. SQL can subsequently request just that function through `due_nodes` and `Invoke` on any worker. The caller can consume the result without a seal or a separate publication round.
2. **Step.** Look up the immutable seal first. On a miss use the same read-only evaluation, propose its value and suspend at that boundary. Validate the entire prefix and child evidence before sealing. Never seal an unfinished, failed or stale result. On the next invocation the caller witnesses the seal alone. This costs one extra round per new step. The child's private reads can stop refreshing and its trace can retire once no other reference needs it. A live `compute` of the same function continues to track its own evidence.

### Observations and time

- Scope observation fingerprints to the workflow key, callable, version and exact canonical arguments, including relevant tenant and authorization context. Coalesce demand. A worker executes `Observe` separately and the runtime appends an answer for that fingerprint and refresh generation. Ignore late generations. Calls can repeat after loss. A function that performs a write cannot be an observable.
- Optional freshness TTL belongs to the observable. An expired live answer blocks admission and triggers one refresh while demanded. Keep the old witness for equality. An equal fresh result restores validity without replaying completed work. A changed result invalidates dependents. On a cold miss wait for the first answer. Sealed and candidate-only reads never refresh. Default model answers have no freshness expiry.
- Use [temporal filters](https://materialize.com/docs/transform-data/patterns/temporal-filters/) over absolute deadlines for sleep, expiry, settle delays, retries and rolling windows. Record a future wait only when `read_at < deadline`. A deadline already reached returns immediately. No ticking table, per-case Python sleeper or scan. An optional settle delay starts when a particular target becomes continuously eligible and resets on withdrawal or change.

## 4. External writes

### One result contract inside and outside a loop

Keep the useful part of the [prototype handle](https://github.com/sjwiesman/mz-agents/blob/9372e89a04118508f52bc589cbd4f46e50a7e95c/src/mz_workflows/sdk/_pending.py). Both calls return `EffectHandle[T]`. Ignore it to declare, or await it to read the action's validated return value `T`. A handle belongs to one evaluation. Store its result in continuation state, never the live Python handle. Simply declaring an effect creates no dependency on its outcome.

1. The worker requests the exact result through the runtime, which reads indexed `effect_results` at `read_at`. A confirmed result returns immediately, including a valid null result. A definitive refusal raises a catchable `EffectFailed`. Both are tracked premises. A conflicting payload is an error. An uncertain write stays unresolved and cannot trigger a fallback that assumes no write.
2. A missing snapshot key first requires a fetch. Only witnessed absence of a terminal answer can suspend the evaluation. Record the open path's reads, child references, declarations and set of awaited result keys. SQL derives `await_demand` separately for each matching declaration while its evidence holds and its target is unambiguous. An existing in-flight operation blocks a second admission. No action is issued from a fetch miss or directly by Python.
3. An action may need to run to finish the very evaluation requesting it. Requiring a complete accepted decision here would deadlock. Instead the narrow demand can set or replace that resource or submit that commit. It cannot clear omitted resources, publish unrelated declarations or replace `standing`. The admission record itself retains the owner, target and recovery data. A pending replacement of A with B can proceed while A is still standing.
4. When due, invoke at a **new** timestamp. Recheck every live premise and read the matching outcomes together if the path still reaches them. A late answer never resumes a discarded branch. Never inject a new answer into an old snapshot.
5. A successful awaited maintain is real even if later code fails. Freeze its last applied state until another explicit await replaces it, a complete decision reconciles it, or the driver departs. Compute cleanup from **all confirmed resources of the owner**, including those first placed by an await. If a set confirms after departure, reconciliation still clears it. An admitted commit survives all of these changes.

For commit, resolve by obligation and exact payload against the durable record. For maintain, resolve by owner, resource and requested value against the **current** applied operation. Suppress an old success during an unresolved replacement or clear. Witness the operation ID as well as the outcome. After A → absent → A the first A's receipt cannot satisfy the second. Preserve terminal refusal evidence for the failed request until repair or supersession. Retain result payloads needed by future awaits through maintenance, even when audit details expire.

### Identity and reconciliation

Give each action one mode and one deterministic key extractor. For maintain, make the driver key the resource owner and allow only one workflow to own an action. Additional subkeys must be scoped to that owner. For commit use a stable business obligation such as `(send_reminder, invoice_id, purpose)`. Explicitly scope tenant IDs. Never use a run ID, prompt, retry number or code build as the business identity.

| Mode | Static rule | Durable identity |
| --- | --- | --- |
| Commit | A valid request with no prior admission can start once. Pin the exact payload at admission. Same key and different payload is a visible conflict. A missing declaration can cancel only unadmitted work. | One permanent record per obligation, including its payload digest and outcome. |
| Maintain | Compare the desired value or absence with the last confirmed value or absence. Equal means no work. Send a set, replace or clear for a difference. | One operation ID per resource and transition sequence. A → absent → A needs three distinct IDs. Retries keep the original ID. |

Use one reconciliation handler per maintained action with the resource key, previous confirmed value and receipt, next value or explicit absence, and idempotency key. Validate cleanup support at deploy. Never clear first as an implicit implementation of replacement. Serialize by resource, allow one unresolved operation, and recompute the next difference after confirmation. Require the target to prevent late duplicates from overwriting newer state. Unversioned, non-idempotent targets need manual recovery after uncertainty. Keep presentation text out of the desired value when wording should not trigger an update.

**Admission and crash recovery**

1. Obtain a matching worker lease. Serialize under the owning key, action key and any budget partition in a fixed order. Recheck indexed eligibility at one fresh timestamp. Keep the locks through the durable append, never across the network call.
2. Append the admitted operation, frozen payload, first attempt and budget charge together before sending `Act`. A lost append acknowledgment requires an indexed identity check. Recovery treats a recorded attempt without an outcome as possibly sent. Resubscribe with snapshots and resolve unfinished operations before admitting successors. Never replay the entire log in Python.
3. Append success with receipt, definite refusal, or unknown. Retry definite transient refusals within policy. After an uncertain attempt retry only under a target guarantee that deduplicates and returns the original outcome for the same ID, within its window measured from the first attempt with room for the request timeout. A later refusal cannot disprove an earlier write.
4. Without that guarantee, on expiry, or after exhausting retries, park uncertainty in `unresolved`. Block competing operations and retain evidence. Reconcile against authoritative provider evidence through an audited outcome append. No automatic new ID or workflow approval API. A permanent refusal stays visible. A failed maintain must not busy-loop. Suppress the same failed transition until explicit repair or a new target. A failed commit retains its obligation.

Start with one optional rolling count and/or exact nonnegative value limit per action partition, such as vendor per day. Charge once on admission, including uncertain attempts. Retries share the charge. Count admissions through the whole window even after undo or refusal. Over-limit work waits on the next expiry, and a single request larger than the limit is diagnosed immediately. Give cleanup its own capacity so a saturated send budget cannot prevent release. Test two different keys racing for the last unit. Add provider request limits separately if retries themselves must be throttled.

This design assumes **one active runtime per schema**. Enforce replacement only after the old writer has stopped and outstanding database writes are resolved. Multiple workers are fine. Multi-writer fencing is out of scope. No engine can promise exactly-once delivery to an arbitrary external service.

## 5. Incremental loops and agents

Keep the [branch's reuse contract](2026-12-11-incremental-loops.md#3-reuse-algorithm), [typed encoding](../../src/mz_workflows/protocol/framed.py), [cold reference](https://github.com/sjwiesman/mz-agents/blob/9372e89a04118508f52bc589cbd4f46e50a7e95c/tests/sdk/replay_oracle.py) and [13-transition fixture](https://github.com/sjwiesman/mz-agents/blob/9372e89a04118508f52bc589cbd4f46e50a7e95c/tests/sdk/test_forest_fixture.py). Adapt the [forest builder](https://github.com/sjwiesman/mz-agents/blob/9372e89a04118508f52bc589cbd4f46e50a7e95c/src/mz_workflows/protocol/forest.py) to describe ordinary nodes. A loop adds a rule for composing ranges. It needs no separate validity, publication or scheduling mechanism.

### Calling tools in a transition

```python
async def process_page(ctx, i, state, order_id):
    page = await ctx.observe(next_page, order_id, state.cursor)
    rule = ctx.rows(shipping_rules).get(page.region)
    if rule is not None and rule.reserve:
        reservation = await ctx.maintain(reserve, Slot(order_id, page.id))
        receipt = await ctx.commit(
            notify, Notice(order_id, page.id, reservation.reference)
        )
        state = state.record(receipt.message_id)
    state = state.advance(page.next_cursor)
    return Stop(state) if page.last else Continue(state)

async def fulfill(ctx, order):
    return await ctx.loop("pages", init=Progress(), inputs=order.id,
                          transition=process_page)
```

The first await of a missing reservation ends the evaluation. Only that slot can be placed. The result lets the same transition construct the notice on a later snapshot. A rule change before the notice passes its gate can prevent it. After admission, the notice survives even if the rule later changes and the slot is released. Choose an obligation key that reflects the business promise. For one notice per reservation include the reservation reference. To send only once per page, key by order and page and surface a changed payload as a conflict.

A callback is deterministic given its arguments and recorded reads. Calls emit data. Only workers handling separate observable and action requests perform I/O. Allow nested loops, ban hidden mutable captures and direct time, and inherit restrictions from the enclosing computation. A loop inside `compute` or `step` stays read-only. A workflow loop with write capabilities can call a computed helper and act on its return in the transition. Use explicit inputs and a seed covering workflow key, enclosing scope and capabilities, typed path, build, callback, codec, initial state and inputs. Avoid unrelated driver fields.

### Materialize composes the loop

The SDK lowers `ctx.loop` to a sequence of balanced spans. Transitions and spans share the node machinery with `compute`. A transition that declares effects uses the enclosing workflow's authority, so wrapping every transition in public `ctx.compute` would be incorrect. A span asks how far execution gets through a fixed range with a given incoming state. Use nominal width in the key so the question is known before discovering a stop. Include actual end, control tag and outgoing state in the answer.

```text
span(seed, lo, width, state)
    exact valid hit    -> reuse the evaluation
    width = 1          -> demand transition(seed, lo, state)
    otherwise          -> demand left = span(seed, lo, width/2, state)
        left stops     -> return its stop and actual end
        left continues -> demand right = span(seed, lo + width/2, width/2, left.out)
                          return its answer with edges to both halves
```

Start with `[0,1)`, then `[1,2)`, `[2,4)`, `[4,8)` and so on. Demand the next span only after a continue. If position 5 stops, the span starting at 4 with width 4 ends at 6. It has no dependency on positions 6 or 7. A suspension leaves an open path with completed siblings and no completed answer. Bound positions and depth. Every descent halves the width and every advance consumes a completed range.

Use static SQL for the following rules. Width and position are data. No per-loop SQL generation or Python graph traversal is required to decide which recorded work is due.

| View | Loop rule |
| --- | --- |
| `demanded` | From a reached loop call, follow clean spans, expand a missing span to its left half and follow a completed continue to its right half. Use WMR over bounded descriptors for the current path. Stop at a miss, wait or stop. |
| `reusable` | Look up the exact node key for a span or transition. A changed incoming state misses. Once the state converges, whole remaining spans can match again. |
| `due_nodes` | Emit only missing executable transitions or enclosing functions needed to discover new control flow. Structural spans never invoke Python. |
| `repairable` | Compose a header from verified child references. Check seed, adjacent boundaries, equal nominal half widths and exact state continuity. Omit the right edge on an early left stop. Share unchanged children. |
| `desired`, `await_demand` | Select declarations through accepted references, including skipped spans. Select unresolved awaited operations separately through the valid open path. A passive suffix contributes neither new demand nor authority. |
| `retire_*` | Follow the union of retained references with WMR. Keep changing root roles and attempt sequences out of recursive membership keys. |

Before a suffix can be reused, compare the entire continuation including pending proposals, usage, visibility and control state. A declaration collected by the engine stays local to the leaf. Carry a receipt or proposal in state only when later code depends on it. Reject duplicate business keys across the combined decision.

The [earlier four-transition SQL fixture](data/2026-12-12-loop-views.sql) is a behavioral baseline. It demonstrated a clean stop, a gap after a rule change, convergence, passive suffix isolation and partial receipt arrival on Materialize v26.47.0. Its separate `bad_blocks`, longest-match `reusable_at` and `resume` views are superseded here by shared validity, exact lookup and demand. Its prebuilt blocks do not prove this design.

### The loop cost contract

The [SQL fixture](data/2026-12-12-loop-views.sql) is a correctness example with a known scaling problem. Its recursive `members(bid, used)` copies a root's role to every descendant. In a separate scratch experiment on Materialize v26.47.0, the first transition became invalid and suspended. Moving the retained tree from used to candidate changed the role of every block.

| Completed transitions | Blocks changing role |
| ---: | ---: |
| 64 | 127 |
| 256 | 511 |
| 1,024 | 2,047 |

These are logical membership changes. CPU, arrangement churn and bytes need separate measurement. A fast boundary lookup and zero callbacks can still hide a linear update in SQL.

Require a loop with H completed transitions and bounded state to resume a clean prefix with O(log H) boundary metadata and no historical callbacks or payload reads. A single changed leaf that converges immediately should cost its changed dependency edges, a logarithmic path and that callback. Suspending at the first leaf must not relabel an unchanged suffix. Count actual changes in demand, declarations or retired objects separately. Explicitly reading an entire history costs its size.

Compare old and new accepted spans by shared evaluation ID before descending into changed ranges. Maintain the declaration difference only along changed edges. Keep the prior standing declarations in place during a wait. A passive candidate can be validated for reuse but cannot drive refreshes, wakeups or actions. Prove that distinction for nested loops and shared subtrees. The exact SQL for active demand and declaration differences remains open. Resolve it early, before committing to the storage layout.

### Discover new calls within a pinned invocation

SQL can maintain every recorded dependency. Only executing a function can reveal a new Python branch. When the body reaches a loop, the SDK requests the indexed answer for that call at `read_at`. A hit returns an opaque reference and the value the caller needs. A miss can return the next transition and its arguments. No skipped witnesses, intermediate payloads or declarations cross the wire.

A fresh transition's output is invisible to the pinned snapshot. Allow the SDK to evaluate a bounded batch of immediately reachable pure calls using the same span rules and exact `Lookup/Found` requests. Keep new values private across fetch retries on this pin. Return new traces and reused references together. The runtime verifies the batch against the supplied answers. SQL checks composition and current evidence before publication or admission. Never require a durable cursor update, new snapshot or worker dispatch per leaf. If the batch ends, append the verified partial path and let views derive further demand. Test with batching disabled and with a different worker for each invocation.

Use persistent sequence handles to share prefixes of large histories. Store prompts as immutable parts bound to the exact logical request. Expand only requested ranges at the provider boundary. A whole JSON list is a whole replacement. Full-history prompting still consumes quadratic total provider input across a growing conversation.

### Keep `run_agent` a library

Implement `run_agent` with the public loop. Alternate a model transition using `observe` and a tool transition using bound reads or observations. Maintain and Commit tools accumulate typed proposals in loop state. Bind business keys, recipient, allowed fields and limits in application code. Validate output and proposals before declaring anything in the outer body. Do not expose a model-selected target by default. Wrap a read-only specialist in `compute` for live findings or `step` for a frozen finding.

Keep staged tools as the default. A model that proposes a write has no receipt until the application actually authorizes it. When a later model turn needs the real result, the author can supply a tool callback that explicitly awaits a bound action in the transition. Feed the typed result back as a tracked tool result. Such a callback gives the model authority to cause a write before a final verdict. Validate permissions and budget first. A turn limit or later model failure cannot retract an admitted commit. This uses the same public primitives and needs no special agent mode in SQL.

Include tool bindings, model version, instructions, schemas and context selection in the seed. Track turns and usage once per answered request. Bound model turns, request bytes, tool calls and proposal count. A valid final answer on the last permitted turn succeeds. Otherwise fail without publishing a partial decision. Recheck live permission dependencies before sending protected context or applying proposals. On revoked or unknown access, discard affected history and derived content or fail closed, including when the originating turn is outside the selected window. Explicitly choose any bounded context policy. Never silently truncate.

Example trace with model, lookup, model, receipt read, model at positions 0 through 4. The answer to 4 resumes at 4. If the receipt changes first, resume at 3. If 3 returns the identical continuation, reuse the answer at 4. If its request changes, a late answer to the old fingerprint is irrelevant. With staged tools only a validated final decision can request the hold. Materialize sees no agent-specific tables or queue.

### Subagents

Support subagents without requiring a child-workflow lifecycle. Choose the composition boundary according to who needs the result.

| Need | Proposed implementation | Ownership |
| --- | --- | --- |
| A supervisor asks a specialist a question during one decision | A bound tool calls `ctx.compute` on a read-only specialist that runs `run_agent` as a nested loop. | The enclosing workflow owns the decision and effects. |
| Many decisions share a finding, or a specialist must refresh independently | A separate workflow runs over a keyed application view and publishes its typed result as a materialized view. Consumers read it like other data. | The specialist has its own driver, validity and effect ownership. |

For the first pattern, adapt the existing [support supervisor](https://github.com/sjwiesman/mz-agents/blob/9372e89a04118508f52bc589cbd4f46e50a7e95c/examples/agents/supervisor/app.py). Its billing and technical specialists already return structured findings. Pass bindings explicitly and persist findings in the continuation. A mutable closure such as the example's `found` set would be empty when a callback is skipped.

```python
async def ask_billing(ctx, question, customer_id):
    answer = await run_agent(
        ctx, billing_model, question, output=BillingFinding,
        tools=[Read(statements, key=customer_id, fields=("invoices",))],
    )
    return answer.output

async def billing_tool(ctx, question, customer_id):
    return await ctx.compute(ask_billing, question, customer_id)
```

The supervisor chooses whether to consult billing. Application code binds the customer, model, tools and limits. Start with read-only specialists. Return the validated finding to the supervisor and let the supervisor declare actions. Run an explicitly authorized effectful callback outside `compute` and `step` under the ordinary await rules. Never wrap a specialist that uses live data in an opaque observation or seal its findings by default.

Identify each nested invocation by parent path, transition, tool-call slot and explicit inputs. Use the same snapshot within an evaluation and a fresh one after suspension. Record nested dependency edges and retain partial child roots while waiting. Charge model calls to the enclosing budget, bound depth and fanout, and recheck permission evidence before reusing a finding. Give the supervisor only the result it needs.

**Acceptance trace.** Consult billing and technical support on the same ticket. Change only the regional incident. Recompute the affected technical work and reuse billing. If the typed finding stays equal and the supervisor's other inputs remain valid, repair the supervisor edge without invoking its Python function or model. If the finding changes, continue from the first affected supervisor turn. Repeat after restart, mid-wait, after permission revocation and with a specialist over budget. A skipped specialist must neither lose a finding nor duplicate a write.

## 6. Maintenance

Maintain distinct indexed delete IDs for each fact family. An old evaluation can go only once no current head, standing decision, outstanding operation or retained object needs it. Preserve unresolved attempts, live budget windows, the latest confirmed state and resource sequence, step seals and permanent commitment identities. Keep memo answers for their declared lifetime. Do not let an audit TTL change workflow behavior. Lifetime deduplication has a storage cost proportional to distinct obligations. An application needing bounded lifetime must define a business retirement boundary first.

Keep the child and object closures of latest attempts, accepted decisions and retained candidates, unfinished requests, partial results of active waits, referenced seals and their object closures. Bound candidates to one previous branch per position. Release abandoned candidates under pressure. Maintain reachability by indexed edges. A sealed result needs only its output closure once validation is durable. Do not keep every intermediate prompt or evaluation solely because it once led to a seal.

Start with a bounded maintenance barrier shared by all writers. Drain pins covering read through record and provider request expansion. Select a batch from indexed retirement views, then delete by immutable IDs under exclusion. Index delete keys on target tables. Delete references before payloads, preserve heads against resurrection, and make every interruption safe to resume. Never match nullable whole rows. No independent cleanup process while the runtime is active. Compare all observable views and the next decision before and after cleanup.

Retain stable external identities across builds and invalidate node keys when code changes. Operational tooling and deployment procedures are outside this design.

## 7. Build order and acceptance gates

Follow the [implementation plan](2026-12-13-materialize-implementation.md) for individual changes, dependencies and the first runnable milestone.

Implement in a clean tree using the current revision as a reference. Port tests by invariant. Each stage should run against a scratch Materialize database with scripted services. Start with the smallest risky vertical slice and keep the same tests as the engine grows.

| Stage | Deliverable | Exit test |
| --- | --- | --- |
| 0. Prove the node rules in SQL | Extend the node repair fixture to drive static views without a worker. Specify the same rules in a cold evaluator and the formal models. Measure early loop suspension before fixing the schema. | Change a guard and a child together. Require no work for the abandoned child. Then change a child's witness and declaration while preserving its value. Require a new binding, no parent invocation and a clear only after acceptance. |
| 1. Prove the read and output paths | One generated adapter, static indexes, `due_nodes`, read-only `ctx.compute`, strict pin, WebSocket miss, verified evaluation and indexed materialized outputs. Use a real source-backed input as well as tables. | Two fetches straddling a write see one snapshot. Exercise a cross-schema input. SQL and a second workflow consume the same accepted return. Exercise stale, equal, changed, null and withdrawn outputs. Duplicate keys fail closed. |
| 2. Ship the invoice slice locally | One standing decision, maintain set/replace/clear, commit ledger, wait sets, SDK `ctx.all`, absolute timers, scripted actions and indexed recovery. | Run the invoice changes in section 1, count helper and parent invocations, move the deadline, restart at each write/send boundary and race withdrawal with admission. No duplicate obligation, leaked hold or stale cleanup. |
| 3. Add external reads and safeguards | Observations, TTL, step seals over the read-only evaluator, budgets, retry windows and maintenance. | Equal refresh causes no new effect. Expired evidence cannot authorize a send. A seal survives changes and cleanup. One budget unit admits one contender. Unknown outcomes block replacements. |
| 4. Integrate replay | Compose spans with the shared node views for multiple seeds, nested loops and standing roots. Port the forest fixture through protobuf, worker loss and maintenance. Use replay-disabled execution as the oracle. | Match exact callback sets below, including nested invalidation and the change between reuse and record. No speculative calls or effects from candidate ranges. |
| 5. Add agents and measure | Scripted invoice and supervisor agents on the public loop. Add a provider adapter after parity. Publish query plans, measurements and failure traces. | Meet the cost gates below and the subagent acceptance trace. Verify changed tool bindings, revoked grants, final-turn success, over-limit failure, restart and late answers. |

**The first implementation milestone ends at stage 2.** Demonstrate the dangerous races with fake external services before adding richer authoring features. The rewrite is complete only through stage 5.

### Verification

- Start with [the formal execution model](../../formal/MODEL.md), [Model.tla](../../formal/spec/Model.tla), [Replay.tla](../../formal/spec/Replay.tla) and [Model.lean](../../formal/lean/Model.lean). Update prose, TLC and Lean together with each semantic change. Retain replay equivalence, stale-gate exclusion, irreversible admission, held state, seal finality, safe deletion and progress after quiescence. Retire event publication proofs with the feature. Run both formal check scripts and check actual mutation verdicts.
- Port the relevant [gate](https://github.com/sjwiesman/mz-agents/blob/9372e89a04118508f52bc589cbd4f46e50a7e95c/tests/engine/test_gate.py), [commit](https://github.com/sjwiesman/mz-agents/blob/9372e89a04118508f52bc589cbd4f46e50a7e95c/tests/engine/test_commit.py), [invocation](https://github.com/sjwiesman/mz-agents/blob/9372e89a04118508f52bc589cbd4f46e50a7e95c/tests/engine/test_invoker.py) and [maintenance](https://github.com/sjwiesman/mz-agents/blob/9372e89a04118508f52bc589cbd4f46e50a7e95c/tests/engine/test_maintenance.py) regressions. Run engine suites one file at a time with `MZ_REQUIRED=1`. Add randomized cold-versus-incremental comparisons of outputs, reads, waits, requests, declarations and actual calls at every boundary. Regenerate protocol fixtures for the new wire contract.
- Restart with empty runtime queues and fresh workers between every pair of durable facts. Compare demand, selected repairs, outputs and operations. Change the replacement child's witness before acceptance. Exercise a stale repair racing a new driver, a partial nested wait and cleanup of the superseded evidence.
- Compare the inline and computed invoice checks against the cold evaluator. With a stable driver require only `fully_received` on 4 → 5, then `fully_received` and `review` on 5 → 10. Change an unrelated driver field and require reuse of the helper. Add a direct receipt read in the parent and require re-entry even on equal helper output.
- Run the same function through `compute` and `step`. Change a private read before sealing, then after sealing. Only the live call should track the latter change. Suspend on an observation, restart on a fresh worker and test nested read-only loops. Reject a write hidden in a nested tool or reused transition before admission.
- In the 13-transition case require `[]` for clean resume, `[5]` for equal output, `[5, 6]` for divergence then convergence and `[5, 6, 10]` for a second independent change. A difference in staged proposals carried in the continuation prevents suffix reuse. Mutate a candidate while 5 waits. Pause after callback 5 and change its witness before recording. Repeat with a skipped nested leaf.
- Compare cold and reused declarations as well as results. Await a maintained replacement while the old version stands, then pass its receipt into a commit. Crash after each admission and before every answer. Test successful null, refusal, uncertainty, A → absent → A, changed input before admission, an old response after departure and a failure after a successful await. Skipping a clean leaf must keep its hold with zero sends. Removing that leaf in a complete decision must clear it exactly once. Compare staged and explicitly awaited agent tools on a turn-limit failure.
- Compare a direct await with a one-element `ctx.all`. Test empty input, repeated handles, mixed observations and effects, reversed completion order, partial failure, uncertainty, restart after the first result and stale evidence during a wait. Run inside and outside a loop. Require one demand per unresolved identity, no repeat send for a confirmed action and no replay per partial result on stable inputs. Check that omitting a previously awaited maintain from the next complete decision releases it, while an omitted commit stays committed.
- The [recorded Materialize baseline](data/2026-12-11-loop-baseline.jsonl) shows the problem. The scripted agent at 32 and 64 steps used 1,616 and 6,304 call hashes, and 403,355 and 1,543,363 wire bytes. Those are prototype measurements, not rewrite results.
- Reuse the [branch's scaling procedure](2026-12-11-incremental-loops.md#scaling-experiment) on Materialize. For bounded state and context, require at most 2.2× cumulative wire bytes, callback work, hashes and live payload bytes per doubling after warmup. Allow 2.5× for block metadata and measured arrangement memory. Test 16/32/64 model calls and 32 through 512 cursor steps. A straight append of N full leaves uses fewer than 2N nodes for completed full spans, plus at most a logarithmic path of shortened spans at a stop. One isolated equal-output change visits at most `8 * ceil(log2(H + 1)) + 8` blocks for H transitions. A clean hop is never rehashed.
- Add 1,000 unrelated keys. No unrelated payloads may be fetched. Verify index use and arrangement deltas, including GC, dormant loops and high fanout. Separate provider input, intentional full-history reads, startup snapshots and maintenance from steady-state work. Report missing memory measurements as unverified. If a gate fails, fix the dataflow or narrow the supported workload explicitly before release.

## 8. Open questions

The requirements above are fixed. The choices below need a design decision, a test or a measurement. Start with output validity, awaited effects, the SQL schema and loop costs. Keep the SDK small by resolving these in the data model, application views or libraries where possible.

### 1. What does a materialized output mean while the producer is changing?

- Should the public relation expose the last successful return with separate status, only current results, or both? What should SQL see during the first wait, a timer, a failed replacement, deployment and departure?
- How does a consumer distinguish missing, null, stale and unavailable? How does a join or aggregate preserve enough evidence to prevent stale admission or accidental withdrawal several workflows downstream?
- Can one indexed materialized view with typed application projections cover reporting, workflow composition and shared findings? How do equal values avoid waking consumers while permission or validity changes still propagate?

### 2. What should maintain guarantee about external drift?

- If an administrator removes a confirmed grant, should the engine restore it, report drift or respect the external change? Which system is authoritative?
- Can a keyed application view or a fresh observation supply actual state? How do we distinguish a delayed echo of our own write from genuine drift, and avoid overwriting another owner's changes?

### 3. Which feedback loops converge?

- A payment removes its invoice from an unpaid view. Departure reverses the payment and the invoice reappears. How should authors identify this cycle before deployment?
- Can action metadata and SQL dependencies identify direct and indirect cycles, including through workflow outputs? Which cycles are provably safe? What evidence of repeated oscillation should pause external writes, and how does an operator resume them?

### 4. Which loop idiom is incremental end to end?

- Does the explicit transition API give authors a natural way to express pagination, parallel items, nested specialists and growing state without copying a history or rebuilding every declaration? Can a simpler library wrapper provide equivalent isolation?
- Can indexed SQL maintain active demand, earliest invalid position, reusable suffixes and declaration differences without recursively relabeling retained blocks? Compare the baseline above with exact, fixed-width spans for append, early suspension, equal-state convergence, a new stop and abandonment.
- Which WMR relations dominate arrangement changes, CPU and memory as history grows? Measure the cost of withdrawal separately from the cost of retaining an untouched suffix. Reject designs that merely move a history scan from Python into SQL.

### 5. What is owned after partial success?

- Suppose hotel succeeds and flight refuses in `ctx.all`. If the author catches the failure and returns "unavailable", the hotel was still declared. How can the author deliberately release it? Can existing primitives express that choice without explicit undo?
- Compare a caught refusal, uncaught exception, indefinite observation wait, replacement of A by B, abandoned loop branch and a commit followed by failure. For each, identify the standing declaration, applied state, pending demand, next cleanup and result visible to the author.
- When an awaited operation is unresolved, what evidence permits a replacement, repair or later cleanup? Test late confirmation after departure and recovery after each durable write.

### 6. Which observations can be shared and when are they fresh?

- Should memoization be per decision, per workflow key or shared by arguments? Could a vendor workflow publishing one result for 10,000 invoices eliminate the need for shared memoization? Which tenant, access, model and version boundaries belong in identity?
- On expiry, must consumers wait, or can some use the prior answer? How should failures be cached and retried? How do we coalesce identical work and avoid synchronized refreshes while preserving strict freshness where required?

### 7. What guarantees progress?

- Separate transport deadlines, retry exhaustion, decision deadlines, observation expiry and the provider's idempotency window. Which deadlines can use ordinary time dependencies? What wakes a workflow waiting indefinitely on a provider or one member of a wait set?
- What happens when a deadline moves, a result arrives exactly at the deadline, the runtime is down, or one request can never fit a budget? Which conditions require operator evidence? A timeout alone cannot establish that an external write failed.

### 8. How does input readiness differ from absence?

- How should a workflow express acceptable lag or readiness across independent sources? Can application SQL supply readiness without filtering the entire driver to zero rows and triggering mass cleanup?
- Define behavior for a stalled source, stale snapshot, permission failure, partial backfill, null key and duplicate key. Test both new admission and cleanup during the outage and after recovery. Which readiness evidence must be checked again at the gate?

### 9. What is the smallest complete relational engine?

- Specify the base facts, identities, keys, view dependency graph, indexes, subscriptions and retention roots. Can SQL fixtures alone drive evaluation, publication, seals, admission, observation demand, recovery and maintenance before implementing the transport?
- Can the runtime recover all outstanding work from subscriptions and indexed reads after losing every queue? Verify that only transport, coordination and validation remain outside SQL for recorded computations. Can every blocked operation be explained by an indexed query?

### 10. What does an operator need on day one?

Deferred. Operational concerns are outside this rewrite.

- How can operators pause sends while retaining state, inspect the evidence behind a decision, and reconcile uncertain writes? Can a shadow evaluation compare outputs and effect differences without dispatching actions, polluting live caches or making unintended provider calls?
- How do batching, backpressure and fair scheduling protect unrelated work during large changes? How do restart and restore rebuild queues from indexed relations and preserve the commitment ledger?
- What can each worker fetch or execute? How long may inputs, prompts, results and traces be retained? How can schemas, projections and builds change without accidental cleanup, lost identities or repeated commitments?

### 11. How are agent costs bounded across decisions?

- How should calls, tokens, actual provider spend, concurrent observations, invalidation frequency and decision age be limited per key, workflow and tenant? A per-turn cap alone leaves repeated reactive runs unbounded.
- Can observations and actions share budget accounting? How should estimates be reserved, actual usage recorded and retries, cached answers, cancellation and nested calls accounted for exactly once?

### 12. How do we prove incrementality across the system?

Measure each change with unrelated state held fixed, then grow the unrelated state. Which work scales with the change, and which costs still scale with history or fanout?

| Stimulus | Target work to verify |
| --- | --- |
| Input changes or observation arrives | Affected dependency edges and decisions |
| A computed helper returns an equal value after a read changes | Repair the affected edges with zero invocations of otherwise valid callers or siblings |
| Effect confirms | Outstanding waits and actual outcome readers, plus reconciliation for that resource |
| One of 10,000 declarations changes | The changed declaration and its consequences. Measure Python enumeration, wire bytes, SQL writes and arrangement changes independently. |
| Unrelated key arrives | No read or replay of existing unrelated cases |
| One loop leaf changes | Affected paths, recomputed transitions and changed outputs |
| One deadline passes | Timers and dependents due at that boundary |
| Maintenance runs | Eligible records and changed reachability, with bounded interruption of live work |

When should independent resources be separate driving rows? Where do we need shared immutable declaration sets or deltas to avoid resending an entire large result?

### 13. When does a subagent need independent execution?

- Which use cases fit a specialist tool implemented by `compute` and nested `run_agent`, and which need a separate workflow over a view? For dynamically requested independent work, can a published request relation provide stable identity, cancellation by withdrawal and result correlation without a child lifecycle?
- How should multiple specialists run concurrently, share budgets and propagate waits, refusals, fallbacks and permission changes? What happens when a supervisor changes its question while an earlier specialist is still working?
- What concrete example, if any, requires independent child ownership beyond these two patterns? Demonstrate it before adding a new primitive.
