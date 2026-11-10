# The round loop as a fixed point

Status: proposed, not implemented.

## The problem

A step gets its inputs by replaying from the top against a snapshot. The runtime
opens one read transaction, fixes `read_at`, fetches the warm keys (the step's input
keys, the previous run's read set, keys learned so far in this invocation), and
POSTs. A step that touches an unknown key answers `needs` with `missing`, the runtime
fetches those keys in the same transaction and POSTs again. `max_rounds=8` rounds or
`max_hold=5s` ends the transaction and restarts at a fresh `read_at`, keeping
`learned`. Three restarts raise `RuntimeError("did not converge")`
(`src/mz_agents/runtime/invoker.py:112-180`).

Four things are wrong with this.

- 8 and 3 are arbitrary. A cold step with a chain of more than about 24
  data-dependent reads, such as walking a linked list, always fails.
- `learned` is local to `invoke()`. The work queue retries a raised handler with
  backoff (`watch.py:_handle`), each retry starts from nothing, fails identically,
  and no run is ever recorded. The case sits in `due` forever with nothing in `runs`
  to say why.
- The cap conflates slow convergence (every round learns a key the step will read
  again) with non-convergence (a key derived from `uuid4()` or the wall clock, which
  changes on every replay). The first deserves patience, the second deserves a
  recorded failure.
- The read transaction is held across HTTP calls. It pins the `since` of every
  collection in the engine schema's time domain for up to `max_hold`.

## The round loop is a fixed point

Fix `read_at`. Let `S` be the set of keys the snapshot knows, each present with a
value or absent, and let `missing(S)` be the keys the step demands when run on `S`.
The loop computes

    S_0     = input keys ∪ previous reads ∪ learned
    S_{i+1} = S_i ∪ fetch(missing(step(S_i)))

`fetch` is a lookup in `current` and `visible` at `read_at`, so it is a pure function
of its keys. If the step is a function of its snapshot, as the protocol requires,
`missing` is a function of `S_i`. The sequence is monotone, so it has a least fixed
point `S*`, and the loop reaches it in finitely many rounds exactly when `S*` is
finite, that is, when the step reads finitely many keys on this snapshot. A chain of
`N` data-dependent reads reaches `S*` in `N + 1` rounds. Nothing in this depends on
the number 8.

### What signals exist

The SDK only ever reports keys the snapshot does not hold (`ctx.py:_probe`,
`_get`), so a `needs` round from an honest endpoint always adds at least one key.
The runtime must not take that on trust. `verify_invoke` already rejects a `needs`
that names a key the snapshot holds (`verify.py:31-35`), but the invoker calls it
only after the round loop ends (`invoker.py:171`). An endpoint that keeps answering
`needs(missing=[K])` for a known K would loop within the hold limit and be
redispatched forever, adding nothing. So every response is verified before anything
below applies, and the progress argument counts only verified rounds. "A round
produced no new key" is then a protocol violation, not a signal. "Keys never
repeat" is what every chain walk looks like, so it is not a signal either. By
observing the key stream alone, slow and non-convergent runs are
indistinguishable.

What separates them is replay determinism, and it is observable. A deterministic
step run on `S_{i+1}` takes the same path as on `S_i` up to the point where it
stopped, and then reads the keys it demanded. So for every round

    missing_i ⊆ reads_{i+1}

A `uuid4` step demands `result:fp_i` in round `i`, builds a different `fp_{i+1}` in
round `i+1`, and never reads `fp_i` again. The rule catches it on the second round,
before any budget matters. Call this the re-read rule. It holds for every SDK
construct: `_All` resolves every item on every replay, `_probe` records its reads
only once all are known, timer, race, child and event keys are functions of names,
and call fingerprints are functions of the request. It needs `needs` responses to
carry `reads` (today they carry only `missing`, `invoke.py:102-103`). The stronger
form `reads_i ∪ missing_i ⊆ reads_{i+1} ∪ missing_{i+1}` is equally sound and costs
nothing extra.

The re-read rule is exact within one `read_at`. Across restarts the snapshot may have
changed, the step may legitimately take a new path, and a key fetched on the old path
is simply unused. So the rule applies between consecutive rounds of one transaction,
and across transactions the only invariant is that the learned set grows.

That the learned set grows is progress only under an assumption worth stating: the
keys a step demands are a function of the values in its snapshot, not of `read_at`.
A step is allowed to read `ctx.now`, and a step that builds a tool request from
`ctx.now.isoformat()` is a function of its inputs in the protocol's sense. But its
`result:` key changes with every transaction, so each transaction learns a key the
next one never uses, and no number of transactions converges unless one of them
completes within `max_hold`. The same step already makes a fresh tool call on every
re-run today, so it is a bad step for a reason independent of this plan, and the
SDK docs say so. The runtime still needs to fail it rather than accumulate keys until
`max_keys`, and to fail it with the right name: its read set is small, it is the
discovery that does not settle. That is rule 5 below.

The rule does not catch a deterministic step with an infinite key space, such as
`while True: ctx.read(f"counter/{i}")` over absent keys. No finite observation can,
since that is the halting problem. A step like that is a step with an infinite loop,
and the answer is a generous budget on `|S|` that records a failed run, not a round
cap that fires on honest chains.

### Convergence rule, stated

1. Within one `read_at`, loop while the step answers `needs`. There is no round
   limit. Every response, `needs` included, is verified first. A `needs` that names
   a known key, or that reports a read the snapshot does not hold, is a protocol
   violation: nothing is recorded, nothing is learned from it, and the work queue
   backs off as it does for any violation.
2. If a key demanded in round `i` is not read in round `i+1`, the step is not a
   function of its snapshot. Record a `failed` run with type `NondeterminismError`
   and the reads of round `i+1`, so it re-runs only when an input changes.
3. If `|S|` passes `max_keys` (default 10,000, alongside the 16 MiB request limit),
   record a `failed` run with type `ReadSetTooLarge` and no reads, so an operator
   must act. This is the same handling the protocol already specifies for
   `SnapshotTooLarge`, and can be its implementation.
4. The transaction ends on `max_hold`, or on an endpoint or database error. In both
   cases everything learned from verified rounds is persisted after the read
   transaction closes, and the next transaction continues from it. On `max_hold` the
   invoker returns normally and the case stays due. On an error it persists and then
   re-raises, so the work queue's backoff applies to the error and not to discovery.
   Restarts are unbounded, because every transaction that does not converge adds
   keys or trips rule 2, 3 or 5.
5. Keys persisted by earlier transactions that this transaction's last round neither
   read nor demanded are dead. A path change on a new snapshot leaves a few. A read
   set that depends on `read_at` leaves one or more per transaction, forever. If the
   dead keys pass `max_dead_keys` (default 1,000), record a `failed` run with type
   `ReadSetUnstable`, the reads of the last round, and a message naming the first
   dead keys, so an operator can see which construct is at fault. This keeps rule 3
   for what it is, a read set that is too large, and names the other failure for
   what it is.

## What can live in Materialize

The user's ask is to build on Timely's support for fixed-point iteration. Being
precise about what that can and cannot mean here matters more than the SQL.

**The body cannot.** A `WITH MUTUALLY RECURSIVE` block, an iterative scope, a
`RETURN AT RECURSION LIMIT`, all iterate a dataflow fragment: the body is operators
Materialize runs. Here the body is `step`, arbitrary Python on a remote HTTP endpoint.
Materialize has no operator that makes an HTTP call, and if one existed it would hold
the iteration's timestamp open across the network, which is the compaction problem
again, inside the dataflow. So the iteration driver stays in the runtime. "Use
timely's fixpoint" does not fit the loop as it stands, and the honest statement is
that Materialize can hold the state of the iteration and maintain its derived views,
not run it.

**The key set can.** `S` is a set of keys per (workflow, case, step) that only grows
within a case. That is a table, `wants`. It is the durable form of `learned`, it
survives process restarts and work-queue retries, and it is what the previous run's
read set already is for a step that has a run.

**The fetch can.** The snapshot is `wants ⋈ current`, overlaid by `visible` and, once
the own-writes plan lands, `frozen`. Materialize maintains that join incrementally and
serves it from an index, so round 1 of every transaction is one indexed lookup instead
of three queries and an `= ANY(...)` list. `rollback` already pays for the join of
live reads with `current`, so a `warm` view is the same shape at the same cost. The
paper's own-writes invariant, that a re-run sees the value validation compared its
recorded read against, is then structural: both views read one join. Making
`rollback` consume `warm` is a separate change, because `rollback`'s ancestor-write
arm lives inside its recursion while `visible` is defined after it.

**The restart loop can.** A transaction that ends on `max_hold` has recorded no run,
so the (case, step) is still in `due`. If the invoker persists what it learned and
returns normally, the work queue re-dispatches once the watcher's frontier passes the
write (`watch.py:_settled_until`). The restart loop, the `for _restart in range(3)`,
leaves `invoker.py`. The driver is the existing `due` subscription, and `wants` is
the accumulator. This is the sense in which the iteration is "maintained by
Materialize": `due` holds the row until a run supersedes it, and `warm` holds the
growing snapshot.

**Snapshot-at-one-time is per run, not per iteration.** The protocol requires every
value in one recorded run's read set to come from one `read_at`. It does not require
every round of the search for that read set to share a time. Each transaction
re-fetches the whole warm set at its own `read_at`, and the step replays from the top
against it, so the final round's snapshot is consistent whatever earlier transactions
saw. Restarts already rely on this today. An iteration across times is therefore
compatible with the model, and the question for each design is only what a round
costs.

**A per-invocation SUBSCRIBE should not.** Delivering the snapshot by subscribing to
`warm WHERE case_id = ...` would create one dataflow per in-flight invocation.
The Watcher pattern suits a few small global views, not thousands of short-lived
filters.

**Where timely iteration does fit.** When the step's key function is declared rather
than opaque. A step that walks `row:nodes/<id>/next` could declare the traversal, and
deploy would generate a per-case recursive view whose rows are the closure, with
`ERROR AT RECURSION LIMIT` turning an infinite chain into a view error. The warm set
would then hold the whole chain on round 1. That is a real use of
`WITH MUTUALLY RECURSIVE`, it is opt-in, and it belongs to a later phase. It is
design 4 below.

## Designs

### 1. Lift the caps

Drop `max_rounds`. Keep `max_hold` as the only restart trigger. Apply the re-read
rule and `max_keys`. Persist `learned` in a `wants` table at the end of every
transaction that did not converge, and read it into the warm set. Keep the restart
loop in `invoke()` but make it unbounded, since every iteration either converges,
grows `wants`, or records a failure.

Fixes every listed problem except the loop's location. The restart loop is a second
scheduler inside the handler, duplicating what `due` already does, and a crash
between restarts loses nothing only because `wants` is written first, which is
already the design 3 mechanism.

### 2. Record every `needs` round as a run

Give `runs` a status `needs`, record each round's reads with values and its missing
keys as `want` intents, and add a `due` arm for `latest.status = 'needs'`. No held
transaction, each round is one autocommit fetch and one POST, and the whole loop is
the rollback-to-due cycle. The snapshot-at-one-time property holds per round.

Costs, measured against the current loop.

- Latency. Each round pays a write, a timestamp tick, a SUBSCRIBE update and a
  dispatch, roughly 100 ms to 1 s, against single-digit milliseconds in process. A
  100-node chain takes minutes.
- Rows. Each round re-records every read so far, `O(N²)` intents for an `N` chain,
  transient until `stale_runs` maintenance but real write amplification.
- Visible, incomplete runs. A `needs` run as `latest` withdraws the previous run's
  declarations, because `live_intents` counts writes, effects and children only for
  `done` and `pending` runs (`02_cases.sql:107-113`). Children vanish until the real
  run lands, approvals leave the queue, and `prev_ready` reads an empty intent set so
  settle windows restart. `step_blocked` blocks downstream, which is arguably right.
  Fixing the rest means a "latest decided run" distinct from "latest run" through
  `02_cases`, `03_current`, `05_gate` and `06_operations`.

The third cost is the decisive one. A `needs` round is not a decision, and the
engine's views all assume the latest run is. Rejected.

### 3. `wants` is the state, `due` is the driver (recommended)

Design 1's rules, with the restart loop removed from the invoker. One transaction per
dispatch. On `max_hold`, insert the new keys into `wants` and return. The case is
still due, the queue re-dispatches after the frontier passes the write, and the next
transaction warms from `wants`. On convergence, record the run as today. On rule 2
or 3, record the failed run.

- The common case, a few rounds, costs exactly what it costs today.
- A long chain converges across as many 5 s transactions as it needs, with its
  progress durable in a table, visible to an operator as `SELECT count(*) FROM wants
  WHERE ...`.
- A nondeterministic step records one failed run naming the key it did not re-read,
  and stops.
- Nothing in the views changes. `wants` touches no existing view, and `warm` is an
  optional read-side convenience.
- Work-queue retries no longer matter for convergence, because `invoke()` persists
  progress before it returns, normally or by raising. Backoff is reserved for
  endpoint and database errors, which is what it was for, and a retry after a 5xx
  warms from everything the failed transaction learned.

The remaining cost is a dispatch tick per `max_hold` window, which is negligible at
that scale.

### 4. Declared closures as recursive views

For steps whose reads follow a declared pointer, a manifest declaration such as
`Prefetch(relation="nodes", start="head_id", via="next")` generates a per-case
closure view. A sketch, with escaping trimmed:

```sql
CREATE VIEW closure_nodes AS
WITH MUTUALLY RECURSIVE (ERROR AT RECURSION LIMIT 10000)
    reach (workflow text, case_id text, key text) AS (
        SELECT c.workflow, c.case_id, 'row:nodes/' || (w.val #>> '{}') || '/next'
        FROM cases c JOIN world w ON w.key = 'input:' || c.workflow || '/' || c.case_id
        UNION
        SELECT r.workflow, r.case_id, 'row:nodes/' || (cur.val #>> '{}') || '/next'
        FROM reach r JOIN current cur ON cur.key = r.key
        WHERE cur.val <> 'null'::jsonb
    )
SELECT * FROM reach
```

`warm` unions it in, and the step sees the whole chain on round 1 of its first
transaction. This is the one place the request to use Timely's fixpoint applies
literally, and it is worth doing once a workload shows chains that design 3 handles
too slowly. Not now: it needs a new declaration, a new generated arm per traversal,
and a view whose size is the sum of every live case's closure.

## Plan for design 3

**Table** (`runtime/sql/tables.sql`):

```sql
CREATE TABLE IF NOT EXISTS wants (
    workflow text,
    case_id  text,
    step     text,
    key      text,
    at       mz_timestamp
)
```

Insert-only, like every engine table. Duplicate keys are harmless, and the invoker
inserts only keys the warm set did not already hold.

**View** (`03_current.sql`, after `visible`), optional in the first cut:

```sql
CREATE VIEW warm AS
SELECT k.workflow, k.case_id, k.step, k.key,
       CASE WHEN f.key IS NOT NULL THEN f.val
            WHEN v.key IS NOT NULL THEN v.val
            ELSE c.val END AS val
FROM (
    SELECT workflow, case_id, step, key FROM wants
    UNION
    SELECT workflow, case_id, step, key FROM live_intents WHERE kind = 'read'
) k
LEFT JOIN current c ON c.key = k.key
LEFT JOIN visible v ON v.workflow = k.workflow AND v.case_id = k.case_id AND v.key = k.key
LEFT JOIN frozen f ON f.workflow = k.workflow AND f.case_id = k.case_id AND f.step = k.step AND f.key = k.key;

CREATE INDEX warm_step ON warm (workflow, case_id, step);
```

`val` is SQL NULL for an absent key and JSON `null` for a present null, matching
`_Snapshot`. The `CASE` selects by row presence, not by `coalesce`, because a frozen
absence is a SQL NULL that must win over a present current value. It is the same
precedence the own-writes plan gives `rollback` and `due`, so the snapshot and
validation read one definition. Round 1 becomes `SELECT key, val::text FROM warm
WHERE workflow = %s AND case_id = %s AND step = %s`. Input keys and the `version:`
key still go through `_fetch`, as do keys learned in later rounds, which cannot be
in `warm` at a `read_at` fixed before they were written. Without this view, `_fetch`
simply gains `wants` as a fourth source of warm keys, and nothing else changes.

**Maintenance** (`maintenance.sql`):

```sql
DELETE FROM wants w
WHERE NOT EXISTS (SELECT FROM cases c WHERE c.workflow = w.workflow AND c.case_id = w.case_id);

DELETE FROM wants w
WHERE EXISTS (SELECT FROM runs r
              WHERE r.workflow = w.workflow AND r.case_id = w.case_id AND r.step = w.step
                AND r.at > w.at);
```

A run recorded after a key was learned carries its own read set, so the want is
subsumed. `runs` is a table, so the second delete reaches no temporal filter.

**Invoker** (`runtime/invoker.py`). `Invoker.__init__` loses `max_rounds` and gains
`max_keys: int = 10_000`. `invoke()` becomes one transaction:

```python
async def invoke(self, conn, workflow, case_id, step, reason):
    wf = self.registry.workflow(workflow)
    learned: list[str] = []
    wanted: list[str] = []
    try:
        async with conn.transaction():
            read_at = await self.db.now(conn)
            prev, prev_reads, timers, prev_ready, version = await self._previous(conn, workflow, case_id, step)
            wanted = await self._wants(conn, workflow, case_id, step)
            snap = _Snapshot()
            await self._fetch(conn, snap, workflow, case_id, step,
                              [*input_keys(wf, case_id, step), *prev_reads, *wanted, *extra])
            endpoint = ...
            demanded: list[str] = []
            started = time.monotonic()
            rnd = 0
            while True:
                rnd += 1
                req = self._request(rnd, snap, ...)
                res = await endpoint.invoke(req)
                problems = verify_invoke(endpoint.manifest, req, res)
                if problems:
                    raise ProtocolViolation(f"{workflow}/{case_id}/{step}: {problems}")
                used = {r.key for r in res.reads} | set(res.missing)
                unread = [k for k in demanded if k not in used]
                if unread:
                    verdict = _nondeterministic(unread, res)
                    break
                if res.status != "needs":
                    verdict = res
                    break
                if len(snap.text) + len(snap.absent) + len(res.missing) > self.max_keys:
                    verdict = _too_large(res)
                    break
                dead = [k for k in wanted if k not in used]
                if len(dead) > self.max_dead_keys:
                    verdict = _unstable(dead, res)
                    break
                demanded = res.missing
                learned += res.missing
                if time.monotonic() - started > self.max_hold:
                    verdict = None
                    break
                await self._fetch(conn, snap, workflow, case_id, step, res.missing)
            existing = await self._existing_calls(conn, verdict)
    except Exception:
        await self._remember(conn, workflow, case_id, step, learned, wanted)
        raise
    if verdict is None:
        n = await self._remember(conn, workflow, case_id, step, learned, wanted)
        log.info("%s/%s/%s: %d keys learned in %d rounds, still due", workflow, case_id, step, n, rnd)
        return
    await self._record(conn, endpoint, req, verdict, snap, version, prev_ready, existing, extra_reads)
```

`verify_invoke` runs on every round. Its `needs` branch additionally checks that
`reads` are all known to the snapshot and that `missing` is non-empty, so a verified
`needs` round always adds a key. `_nondeterministic` builds a `failed` response with
`error = ErrorInfo(type="NondeterminismError", message=f"demanded {unread} and did
not read them on replay")` and the reads of the last round. `_too_large` builds a
`failed` response with type `ReadSetTooLarge` and no reads. `_unstable` builds a
`failed` response with type `ReadSetUnstable`, the reads of the last round and a
message naming the first ten dead keys. All three go through `_record` like any
failed run. The `RuntimeError("did not converge")` and the `for _restart in
range(3)` go away.

`_remember` inserts into `wants` every learned key not already in `wanted`, with
`now()` as `at`, and returns how many. It runs after the read transaction closes,
since reads and writes cannot share one, and it runs on every exit that records no
run: the hold limit, an endpoint error, a database error inside the loop, a
protocol violation. Only keys from verified `needs` rounds are in `learned`, so a
violation persists what the honest rounds before it found. If `_remember` itself
fails, the original exception propagates and the next dispatch rediscovers, which is
what happens today on every retry.

`RuntimeConfig` (`runtime/runtime.py`) drops `max_rounds` and adds `max_keys` and
`max_dead_keys`.

**Protocol** (`docs/protocol.md`):

- 5.2: a `needs` response carries `reads` as well as `missing`. `reads` holds every
  key the step read before it stopped, and every one is a key the snapshot holds.
  `missing` is non-empty and names only unknown keys. The table row for `needs` says
  the runtime verifies the response, records nothing and checks the re-read rule.
- 5.3: replace the round limit paragraph. There is no round limit. The transaction
  ends on `max_hold` or on an error, the runtime persists the keys learned, and the
  case stays due. State the re-read rule as what the runtime checks on every round
  after the first. State the assumption: the keys a step demands are a function of
  its snapshot, so a request built from `ctx.now` is a different call on every run
  and a step that cannot finish a transaction with one does not converge.
- 5.4: add to the determinism rules the SDK enforces or documents: the runtime records
  `failed` with type `NondeterminismError` when a key demanded in one round is not
  read in the next, and `ReadSetUnstable` when keys learned across transactions stop
  being read. The existing value-based `NondeterminismError` guard stays as
  documented.
- 9: replace "Round limit reached" with "Hold limit reached, or an error mid-loop:
  persists the learned keys, records nothing, and the case stays due". Add
  `NondeterminismError` (failed, with reads), `ReadSetUnstable` (failed, with reads)
  and `ReadSetTooLarge` (failed, no reads, operator). Note that `ReadSetTooLarge`
  implements the `SnapshotTooLarge` row.
- `src/mz_agents/protocol/verify.py`: the `needs` branch also rejects a read the
  snapshot does not hold and an empty `missing`.
- `docs/protocol.schema.json` and `src/mz_agents/protocol/models.py`: `needs` allows
  `reads`.

**SDK** (`sdk/invoke.py:102-103`): the `NeedKeys` branch returns `reads=
list(ctx._reads.values())` alongside `missing`. `Ctx` needs no change, since
`_reads` already accumulates as probes succeed.

**Paper and essays**: `docs/papers/mz-agents.md` 5.5 and
`docs/essays/durable-execution-as-transactions.md` describe the eight-round cap.
Both change to the hold-and-persist description, and the paper's cost section gains
a sentence on `wants`.

**Tests**:

- `tests/protocol/test_models.py::test_needs_carries_only_missing` becomes "needs
  carries reads and missing, nothing else".
- `tests/protocol/fixtures.py`: regenerate the two `needs` fixtures with `reads`.
- `tests/sdk/test_properties.py:197-209`: the 100-round failure stays as the test's
  own bound, the SDK is unchanged.
- Sim: a step that walks a 200-node linked list through `ctx.read`, with `max_hold`
  set low enough to force several transactions. Assert one recorded run, `wants`
  non-empty mid-way and empty after maintenance, and no `RuntimeError`.
- Sim: a step that reads `result:` of a prompt containing `uuid4()`. Assert one
  `failed` run with type `NondeterminismError`, that it names the unread key, and
  that the case is not re-dispatched until an input changes.
- Sim: a step that reads `counter/{i}` forever over absent keys with `max_keys=50`.
  Assert one `failed` run with type `ReadSetTooLarge` and no reads, and that the case
  leaves `due`.
- Sim: a step that calls a tool with `ctx.now.isoformat()` in its arguments, against
  an endpoint whose first round takes longer than `max_hold`. Assert one `failed`
  run with type `ReadSetUnstable` after `max_dead_keys` transactions, naming a
  `result:` key, and `wants` bounded.
- Engine: `warm` returns SQL NULL for an absent key, the ancestor's tentative write for
  a key in `visible`, and the current value otherwise.
- Runtime: a work-queue retry after a simulated endpoint 5xx mid-chain resumes from
  `wants`, not from nothing: the 5xx arrives after 100 keys were learned in under
  `max_hold`, and the retry's first request carries all 100.
- Runtime: an endpoint that answers `needs(missing=[K], reads=[K])` for a known K.
  Assert `ProtocolViolation` on that round, nothing recorded, and that the keys
  learned before it are in `wants`.
- Protocol: `verify_invoke` rejects a `needs` with a read outside the snapshot and a
  `needs` with empty `missing`.
