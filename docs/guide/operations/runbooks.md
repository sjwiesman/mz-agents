# Runbooks

This page holds the day-two procedures for the situations that need a person, each with its symptoms, how to look, and what to do. Effects in state `unknown` have [a page of their own](unknown-effects.md). The SQL assumes the default engine schema `agents`.

Before you start, two terms. A **business key** is the part of an effect's arguments that names "the same write", such as the order a refund is for. Different arguments under one business key are different **versions** of that write, and at most one version is ever sent. See [effects](../concepts/effects.md).

## Conflicts between versions

### Symptoms

- A case waits on an effect that never gets sent.
- `held` shows the business key with `why = 'conflict'`.
- `conflicts` has rows.

Two cases want different versions of one business key. For example, two tickets for order `o-9` each decide on a refund, one for 4000 cents and one for 2500. The engine sends neither until someone chooses, unless the action declares `on_conflict="first"`, in which case the version whose settle window ends first wins without you.

### Look

```sql
SELECT workflow, action, key, effect_id, args FROM agents.conflicts ORDER BY action, key;
```

```
 workflow        | action          | key      | effect_id        | args
-----------------+-----------------+----------+------------------+-------------------------------------------
 order_exception | payments.refund | ["o-9"]  | 9f86d081884c7d65 | {"order_id":"o-9","amount_cents":4000}
 order_exception | payments.refund | ["o-9"]  | 2c26b46b68ffc68f | {"order_id":"o-9","amount_cents":2500}
```

Find the cases behind each version, and read them:

```sql
SELECT workflow, case_id, ref AS effect_id FROM agents.owned
WHERE kind = 'effect' AND ref IN ('9f86d081884c7d65', '2c26b46b68ffc68f');
```

```
mz-workflows why order_exception case-9
mz-workflows why order_exception case-12
```

### Do

Choose the version that should be sent:

```python
with Client(MZ_URL) as client:
    client.resolve_conflict("payments.refund", '["o-9"]', "9f86d081884c7d65", resolver="ana")
```

`resolve_conflict(action, key, effect_id, *, resolver)` takes `key` exactly as the `conflicts` view shows it. From then on only the chosen version of that business key may be sent. A later resolution of the same key replaces an earlier one, while no version has been sent.

The other cases keep waiting on their versions, which will not be sent. Deal with them one by one: change the data they read so their bodies stop wanting the refund, or [stop](#stopping-a-case) them. If the same pattern recurs, the workflow design is the fix: a shared child case per order, or `on_conflict="first"` on the action. See [patterns](../patterns/index.md).

## Stuck compensations

### Symptoms

- `stuck_compensations` has rows.
- `mz-workflows why` on an ended, stopped or changed case shows `undo of ... : failed` or `: unknown`.

An *undo* is the effect that reverses another, declared with `undo=` on the action. When a maintained effect that confirmed is no longer declared by any live case, it is an *orphan* and the engine runs its undo (see [undo](../concepts/undo.md)). A committed effect is never an orphan. An undo that ends `failed` or `unknown` is stuck: the target effect stays `confirmed` and keeps its business key, and nothing starts the undo again.

### Look

```sql
SELECT effect_id, workflow, action, key, compensates, state, error, at
FROM agents.stuck_compensations ORDER BY at;
```

`compensates` is the ID of the effect the undo was reversing. Read it:

```sql
SELECT effect_id, action, key, args, state, result FROM agents.effect_state WHERE effect_id = '<compensates>';
```

### Do

**An undo that `failed`** was refused by the target and wrote nothing. Read `error`. The reversal did not happen.

1. Fix the cause if it is on your side, such as an expired credential.
2. Reverse the write by hand in the target system, or decide it should stand.
3. Record what you did in your incident tracker. The engine keeps the target `confirmed` with its business key, which is correct if you left it standing and stale if you reversed it by hand.

**An undo that is `unknown`** may or may not have reversed the write. It is listed in `Client.unknown_effects()` too.

1. Check the target system for the reversal, by the undo's effect ID as idempotency key, or by the target's own record.
2. Decide it like any [unknown effect](unknown-effects.md). The undo case waits for the decision: `reissue` sends the undo again under a new issue, `done` records that it happened, and `abandon` gives it up.

If many undos of one action are stuck, the undo action itself is probably broken. Treat it like [a bad action deploy](#a-bad-action-deploy-made-many-effects-unknown).

## A case is waiting, held or not progressing

### Symptoms

- A case has no result long after you expected one.
- A user reports "nothing happened".

### Look

Start with `why`:

```
mz-workflows why order_exception case-9
```

Then read the first line's status and follow the table.

| `why` says | Meaning | Next |
|---|---|---|
| `absent` | No such case. | Check the workflow name and case ID. For a workflow with a case relation, check that the row exists in that relation. |
| `new` | The case exists and has never run. | It should be in `due`. If it stays there, the runtime is not running it: see [due but not running](#due-but-not-running). |
| `waiting`, `waits on approval ...` | A person must answer. | Check your reviewers' queue, or `SELECT * FROM agents.approvals`. |
| `waiting`, `waits on step` or a child | Look at the indented lines for the step or child, which say what *they* wait on. | Follow the innermost wait. |
| `waiting`, `waits on a decision for effect ...` | An `unknown` effect needs an operator, at a `ctx.maintain` or `ctx.commit` or at a saga's `ctx.undo()`. | [Unknown effects](unknown-effects.md). In a saga, `ctx.undo()` leaves the effect in place whatever you decide: after `done`, reverse the write at the target by hand if the saga is unwinding. See [unknown effects in a saga](unknown-effects.md#unknown-effects-in-a-saga). |
| `waiting`, `waits on result:...` | An observation has no answer. | `SELECT * FROM agents.open_calls`. If the call stays open, the observable, or the model behind it, is failing. Check the runtime log for its errors. |
| `waiting`, `waits on after:...` | A timer. | It fires on its own at the time shown. |
| `waiting`, `waits on event_page:...` | An event the application has not sent, or one the runtime has not published yet. | Check the application, then that the runtime is running. |
| `waiting`, `effect ...: <why>` | An effect waits at the gate. A saga's `ctx.undo()` also waits here, for the effects its run declared, before it undoes anything. | See [effects waiting at the gate](#effects-waiting-at-the-gate). |
| `failed` | The newest run raised. | Read `error`. The case runs again when something it read changes. Fix the data or the code. |
| `live` | Its newest run returned without `ctx.end`. The case is live by design and runs again when something it read changes. | Nothing. Read `output` for its current outcome. A case that should end needs `ctx.end` in its body, a cases view its row leaves, or a [stop](#stopping-a-case). |
| `sealing` | It returned `ctx.end(value)` and is being sealed. | Nothing, unless it stays `sealing`. Then check the runtime is running. |
| `done` | It ended with `ctx.end`. | Nothing. Its maintained effects are committed. |
| `ended` | Its row left the cases view. | The `undo` lines show its maintained effects being undone. If the row comes back, that is a new case: `client.stays(workflow, key)` lists its case IDs. |
| `stopped` | Someone stopped it. | The `undo` lines show its reversals. |

#### Due but not running

```sql
SELECT workflow, case_id, reason FROM agents.due;
```

A case in `due` should run within moments. If it stays:

- Is the runtime running? Its log shows `runtime started` and one line per failure.
- Is a worker of the case's code version connected? `SELECT version FROM agents.assigned_version WHERE workflow = 'order_exception' AND case_id = 'case-9'` gives the version. See [work is waiting for a worker](#work-is-waiting-for-a-worker).
- Does the body fail before recording? The runtime log shows invocation errors, such as a response that failed verification.

#### Effects waiting at the gate

```sql
SELECT action, key, versions, emitters, why FROM agents.held ORDER BY action, key;
```

`held` lists every wanted business key that nothing holds yet, with the first reason it waits:

| `why` | Meaning | Do |
|---|---|---|
| `settling` | It waits out its action's settle window, the time an effect must stay declared before it is sent. | Nothing. It goes when the window ends. |
| `chosen version no longer wanted` | An operator chose a version of this key that no case declares anymore. | Choose again among the versions in `conflicts`. |
| `held by a re-deciding owner` | A case that owns the effect does not stand: its newest run waits, failed or is out of date, and the case holds what it had until that run completes. | Unblock the case's wait. See [ownership](../concepts/ownership.md). |
| `replaces a version its own waiting case holds` | The key is claimed by a confirmed version that the case's own waiting run holds, and the case declares this version in its place. If the run waits for this version, it never completes: the held version keeps the key. | Change the body to read the handle's `confirmed` and return instead of awaiting it. To unstick a case now, `Client.stop` it or change what it waits on. |
| `conflict` | Two versions compete. | [Conflicts](#conflicts-between-versions). |
| `paused` | An operator paused it. | `Client.resume(...)` with the same arguments as the pause. |
| `held by hold_while` | The action's `hold_while` check says hold. | Look at the data the check reads. It goes once the check clears. |
| `over budget` | A rate or value budget of the action is spent for the current window, in this effect's partition, or effects whose settle windows ended earlier are ahead of it. `SELECT * FROM budget_usage WHERE action = '...'` shows each partition. | Wait for the window, or raise the budget in code and redeploy. A budget declared with `on_exceed="fail"` refuses instead of holding. |

A business key that is held by a `failed` effect does not appear in `held`, because it has a holder. See [the next runbook](#a-failed-effect-blocks-a-business-key).

Holding is safe and not free. A case that stays pending on anything, including an approval unrelated to the effect, keeps what it holds, and keeps a contested business key contested. When a case is stuck in a wait for a long time, its holds are stuck with it.

## A failed effect blocks a business key

### Symptoms

- A case awaits an effect that never gets sent, and `held` does not list its business key.
- The same business key has an earlier effect in state `failed`.

An effect is `failed` when its target refused it cleanly, so it wrote nothing. It still keeps its business key against every other version. The case that awaited it saw `EffectFailedError` and decided what to do. A body that wants to try the same write again passes the error as `reissue=`, and the reissue takes the key. A different version, for example the same refund with a new amount, waits behind the failed effect.

### Look

```sql
SELECT h.action, h.key, h.effect_id AS failed_effect, s.error, o.workflow, o.case_id, o.ref AS waiting_effect
FROM agents.key_holders h
JOIN agents.effect_state s ON s.effect_id = h.effect_id
JOIN agents.owned o ON o.kind = 'effect' AND o.val ->> 'action' = h.action AND o.val ->> 'key' = h.key
                   AND o.ref <> h.effect_id
WHERE h.state = 'failed';
```

### Do

1. Read `error` and confirm that the failed effect should not be retried as it was.
2. Choose the waiting version with a conflict resolution. It hands the key from the failed effect to that version, also when no other case contends for the key:

   ```python
   with Client(MZ_URL) as client:
       client.resolve_conflict("payments.refund", '["o-9"]', "2c26b46b68ffc68f", resolver="ana")
   ```

3. Check that the effect moves: it appears in `held` as `settling`, then in `effect_state` as `attempting`.

`resolve_conflict` refuses a key whose holder is `unknown`, with `ValueError`. An `unknown` effect may have written, so only a [decision](unknown-effects.md) settles it, and only its reissue can take its key.

If the waiting version is in the same case as the failed one, the better fix is in the code: catch `EffectFailedError` and pass it as `reissue=`. See [programming](../programming/index.md).

## A bad action deploy made many effects `unknown`

### Symptoms

- `unknown` effects of one action appear in a burst after a deploy of new worker code.
- Their `error` values look alike: an exception type from your code, such as `KeyError` or `AttributeError`, rather than a timeout.

An action body that raises an exception it does not classify makes its effect `unknown`, because the SDK cannot tell whether the request left before the exception. A bug in a new build therefore turns into `unknown` effects, not failures.

### Look

```sql
SELECT action, error, count(*) AS effects, min(at) AS first, max(at) AS last
FROM agents.effect_state
WHERE state = 'unknown'
GROUP BY action, error
ORDER BY effects DESC;
```

### Do

1. **Stop new damage.** Pause the action, so no new effect of it is sent:

   ```python
   with Client(MZ_URL) as client:
       client.pause(action="payments.refund")
   ```

   A pause holds effects that have not started. An effect already uncertain inside its idempotency window is still re-sent, because the engine must finish what may have reached the target.

2. **Fix or roll back the action**: deploy the fixed build, restart the runtime, and restart the workers on it. A fix to an action body alone can keep the same `code_version`. Classify the exception properly while you are there: `PermanentError` or `permanent=` for refusals, `RetryableError` or `retryable=` for errors that mean no request was sent.

3. **Find out whether requests left.** Read the stack trace in the worker log. If the exception was raised before the network call, no request was sent. Confirm on a sample at the target, by idempotency key.

4. **Decide in a loop.** When you are sure no request left, reissue them:

   ```python
   with Client(MZ_URL) as client:
       for e in client.unknown_effects():
           if e.decision is None and e.action == "payments.refund" and "KeyError" in (e.error or ""):
               client.decide(e.effect_id, "reissue", by="ana", note="INC-482: KeyError before the request, nothing sent")
   ```

   When some may have left, check each at the target and decide `done` or `reissue` per effect.

5. **Resume.** `client.resume(action="payments.refund")`. The reissues go through the gate with the fixed code.

## A worker is refused: not deployed

### Symptoms

- A worker's log repeats `disconnected from wss://...` with a reason like `code version refunds-3 with manifest 5f0c2a91b7d4 is not deployed: deploy first`, and it connects again with a growing backoff.
- The runtime's log shows `refused worker ...` with the same reason.
- Work for that code version waits (see [the next runbook](#work-is-waiting-for-a-worker)).

The runtime admits a worker only when the manifest the worker sends is in the deployed set the runtime loaded at start. The manifest's hash covers its `code_version` and its `build`, which identifies the code itself, bodies included. So a worker is refused when its code was never deployed, when the code changed since the deploy (even one body, under the same `code_version`), when the runtime was not restarted after the deploy, or when the worker and the deploy computed different builds.

### Look

```sql
SELECT code_version, hash, at FROM agents.deployed ORDER BY at;
```

Compare the hash prefix in the refusal with the hashes deployed:

- **The code version is missing.** It was never deployed, or it was retired.
- **The code version is there with another hash.** The worker runs a different build than the one deployed. Check that `MZ_WORKFLOWS_BUILD` has the same value where you deploy and where the worker runs, or is unset in both. Unset, the build is a digest of the package's source files, so any difference in the files is a different build.
- **The hash is there.** The runtime started before the deploy. Its `runtime started: code versions [...]` log line lists what it loaded.

### Do

1. Deploy the code the worker runs: `mz-workflows deploy module:APP`, from the same build. This adds it to the deployed set, or replaces the manifest deployed for its `code_version`.
2. Restart the runtime.
3. Leave the worker alone. It is still retrying and is admitted on its next attempt, at most 30 seconds later.

If the worker is the one that is wrong, for example an old image still running, stop it and start the build that is deployed.

## Work is waiting for a worker

### Symptoms

- The runtime's log shows `code version refunds-2 has no worker: its work waits`.
- Cases of that version stay in `due`, their observations stay in `open_calls`, and their effects stay in `eligible`, while cases of other versions run.

With no worker of a code version connected, the runtime does nothing for that version: cases are not invoked, observations spend no retry attempts, and effects are not reserved or attempted. Nothing fails and nothing times out, with one exception below. When a worker connects, the runtime logs `code version refunds-2 has a worker again` and the engine decides afresh from the data as it is then, so an effect that stopped being wanted while it waited is never sent.

The same wait happens, more briefly, when workers are connected but all busy: an item goes out when a worker has free capacity.

### Look

```sql
SELECT a.version, count(*) AS cases
FROM agents.due d
JOIN agents.assigned_version a ON a.workflow = d.workflow AND a.case_id = d.case_id
GROUP BY a.version;

SELECT code_version, count(*) AS observations FROM agents.open_calls GROUP BY code_version;
SELECT code_version, count(*) AS effects FROM agents.eligible GROUP BY code_version;
```

Then find out why the version has no worker:

- **Its workers are not running.** Check your supervisor.
- **They run but cannot connect.** A worker's log says why: `could not connect` (the runtime's address, the network, or TLS), an HTTP `401` (the token differs from the runtime's), or `not deployed` ([the runbook above](#a-worker-is-refused-not-deployed)).
- **The version is meant to be gone.** An old version whose workers you stopped still has cases, effects or observations. `SELECT what, ref FROM agents.version_uses WHERE code_version = 'refunds-2'` lists them.

### Do

- Start workers of the version, or fix what stops them connecting. The waiting work starts by itself.
- For a version you meant to remove, move its cases with a [rollout](deploying.md#rolling-out-a-new-code-version), then `mz-workflows retire` it. An effect in flight or an open observation of the old version still needs a worker of that version to finish, so keep one running until `version_uses` is empty.

The exception: an effect of an `Idempotent` action that was already sent and has no answer keeps its `ttl` window running while it waits. If the window closes with no worker of its version, it ends `unknown`, with `no worker before its window closed` in its error, and an operator [decides it](unknown-effects.md). An effect that was never sent waits with no limit.

## A worker died mid-action

### Symptoms

- A worker process crashed, was killed, or lost its network while an action body was running in it. The runtime's log shows `refunds-3#4 closed: ...` for its connection.
- Effects of `NotIdempotent` actions that were in flight on it are `unknown`, with an error that names the closed connection.

The runtime cannot tell whether the action's request reached its target before the worker died, exactly as with any lost response. What happens next depends on the action:

| The action is | The effect |
|---|---|
| `Idempotent(ttl=...)` | Is sent again with the same idempotency key, to another worker of the same code version, while its `ttl` window is open. The target deduplicates. If the window closes first, it ends `unknown`. |
| Anything else | Ends `unknown` at once. The case waits for an operator's decision. |

An action that was leased to the worker but not yet handed to it was not sent, and goes out again as the same attempt. Invocations and observations that were in flight are sent again to another worker, and an observation's loss counts as one of its attempts.

### Look

```sql
SELECT effect_id, action, key, state, error, at
FROM agents.effect_state
WHERE state IN ('attempting', 'unknown')
ORDER BY at DESC;
```

Check that another worker of the version is connected. A retry of an idempotent effect needs one before its window closes (see [work is waiting for a worker](#work-is-waiting-for-a-worker)).

### Do

1. Let your supervisor restart the worker. It reconnects by itself.
2. Decide each `unknown` effect: check at the target, by idempotency key, whether the request arrived. See [unknown effects](unknown-effects.md).
3. If the same worker keeps dying, find the item that kills it. An item that was in flight on a connection that crashed three times in a row is *poison*: the runtime stops sending it and logs an error saying `its worker was lost 3 times in a row while it ran`. A poisoned invocation is parked until the runtime restarts, and a poisoned observation is recorded as an error. Fix the body, [deploy](deploying.md#installing-the-engine) the fix, and restart the runtime.

A worker stopped with `SIGTERM` drains: it answers what it has before it exits, and none of this applies. Stop workers that way for deploys and scale-downs.

## Stopping a case

### When

A case must end as if its row had left: a customer withdrew, a ticket was opened by mistake, a case is stuck on something that will never come, a case started from code is no longer wanted.

### Do

```
mz-workflows stop order_exception case-9
```

or `client.stop("order_exception", "case-9")`, or `client.case("order_exception", "case-9").stop()`. For a workflow with a cases view, the key is the row key, and the row's newest stay is stopped.

A stop ends the case as if its row left. A case that already ended with `ctx.end` is unaffected. A stopped case never runs again under its ID, and nothing waits on it. If its row leaves and comes back later, that is a new case (`KEY~n`).

What happens:

- Commits not yet sent are withdrawn at no cost.
- Maintained effects of the case, and of the children only it declares, that are not committed become *orphans*. Each is undone, newest confirmed first.
- Committed effects stay: a commit that was sent, a maintained effect past its `commit_after=` or `commit_at=` time, and everything a child committed or kept by ending with `ctx.end`.
- An effect another live case also declares is not undone.

Watch the undos run:

```
mz-workflows why order_exception case-9
```

```
order_exception/case-9: stopped, run 3 on refunds-1 (...)
  undo of payments.refund 9f86d081884c7d65: confirmed
  undo of carrier.reship 1b4f0e9851971998: attempting
```

An email sent with `ctx.commit` stays sent. An undo that fails is a [stuck compensation](#stuck-compensations).

### Before a truncate and reload

A case of a cases view ends when its row has been gone for the workflow's `grace`, and its maintained effects are undone. A reload that empties the relation for longer than `grace` undoes them all, and the reload then does them again as new cases. Pause the workflow first:

```python
with Client(MZ_URL) as client:
    client.pause(workflow="recall_hold")
    ...  # truncate and reload
    client.resume(workflow="recall_hold")
```

While the workflow is paused, the undos of its departed cases wait at the gate, and so do the new cases' effects. A row that is back before `resume` starts a new case, which declares the same effect again and so owns it again: its undo is withdrawn before it is sent. Only the effects of rows that did not come back are undone on `resume`.

### Archiving a case

Cases that ended with `ctx.end`, by departure or by stop are archived by maintenance once their effects are final. There is no command to archive one case. See [maintenance and archiving](maintenance.md).

## Pausing and resuming an action

Use a pause to stop an action at the gate during an incident at its target, or before a risky change:

```python
with Client(MZ_URL) as client:
    client.pause(action="payments.refund")                       # every workflow
    client.pause(workflow="order_exception", action="*")          # every action of one workflow
    ...
    client.resume(action="payments.refund")
    client.resume(workflow="order_exception", action="*")
```

A pause of a workflow also holds the undos of the effects that workflow's cases declared, so it holds what their rows leaving would undo.

Paused effects show in `held` as `paused`. Bodies keep running and declaring. Effects already past the gate are not stopped. `resume` lifts only the pause with exactly the same `workflow` and `action`, so `resume()` with no arguments does not lift a narrower pause. List active pauses with `SELECT * FROM agents.pauses`.
