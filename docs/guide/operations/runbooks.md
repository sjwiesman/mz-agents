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
SELECT workflow, case_id, ref AS effect_id FROM agents.declared
WHERE kind = 'effect' AND ref IN ('9f86d081884c7d65', '2c26b46b68ffc68f');
```

```
mz-agents why order_exception case-9
mz-agents why order_exception case-12
```

### Do

Choose the version that should be sent:

```python
with Client(MZ_URL) as client:
    client.resolve_conflict("payments.refund", '["o-9"]', "9f86d081884c7d65", resolver="ana")
```

`resolve_conflict(action, key, effect_id, *, resolver)` takes `key` exactly as the `conflicts` view shows it. From then on only the chosen version of that business key may be sent. A later resolution of the same key replaces an earlier one, while no version has been sent.

The other cases keep waiting on their versions, which will not be sent. Deal with them one by one: change the data they read so their bodies stop wanting the refund, or [cancel](#cancelling-a-case) them. If the same pattern recurs, the workflow design is the fix: a shared child case per order, or `on_conflict="first"` on the action. See [patterns](../patterns/index.md).

## Stuck compensations

### Symptoms

- `stuck_compensations` has rows.
- `mz-agents why` on a cancelled or changed case shows `undo of ... : failed` or `: unknown`.

An *undo* is the effect that reverses another, declared with `undo=` on the action. When a committed effect is no longer owned by any case, it is an *orphan* and the engine runs its undo (see [undo](../concepts/undo.md)). An undo that ends `failed` or `unknown` is stuck: the target effect stays `confirmed` and keeps its business key, and nothing starts the undo again.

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
mz-agents why order_exception case-9
```

Then read the first line's status and follow the table.

| `why` says | Meaning | Next |
|---|---|---|
| `absent` | No such case. | Check the workflow name and case ID. For a workflow with a case relation, check that the row exists in that relation. |
| `new` | The case exists and has never run. | It should be in `due`. If it stays there, the runtime is not running it: see [due but not running](#due-but-not-running). |
| `waiting`, `waits on approval ...` | A person must answer. | Check your reviewers' queue, or `SELECT * FROM agents.approvals`. |
| `waiting`, `waits on step` or a child | Look at the indented lines for the step or child, which say what *they* wait on. | Follow the innermost wait. |
| `waiting`, `waits on a decision for effect ...` | An `unknown` effect needs an operator, at a `ctx.act` or at a saga's `ctx.undo()`. | [Unknown effects](unknown-effects.md). In a saga, `ctx.undo()` leaves the effect in place whatever you decide: after `done`, reverse the write at the target by hand if the saga is unwinding. See [unknown effects in a saga](unknown-effects.md#unknown-effects-in-a-saga). |
| `waiting`, `waits on result:...` | A tool call has no answer. | `SELECT * FROM agents.open_calls`. If the call stays open, the tool, or the model behind it, is failing. Check the runtime log for its errors. |
| `waiting`, `waits on after:...` | A timer. | It fires on its own at the time shown. |
| `waiting`, `waits on events:...` | An event the application has not sent. | Check the application. |
| `waiting`, `effect ...: <why>` | An effect waits at the gate. A saga's `ctx.undo()` also waits here, for the effects its run declared, before it undoes anything. | See [effects waiting at the gate](#effects-waiting-at-the-gate). |
| `failed` | The newest run raised. | Read `error`. The case runs again when something it read changes. Fix the data or the code. |
| `sealing` or `open` | It returned and is being accepted, or stays open by design. | Nothing, unless it stays `sealing`. Then check the runtime is running. |
| `cancelled` | Someone cancelled it. | The `undo` lines show its reversals. |

#### Due but not running

```sql
SELECT workflow, case_id, reason FROM agents.due;
```

A case in `due` should run within moments. If it stays:

- Is the runtime running? Its log shows `runtime started` and one line per failure.
- Is the endpoint for the case's code version up? `SELECT version FROM agents.assigned_version WHERE workflow = 'order_exception' AND case_id = 'case-9'` gives the version, and its endpoint must be among the runtime's `--endpoint` arguments.
- Does the body fail before recording? The runtime log shows invocation errors, such as a response that failed verification.

#### Effects waiting at the gate

```sql
SELECT action, key, versions, emitters, why FROM agents.held ORDER BY action, key;
```

`held` lists every wanted business key that nothing holds yet, with the first reason it waits:

| `why` | Meaning | Do |
|---|---|---|
| `settling` | It waits out its action's settle window, the time an effect must stay declared before it is sent. | Nothing. It goes when the window ends. |
| `no valid version` | No case that stands names this version through its latest run. | Usually transient while a case re-runs. If it persists, `why` the cases. |
| `held by a re-deciding owner` | A case that owns the effect does not stand: its newest run waits, failed or is out of date, and the case holds what it had until that run completes. | Unblock the case's wait. See [ownership](../concepts/ownership.md). |
| `conflict` | Two versions compete. | [Conflicts](#conflicts-between-versions). |
| `paused` | An operator paused it. | `Client.resume(...)` with the same arguments as the pause. |
| `held by hold_while` | The action's `hold_while` check says hold. | Look at the data the check reads. It goes once the check clears. |
| `over budget` | The action's rate or value budget is spent for the current window. | Wait for the window, or raise the budget in code and redeploy. |
| `waiting for askers` | An undo waits until every case that asked for it is decided. | `why` the asking cases and unblock them. |

A business key that is held by a `failed` effect does not appear in `held`, because it has a holder. See [the next runbook](#a-failed-effect-blocks-a-business-key).

Holding is safe and not free. A case that stays pending on anything, including an approval unrelated to the effect, keeps what it holds, keeps a contested business key contested, and keeps the undos it asked for waiting. When a case is stuck in a wait for a long time, its holds are stuck with it.

## A failed effect blocks a business key

### Symptoms

- A case awaits an effect that never gets sent, and `held` does not list its business key.
- The same business key has an earlier effect in state `failed`.

An effect is `failed` when its target refused it cleanly, so it wrote nothing. It still keeps its business key against every other version. The case that awaited it saw `EffectFailedError` and decided what to do. A body that wants to try the same write again passes the error as `reissue=`, and the reissue takes the key. A different version, for example the same refund with a new amount, waits behind the failed effect.

### Look

```sql
SELECT h.action, h.key, h.effect_id AS failed_effect, s.error, w.workflow, w.case_id, w.effect_id AS waiting_effect
FROM agents.key_holders h
JOIN agents.effect_state s ON s.effect_id = h.effect_id
JOIN agents.wanted_versions w ON w.action = h.action AND w.key = h.key AND w.effect_id <> h.effect_id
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

- `unknown` effects of one action appear in a burst after an endpoint deploy.
- Their `error` values look alike: an exception type from your code, such as `KeyError` or `AttributeError`, rather than a timeout.

An action body that raises an exception it does not classify makes its effect `unknown`, because the SDK cannot tell whether the request left before the exception. A bug in a new build therefore turns into `unknown` effects, not failures.

### Look

```sql
SELECT action, error, count(*) AS effects, min(at) AS first, max(at) AS last
FROM agents.stuck_effects
WHERE state = 'unknown' AND decision IS NULL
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

2. **Fix or roll back the action** and redeploy the endpoint. A fix to an action body alone can keep the same `code_version`. Classify the exception properly while you are there: `PermanentError` or `permanent=` for refusals, `RetryableError` or `retryable=` for errors that mean no request was sent.

3. **Find out whether requests left.** Read the stack trace in the endpoint log. If the exception was raised before the network call, no request was sent. Confirm on a sample at the target, by idempotency key.

4. **Decide in a loop.** When you are sure no request left, reissue them:

   ```python
   with Client(MZ_URL) as client:
       for e in client.unknown_effects():
           if e.decision is None and e.action == "payments.refund" and "KeyError" in (e.error or ""):
               client.decide(e.effect_id, "reissue", by="ana", note="INC-482: KeyError before the request, nothing sent")
   ```

   When some may have left, check each at the target and decide `done` or `reissue` per effect.

5. **Resume.** `client.resume(action="payments.refund")`. The reissues go through the gate with the fixed code.

## Cancelling a case

### When

A case must stop and its committed work must be reversed: a customer withdrew, a ticket was opened by mistake, a case is stuck on something that will never come.

### Do

```
mz-agents cancel order_exception case-9
```

or `client.cancel("order_exception", "case-9")`, or `client.case("order_exception", "case-9").cancel()`.

A cancel works on a running, open or finished case. It is final. The case never runs again, even if its source row or a `start` names it again, and nothing waits on it. Its ID cannot be reused.

What happens:

- Effects not yet sent are withdrawn at no cost.
- Committed effects of the case, and of the steps, iterations and children only it reaches, become *orphans*. Each orphan whose action declares `undo=` is undone, newest confirmed first. Orphans without an undo go to the workflow's `@wf.revisit` handler, if it has one.
- A child that finished as its own case is not undone, and neither is an effect another live case also declares.

Watch the undos run:

```
mz-agents why order_exception case-9
```

```
order_exception/case-9: cancelled, run 3 on refunds-1 (...)
  undo of payments.refund 9f86d081884c7d65: confirmed
  undo of carrier.reship 1b4f0e9851971998: attempting
```

An email has no undo and goes to the revisit handler, or stays sent. An undo that fails is a [stuck compensation](#stuck-compensations).

### Voided steps

You do not void anything by hand, but you will see the word. When an automatic undo reverses an effect that was declared inside a sealed step, the engine marks that step *voided*. A run that reaches the step again runs it afresh, as a new step, instead of reading its old result. `why` lists them as `voided by an undo, runs afresh when reached`. An undo a body asks for with `ctx.undo()` voids nothing.

### Archiving a case

Finished and cancelled cases are archived by maintenance once their effects are final. There is no command to archive one case. See [maintenance and archiving](maintenance.md).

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

Paused effects show in `held` as `paused`. Bodies keep running and declaring. Effects already past the gate are not stopped. `resume` lifts only the pause with exactly the same `workflow` and `action`, so `resume()` with no arguments does not lift a narrower pause. List active pauses with `SELECT * FROM agents.pauses`.
