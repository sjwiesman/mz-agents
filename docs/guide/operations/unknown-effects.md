# Unknown effects

This runbook covers effects in state `unknown`: how they arise, how to find them, how to check the target system, and how to record a decision with `Client.decide` or `mz-workflows decide`. It is the procedure an operator follows most often.

## What `unknown` means

An *effect* is one external write a case declares, such as a refund or an email. The engine sends it through its *gate* and records each step in the `outbox` table. An effect is **`unknown`** when the engine cannot tell whether the write happened, and cannot safely try again. Typical causes:

- **A lost response on a `NotIdempotent` action.** The request may have reached the email provider, and the answer never came back. Sending again could send a second email.
- **An uncertain effect past its idempotency window.** An `Idempotent(ttl=...)` action is re-sent with the same idempotency key while its window is open, because the target deduplicates by that key. Once the window closes, the target may no longer deduplicate, so the engine stops.
- **An exception the action body did not classify.** The SDK cannot tell whether the request was sent before the exception. An `Idempotent` action is re-sent inside its window up to `max_attempts`, then ends `unknown`. A `NotIdempotent` action ends `unknown` at once.
- **A refusal after an uncertain request.** A target may refuse a request for a write it already made, so the refusal says nothing about the earlier request.
- **A runtime crash between recording an attempt and sending it**, for a `NotIdempotent` action. The engine cannot tell this from a crash after sending.

An `unknown` effect is final for the engine. It is never sent again under its own ID. It keeps its *business key*, so no other version of the same write runs. The [effects concept page](../concepts/effects.md) has the full lifecycle.

## What the case does meanwhile

By default, a body that awaits an `unknown` effect waits for an operator's decision. The run is pending, like any other wait, and the case holds everything it owns. `mz-workflows why` names the decision it waits for.

A body that passed `on_unknown="raise"` got `EffectUnknownError` at once and went on. The effect still needs a decision: a later await of the same effect in the default mode waits for it, and an unknown effect never leaves the operator views until someone decides it.

When you decide, the waiting body runs again and applies your decision:

| Decision | Use it when | The body |
|---|---|---|
| `done` | The write happened at the target. | Gets the result you recorded, as if the action had returned it. |
| `reissue` | The write did not happen, or you accept that it may happen twice. | Sends the effect again under a new *issue*, which is a new effect ID and a new idempotency key, and gets that outcome. |
| `abandon` | The write should not be made, or you cannot tell and will not risk it. | Gets `EffectAbandonedError`, a kind of `EffectFailedError`, and takes its failure path. |

A decision is written once, only while the effect is `unknown`, and is never changed. Choose carefully.

## Step 1: find the unknown effects

From Python:

```python
from mz_workflows.client import Client

with Client(MZ_URL) as client:
    for e in client.unknown_effects():
        print(e.effect_id, e.workflow, e.case_id, e.action, e.key, e.args, e.error, e.decision)
```

`Client.unknown_effects()` takes no arguments and returns one `UnknownEffect` per effect in state `unknown`, decided or not, with these fields:

| Field | Meaning |
|---|---|
| `effect_id` | The effect, as `decide` takes it |
| `workflow`, `case_id` | A case that declared the effect. Other cases may own it too |
| `action` | The action's name |
| `key` | The business key as JSON text |
| `args` | The effect's arguments as JSON |
| `issue` | The effect's issue number |
| `error` | The last error the action body or the runtime reported, if any |
| `at` | When the effect became `unknown` |
| `decision`, `decided_by` | The recorded choice and who made it, or `None` before a decision |

See [`UnknownEffect`](../reference/client.md#unknowneffect).

With SQL:

```sql
SELECT effect_id, workflow, case_id, action, key, args, issue, error, at, decision, decided_by
FROM agents.stuck_effects
WHERE state = 'unknown'
ORDER BY at;
```

The ones that need you have no decision: `WHERE state = 'unknown' AND decision IS NULL`.

Effects are shared by content, so more than one case may wait on one effect. To find every case that declared an effect, look it up in `effect_declarers`:

```sql
SELECT workflow, case_id FROM agents.effect_declarers WHERE effect_id = '4b1e0c2a9f3d...';
```

Then `mz-workflows why <workflow> <case>` shows whether the case waits for the decision.

## Step 2: check the target first

Never decide from the engine's side alone. The engine already told you it does not know. The target system does.

1. **Search by idempotency key.** The engine passes the effect ID as the idempotency key of every request for the effect. If the target records idempotency keys, as most payment APIs do, look the effect ID up there. A hit means the write happened.
2. **Search by business key and arguments.** For the refund example, the business key is the order ID. Look for a refund on order `o-9` for the amount in `args`, made around the effect's `at`.
3. **Read the error.** `error` often says what went wrong: a timeout, a connection reset, a bug in the action. A `NameError` or `KeyError` raised before any network call strongly suggests no request was sent. A timeout says nothing either way.
4. **Check the action's logs** on the endpoint, if it logs requests.

Record what you found in the decision's `note`. It is the audit trail of your decision.

## Step 3: decide

### The write happened: `done`

Record `done` with the result the action would have returned. The body receives it, validated into the action's return type, so give the same shape:

```python
client.decide(
    "4b1e0c2a9f3d...",
    "done",
    by="ana",
    result={"refund_id": "re_3PQ8x"},
    note="refund re_3PQ8x found at the provider under the idempotency key",
)
```

For an action that returns `None`, omit `result`. The effect stays `unknown` in `effect_state`, keeps its business key, and is never undone, because the engine did not see it confirm. If the case is a saga that is unwinding, or the write is no longer wanted, reverse it at the target yourself. See [Unknown effects in a saga](#unknown-effects-in-a-saga).

### The write did not happen: `reissue`

```python
client.decide("4b1e0c2a9f3d...", "reissue", by="ana", note="no refund at the provider for o-9")
```

The body declares the effect again under the next issue. That is a new effect with a new ID and a new idempotency key, and it goes through the gate like any effect, settle window included. The original stays `unknown` and yields its business key to the reissue. If the reissue also ends `unknown`, the body waits for a decision on the reissue.

Because the idempotency key changes, the target cannot deduplicate the two requests. If the original did write, the write now happens twice. Reissue only when you checked, or when a duplicate is acceptable.

### Give it up: `abandon`

```python
client.decide("4b1e0c2a9f3d...", "abandon", by="ana", note="customer asked us not to resend")
```

The body gets `EffectAbandonedError` and takes its failure path, for example escalating to a person. The effect stays `unknown`, keeps its business key, and is never undone.

### From the command line

```
mz-workflows decide 4b1e0c2a9f3d... done --by ana --result '{"refund_id": "re_3PQ8x"}' --note "found at provider"
mz-workflows decide 4b1e0c2a9f3d... reissue --by ana --note "nothing at provider"
mz-workflows decide 4b1e0c2a9f3d... abandon --by ana
```

### What `decide` checks

`Client.decide(effect_id, choice, *, by, result=None, note=None)` inserts one row into `decisions` and returns `None`. It raises `ValueError`, writing nothing, when:

- The effect is not `unknown`.
- The effect already has a decision.
- `result` is given with a choice other than `done`.
- `choice` is not `done`, `reissue` or `abandon`.

The check and the insert are one strictly serializable transaction, so two operators deciding at once cannot both win. The second gets an error and should read the first decision.

## Step 4: confirm

Check that the case moved:

```
mz-workflows why order_exception case-9
```

The line naming `a decision on unknown effect ...` is gone. After `reissue`, the new effect appears in `effect_state`, and in `held` while it waits out its settle window. The decided effect stays in `stuck_effects` with its decision, so the view is also your record of what was decided.

## Unknown effects in a saga

A saga's `ctx.undo()` waits for your decision on every `unknown` effect its case owns before it undoes anything. `mz-workflows why` names the decision it waits for. Whatever you decide, `ctx.undo()` leaves that effect in place: it undoes confirmed effects only, and an `unknown` effect stays `unknown`.

| You decide | Then |
|---|---|
| `done` | The write is at the target, and the saga does not undo it. If the saga is unwinding, reverse the write by hand at the target, for example release the booking in the provider's console, and record that in your notes. |
| `reissue` | `ctx.undo()` itself sends no reissue. If the saga's body still reaches the `ctx.maintain` line of the effect, that line declares the reissue, `ctx.undo()` waits for it, and undoes it once it confirms. The original stays in place. |
| `abandon` | Nothing more is sent for the effect. |

Prefer `abandon` for an effect of a saga that is unwinding when you found no write at the target. Choose `done` only when you found the write, and then reverse it yourself.

## Unknown undos

An undo is an effect too, and can end `unknown`. It appears in `Client.unknown_effects()` and in [`stuck_compensations`](runbooks.md#stuck-compensations). Check the target the same way: did the reversal happen?

## Many at once

When many effects went `unknown` for one cause, such as a bad action build, follow [the bad action deploy runbook](runbooks.md#a-bad-action-deploy-made-many-effects-unknown). It decides them in a loop after one investigation.

## Related

- [Effects](../concepts/effects.md) explains the gate, idempotency windows and attempts.
- [Programming](../programming/index.md) shows how a body handles each decision.
- [Reference](../reference/index.md) has the full `Client` API.
