# Revisit handlers

This page shows how to handle confirmed effects that a workflow stopped wanting when their action declares no undo. It is for anyone whose effects cannot be reversed by a single undo action, such as a shipment that needs a recall decision or an email that needs a correction.

When an accepted run omits an effect that has already been confirmed, the effect is an **orphan**. An orphan whose action declares `undo=` is undone automatically. An orphan whose action declares no undo goes to the workflow's **revisit handler**, if it has one. Without a handler, it stays in the `orphans` view for an operator. See [Undo](../concepts/undo.md).

## Declare a handler

```python
from mz_agents import Ctx, Revisit, Workflow


shipping = Workflow("shipping", cases=shipments_to_send)


@action("warehouse.recall", key=("order_id",), idempotency=Idempotent(ttl=timedelta(days=1)),
        retry=Retry(max_attempts=5))
async def recall_shipment(args: Recall, idempotency_key: str) -> None:
    await warehouse.recall(args.order_id, idempotency_key=idempotency_key)


@shipping.revisit
async def recall(ctx: Ctx, change: Revisit) -> None:
    for e in change.effects:
        if e.action == ship.name:
            ctx.act(recall_shipment, Recall(order_id=e.args.order_id), compensates=e.effect_id)
```

`@wf.revisit` declares the handler. It receives a `Revisit` whose `effects` lists the orphans as `AdmittedEffect` values, each with:

| Field | Meaning |
|---|---|
| `effect_id` | The orphan's effect ID |
| `action` | The action's name |
| `args` | The arguments, decoded into the action's args type when the endpoint serves the action |
| `state` | `"attempting"` or `"confirmed"` |

## What the handler can do

The handler is a full body. It runs as a case of a derived workflow named `revisit:<workflow>`. It can read views, call models and tools, ask people, and declare effects, which pass the gate like any other.

To compensate an orphan, declare an effect with `compensates=e.effect_id`. When that effect confirms, the orphan is `compensated`: it leaves the next `Revisit` and frees its business key. A compensating effect waits for every case that declared its target to decide, exactly as an automatic undo does.

The handler may decide to do nothing for an orphan. It stays in the `orphans` view.

## Rules

- A workflow has one revisit handler. Declaring a second raises `UsageError`.
- The handler may not declare the effect ID of an orphan it was given. Doing so raises `UsageError`, because the orphan cannot be its own compensation.
- Every effect the handler declares must not itself become an orphan. Declare compensating effects, not new forward work.
- The handler re-runs for as long as its case exists, and returning does not end it.

## Choose between an undo and a handler

| Your effect | Use |
|---|---|
| Has one inverse action, such as a refund and its reversal | `@action(undo=...)` |
| Needs a decision about how to compensate, or a person | A revisit handler |
| Cannot be compensated, such as an email already read | A revisit handler that sends a correction, or nothing |

## Related

- [Undo](../concepts/undo.md)
- [Reference: `Workflow.revisit`](../reference/declarations.md#workflowrevisit), [`Revisit`](../reference/declarations.md#revisit), [`AdmittedEffect`](../reference/declarations.md#admittedeffect)
