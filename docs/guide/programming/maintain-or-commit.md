# Choosing maintain or commit

This page shows how to choose, for each effect a body declares, between `ctx.maintain` and `ctx.commit`, and how to choose the cases view that decides when a case ends. It is for anyone writing a body that changes the outside world.

A case runs for as long as its row is in the cases view. The body declares each effect in one of two ways:

- **`ctx.maintain(action, args)`**: this should be so for as long as the case says it. When a later run stops declaring it, the engine undoes it with the action's `undo=`. When a run declares it again, the engine does it again.
- **`ctx.commit(action, args)`**: do this one time. Once sent, it is a fact. No later run, departure or stop takes it back.

A case ends when its row leaves the view, when it is stopped, or when the body returns `ctx.end(value)`. A departure or a stop undoes what is maintained. `ctx.end` ends the case and keeps nothing by itself: a run that ends while it maintains fails, so commit what stays with `ctx.commit` first. What was committed stays either way.

## The question to ask

For each effect, ask: *if the reason for this goes away, should it be taken back?*

| The effect is | Declare it with | Examples |
|---|---|---|
| A picture of current data | `maintain` | access, a flag, a hold, a ticket, a tier |
| A decision at a moment | `commit` | an order, a page, an email, an account |
| Reversible for a while, then not | `maintain`, then `ctx.end` or `commit_after=` | a refund, a release, a booking |
| Tentative until a person confirms | `maintain`, then `commit` on confirmation | a fraud flag an analyst rules on |
| Edited as data changes | `maintain` with `update=` | a ticket's text, a bot comment |

`maintain` needs an action with `undo=`, because taking the effect back is part of what it promises. An action without an undo can only be committed.

## A picture of current data

Access follows the subscription. When the subscription lapses, access goes. When it comes back, access comes back.

```python
@wf.run
async def entitle(ctx: Ctx, sub: Subscription) -> str:
    if sub.status in ("active", "trialing"):
        ctx.maintain(grant_access, Grant(user_id=sub.user_id, plan=sub.plan))
        return "granted"
    return "paused"
```

A run that sees the subscription paused declares nothing, so the engine revokes access. A later run that sees it active declares the grant again, so the engine grants it again.

## A decision at a moment

A purchase order placed because stock dipped stands after the stock recovers. Taking it back because the order arrived would be wrong.

```python
reorder = Workflow("reorder", cases=below_reorder_point, grace=timedelta(0))


@reorder.run
async def order_stock(ctx: Ctx, row: Stock) -> str:
    await ctx.commit(create_po, PurchaseOrder(sku=ctx.key, qty=row.reorder_qty))
    return "ordered"
```

A commit is sent once for its obligation: each (action, business key) in the scope `once_per` names. The default, `"row"`, sends it once for the row across its stays, so a row that comes back after its grace sends nothing again. Each dip below the reorder point is an episode, so the reorder commits `once_per="case"` and each dip orders once. A row that leaves before the commit is sent withdraws it, so a wobble inside the action's settle window orders nothing.

## Reversible for a while, then not

A refund should be taken back if a chargeback arrives, but only until the refund window closes. Maintain it, and end the case when the window closes.

```python
@wf.run
async def handle(ctx: Ctx, req: RefundRequest) -> str:
    order = ctx.rows(orders)[req.order_id]
    if req.order_id in ctx.rows(chargebacks):
        return "chargeback open"
    ctx.maintain(refund, Refund(order_id=order.id, amount_cents=order.total_cents))
    ctx.commit(send_email, Email(order_id=order.id, purpose="refund"))
    await ctx.sleep_until(order.paid_at + timedelta(days=120), name="window")
    return ctx.end("refunded")
```

When the window closes, the body commits the refund with `ctx.commit`, which turns the maintained effect into a committed one without sending it again, and returns `ctx.end`. `ctx.maintain(..., commit_after=timedelta(days=30))` commits one effect that long after it confirmed, and `commit_at=` at an aware datetime, while the case goes on.

## Tentative until a person confirms

A fraud flag follows the model's score until an analyst rules. The ruling makes it permanent.

```python
@wf.run
async def review(ctx: Ctx, acct: Account) -> str:
    ruling = ctx.rows(rulings).get(acct.id)
    if ruling is not None and ruling.verdict == "fraud":
        await ctx.commit(flag, Flag(account_id=acct.id))
        return ctx.end("confirmed")
    if (await ctx.observe(score_risk, risk_prompt(acct))).risk == "high":
        ctx.maintain(flag, Flag(account_id=acct.id))
        ctx.maintain(review_queue, Item(account_id=acct.id))
        return "flagged"
    return "clear"
```

When the case already maintains the same args, `commit` keeps that effect and commits it without sending it again. The review queue item, which the ending run does not declare, is undone.

## Edited as data changes

An action with `update=` changes a maintained effect in place when the case maintains the same business key with other args.

```python
@action("tracker.edit", key=("check_id",))
async def edit_ticket(args: DqTicket, idempotency_key: str) -> None: ...


@action("tracker.close", key=("check_id",))
async def close_ticket(args: DqTicket, idempotency_key: str) -> None: ...


@action("tracker.open", key=("check_id",), undo=close_ticket, update=edit_ticket)
async def open_ticket(args: DqTicket, idempotency_key: str) -> None: ...
```

Without `update=`, the engine undoes the old args and does the new ones. See [Declaring effects](actions.md).

## Choosing the cases view

The cases view decides when a case ends by departure, so choose it by what a row leaving should mean.

- **The reason is gone.** Maintain the effects. A lifted recall leaves the view of recalled orders, and the holds it maintained are released.
- **The work is done.** Commit the effects. A SKU that leaves the view of low stock because the purchase order arrived keeps its order.
- **A maintained effect must outlive the row.** Choose a view whose rows stay, and end the case from the body. A refund request view whose rows are never deleted lets the body end with `ctx.end` once the refund window closes.

A row that comes back within the workflow's `grace=` resumes the same case, and nothing is undone. A row that comes back later starts a new case with no memory. See [Workflows and cases](workflows-and-cases.md).

A commit declared again with other args in the same case sends nothing and records a notice. It usually means the cases view keeps rows that should leave, such as a view of every SKU where a view of SKUs below their reorder point was meant. `Simulation.settle()` fails on notices. See [Testing workflows](testing.md).

## Where to go next

- [Declaring effects](actions.md) covers `undo=`, `update=` and the other action parameters.
- [Sagas and `ctx.undo()`](sagas.md) unwinds a sequence of maintained effects.
- [Steps](steps.md) explains why a step only commits.
