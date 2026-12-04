# Asking people

This page shows how a workflow asks a person for a decision, and how your application lists and answers those requests. It is for anyone adding a human-in-the-loop approval.

An approval is a request posted to a queue and a read of its answer. The run waits until someone answers. Showing a request to a person cannot be taken back, so a request is visible only while its case **stands**: while the case's latest run is current and has not failed. If the data changes under a waiting request, the request leaves the queue at once. See [Acceptance and seals](../concepts/acceptance-and-seals.md) for the levels of certainty.

## Ask for an approval

```python
from datetime import timedelta


@wf.step
async def choose(ctx: Ctx, ev: Evidence) -> Remedy:
    rules = ctx.rows(policy)["default"]
    remedy = await ctx.observe(decide, decide_prompt(ev.intent, ev.tracking))
    if remedy.kind == "refund" and remedy.amount_cents > rules.auto_limit_cents:
        decision = await ctx.approval(
            "refund",
            show=remedy,
            material=("kind", "amount_cents"),
            queue="refunds",
            timeout=timedelta(hours=4),
        )
        if decision.outcome == "edited":
            return Remedy.model_validate(decision.edited)
        if decision.outcome != "approved":
            return Remedy(kind="reply_only", rationale=decision.note or "a reviewer declined the refund")
    return remedy
```

- `name` identifies the request within the case, or within the step or iteration that asks.
- `show` is what the reviewer sees, any JSON-able value.
- `queue` is the queue it is listed in, `"default"` unless you pass another.
- `material` names the fields of `show` the answer binds to. By default it is all of `show`.
- `timeout` gives the request a deadline. The deadline is fixed when the body first asks, so re-runs do not push it back.

Awaiting returns a `Decision`:

| Field | Meaning |
|---|---|
| `outcome` | `"approved"`, `"rejected"`, `"edited"`, or `"timed_out"` when the deadline passed first |
| `note` | The reviewer's free-text note, or `None` |
| `approver` | Who answered |
| `edited` | With `"edited"`, the reviewer's replacement for `show`, as raw JSON. Validate it before you act on it |

A timed-out `Decision` carries no other field. An answer that arrives after the deadline is ignored.

## Material fields

The identity of a request hashes its material fields, not the whole of `show`. This decides what happens when the body re-runs:

- A re-run that only rewords the rationale keeps an answer already given, because the material is unchanged.
- A re-run that changes the amount opens another request with no answer. The old request leaves the queue unanswered.
- A re-run that stops asking withdraws the request.

Choose as material the fields a reviewer's approval actually covers. A reviewer who approved a $300 refund has not approved a $500 one.

## Ask inside a step

Ask inside a [step](steps.md) when the approval is part of a decision you want fixed once made. After the step returns and is sealed, a later change to the data the step read does not ask the reviewer again about a refund already made.

Approvals belong to one case. When a row leaves the cases view and comes back as a new case, the new case asks again.

## Decide first, then maintain

A run that waits on an approval holds everything earlier runs of the case declared. So an effect maintained before `await ctx.approval(...)` stays declared while the person decides. It can be sent before anyone approved it, and a change to the data that should withdraw it takes effect only once a run returns:

```python
ctx.maintain(hold_order, Hold(order_id=o.id))            # held before anyone approved it
decision = await ctx.approval("hold", show=o, queue="recalls")
```

Ask first, and maintain only after the approval:

```python
decision = await ctx.approval("hold", show=o, queue="recalls")
if decision.outcome == "approved":
    ctx.maintain(hold_order, Hold(order_id=o.id))
```

When the effect itself is the proposal, such as a fraud flag an analyst confirms, maintain it while it is tentative and commit it on confirmation. See [Choosing maintain or commit](maintain-or-commit.md#tentative-until-a-person-confirms).

## Serve the reviewers' queue

Your application lists open requests with `Client.approvals(queue)` and answers with `Client.respond`:

```python
from mz_workflows.client import Client

with Client(url) as client:
    for req in client.approvals("refunds"):
        print(req.workflow, req.case_id, req.show)
        client.respond(req, "approved", approver="ann", shown=req.show)
```

- `respond(approval, outcome, *, approver, note=None, edited=None, shown=None)` takes the `ApprovalRequest` or its fingerprint.
- `outcome` is `"approved"`, `"rejected"` or `"edited"`. With `"edited"`, pass the replacement in `edited=`.
- `shown` records what the reviewer actually saw, for audit.
- A later answer to the same request replaces an earlier one. An answer to a request the body has replaced has no effect.

`req.case_id` names the case, followed by `/` and the step or iteration when one asked. See [Client](../reference/client.md#clientapprovals).

## Race an approval against a deadline

`timeout=` returns `"timed_out"`. When the alternative is something other than a timeout, race the approval with [`ctx.first`](choices.md):

```python
i, value = await ctx.first(
    ctx.approval("refund", show=offer),
    ctx.signal("customer_withdrew"),
    name="refund_or_withdrawal",
)
if i == 1:
    return Remedy(kind="reply_only", rationale="the customer withdrew the request")
```

The losing approval leaves the queue once the choice is fixed.

## Test it

`run_step` reports an unanswered approval as a `LocalRequest` of kind `"person"`, and answers one from `answers={"refund": "approved"}`. A `Simulation` lists requests with `sim.approvals(queue)` and answers with `sim.respond`. See [Testing workflows](testing.md).

## Related

- [Acceptance and seals](../concepts/acceptance-and-seals.md)
- [Reference: `ctx.approval`](../reference/ctx.md#ctxapproval), [`Decision`](../reference/ctx.md#decision), [`Client.respond`](../reference/client.md#clientrespond)
