# Contend for shared capacity

This recipe covers work where many cases compete for something limited: the last seat, a customer's credit, the next invoice number, a per-customer allowance. It is for developers who reach for a shared variable, a counter or a lock, and find that mz-agents has none.

mz-agents has no shared variables on purpose. A case's state is a function of current data, and that is what lets the engine re-run a body and reconcile what it wants with what happened. Shared capacity is handled in three other places instead: a business key, when the units have names; the target system, when the capacity is a quantity it already keeps; and `Budget`, when the cap is global to an action. This page shows each, and the designs that look right but are not.

## Pick by what is being shared

| What cases compete for | Example | Use |
|---|---|---|
| A unit with a name, picked by the requester | Seat 12A, the 10:00 slot, a username | [A business key per unit](#a-business-key-per-named-unit) |
| A quantity or balance some system keeps | Units of a SKU in stock, a customer's credit, refunds left this month | [A conditional write at the target](#a-conditional-write-at-the-target) |
| The next number in a sequence | Invoice numbers, gap-free per legal entity | [Let the target assign it](#let-the-target-assign-the-number) |
| A cap on an action across all cases | At most $50,000 refunded per day | [`Budget` on the action](#a-global-cap-budget) |

## The problem

A ticket workflow may refund a customer and send a replacement. Three limits apply at once. A replacement draws on stock that other tickets are drawing on too. A refund spends from the customer's store credit, which several open tickets may try to spend. Every refund gets the next invoice number for its legal entity. Two tickets that decide at the same instant must not both get the last unit, overdraw the credit, or share a number.

The tempting body reads the shared value and decides from it:

```python
stock = ctx.get(inventory, t.sku, fields=("units",))
if stock.units > 0:                                      # wrong: both cases see 1
    await ctx.maintain(reserve, Reserve(order_id=t.order_id, sku=t.sku))
```

Each run reads its own consistent snapshot, so two cases deciding at once both see one unit left. The snapshot is the right input for a decision about this case. It is never a lock on a value other cases change. The check has to happen where the write happens.

## A business key per named unit

When the requester names the unit, the unit is the business key. The gate allows one write per action and business key, so two cases that want seat 12A declare two versions of one key, and exactly one is sent.

```python
from mz_agents.sdk import Ctx, EffectSupersededError, Idempotent, action

class Hold(BaseModel):
    flight: str
    seat: str          # chosen by the customer
    booking_id: str


@action(
    "seats.hold",
    key=("flight", "seat"),        # one holder per seat
    on_conflict="first",           # the version whose settle window ends first wins
    settle=timedelta(seconds=5),
    idempotency=Idempotent(ttl=DAY),
    undo=release_seat,
)
async def hold_seat(args: Hold, idempotency_key: str) -> None:
    await seats.hold(args.flight, args.seat, args.booking_id, idempotency_key=idempotency_key)


@wf.run
async def book(ctx: Ctx, b: Booking) -> str:
    try:
        await ctx.maintain(hold_seat, Hold(flight=b.flight, seat=b.seat, booking_id=ctx.key))
    except EffectSupersededError:
        return "seat_taken"         # ask the customer for another seat
    ...
```

`on_conflict="first"` makes the race automatic: without it, the default `"hold"` keeps both versions back until an operator picks one. The loser's await raises `EffectSupersededError` once the winner's hold is final. If the winner later drops the seat (its case changes its mind, or its case ends without `ctx.end`), the hold is an orphan, `release_seat` runs, and the key is free again.

Use this only when the requester picks the unit. Do not loop over unit numbers looking for a free one; see [Pitfalls](#pitfalls).

## A conditional write at the target

When the capacity is a quantity (units in stock, cents of credit, refunds left this month), the system that keeps the quantity is the only place the check and the write can be one operation. The action body asks the target to do both, and reports a shortfall as a refusal.

```python
from mz_agents.sdk import Ctx, EffectFailedError, Idempotent, PermanentError, Retry, action, view

class Debit(BaseModel):
    spend_id: str        # the business object: one debit per refund
    customer_id: str
    amount_cents: int


class Insufficient(PermanentError):
    """The target refused: not enough credit. Nothing was written."""


@action(
    "credit.debit",
    key=("spend_id",),
    settle=timedelta(seconds=30),
    idempotency=Idempotent(ttl=DAY),
    retry=Retry(max_attempts=5, backoff=timedelta(seconds=1)),
    undo=credit_back,
)
async def debit(args: Debit, idempotency_key: str) -> None:
    # One transaction at the target, deduplicated by idempotency_key:
    #   UPDATE credit SET cents = cents - :amount WHERE customer_id = :c AND cents >= :amount;
    #   INSERT INTO credit_ledger (idempotency_key, customer_id, cents) VALUES (...);
    # Zero rows updated means not enough credit.
    if not await ledger.debit(args.customer_id, args.amount_cents, idempotency_key=idempotency_key):
        raise Insufficient(f"credit below {args.amount_cents}")


class Credit(BaseModel):
    cents: int

credit = view("billing.credit", key="customer_id", row=Credit)


@wf.run
async def handle(ctx: Ctx, t: Ticket) -> str:
    choice = await ctx.step(choose, t)
    spend = Debit(spend_id=ctx.key, customer_id=t.customer_id, amount_cents=choice.amount_cents)
    try:
        await ctx.maintain(debit, spend)
    except EffectFailedError as e:
        # Try again only when the credit could now cover it. The read makes a top-up re-run the body.
        if ctx.get(credit, t.customer_id, fields=("cents",)).cents < spend.amount_cents:
            return "insufficient_credit"
        try:
            await ctx.maintain(debit, spend, reissue=e)   # one retry; a second refusal ends the ticket
        except EffectFailedError:
            return "insufficient_credit"
    ...
```

Three things make this safe:

- **The target serializes.** Two debits that both arrive at a balance of $100 cannot both pass `cents >= amount`. One is refused, cleanly, before it writes.
- **A refusal is `failed`, and `failed` means nothing was written.** The body can act on it at once. `Insufficient` subclasses `PermanentError`, so the effect ends `failed` on the first refusal instead of retrying.
- **The retry is gated on data.** A failed effect is never sent again under its ID. The body passes the error as `reissue=` to declare a fresh effect, but only when the credit view shows enough, so a refused case waits for a top-up instead of retrying in a loop. Reading the credit view here is safe because the read decides only whether to try again; the target still decides whether the debit happens.

Stock works the same way, with a `reserve` action whose target decrements units on hand only when enough remain. A per-customer allowance ("three refunds per customer per 30 days", "$500 per customer per month") works the same way too, with the allowance kept in a table your service owns and checked in the same transaction as the write.

## Let the target assign the number

A gap-free number cannot be computed in the body. Two cases that read `max(invoice_no) = 41` both compute 42. The number must be assigned in the same transaction that records it, so the target assigns it and returns it as the action's result.

```python
class Invoice(BaseModel):
    invoice_id: str      # one invoice per refund
    entity: str
    amount_cents: int


class Issued(BaseModel):
    number: int


@action("billing.issue_invoice", key=("invoice_id",), settle=timedelta(seconds=10),
        idempotency=Idempotent(ttl=DAY), retry=Retry(max_attempts=5))
async def issue_invoice(args: Invoice, idempotency_key: str) -> Issued:
    # The target takes the next number for args.entity and records the invoice in one transaction,
    # and returns the same number for a repeated idempotency_key.
    return await billing.issue(args.entity, args.amount_cents, idempotency_key=idempotency_key)


issued = await ctx.commit(issue_invoice, Invoice(invoice_id=ctx.key, entity=t.entity, amount_cents=amount))
await ctx.commit(send_mail, invoice_mail(t, issued.number))
```

The action is `Idempotent`, so a request that may have been sent is sent again with the same key and gets the same number back. Declare no `undo=`: an issued invoice is voided by a credit note, not renumbered. The invoice is committed, so nothing undoes it: if the refund is later withdrawn, the body's withdrawal branch commits a credit note of its own.

## A global cap: `Budget`

When the limit applies to an action across every case and workflow, declare it on the action. The gate admits effects against the cap atomically, in one place, and an effect over the cap waits until older spend leaves the window.

```python
@action("payments.refund", key=("order_id",),
        budget=Budget(rate=Rate(100, per=timedelta(minutes=1)),
                      value=lambda r: r.amount_cents, value_limit=5_000_000, window=DAY))
```

A budget is shared by the whole action. It cannot be scoped to a customer or a SKU, and an effect over budget waits rather than fails. For per-customer limits, use a conditional write at the target.

## When the data changes

| Situation | Named unit (business key) | Conditional write at the target |
|---|---|---|
| Two cases decide at the same instant | One version takes the key; the other's await raises `EffectSupersededError` | The target applies one and refuses the other; that await raises `EffectFailedError` |
| The winner's case changes its mind or is cancelled | Its hold becomes an orphan and is undone, freeing the key | Its debit becomes an orphan and `credit_back` runs |
| The loser's case changes its mind | Its idle version is withdrawn; nothing was sent | Nothing to do: its refused effect wrote nothing |
| Capacity is added (a top-up, a restock) | Not applicable | The credit read changes, the refused case re-runs, and the reissue goes through |
| The decision flaps within the settle window | Nothing is sent | Nothing is sent |
| The runtime crashes mid-attempt | The key stays held while the effect is uncertain: under-allocates, never over-allocates | Resent with the same idempotency key, which the target deduplicates |

## Pitfalls

- **Don't decide from a snapshot of shared capacity.** A run's snapshot is consistent, not exclusive. Any number of cases can read the same balance at once.
- **Don't use `hold_while` as the check.** A `hold_while` check reads current data and then the gate sends. Two effects can both pass before either's write is visible. It is a circuit breaker, not an allocator.
- **Don't probe numbered slots.** A loop that tries `(sku, 0)`, then `(sku, 1)`, catching `EffectSupersededError`, keeps declaring every slot it lost on every run. If a slot it lost is freed later, that lost version becomes sendable, and a case can end up holding two slots, or sending two different refunds. Use a business key only for a unit the requester names, and a conditional write for quantities.
- **Don't build an allocator out of a shared child.** A child case has one input and one result, so it cannot answer different requests from different parents. And a case that folds `ctx.events` into a running total is a shared variable in disguise, with no way to reply.
- **Don't count the same spend twice.** If the body both declares a debit and subtracts pending debits from a balance it reads, a confirmed debit is counted once by the target and again by the body. Let the target own the arithmetic.
- **A failed effect keeps its business key.** A refused debit holds `spend_id` against other versions until it is reissued. Key debits by the business object they pay for, so a retry is a reissue of the same debit, not a new conflicting one.

## See also

- [Effects](../concepts/effects.md) for business keys, versions, `failed` and `unknown`
- [Deduplicate shared work](shared-work.md) for collapsing equal work across cases
- [Handling effect outcomes](../programming/effect-outcomes.md) for `reissue=`
- [Declaring effects](../programming/actions.md) for `Budget`, `on_conflict` and `hold_while`
