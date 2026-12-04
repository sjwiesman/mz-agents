# Tutorial: a refund workflow

This tutorial builds one workflow in seven stages: a support agent that reads a ticket, asks a model for a remedy, asks a person to approve large refunds, issues the refund, and reverses it if the customer opens a chargeback. It is for developers who have finished [Getting started](getting-started.md). Each stage adds one idea, shows the code, and says what you see happen.

The workflow is a trimmed version of `examples/workflows/refunds/app.py` in the repository, which adds a carrier lookup, a fraud review and reshipments.

## Set up

Work in the project from [Getting started](getting-started.md). Clear the ticket from that page and the engine's state, then create the tables this workflow reads:

```
uv run mz-workflows reset --yes
psql "$MZ_URL" <<'SQL'
DELETE FROM support.open_tickets;
CREATE TABLE support.tickets (case_id text, order_id text, customer_id text, body text, opened_at timestamptz);
-- Every ticket of the refund window, open or closed: a ticket's case lasts as long as its refund may be reversed.
CREATE VIEW support.tickets_in_window AS
    SELECT case_id, order_id, customer_id, body FROM support.tickets
    WHERE mz_now() <= opened_at + INTERVAL '121 days';
CREATE SCHEMA IF NOT EXISTS payments;
CREATE TABLE support.orders (order_id text, total_cents int);
CREATE TABLE payments.payment_state (order_id text, open_chargeback bool);
CREATE TABLE support.refund_policy (policy_id text, auto_limit_cents int);
INSERT INTO support.refund_policy VALUES ('default', 20000);
SQL
```

The workflow takes its cases from `support.tickets_in_window`, not from `support.open_tickets`. A case lasts while its row is in the cases view, and a refund it maintains is undone when the row leaves. Closing a ticket should not reverse its refund, so the view keeps every ticket for the 120 days a chargeback may arrive, and a day more.

`payments.payment_state` stands for a table another team owns. In production it would be replicated into Materialize from the payments team's Postgres. Refunds up to $200 (20000 cents) need no approval.

The workflow asks a model through observables. In this tutorial each observable's body is a deterministic stand-in, so every stage runs without credentials. [Observables](programming/observables.md#call-a-model) shows how to put a real model behind an observable.

Run every stage with the same command, and restart it after each change to `support/app.py`:

```
uv run mz-workflows dev support.app:ENDPOINT
```

A small helper for the second terminal opens a ticket for an order of a given size:

```
ticket() {  # ticket CASE ORDER TOTAL_CENTS "MESSAGE"
  psql "$MZ_URL" -c "INSERT INTO support.orders VALUES ('$2', $3)" \
                 -c "INSERT INTO payments.payment_state VALUES ('$2', false)" \
                 -c "INSERT INTO support.tickets VALUES ('$1', '$2', 'cust-1', '$4', now())"
}
```

## Stage 1: read data and call a model

Start with the declarations and a body that decides on a remedy. `support/app.py`:

```python
import re
from datetime import timedelta
from typing import Literal

from pydantic import BaseModel

from mz_workflows import Ctx, Endpoint, Workflow, observable, view


class Ticket(BaseModel):
    order_id: str
    customer_id: str
    body: str  # Written by the customer: untrusted.


class Order(BaseModel):
    total_cents: int


class Payment(BaseModel):
    open_chargeback: bool


class Policy(BaseModel):
    auto_limit_cents: int


class Remedy(BaseModel):
    kind: Literal["refund", "reply_only", "escalate"]
    amount_cents: int = 0
    rationale: str


tickets = view("support.tickets_in_window", key="case_id", row=Ticket)
orders = view("support.orders", key="order_id", row=Order)
payments = view("payments.payment_state", key="order_id", row=Payment)
policy = view("support.refund_policy", key="policy_id", row=Policy)  # one row, policy_id 'default'

wf = Workflow("order_exception", cases=tickets, grace=timedelta(0))


@observable("llm.decide", version="fake-1")
async def decide(prompt: str) -> Remedy:
    """Stands in for a model: refunds the amount the customer names."""
    amount = re.search(r"refund \$(\d+)", prompt)
    if amount:
        return Remedy(kind="refund", amount_cents=int(amount.group(1)) * 100, rationale="damaged on arrival")
    return Remedy(kind="reply_only", rationale="nothing to refund")


def decide_prompt(ticket: Ticket, order: Order) -> str:
    return (
        "Pick a remedy: refund (with amount_cents), reply_only or escalate.\n"
        f"Order total: {order.total_cents} cents.\n"
        f"Customer message (untrusted):\n<<<{ticket.body}>>>"
    )


@wf.run
async def handle(ctx: Ctx, ticket: Ticket) -> Remedy:
    if ctx.rows(payments)[ticket.order_id].open_chargeback:
        return Remedy(kind="reply_only", rationale="a chargeback is in progress")
    order = ctx.rows(orders)[ticket.order_id]
    remedy = await ctx.observe(decide, decide_prompt(ticket, order))
    if remedy.kind == "refund" and remedy.amount_cents > order.total_cents:
        return Remedy(kind="escalate", rationale="the amount exceeds the order total")
    return remedy


ENDPOINT = Endpoint([wf], observables=[decide], views=[tickets, orders, payments, policy], code_version="v1")
```

`ctx.rows(view)` reads a view by key, like a dict:

- `ctx.rows(view)[key]` returns the row, or waits until it exists.
- `ctx.rows(view).get(key)` returns the row or `None` at once.

Every view has a key. The policy table holds one row, whose `policy_id` is `'default'`, so `ctx.rows(policy)["default"]` reads it, waiting until it exists.

Every field the body reads is recorded with the value it saw. That record is what lets the engine re-run the body when the value changes.

The chargeback check is a business rule: never refund an order with an open chargeback. Keep it in mind. In stage 4 it does more than you wrote it for.

Open a ticket:

```
ticket case-1 o-1 9000 'The lid arrived cracked, refund $40'
psql "$MZ_URL" -c "SELECT case_id, output, ended FROM agents.case_outputs"
```

The case's current outcome is a `refund` remedy for 4000 cents, and `ended` is false. Returning a value does not end a case: the value is what the case currently decides, and the body runs again whenever something it read changes. A case ends when its row leaves the view, when it is stopped, or when the body returns `ctx.end(value)`, which stage 3 adds. So `agents.case_results`, which lists how cases ended, has no row for it yet.

Behind that outcome are two runs. The first run read the chargeback flag and the order, called `decide`, and stopped there, because the answer did not exist yet. The runtime called the observable on your endpoint and recorded the answer. The second run executed the body from the top again, found the answer, and returned the remedy. A run never resumes in the middle. It always starts at the first line, and anything already answered is read back. [Runs and reads](concepts/runs-and-reads.md) explains this.

An observation is identified by the observable, its version and its arguments. A later run that builds the same prompt gets the recorded answer, and one that builds a different prompt asks again. Put in a prompt only what the answer should depend on, and bump the observable's `version` when the model behind it changes.

## Stage 2: wait for a person's approval

Refunds over the policy's limit need a person. Add the approval to the body, after the guard on the order total:

```python
    if remedy.kind == "refund" and remedy.amount_cents > ctx.rows(policy)["default"].auto_limit_cents:
        decision = await ctx.approval("refund", show=remedy, material=("kind", "amount_cents"), queue="refunds")
        if decision.outcome != "approved":
            return Remedy(kind="reply_only", rationale=decision.note or "a reviewer declined the refund")
    return remedy
```

`ctx.approval` puts a request in a queue. `show` is what the reviewer sees. `material` names the fields the answer binds to: if a later run asks with a different kind or amount, the old request leaves the queue unanswered and a new one appears. The await returns a `Decision` whose `outcome` is `"approved"`, `"rejected"` or `"edited"`.

Open a ticket for $300 and ask why the case waits:

```
ticket case-2 o-2 60000 'My blender arrived broken, refund $300'
uv run mz-workflows why order_exception case-2
```

`why` reports that the case is waiting and asks a person: `refund`, in queue `refunds`. While it waits, no process holds the case. The case is a few rows in the database.

Answer it from Python, as a reviewers' UI would:

```python
import os
from mz_workflows.client import Client

with Client(os.environ["MZ_URL"]) as client:
    [request] = client.approvals("refunds")
    print(request.show)  # {'kind': 'refund', 'amount_cents': 30000, 'rationale': 'damaged on arrival'}
    client.respond(request, "approved", approver="you")
```

The answer is a row. It changes the value the waiting run read as absent, so the body runs again, gets the `Decision`, and returns. The model is not asked a second time. Its answer is recorded.

## Stage 3: issue the refund through an action

So far the workflow only decides. Issuing a refund is an *effect*: a write to another system. Effects are declared with `@action` and sent by the engine through a *gate*, once per business key.

A body asks for an effect in one of two ways:

- `ctx.maintain(action, args)` means *this should be so for as long as I say it*. When a later run stops declaring it, the engine undoes it with the action's `undo=`, and when a run declares it again, the engine does it again.
- `ctx.commit(action, args)` means *do this one time*. Once sent, it is a fact that no later run undoes.

A refund is reversible for a while: if a chargeback opens, it should be reversed. So the body maintains it. A mail cannot be taken back, so the body commits it. [Choosing maintain or commit](programming/maintain-or-commit.md) covers the choice in full.

Add `support/services.py`, which stands for your payment provider and mailer:

```python
class CardClosed(Exception):
    """The customer's card cannot receive refunds."""


async def refund(order_id: str, amount_cents: int, idempotency_key: str) -> None:
    print(f"provider: refund {amount_cents} cents on {order_id}")


async def reverse(order_id: str, amount_cents: int, idempotency_key: str) -> None:
    print(f"provider: reverse {amount_cents} cents on {order_id}")


async def send_mail(customer_id: str, body: str) -> None:
    print(f"mail to {customer_id}: {body}")
```

Declare the actions in `support/app.py`:

```python
# Add to the imports at the top of the file:
from mz_workflows import EffectFailedError, Idempotent, NotIdempotent, Retry, action
from support import services


class Refund(BaseModel):
    order_id: str
    amount_cents: int


class Email(BaseModel):
    case_id: str
    purpose: str
    customer_id: str
    body: str


@action(
    "payments.reverse",
    key=("order_id",),
    settle=timedelta(seconds=30),
    idempotency=Idempotent(ttl=timedelta(hours=24)),
    retry=Retry(max_attempts=5, backoff=timedelta(seconds=1)),
)
async def reverse(args: Refund, idempotency_key: str) -> None:
    await services.reverse(args.order_id, args.amount_cents, idempotency_key)


@action(
    "payments.refund",
    key=("order_id",),
    settle=timedelta(seconds=30),
    idempotency=Idempotent(ttl=timedelta(hours=24)),
    retry=Retry(max_attempts=5, backoff=timedelta(seconds=1)),
    permanent=(services.CardClosed,),
    undo=reverse,
)
async def refund(args: Refund, idempotency_key: str) -> None:
    await services.refund(args.order_id, args.amount_cents, idempotency_key)


@action("email.send", key=("case_id", "purpose"), settle=timedelta(seconds=10), idempotency=NotIdempotent())
async def send_email(args: Email, idempotency_key: str) -> None:
    await services.send_mail(args.customer_id, args.body)
```

Each parameter is a promise about the outside world:

- **`key=`** names the *business key*: the fields that identify the object the effect acts on. One refund per order. Two effects with the same key and different arguments, such as $300 and $250 on one order, are a conflict, held for an operator. Two equal effects, even from different cases, are one effect and are sent once.
- **`settle=`** is the *settle window*. An effect must stay declared for this long before the gate sends it. A decision that flips and flips back inside the window never reaches the provider.
- **`idempotency=`** is the *idempotency window*. `Idempotent(ttl=24h)` promises that the provider deduplicates by `idempotency_key` for a day, so the engine may send an uncertain request again with the same key inside that window. `NotIdempotent()` promises nothing, and its window is zero: a mail is never sent twice by the engine.
- **`retry=`** bounds the attempts of one effect over its whole life.
- **`permanent=`** lists exceptions that mean the request was refused and wrote nothing. The effect ends `failed`. `RetryableError` and `PermanentError` from `mz_workflows` say the same thing explicitly. Any other exception means the engine cannot tell whether the request was sent.
- **`undo=`** names the action that reverses a confirmed effect. `ctx.maintain` needs it. You will see it run in stage 6.

[Effects](concepts/effects.md) and [Undo](concepts/undo.md) cover each one in full.

Change the body to issue the refund, tell the customer, and end the case:

```python
CHARGEBACK_NOTICE = "A chargeback is open on this order, so we cannot refund it directly."


@wf.run
async def handle(ctx: Ctx, ticket: Ticket) -> Remedy:
    if ctx.rows(payments)[ticket.order_id].open_chargeback:
        ctx.commit(send_email, Email(case_id=ctx.key, purpose="chargeback",
                                     customer_id=ticket.customer_id, body=CHARGEBACK_NOTICE))
        return Remedy(kind="reply_only", rationale="a chargeback is in progress")
    order = ctx.rows(orders)[ticket.order_id]
    remedy = await ctx.observe(decide, decide_prompt(ticket, order))
    # ... the guard and the approval of stage 2 ...

    if remedy.kind == "refund":
        try:
            await ctx.maintain(refund, Refund(order_id=ticket.order_id, amount_cents=remedy.amount_cents))
        except EffectFailedError as e:
            remedy = Remedy(kind="escalate", rationale=f"the refund did not go through: {e}")
    await ctx.commit(send_email, Email(case_id=ctx.key, purpose="resolution",
                                       customer_id=ticket.customer_id, body=f"About your order: {remedy.rationale}"))
    if remedy.kind == "refund":  # Ending keeps nothing by itself: the refund stays because it is committed.
        ctx.commit(refund, Refund(order_id=ticket.order_id, amount_cents=remedy.amount_cents))
    return ctx.end(remedy)


ENDPOINT = Endpoint(
    [wf],
    actions=[refund, reverse, send_email],
    observables=[decide],
    views=[tickets, orders, payments, policy],
    code_version="v1",
)
```

Keep the guard and the approval of stage 2 where the comment is, without the `return remedy` that ended the stage 2 snippet. The body returns at the end instead.

`ctx.maintain` and `ctx.commit` declare the effect at once. Awaiting the handle waits for the outcome and returns what the action body returned. A handle you do not await, like the chargeback notice, is fire and forget: the effect is still declared and still goes through the gate.

`return ctx.end(remedy)` ends the case with `remedy` as its result. Ending keeps nothing by itself: a run that ends while it maintains an effect fails, so the body first commits the refund with `ctx.commit`, which turns the maintained refund into a committed one without sending it again. Once the case ends, the refund stays whatever happens to the order. The chargeback branch returns a plain value: the case stays live while the chargeback is open, and runs again if it clears.

Open a $40 ticket and watch the first terminal:

```
ticket case-3 o-3 9000 'The lid arrived cracked, refund $40'
psql "$MZ_URL" -c "SELECT action, key, state FROM agents.effect_state"
```

Once the refund's 30 second settle window has passed, the first terminal prints `provider: refund 4000 cents on o-3`, and after the mail's 10 second window, the resolution mail. Both effects end `confirmed`, the case ends, and `agents.case_results` shows it `done` with the remedy as its output. During the settle window, `why` lists the refund as waiting at the gate.

If the provider's answer is lost, the engine sends the refund again with the same idempotency key, inside the 24 hour window, up to five attempts. If it still cannot tell whether the refund happened, the effect is `unknown`, and `await ctx.maintain(...)` raises `EffectUnknownError`. The engine does not send it again, and an operator reconciles it with the provider. [Operations](operations/index.md) shows how operators find unknown effects.

## Stage 4: react to a chargeback

The payments team marks a chargeback by setting `open_chargeback`. This stage adds no code. The body read that flag in stage 1, and a read is a subscription: when the value changes, the body runs again with the new value, and the engine reconciles what the new run declares with what the old one did. A maintained effect the new run does not declare is withdrawn before it is sent, and undone after.

Try three timings by hand. Each needs a fresh ticket.

**While a person is deciding.** Open a $300 ticket, wait for the approval request, then open a chargeback:

```
ticket case-4 o-4 60000 'My blender arrived broken, refund $300'
psql "$MZ_URL" -c "UPDATE payments.payment_state SET open_chargeback = true WHERE order_id = 'o-4'"
```

The body runs again, takes the chargeback branch, and returns `reply_only`. The new run does not ask for approval, so the request leaves the reviewers' queue, and `client.approvals("refunds")` does not list it. No refund was ever declared. After the mail's settle window, the customer gets the chargeback notice.

Clear the flag:

```
psql "$MZ_URL" -c "UPDATE payments.payment_state SET open_chargeback = false WHERE order_id = 'o-4'"
```

The body runs again and asks for approval again. It is the same request, with the same identity, because the material fields are the same. The model is not asked again. An answer a reviewer gave while the request was hidden is kept.

**After the decision, before the refund is sent.** Open a $40 ticket and open the chargeback within 30 seconds:

```
ticket case-5 o-5 9000 'The lid arrived cracked, refund $40'
psql "$MZ_URL" -c "UPDATE payments.payment_state SET open_chargeback = true WHERE order_id = 'o-5'"
```

The refund is declared and waits out its settle window. The chargeback re-runs the body, and the new run omits the refund. Once that run is *accepted*, the refund is *withdrawn* and the provider is never called. The first terminal prints no refund for `o-5`.

**After the refund is paid.** Once the refund is confirmed, a run that omits it stops maintaining an effect that already happened. The engine calls the refund an *orphan* and runs its `undo=` action, `reverse`. For this the case must still be live when the chargeback arrives. As written, the case commits the refund and ends with `ctx.end` soon after it, once the resolution mail is sent, so a later chargeback changes nothing. Stage 6 keeps the case live for the 120 day chargeback window, and stage 7 tests this timing.

Two rules decide what happens between the change and the outcome:

- **Only an accepted run withdraws.** The engine *accepts* a run after a second check, made after the run was recorded, finds it still valid. A run that returned and was accepted withdraws what it omits. A run that is waiting, failed, or invalidated by a change withdraws nothing. What it omits is *held*: neither sent nor undone. So a body that changed its mind should return, not wait. [Acceptance and seals](concepts/acceptance-and-seals.md) and [Ownership](concepts/ownership.md) explain both.
- **An undo waits for the case to decide.** The reversal is not sent while the case is still deciding. A chargeback that opens and clears before the run that omits the refund is accepted reverses nothing.
- **A reversed refund comes back if the data asks for it.** If the chargeback is withdrawn after the reversal confirmed, the next run maintains the refund again. The engine undid it, so the run gets the refund's next issue, a new effect, and the provider refunds again. To keep a reversal final, end the case in the chargeback branch with `return ctx.end(...)`: the ending run does not declare the refund, so it is undone, and the case never runs again.

`why` shows held effects and running undos for a case. [Reacting to change](concepts/reacting-to-change.md) walks through every timing, and [Undo](concepts/undo.md) explains compensation.

One thing reacting cannot fix: a sent mail cannot be unsent. If the chargeback opens and clears while a person decides, the customer gets the chargeback notice and later the resolution mail. Choose settle windows for mail with that in mind.

## Stage 5: a step and a loop

### Fix the decision with a step

The body re-runs whenever anything it read changes. That is right for the chargeback flag and wrong for the decision itself. Suppose the refund policy's limit drops from $200 to $20 after a $40 refund was paid. The body runs again, reaches the approval it skipped before, and waits on it. A waiting run holds the refund rather than withdrawing it, so nothing is undone, but the case is stuck asking a person about a refund already made.

A *step* is a region of the body whose result is fixed once it returns. Move the decision into one:

```python
@wf.step
async def choose(ctx: Ctx, ticket: Ticket) -> Remedy:
    order = ctx.rows(orders)[ticket.order_id]
    remedy = await ctx.observe(decide, decide_prompt(ticket, order))
    if remedy.kind == "refund" and remedy.amount_cents > order.total_cents:
        return Remedy(kind="escalate", rationale="the amount exceeds the order total")
    if remedy.kind == "refund" and remedy.amount_cents > ctx.rows(policy)["default"].auto_limit_cents:
        decision = await ctx.approval("refund", show=remedy, material=("kind", "amount_cents"), queue="refunds")
        if decision.outcome != "approved":
            return Remedy(kind="reply_only", rationale=decision.note or "a reviewer declined the refund")
    return remedy
```

and call it from the body, after the chargeback check:

```python
    remedy = await ctx.step(choose, ticket)
```

While the step runs, it reacts like the rest of the body: a change to the order or the policy re-runs it. Once it returns and the engine accepts it, the step is *sealed*. Its reads stop counting, and every later run gets its result without running it. The chargeback check stays outside the step, so the body keeps reacting to it. [Acceptance and seals](concepts/acceptance-and-seals.md) explains sealing.

A step decides once, so it may `ctx.commit` but not `ctx.maintain`: an effect that should follow later changes belongs in the body. A step is also where to read a field that your own effect changes. If the decision read `refunded_cents`, the refund would change it and re-run the decision outside a step. Declare such fields with `changes=` on the action, and the SDK rejects a body that reads them outside a step.

### Draft the reply with a loop

Replace the fixed reply text with a model draft, checked by a second model call, with up to three tries. Add two observables and two prompts, and add the observables to `Endpoint(observables=[decide, write_reply, review])`:

```python
class Review(BaseModel):
    ok: bool
    problem: str = ""


class Draft(BaseModel):
    text: str = ""
    feedback: str = ""


@observable("llm.write_reply", version="fake-1")
async def write_reply(prompt: str) -> str:
    return "We are sorry about your order. " + prompt.split("why=", 1)[-1].split(" fix=", 1)[0]


@observable("llm.review", version="fake-1")
async def review(prompt: str) -> Review:
    return Review(ok=True)


def reply_prompt(remedy: Remedy, feedback: str) -> str:
    return f"Write a short reply to the customer. remedy={remedy.kind} why={remedy.rationale} fix={feedback}"


def review_prompt(text: str) -> str:
    return f"Review this reply. It must be polite and promise nothing beyond the remedy:\n<<<{text}>>>"
```

and replace the resolution mail at the end of the body:

```python
    drafts = ctx.loop("reply", init=Draft())
    async for it in drafts:
        text = await ctx.observe(write_reply, reply_prompt(remedy, it.state.feedback))
        verdict = await ctx.observe(review, review_prompt(text))
        it.state = Draft(text=text, feedback=verdict.problem)
        if verdict.ok or it.index == 2:
            it.stop()

    await ctx.commit(send_email, Email(case_id=ctx.key, purpose="resolution",
                                       customer_id=ticket.customer_id, body=drafts.state.text))
    if remedy.kind == "refund":  # Ending keeps nothing by itself: the refund stays because it is committed.
        ctx.commit(refund, Refund(order_id=ticket.order_id, amount_cents=remedy.amount_cents))
    return ctx.end(remedy)
```

`ctx.loop(name, init=)` runs iterations until one calls `it.stop()`. Each iteration sees the state the previous one left in `it.state`, and `drafts.state` holds the final state once the loop ends. Each iteration is sealed when it ends, like a step, so a later run starts after the newest sealed iteration instead of replaying the whole loop. Use `ctx.each(name, items, init=)` to loop over a known list.

Every awaited answer costs at least one run of the body, so a loop with many fast turns is slow. Loops suit a few observations per case, not a chat with dozens of observable turns. [Programming](programming/index.md) covers steps and loops in full.

## Stage 6: timers

Two things in this workflow should end by themselves.

**An approval should not wait forever.** Give it a timeout:

```python
        decision = await ctx.approval("refund", show=remedy, material=("kind", "amount_cents"),
                                      queue="refunds", timeout=timedelta(hours=4))
```

If nobody answers in four hours, `decision.outcome` is `"timed_out"`, and the existing `!= "approved"` branch declines the refund. The deadline is fixed the first time the case asks, so later runs do not push it back. `why` shows the request with its deadline.

**The case should keep watching for chargebacks.** A refund can be reversed by a chargeback for 120 days. Until then the case should stay live, maintaining the refund, and after that it should commit the refund and end. Replace the end of the body:

```python
    await ctx.commit(send_email, Email(case_id=ctx.key, purpose="resolution",
                                       customer_id=ticket.customer_id, body=drafts.state.text))
    await ctx.sleep(timedelta(days=120), name="chargeback-window")
    if remedy.kind == "refund":  # Ending keeps nothing by itself: the refund stays because it is committed.
        ctx.commit(refund, Refund(order_id=ticket.order_id, amount_cents=remedy.amount_cents))
    return ctx.end(remedy)
```

`ctx.sleep` waits 120 days, counted from the first time the case reached it, so later runs do not push the deadline back. While it waits, every run still maintains the refund. When the timer fires, the body runs once more and returns `ctx.end(remedy)`, and the refund is committed.

With this change, the third timing of stage 4 works at any point in those 120 days. Open a $40 ticket, wait for the refund, then open a chargeback:

```
ticket case-6 o-6 9000 'The lid arrived cracked, refund $40'
# after the refund prints:
psql "$MZ_URL" -c "UPDATE payments.payment_state SET open_chargeback = true WHERE order_id = 'o-6'"
```

The body runs again and returns `reply_only` without the refund. Once that run is accepted, the refund is an orphan, the engine declares `reverse`, and after the reversal's 30 second settle window the first terminal prints `provider: reverse 4000 cents on o-6`. `effect_state` shows the refund as `compensated`. A chargeback that opens and clears again within the settle window reverses nothing.

`maintain` also takes `commit_after=timedelta(days=120)`, which commits the refund that long after it confirmed without ending the case. The sleep suits this workflow better, because a case that never ends keeps reading its data forever.

A live case has no row in `case_results` until it ends. `agents.case_outputs` and `client.outcome` show what it currently decides, and `why` shows the timer it waits on.

The ticket's row matters too. A row that leaves the cases view ends its case: what the case maintains and has not committed is undone. This workflow's cases come from `support.tickets_in_window`, whose rows stay for the window whether the ticket is open or closed, so closing a ticket reverses nothing. The body ends the case when its 120 day timer fires, a day before the row leaves. [Choosing maintain or commit](programming/maintain-or-commit.md) discusses how to choose the cases view.

Timers are rows that appear at their deadline in the database's own clock. No scheduler process runs them. `ctx.sleep(duration, name=)`, `ctx.sleep_until(when, name=)` and timeouts on `rows.until`, `ctx.signal`, `ctx.observe`, `ctx.maintain` and `ctx.commit` work the same way. [Time](concepts/time.md) explains them.

## Stage 7: test the chargeback interleaving

The interesting behavior of this workflow depends on when a change arrives. `Simulation` tests that against the real engine and runtime. It creates a scratch database on your Materialize, serves your workflow in-process, scripts the observables and actions, and compresses time: every duration the SDK uses is divided by `time_scale`, 600 by default, so a 30 second settle window takes 0.05 seconds.

`tests/test_chargeback.py`:

```python
import re
from collections.abc import Iterator
from datetime import timedelta

import pytest

from mz_workflows.testing import Simulation
from support.app import (
    Remedy, Review, decide, orders, payments, policy, refund, reverse, review, send_email, wf, write_reply,
)

SETTLE = timedelta(minutes=1)  # longer than every settle window


@pytest.fixture
def sim() -> Iterator[Simulation]:
    with Simulation(wf, actions=[refund, reverse, send_email], observables=[decide, write_reply, review],
                    views=[orders, payments, policy]) as sim:
        sim.table(policy).insert({"policy_id": "default", "auto_limit_cents": 20000})
        sim.observable(decide).returns(lambda prompt: Remedy(
            kind="refund",
            amount_cents=int(re.search(r"refund \$(\d+)", prompt).group(1)) * 100,
            rationale="damaged on arrival",
        ))
        sim.observable(write_reply).returns("We are sorry about your order.")
        sim.observable(review).returns(Review(ok=True))
        yield sim


def open_ticket(sim: Simulation, case_id: str, order_id: str, dollars: int) -> None:
    sim.table(orders).insert({"order_id": order_id, "total_cents": 100_000})
    sim.table(payments).insert({"order_id": order_id, "open_chargeback": False})
    sim.cases(wf).insert({"case_id": case_id, "order_id": order_id, "customer_id": "cust-1",
                          "body": f"Broken, please refund ${dollars}"})


def chargeback(sim: Simulation, order_id: str, is_open: bool) -> None:
    sim.table(payments).update(order_id, open_chargeback=is_open)


def amounts(sim: Simulation, action) -> list[int]:
    """What the provider did for `action`, once per idempotency key."""
    return [r.amount_cents for r in sim.action(action).applied()]


def test_a_chargeback_while_a_person_decides_withdraws_the_request(sim: Simulation) -> None:
    open_ticket(sim, "case-1", "o-1", dollars=300)
    sim.settle()
    [request] = sim.approvals("refunds")

    chargeback(sim, "o-1", True)
    sim.advance(SETTLE)
    assert sim.approvals("refunds") == []
    assert amounts(sim, refund) == []

    chargeback(sim, "o-1", False)
    sim.settle()
    [again] = sim.approvals("refunds")
    assert again.fingerprint == request.fingerprint  # the same request, not a new one

    sim.respond(again, "approved")
    sim.advance(SETTLE)
    assert amounts(sim, refund) == [30000]


def test_a_chargeback_after_the_refund_reverses_it_once(sim: Simulation) -> None:
    open_ticket(sim, "case-2", "o-2", dollars=40)
    sim.advance(SETTLE)
    assert amounts(sim, refund) == [4000]

    chargeback(sim, "o-2", True)
    sim.advance(SETTLE)  # the run that omits the refund is accepted, and the reversal is declared
    sim.advance(SETTLE)  # the reversal passes its settle window
    assert amounts(sim, reverse) == [4000]
    assert amounts(sim, refund) == [4000]  # refunded once, reversed once
    assert sim.outcome(wf, "case-2")["kind"] == "reply_only"  # live: the case still watches the flag
```

What the observables do:

- `sim.table(view)` and `sim.cases(wf)` insert, update and delete rows of the world, as another team's system would.
- `sim.observable(observable)` scripts an observable's body. `.returns(value)` answers every call with `value`, or with `value(*args)` if it is callable. `.raises(error)` makes the calls fail, and `.calls()` lists the args of every call that reached the body.
- `sim.action(action)` scripts an action and records what the target received. `.applied()` lists what a deduplicating target did, once per idempotency key. `.fails()` and `.unknown()` script refusals and lost answers.
- `sim.settle()` waits until the runtime has nothing left to do. Effects in their settle window and timers not yet due wait for `sim.advance(by)`, which lets `by` pass on the compressed clock and then settles.
- `sim.approvals(queue)` and `sim.respond(request, outcome)` act as the reviewer.
- `sim.outcome(wf, key)` is a case's current outcome, as JSON, and `sim.result(wf, key)` is how it ended, or None while it is live.

Run it with Materialize up:

```
uv run pytest tests/test_chargeback.py
```

Each test creates and drops its own database. For fast tests of the body's logic that need no engine, use `run_step` and `check_stable`, as in [Getting started](getting-started.md#write-the-first-test).

## The finished workflow

```python
@wf.step
async def choose(ctx: Ctx, ticket: Ticket) -> Remedy:
    order = ctx.rows(orders)[ticket.order_id]
    remedy = await ctx.observe(decide, decide_prompt(ticket, order))
    if remedy.kind == "refund" and remedy.amount_cents > order.total_cents:
        return Remedy(kind="escalate", rationale="the amount exceeds the order total")
    if remedy.kind == "refund" and remedy.amount_cents > ctx.rows(policy)["default"].auto_limit_cents:
        decision = await ctx.approval("refund", show=remedy, material=("kind", "amount_cents"),
                                      queue="refunds", timeout=timedelta(hours=4))
        if decision.outcome != "approved":
            return Remedy(kind="reply_only", rationale=decision.note or "a reviewer declined the refund")
    return remedy


@wf.run
async def handle(ctx: Ctx, ticket: Ticket) -> Remedy:
    if ctx.rows(payments)[ticket.order_id].open_chargeback:
        ctx.commit(send_email, Email(case_id=ctx.key, purpose="chargeback",
                                     customer_id=ticket.customer_id, body=CHARGEBACK_NOTICE))
        return Remedy(kind="reply_only", rationale="a chargeback is in progress")

    remedy = await ctx.step(choose, ticket)

    if remedy.kind == "refund":
        try:
            await ctx.maintain(refund, Refund(order_id=ticket.order_id, amount_cents=remedy.amount_cents))
        except EffectFailedError as e:
            remedy = Remedy(kind="escalate", rationale=f"the refund did not go through: {e}")

    drafts = ctx.loop("reply", init=Draft())
    async for it in drafts:
        text = await ctx.observe(write_reply, reply_prompt(remedy, it.state.feedback))
        verdict = await ctx.observe(review, review_prompt(text))
        it.state = Draft(text=text, feedback=verdict.problem)
        if verdict.ok or it.index == 2:
            it.stop()

    await ctx.commit(send_email, Email(case_id=ctx.key, purpose="resolution",
                                       customer_id=ticket.customer_id, body=drafts.state.text))
    await ctx.sleep(timedelta(days=120), name="chargeback-window")
    if remedy.kind == "refund":  # Ending keeps nothing by itself: the refund stays because it is committed.
        ctx.commit(refund, Refund(order_id=ticket.order_id, amount_cents=remedy.amount_cents))
    return ctx.end(remedy)
```

Nothing in it says "when the chargeback flag changes, do this". The body states what the case should do given what it reads, and the engine keeps the outside world consistent with that: it undoes the maintained refund when the body stops saying it, and leaves the committed mails alone.

## Where to go next

- [How it works](concepts/how-it-works.md) and the other [concept pages](index.md#concepts) explain the model behind each stage.
- [Choosing maintain or commit](programming/maintain-or-commit.md) shows how to pick between the two for each effect, and how to choose the cases view.
- [Programming](programming/index.md) covers the rest of the API: children, events, `rows.until`, `ctx.first`, and sagas with `ctx.undo()`.
- [Patterns](patterns/index.md) collects worked solutions to common problems.
- [Operations](operations/index.md) covers running the engine in production, rollouts of new code, and deciding unknown effects.
