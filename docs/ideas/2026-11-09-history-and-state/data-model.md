# History versus state: facts, premises and the case ledger

## The line as it exists today

The engine already has two kinds of key. The own-writes plan states the policy table, and it is the whole story of "history versus state" as the engine draws it now:

| Key | Writer | Recorded observation replaced when |
|---|---|---|
| `row:`, `events:`, `output:`, `input:` | the source, the client, the upstream step | the source changes |
| `result:` of a tool with `fresh_for` | the runtime, on a schedule | the answer expires and differs |
| `result:` of a model or a tool without `fresh_for` | the runtime, once | never |
| `outcome:`, `after:`, `race:`, `result:case:` | the gate, the clock, the child | once, absent to present |

Call the first row **premises**: reads with a writer that keeps writing, validated against `current` for the life of the case. Call the rest **facts**: reads with a writer that writes once. A fact's only transition is absent to present. Validation of a fact read is trivially satisfied once it is present, so a fact is already "fixed once recorded". The engine never re-derives a model answer, a timer deadline or an effect outcome.

So the storage question is settled and was never the problem. Every table is insert-only. `latest`, `current` and `effect_state` are folds over logs. The system is event-sourced at the storage layer. What is missing is the split in the *key space* and in *validation*: a step cannot say "this read is a fact", and a step cannot write a fact of its own.

Three findings in the comparison are this gap wearing different clothes.

- S2 reads the refund policy through a `@tool` instead of a view to make it a fact. The author moved a read across the line by changing its mechanism, because the mechanism is the only knob.
- S5 finishes a child case per message to make the turn's reads facts. Finishing a case is the only way to stop validating, so a case is spent on each decision that must stay fixed.
- S6 cannot checkpoint because a step has no fact of its own to write. Its only memory is the call ledger, so every run folds from the top.

The question the brief asks is who decides which side a read falls on. Today the key type decides, and the author's only influence is indirect: `fresh_for` moves a fact to the premise side, `Writes` on an action moves a premise to the fact side for the acting step, and the tool trick moves a view to the fact side for a case. The ideas below give the author the choice directly and make the engine responsible for making the crossing exact.

## On writing two tables

The user's "two tables" instinct is right about the model and wrong about the reason. Premises and facts do not need separate tables because they are stored differently. They need separate tables because they have different **owners and lifetimes**. A premise belongs to a run and dies when the run is superseded. A fact belongs to the (case, step) and outlives every run that reads it. `intents` is the right table for premises, with the run as owner. `own_reads` is already the first fact table, keyed by (workflow, case, step, key), owned by the case. The proposal below renames and generalizes it.

## Bitemporal records are already there

A fact needs a valid time (the snapshot it was derived from) and a transaction time (when it was recorded). A run already has both: `read_at` and `at`. Every read intent of that run carries the value seen at `read_at`. So "read the world as of when I decided" does not need Materialize `AS OF` queries over the world relations. Retaining 120 days of history on every CDC source to answer a question the engine already recorded is the wrong tool. The intents of the deciding run *are* the bitemporal record, and an operator view can present them as one: for every fact, the keys it rested on, the values seen, and when. The recommendation uses `read_at` as the valid time of every fact and the basis intents as its evidence.

## Idea A. Pinned reads

### Concept

A read the author marks `pin=True` becomes a fact of the (case, step) the first time a recorded run reads it. From then on the step reads the recorded value and is validated against it. The own-writes freeze is the same mechanism with a different trigger, so `own_reads` becomes `pins(workflow, case_id, step, key, val, at, source)` with `source` in `writes`, `pin`.

A second trigger, `pin="on_act"`, pins the read when any effect this step declares is admitted. That is the own-writes freeze without needing a `Writes` declaration on the action and for any key, which is the exact S2 semantics: policy is live until the refund is issued, fixed afterwards.

### API

S2 under A. The policy read is live until the refund commits.

```python
@wf.step
async def decide(ctx: Ctx, t: Ticket) -> Outcome:
    if need(ctx.read(payment_state, t.order_id, into=Chargeback), "payment state").open_chargeback:
        return out("chargeback")
    order = need(ctx.read(orders, t.order_id, into=OrderRow), f"order {t.order_id}")
    remedy = await ctx.model(remedy_prompt(t, order), output=Remedy)
    if remedy.kind != "refund" or not 0 < remedy.amount_cents <= order.total_cents:
        return out("reply_only")
    limit = need(ctx.read(policy, into=Policy, pin="on_act"), "refund policy").auto_limit_cents
    if remedy.amount_cents > limit:
        decision = await ctx.approval("refund", show=..., material=("order_id", "amount_cents"),
                                      queue="refunds", timeout=timedelta(hours=4))
        if decision.outcome != "approved":
            return out("declined", remedy.amount_cents)
    await ctx.confirmed(ctx.act(refund, Refund(order_id=t.order_id, amount_cents=remedy.amount_cents)))
    return out("refunded", remedy.amount_cents)
```

S5 under A, one step, no children. Pins make the single-loop design safe from re-derivation, which is what forced the child per message.

```python
@chat.step
async def converse(ctx: Ctx, convo: Conversation) -> int:
    history = [SYSTEM]
    for i, message in enumerate(ctx.events("message")):
        history.append(ChatMessage(role="user", content=message["text"]))
        reply = "Sorry, I could not work that out."
        for _ in range(MAX_TURNS):
            step = await ctx.model(history, output=ModelTurn)        # memo hit for every earlier turn
            if step.answer is not None:
                reply = step.answer
                break
            if step.tool == "lookup_order" and step.tool_arg:
                row = ctx.read(orders, step.tool_arg, into=OrderSummary, pin=True)   # fixed at first look
                result = row.model_dump_json() if row and row.customer_id == convo.customer_id else "no such order"
            ...
            history.append(ChatMessage(role="tool", content=result))
        ctx.act(send_mail, Email(ref=ctx.key, purpose=f"reply:{i}", customer_id=convo.customer_id,
                                 subject="Re: your question", body=reply))
        history.append(ChatMessage(role="assistant", content=reply))
    return len(history) // 2
```

This works and shows the limit. A pin is per (case, step, key), so a lookup of order `o-1` in message 7 reads what message 1 saw. Each message still replays every earlier turn's memo lookups, and the snapshot carries every model result in the conversation. Pins remove the hazard and not the quadratic shape.

### Engine

- `own_reads` renamed `pins`, with a `source` column. `frozen` reads it unchanged. `rollback`, `due`, `depends` and the snapshot fetch are untouched, since they already consult `frozen` first.
- The invoke response marks pinned reads. The invoker inserts a `pins` row for each `pin=True` read when it records the run, and `frozen`'s earliest-wins rule makes a second insert harmless.
- `pin="on_act"` reads are inserted at admission of any effect the recorded run declares, which is where the own-writes freeze is written today.

### What it solves and what it does not

Solves the S2 policy hazard with one keyword. Generalizes own-writes so a step can protect any read, not only fields an action declares. Makes the S5 single step safe. Does nothing for S6, S7, action results or the deadline carry. S5 remains quadratic.

### Costs and risks

A pinned read does not react. That is the point, and the risk is that authors pin reflexively and lose the differentiator. The pin point "first recorded run that read it" is sometimes too early: a step that pins the policy before the model has answered has pinned a value it did not yet use. `on_act` fixes that for steps that act, and nothing fixes it for steps that only decide. Idea B fixes that by letting the author name the decision.

## Idea B. Decisions and state are facts the step writes

### Concept

A step may record a **fact** under a name: `fact:<wf>/<case>/<step>/<name>`. A fact is a value the step derived from its snapshot, written once (a decision) or in numbered versions (state). Once a fact exists, later runs read it and do not re-derive it. The reads that went into it, its **basis**, stop being premises of the step.

`ctx.decide(name, fn, *args)` runs `fn` only while the fact is absent. The block may read views, call models and tools and ask for approvals. It may not declare effects, children or finish, since a declaration the skipped block no longer makes would be withdrawn and compensated. When the block completes, its value is recorded as the fact with the run, and the reads made inside it are recorded as basis reads of the fact. On every later run the block is skipped and the fact is returned from the snapshot.

`ctx.state(name, initial)` returns the latest version of a fact, or `initial`. `ctx.checkpoint(name, value)` records the next version, and the SDK serves it as the current value for the rest of the invocation. A step that folds over an unbounded sequence reads the latest state, consumes one more event, checkpoints, and waits for the next. The case's state is a materialized fold over its own log, and the step is the fold function applied once per run.

A pin is a decision whose block is one read. `ctx.pin(view, key, into=T)` is sugar for `ctx.decide(f"pin:{view}/{key}", lambda: ctx.read(view, key, into=T))`. Idea A is the degenerate case of Idea B.

Timers move to the same table. The first run that reaches `ctx.sleep(name=...)` records `timer:<name>` as a fact, and every later run reads it. Deadlines stop being carried from the immediately previous run's intents, so a run that returns early can no longer lose one. That closes the flapping-flag clock reset.

Finishing becomes a fact named `finish`, accepted by the same protocol as every other decision (below), which is the unification the simplification plan calls B2.

**Acceptance.** Recording a run is a proposal. A fact derived from a snapshot at `read_at` may already be stale when it is written. Today that run is born rolled back and re-derives. For a fact the engine must choose: stand, or void. The rule follows the finish protocol. A fact whose basis includes a premise-class key is *unaccepted* until the runtime rechecks, in a strictly later transaction, that none of its basis reads differ from the world, and records an acceptance. Until then the basis reads count as premises, and any effect or approval of a run that read the unaccepted fact waits, as `depends` already makes a child wait on a parent's uncommitted write. If a basis read changes first, the fact is void, the run is rolled back, and the re-run derives it again. A fact whose basis is only fact-class keys cannot be invalidated and is accepted at recording. Checkpoints over pages and model answers pay no tick.

### API

S5 under B. One step, one case, no children, storage linear in the conversation.

```python
class Turn(BaseModel):
    reply: str

async def answer(ctx: Ctx, convo: Conversation, history: list[ChatMessage]) -> Turn:
    for _ in range(MAX_TURNS):
        step = await ctx.model(history, output=ModelTurn)
        if step.answer is not None:
            return Turn(reply=step.answer)
        if step.tool == "lookup_order" and step.tool_arg:
            row = ctx.read(orders, step.tool_arg, into=OrderSummary)       # a basis read, live until the turn is decided
            result = row.model_dump_json() if row and row.customer_id == convo.customer_id else "no such order"
        elif step.tool == "track_shipment" and step.tool_arg:
            result = await ctx.tool(track_shipment, step.tool_arg)
        else:
            result = "unknown tool"
        history.append(ChatMessage(role="tool", content=result))
    return Turn(reply="Sorry, I could not work that out. A person will follow up.")


@chat.step
async def converse(ctx: Ctx, convo: Conversation) -> int:
    history = [SYSTEM]
    for i, message in enumerate(ctx.events("message")):
        history.append(ChatMessage(role="user", content=message["text"]))
        turn = await ctx.decide(f"turn:{i}", answer, convo, list(history), output=Turn)
        ctx.act(send_mail, Email(ref=ctx.key, purpose=f"reply:{i}", customer_id=convo.customer_id,
                                 subject="Re: your question", body=turn.reply))
        history.append(ChatMessage(role="assistant", content=turn.reply))
    return len(history) // 2
```

While turn `i` is undecided the block runs on every re-run, its model calls are memo hits, and its order read is a live premise: an order changing mid-turn re-asks the model, which is what the current S5 does too. Once decided, the block is skipped. A later order change touches nothing. The mail for `reply:i` is derived from an accepted fact and never flips. Each new message costs one run that reads `n` small facts and makes one new decision. No child cases, no history copied into child inputs.

S6 under B. A fold with constant-size runs.

```python
class Scan(BaseModel):
    cursor: str | None = None
    pages: int = 0
    totals: dict[str, int] = {}
    done: bool = False

    def fold(self, page: InvoicePage) -> Scan:
        totals = dict(self.totals)
        for inv in page.invoices:
            totals[inv.currency] = totals.get(inv.currency, 0) + inv.total_cents
        return Scan(cursor=page.next_cursor, pages=self.pages + 1, totals=totals, done=page.next_cursor is None)


@wf.step
async def build(ctx: Ctx, req: StatementRequest) -> Statement:
    await ctx.sleep_until(month_end(req.month), name="month-closed")
    scan = ctx.state("scan", Scan())
    while not scan.done:
        page = await ctx.tool(list_page, req.customer_id, scan.cursor)
        scan = ctx.checkpoint("scan", scan.fold(page))
    lines = "\n".join(f"{c}: {cents / 100:.2f}" for c, cents in sorted(scan.totals.items()))
    ctx.act(send_mail, Email(ref=ctx.key, purpose="statement", customer_id=req.customer_id,
                             subject=f"Your statement for {req.month}", body=lines))
    ctx.finish()
    return Statement(pages=scan.pages, totals_cents=scan.totals)
```

Run `k` reads `fact:scan` at version `k-1`, hits the memo for the page its cursor names, checkpoints version `k`, asks for the next page and goes pending. Its recorded read set is one fact, two results and a timer, whatever `k` is. 200 pages is about 201 runs and about a thousand intent rows instead of 20,705, and the bytes shipped per invocation are one page and one small state, not every page so far. A crash after page 150 resumes from version 150 and fetches nothing twice. The basis of each checkpoint is fact-class only, so no acceptance tick is paid.

S2 under B. The plan is a decision, the chargeback is a premise.

```python
class Plan(BaseModel):
    kind: Literal["refund", "reply_only", "declined"]
    amount_cents: int = 0


async def propose(ctx: Ctx, t: Ticket) -> Plan:
    order = need(ctx.read(orders, t.order_id, into=OrderRow), f"order {t.order_id}")
    remedy = await ctx.model(remedy_prompt(t, order), output=Remedy)
    if remedy.kind != "refund" or not 0 < remedy.amount_cents <= order.total_cents:
        return Plan(kind="reply_only")
    limit = need(ctx.read(policy, into=Policy), "refund policy").auto_limit_cents
    if remedy.amount_cents > limit:
        decision = await ctx.approval("refund", show={...}, material=("order_id", "amount_cents"),
                                      queue="refunds", timeout=timedelta(hours=4))
        if decision.outcome != "approved":
            return Plan(kind="declined", amount_cents=remedy.amount_cents)
    return Plan(kind="refund", amount_cents=remedy.amount_cents)


@wf.step
async def decide(ctx: Ctx, t: Ticket) -> Outcome:
    if need(ctx.read(payment_state, t.order_id, into=Chargeback), "payment state").open_chargeback:
        return out("chargeback")                                # live for the whole 120-day window
    plan = await ctx.decide("plan", propose, t, output=Plan)    # fixed once the reviewer has answered
    if plan.kind != "refund":
        return out(plan.kind, plan.amount_cents)
    try:
        await ctx.confirmed(ctx.act(refund, Refund(order_id=t.order_id, amount_cents=plan.amount_cents)))
    except EffectFailedError:
        return out("refund_failed", plan.amount_cents)
    return out("refunded", plan.amount_cents)
```

A chargeback before the refund still returns early and withdraws the approval request, because the request is a declaration of the run and the new run does not reach the block. A chargeback after the refund still orphans it for the revisit handler. A lowered policy during the 120-day watch changes nothing, because the policy was a basis read of an accepted fact. While the reviewer has not answered, the block is incomplete, the fact does not exist, and the policy is still live, so a change to it during the 4-hour wait re-decides, which is the reactive behavior the framework sells. The author who wants the policy live until the refund commits leaves it outside the block and pins it `on_act`.

The own-writes hazard shrinks to a special case. A step that reads `refunded_cents` inside a decision and acts outside it never re-reads the field after the refund. `Writes` stays, for bystanders through the overlay and for steps that read the field outside a block, but the guide "the model must never see `refunded_cents`" is no longer needed.

### Engine

Table.

```sql
CREATE TABLE facts (
    workflow text, case_id text, step text, name text,
    version  int,            -- 1 for a decision, 1, 2, 3, ... for state
    val      jsonb,
    run_id   text,           -- the run that recorded it
    read_at  mz_timestamp,   -- valid time: the snapshot it was derived from
    at       mz_timestamp    -- transaction time
);
CREATE TABLE accepted (run_id text, name text, at mz_timestamp);   -- finishes generalized
CREATE TABLE voids (workflow text, case_id text, step text, name text, resolver text, at mz_timestamp);
```

Intents gain a `scope` (or reuse `ref`) naming the fact a basis read belongs to. `own_reads` and the `timers` carry in the protocol are deleted, both being facts now.

Views.

- `fact_void`: an unaccepted fact of a step whose premise-class basis reads (`row:`, `events:`, `output:`) differ from `current_base`'s non-fact arms, or that an operator voided. The comparison is direct, against the world, not through `rollback`, so the fact tier adds no recursion. Fact-class basis reads cannot change and are not compared.
- `fact_current`: the highest version per (workflow, case, step, name) among facts that are not void, joined to `cases` so facts die with their case.
- `current_base` gains an arm: `'fact:' || workflow || '/' || case_id || '/' || step || '/' || name, val`. Timers become `fact:` keys that the `after:` arm reads its `fire_at` from.
- `rollback` and `due` skip basis reads whose fact is accepted. An accepted decision's premises are no longer premises of the run.
- `depends` gains an arm: a valid run that read an unaccepted fact depends on that fact's acceptance. `admissible` and the approvals view already consult `depends`.
- `accepting` replaces `finishing`: runs not in `rollback` with an unaccepted fact whose basis has a premise-class read. The Finisher becomes the Acceptor and rechecks `accepting` in a strictly later transaction, then inserts `accepted`. `finish` is one more fact in this path.

Runtime and SDK.

- The invoke response gains `facts: [{name, version, val}]` and reads carry `scope`. The invoker inserts `facts` rows in the same transaction as the run.
- The SDK keeps a scope stack. Reads during a `decide` block are tagged with the fact's key. `act`, `child` and `finish` inside a block raise `UsageError`. A fact name that is not a function of the step's reads shows up as `ReadSetUnstable`, which the round loop already detects.
- `checkpoint` records version `latest + 1` and serves the value as the read of `fact:<name>` for the rest of the invocation, so the recorded read of the fact equals the value the run wrote and the run is not born rolled back by its own write.
- Maintenance deletes superseded state versions no live run reads, and facts of cases that no longer exist after the same retention as the call ledger. Facts are the audit trail of the case, and the retention should be an operator setting.
- `Client.void(wf, case, step, name)` inserts a `voids` row. The fact disappears, the step re-runs and re-derives. This is the operator path for a wrong decision, the way `resolve_conflict` is the path for a stuck key.

What Materialize makes cheap here: `fact_current` is a TopK per key, incrementally maintained. The `fact:` arm is one more union branch. `fact_void` is a join of basis intents with the world, the same shape as `rollback` and proportional to unaccepted basis reads, which are short-lived. The events key is already `jsonb_agg` over an insert-only table, and a case's state under this design is the same pattern with the step as the aggregate function.

### What it solves and what it does not

Solves S5 (one case, linear storage, no re-derivation of answered turns), S6 (constant-size runs, a checkpointable fold), the S2 policy hazard (the plan is a fact), the flapping-flag clock (deadlines are facts), and the own-writes hazard for decide-then-act. Unifies finish with acceptance. Does not record action results and does not help S7's ordering, both Idea C. Does not expire shared identities, and does not add child timeouts or first-of waits.

### Costs and what breaks

- A new concept for authors: the decision as a commit point inside a step. The five sentences become six: "a step's reads are premises until it decides on them, and a decision is a fact".
- One subscription tick of latency per decision whose basis includes a premise, for acceptance. Checkpoints over facts pay nothing.
- The reactivity guarantee gains a clause: a change to a key consumed by an accepted decision re-runs nothing. That is exactly what the author asked for and nothing else changes, since the default side of every read is unchanged.
- The code-rollout story splits in two, correctly. A waiting case (block incomplete) picks up new logic and new policy. A decided case does not. For S1's "1,000 cases waiting on approval" the new limit applies, because the approval is inside the incomplete block. A reworded prompt does not re-ask the model for turns already decided.
- `Writes` is no longer the only defense against own-writes and could, later, shrink to the overlay for bystanders.

### Risks

- Authors wrap whole steps in `decide` and rebuild Temporal with more ceremony. The SDK can lint a block that contains no read of a premise, since such a block gains nothing from being a decision, but it cannot lint intent.
- The void rule's window: between `read_at` and acceptance a basis change re-derives, and a non-deterministic model may answer differently. That is today's behavior and no worse.
- The scope stack must be airtight: a read through a captured `ctx` inside the block is in scope because the block is awaited inline, and `ctx.all` inside a block is in scope, but a `Pending` created inside and awaited outside is a hole. The SDK already fails a `Pending` that is never awaited, and should fail one awaited outside the scope that created it.
- Facts outlive runs, so a bug that records a wrong fact is not self-healing. `Client.void` is the recovery path and must exist from day one.

## Idea C. The case ledger: outcomes carry results, and the case can fold over its own commits

### Concept

Every outcome is a fact, including what the action returned. The outbox gains a `result` column, `outcome:<effect_id>` carries `{state, result}`, and `ctx.confirmed(handle)` returns a handle with `.result`. That alone fixes the discarded-return-value bug behind S3 and S7's dedupe-replay hack.

On top of it, a **ledger** per case: the ordered, append-only journal of effects this case declared that reached a final state, with action, args, result and admission time. `ctx.ledger()` reads `ledger:<wf>/<case>`. It is a fact-class key in the sense that entries are only ever appended. An action may declare how to undo itself, and `ctx.unwind()` compensates the ledger newest first, one at a time, through the gate. The default revisit handler for a cancelled case is `unwind` over the orphans in ledger order, which gives the revisit path the ordering it lacks today.

### API

S7 under C, with the result column and the ledger.

```python
def undo_booking(args: Booking, ref: str) -> Cancellation:
    return Cancellation(trip_id=args.trip_id, ref=ref)

@action("travel.cancel_flight", **BOOKING)
async def cancel_flight(args: Cancellation, idempotency_key: str) -> None:
    await travel.cancel_flight(args.ref, idempotency_key)

@action("travel.book_flight", undo=cancel_flight, undo_args=undo_booking, **BOOKING)
async def book_flight(args: Booking, idempotency_key: str) -> str:
    return await _book(travel.book_flight, args, idempotency_key)

# book_hotel, book_car, cancel_hotel, cancel_car likewise


@wf.step
async def book(ctx: Ctx, trip: Trip) -> Booked:
    try:
        for kind in ORDER:
            await ctx.confirmed(ctx.act(BOOK[kind], Booking(trip_id=trip.trip_id)))
    except EffectFailedError as e:
        await ctx.unwind()           # cancels this case's committed bookings, newest first, each confirmed before the next
        return Booked(trip_id=trip.trip_id, traveller_id=trip.traveller_id, refs={}, failed=e.action)
    refs = {e.action: e.result for e in ctx.ledger() if e.action in BOOK_NAMES}
    return Booked(trip_id=trip.trip_id, traveller_id=trip.traveller_id, refs=refs)


@wf.step(after=book)
async def settle_trip(ctx: Ctx, b: Booked) -> str:
    mail = itinerary_mail(b) if b.failed is None else not_booked_mail(b)
    ctx.act(send_mail, mail)
    ctx.finish()
    return mail.purpose
```

`unwind` is SDK sugar over the ledger: for each committed entry in reverse order whose action declares `undo`, declare the undo effect and await its confirmation. Each cancel is an ordinary effect with a business key, so two unwinds that agree produce one cancellation, and a cancel whose outcome is `unknown` fails the run for an operator exactly as today. The `booking_ref` tool and its dependence on the provider's 24-hour dedupe window are gone, and so is the hand-written reverse loop.

S3 under C, the one line that changes.

```python
reship_done = await ctx.confirmed(ctx.act(reship, Reship(order_id=ev.order_id)))
tracking_no = reship_done.result["tracking_no"]       # no replay through a tool
```

S2 under C gains a partial answer to the flip-back problem the review found. After a reversal, `decide` re-declares the same refund effect ID, which is already confirmed, and reports `refunded` while the money is gone. With the ledger the step can see that `reverse_refund` committed after the refund and declare a fresh issue:

```python
reversed_ = any(e.action == reverse_refund.name for e in ctx.ledger())
handle = ctx.act(refund, Refund(...), supersedes=last_refund(ctx.ledger()) if reversed_ else None)
```

### Engine

- `outbox.result jsonb`, written on `confirmed` and `executed` rows. `effect_status` and `effect_state` expose it. The `outcome:` arm of `current_base` emits `{state, result}`. `/act` already returns a result in the protocol, so nothing changes on the endpoint side.
- `ledger` view: effect intents of a case's runs joined to the outbox's final-state rows, one `jsonb_agg(... ORDER BY admitted_at)` per (workflow, case_id), as an arm of `current_base` under `ledger:`. A shared effect appears in every declarer's ledger. Entries appear once and never change, so the key is append-only by construction.
- Manifest: actions gain `undo` and `undo_args`. `ctx.unwind` is SDK-only. The default revisit handler is derived by the SDK for any workflow whose actions all declare `undo`.
- Maintenance: results are deleted with the outbox rows they belong to, under the existing rules.

### What it solves and what it does not

Solves the discarded-result bug (S3, S7). Makes S7 the textbook saga at textbook length. Gives revisit and cancellation an order. Makes the S2 flip-back detectable. Does nothing for S5, S6 or the policy hazard, and nothing for identity expiry.

### Costs and risks

The ledger is a per-case aggregate that grows with the case's effects and is re-emitted on every commit, which is the cost `events:` already pays. Results of large payloads bloat the outbox and the `outcome:` key, so results should be bounded or referenced. A `NotIdempotent` action whose attempt ends `unknown` has no result, and the step must handle `None`. `undo` declarations invite the assumption that compensation always exists, which the paper rightly denies for an email, so `unwind` must skip actions without `undo` and report them.

## Who decides

The key type sets the default side, and the defaults are right: rows, events and outputs are premises, answers, outcomes and timers are facts. The author moves a read across the line in either direction, and only the author does. `fresh_for` turns a fact into a premise by polling. `decide`, `checkpoint` and `pin` turn premises into a fact by naming the decision they fed. The engine never chooses a side. Its job is to make the crossing exact: a fact's value is the value every later read sees and the value validation compares against, the crossing happens at an acceptance recorded in a strictly later transaction, and the basis of every fact is queryable with its valid time. `Writes` remains the one engine-initiated crossing, and under Idea B it is a convenience for steps that act without deciding first.

The line itself: data with a writer that keeps writing stays validated forever. Data with a writer that writes once is fixed once recorded. A decision gives a premise a once-writer, the deciding run, and that is what moves it across.

## Recommendation

Adopt Idea B as the data model, with Idea C's result column shipped first and its ledger second, and Idea A folded in as `ctx.pin` sugar.

B has the most leverage because it is the only idea that changes the complexity class of a scenario. S5 goes from a case per message and quadratic storage to one case and linear storage. S6 goes from quadratic runs and snapshots to constant-size runs. It also removes the S2 policy hazard, closes the flapping clock by making deadlines facts, dissolves the own-writes hazard for the common decide-then-act shape, and unifies finish with a general acceptance protocol the engine already runs. It does all of that without touching the default side of any read, so S2, S3 and S4 keep every reactive and identity property they have today, and the operator gains a view of what each case decided, when, and on what evidence.

C is a bug fix plus a small view, and S7 depends on it. Ship the result column before anything else. A is free once B exists.

Order of work: outbox result column and `EffectHandle.result`, then `facts`, `accepted`, the `fact:` arm, the scope-tagged reads and `ctx.decide`, then `ctx.state` and `ctx.checkpoint`, then timers and finish as facts and the deletion of `own_reads` and the `timers` carry, then the ledger and `undo`. Each phase has a scenario that measures it: S3 for the first, S5 for the second, S6 for the third, the S2 flapping-flag case for the fourth, S7 for the last.
