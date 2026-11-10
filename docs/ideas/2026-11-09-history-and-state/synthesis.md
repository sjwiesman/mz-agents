# Synthesis: a framework that wins every row

Angle: start from what mz-agents already wins (reacting to other teams' data, content-identified effects, code changes without replay constraints) and steal what each competitor does best, then ask what single product the result is. The answer is not a list of features. It is one new engine mode, a journaled procedure, and two things built on it: entities and automatic compensation. Everything else is edges.

## 1. What the others have that we want

| Stolen from | The construct | What it is in mz-agents terms |
|---|---|---|
| Restate | Virtual objects: keyed, single-writer state, per-key queue | A case keyed by (entity, key) whose one step folds events into a checkpoint, and whose checkpoint is a relation other workflows can read |
| Restate | Durable promises raced against timers | An `ask` event whose handler's return value lands on a `result:` key. The `race:` machinery already exists |
| DBOS | Queryable workflow state, `list_workflows` by attributes | Already views. Missing: a CLI and an entity relation, so state is a table, not a jsonb blob in `runs` |
| DBOS | Deduplication IDs, workflow IDs, partitioned queues | Already identity. Missing: expiry (`dedupe_for`) and a per-key serialization rule for entities |
| DBOS | Postgres-only footprint | Not achievable. The honest answer is an embedded runtime and the Materialize emulator, Section 6 |
| Temporal | Updates with validators | An entity `ask` whose handler raises `Reject`: the caller gets the error, nothing is recorded |
| Temporal | Failure classification | Already `RetryableError`, `PermanentError`, `OutcomeUnknownError`. Missing: a procedure that fails permanently unwinds its compensations |
| Temporal | Continue-as-new | `ctx.checkpoint`: a fact the step asserts about itself that replaces the reads it was derived from |
| All three | Action results flow back into code | An `outbox.result` column and `await ctx.act(...)` returning it |

The three competitors share one model: a durable *program* whose journal replays. mz-agents has one model: a durable *reaction* whose premises stay live. Neither has both. The product below has both, and the boundary between them is syntactic, so a newcomer can see which code re-derives and which code replays.

## 2. The target product in one page

Three constructs, one engine.

**A step** is what exists today. Every read is a live premise until the case finishes. It re-derives when anything it read changes, its declarations are provisional, and committed effects it no longer wants are compensated. Use it for decisions that should track the world: triage, remedy selection, a wait on someone else's table.

**A procedure** is a step in journaled mode. Its reads are pinned at first observation, its calls are memoized as today, its awaited effects return their results, and it may checkpoint an accumulator. It re-runs from the top only to consume something it awaited, and the replay is against its own journal, so every re-run costs a few keys, not the whole history. A read it wants kept live is written `ctx.watch` instead of `ctx.read`. Effects declared in a procedure name their compensation on the action, and the engine unwinds them in reverse admission order when the procedure stops declaring them, fails permanently or is cancelled. Use it for imperative work that should stay as it was when it happened: refunds, bookings, pagination, a chat turn.

**An entity** is a procedure with a key and a memory. It is a case named by (entity, key) whose one procedure folds each event sent to it into a checkpoint, one event at a time, in order. The checkpoint is exposed as a relation, `entity.<name>`, so steps read it live like any CDC table, and procedures pin it like any row. Events are sent by clients or by steps and procedures. An `ask` is an event whose handler returns a value to the sender. Use it for a customer, an order, a conversation: anything several workflows share and that must have one writer.

Composition is by the rules that already exist. A procedure or step `after=` another reads its `output:`. A step or procedure starts an entity interaction with `ctx.send` or `await ctx.ask`. A step reads entity state live, a procedure pins it. A procedure's *input* is live (it comes from a step's output or a case row), its *observations* are pinned. If the input changes, the procedure starts a fresh journal and the effects of the old journal that the new one does not declare are compensated.

The sentence a newcomer learns: **a step re-derives, a procedure replays, an entity folds.** If you would write it as a spreadsheet formula it is a step. If you would write it as a script it is a procedure. If it has a key and a memory it is an entity.

## 3. Idea 1: procedures (journaled mode for a step)

This is the highest-leverage change. It fixes S2's policy hazard, S3's and S7's missing results, S6's quadratic replay, S7's hand-written saga, the own-writes hazard for procedures, and the flapping approval clock, with one mode flag and four engine additions.

### 3.1 Concept, precisely

A procedure run is a transaction like a step run, with a different policy for when a recorded observation is replaced (the table in paper Section 3.4):

| The procedure waits for | Key | Replaced when |
|---|---|---|
| a row, via `ctx.read` | `pin:<wf>/<case>/<journal>/<key>` | never within the journal. Written once by the runtime from the row's value at the first `read_at` that saw it |
| a row, via `ctx.watch` | `row:...` | whenever the row changes, as a step's read does |
| an accumulator, via `ctx.checkpoint` | `checkpoint:<wf>/<case>/<journal>/<name>` | each time the procedure records a new one |
| its own effect | `outcome:<effect_id>` | once, now carrying the action's result |
| everything else | unchanged | unchanged |

A journal is identified by (workflow, case, step, fingerprint of the input). Pins, checkpoints and the call ledger are scoped to it. A new input is a new journal.

A pinned read is a call whose backend is Materialize. The SDK emits it exactly as it emits a tool call, with a fingerprint over (relation, key, columns), and the runtime answers it inline during the invoke loop from the read transaction it already holds, then records the answer. No new protocol shape. `fresh_for` on a pin turns it into the polled read a tool has today. This also gives steps `ctx.pin(view, key)` for free: the read-once the brief asks for, inside today's model, is the same call.

A checkpoint is a declaration that is accepted when the run is recorded, not provisional. The runtime passes the latest recorded checkpoint of each name in the request. `ctx.checkpoint(name, value)` returns the recorded value the first time the name is used in a run and otherwise records `value` and returns it. The step's code, started from the top, advances past the work the checkpoint already covers, so the reads that produced it are simply not made again. Nothing has to be withdrawn. They leave the read set because the code no longer reaches them.

An effect declared in a procedure defaults to `settle=0`. The settle window exists to keep a provisional decision over flapping live data from reaching a target. A procedure's declaration rests on pinned facts and cannot flap unless the author watches something, and then the author sets `settle` on the action.

Compensation is declared on the action: `compensate=(cancel_flight, lambda args, result: Cancellation(trip_id=args.trip_id, ref=result))`. The engine maintains, per journal, the admitted effects with a compensation, ordered by admission. When a live run of the journal no longer declares one, when the procedure's latest run is `failed` with `PermanentError`, or when the case is cancelled, the engine declares the compensations newest first through the ordinary gate, each one waiting for the previous one to confirm. `revisit` stays for compensations that need judgment. Orphans without a compensation go to an `uncompensated` view for an operator, as today.

### 3.2 API

```python
@wf.procedure                       # journaled mode
async def handle(ctx: Ctx, t: Ticket) -> Outcome: ...

ctx.read(view, key, into=T)         # pinned at first observation
ctx.watch(view, key, into=T)        # live, as in a step
ctx.checkpoint(name, value) -> T    # continue-as-new inside one step
await ctx.act(action, args) -> R    # declares, waits for confirmation, returns the action's result
ctx.act(action, args, detach=True)  # declares without waiting (a mail at the end)
await ctx.unwind()                  # compensate everything this journal admitted, newest first
```

`@action(..., compensate=(other_action, lambda args, result: other_args))` and `@action(..., dedupe_for=timedelta)` are the two new action fields. `ctx.pin(view, key)` is added to steps.

### 3.3 S2 under procedures

```python
wf = Workflow("s2_chargeback")
orders = wf.view("support.orders", key="order_id", columns=("customer_id", "total_cents"))
payment_state = wf.view("payments.payment_state", key="order_id", columns=("open_chargeback",))
policy = wf.view("support.refund_policy", key=None, columns=("auto_limit_cents",))

@action("payments.refund", key=("order_id",), idempotency=Idempotent(ttl=timedelta(hours=24)),
        compensate=(reverse_refund, lambda r, _result: Reversal(order_id=r.order_id, amount_cents=r.amount_cents)))
async def refund(args: Refund, idempotency_key: str) -> None:
    await payments.refund(args.order_id, args.amount_cents, idempotency_key)

@wf.procedure
async def handle(ctx: Ctx, t: Ticket) -> Outcome:
    # The one premise that must stay live for the whole chargeback window.
    if ctx.watch(payment_state, t.order_id, into=Chargeback).open_chargeback:
        ctx.act(send_mail, outcome_mail(t, "chargeback"), detach=True)
        await ctx.sleep(CHARGEBACK_WINDOW, name="window")
        ctx.finish()
        return out(t, "chargeback")
    order = ctx.read(orders, t.order_id, into=OrderRow)                 # pinned
    remedy = await ctx.model(remedy_prompt(t, order), output=Remedy)
    if remedy.kind != "refund" or not 0 < remedy.amount_cents <= order.total_cents:
        await ctx.act(send_mail, outcome_mail(t, "reply_only"))
        ctx.finish()
        return out(t, "reply_only")
    limit = ctx.read(policy, into=Policy).auto_limit_cents               # pinned: a later change does nothing
    if remedy.amount_cents > limit:
        decision = await ctx.approval("refund", show={...}, material=("order_id", "amount_cents"),
                                      queue="refunds", timeout=timedelta(hours=4))
        if decision.outcome != "approved":
            await ctx.act(send_mail, outcome_mail(t, "declined"))
            ctx.finish()
            return out(t, "declined", remedy.amount_cents)
    try:
        await ctx.act(refund, Refund(order_id=t.order_id, amount_cents=remedy.amount_cents))
    except EffectFailedError:
        await ctx.act(send_mail, outcome_mail(t, "refund_failed"))
        ctx.finish()
        return out(t, "refund_failed", remedy.amount_cents)
    ctx.act(send_mail, outcome_mail(t, "refunded"), detach=True)
    await ctx.sleep(CHARGEBACK_WINDOW, name="window")
    ctx.finish()
    return out(t, "refunded", remedy.amount_cents)
```

Trace of the three spec cases. Chargeback before the refund is admitted: the watched flag flips, the run is rolled back, the re-run returns at the top, the approval leaves the queue and the refund is withdrawn, as today. Chargeback after the refund: the re-run no longer declares the refund, the engine declares `reverse_refund` from the action's `compensate`, and the "refunded" mail becomes an orphan the operator can see. No revisit handler. Flag clears before the refund: the re-run replays the pinned order, the memoized remedy and the approval already answered, and declares the same refund. Policy lowered during the 120-day window: nothing, because `policy` is pinned. The approval deadline is fixed by the first run that reached it, Section 3.5.

Still open: a chargeback that clears after the reversal re-declares the same effect ID. A compensated effect holds its claim in state `compensated`, and a re-declaration is a conflict held for an operator rather than a silent no-op or a silent second refund.

### 3.4 S6 and S7 under procedures

```python
class Acc(BaseModel):
    cursor: str | None = None
    pages: int = 0
    totals: dict[str, int] = {}

@wf.procedure
async def build(ctx: Ctx, req: StatementRequest) -> Statement:
    await ctx.sleep_until(month_end(req.month), name="month-closed")
    acc = ctx.checkpoint("acc", Acc())                     # the latest recorded Acc, or the initial one
    while True:
        page = await ctx.tool(list_page, req.customer_id, acc.cursor)
        for inv in page.invoices:
            acc.totals[inv.currency] = acc.totals.get(inv.currency, 0) + inv.total_cents
        acc = ctx.checkpoint("acc", Acc(cursor=page.next_cursor, pages=acc.pages + 1, totals=acc.totals))
        if page.next_cursor is None:
            break
    await ctx.act(send_mail, Email(ref=ctx.key, purpose="statement", customer_id=req.customer_id,
                                   subject=f"Your statement for {req.month}", body=render(acc.totals)))
    ctx.finish()
    return Statement(pages=acc.pages, totals_cents=acc.totals)
```

Run k reads the checkpoint, one page result (absent, so pending), and the timer. When the page lands, run k+1 reads the checkpoint, hits the ledger for the page, records a new checkpoint, and asks for the next page. Every run reads three keys. 200 pages is 201 runs of constant size, about 600 intent rows instead of 20,705, and the snapshot shipped is one page plus one accumulator. A crash at page 150 refetches nothing, because page 150's result is in the ledger and the checkpoint is at 149.

```python
BOOKING = dict(key=("trip_id",), idempotency=Idempotent(ttl=timedelta(hours=24)),
               retry=Retry(max_attempts=5, backoff=timedelta(seconds=2)))

@action("travel.book_flight", **BOOKING,
        compensate=(cancel_flight, lambda b, ref: Cancellation(trip_id=b.trip_id, ref=ref)))
async def book_flight(args: Booking, idempotency_key: str) -> str:
    return await _book(travel.book_flight, args, idempotency_key)
# book_hotel, book_car likewise. cancel_* are plain actions.

@wf.procedure
async def book_trip(ctx: Ctx, trip: Trip) -> str:
    refs: list[str] = []
    try:
        for book in (book_flight, book_hotel, book_car):
            refs.append(await ctx.act(book, Booking(trip_id=trip.trip_id)))      # the reference comes back
    except EffectFailedError as e:
        await ctx.unwind()                                                      # cancels newest first, waits for each
        await ctx.act(send_mail, Email(ref=trip.trip_id, purpose="not-booked", customer_id=trip.traveller_id,
                                       subject="We could not book your trip", body=str(e)))
        ctx.finish()
        return "not-booked"
    await ctx.act(send_mail, Email(ref=trip.trip_id, purpose="itinerary", customer_id=trip.traveller_id,
                                   subject="Your trip is booked", body=", ".join(refs)))
    ctx.finish()
    return "itinerary"
```

Three action declarations carry the saga. `ctx.unwind` is explicit here so the mail can follow it. If the author raised instead, the engine would unwind on the `PermanentError` and the case would wait for an operator with the compensations done. Cancelling the case unwinds the same way, which is Restate's "operator cancel runs the compensations" for free. A booking whose outcome is `unknown` has no reference to cancel. The engine leaves it in the outbox as `unknown` and the operator sees it next to the trip, as today.

### 3.5 Engine changes

Tables.
- `outbox.result jsonb`: the `/act` response body on `ok`. `outcome:` carries it.
- `checkpoints(workflow, case_id, step, journal, name, seq, value, at)`: insert-only, latest per (journal, name) is the checkpoint. Maintenance deletes superseded rows.
- Pinned reads reuse `calls` and `results` with kind `read`. No new table.
- `outbox` gains state `compensated`, written when the compensation confirms, and `retired`, derived from `dedupe_for`.

Views.
- `current`: arms for `checkpoint:` and `pin:` (the latter is just the `result:` arm). `outcome:` includes `result`.
- `rollback`: unchanged. A pin is a key that never changes, so a procedure run is rolled back only by awaited keys, watched rows and its input.
- `journal`: (workflow, case, step) to input fingerprint, from the latest run. A changed fingerprint makes the previous journal's pins and checkpoints invisible.
- `compensations`: admitted effects with a `compensate` whose journal's live run no longer declares them, or whose procedure's latest run is `failed` with a permanent error, or whose case is cancelled, ordered by `admitted_at` descending per journal. The runtime declares each as an effect of the compensating action, in that order, each depending on the previous one's confirmation through the existing `depends` machinery. The `orphans` view excludes effects with a compensation in flight or done. `uncompensated` lists the rest for an operator.
- `claims` and `candidates`: ignore outbox rows older than the action's `dedupe_for`. The runtime assigns `issue` as the count of retired versions of the (action, key, args), so a legitimate repeat next year is a fresh effect with a fresh idempotency key, and a repeat inside the window collapses as it does in every framework.
- Deadlines: `timers` carried from every earlier run of the journal, not only the previous run. A run that returned early never read the race key, and today that forgets the deadline. This is a one-join fix in the invoker's warm query.

Runtime.
- Procedure mode in the invoker: warm from the journal's pins and checkpoints, answer `read` calls inline in the round loop at `read_at` and record them with the run, write checkpoints with the run, and pass `result` into `outcome:` reads.
- Eager calls: in a procedure, a tool call that is absent is run by the Caller inside the same invoke loop, within `max_hold`, and the round continues with the answer. The ledger write still happens. A page then costs the tool's latency plus one HTTP round instead of a pending run, a subscription tick and a re-dispatch. This is what makes S6 competitive on wall-clock, not only on complexity.
- Compensation driver: a loop over `compensations` that declares the compensating effects. They pass through the gate like any effect.

SDK.
- `@wf.procedure`, `ctx.watch`, `ctx.checkpoint`, `ctx.pin` in steps, `ctx.act` returning `Pending[R]` in procedures with `detach=`, `ctx.unwind`, `compensate=` and `dedupe_for=` on actions.
- `UsageError` for `ctx.checkpoint` in a step and for `ctx.read` of a field an earlier `ctx.act` in the same step `Writes`.

### 3.6 Solves, does not solve, costs

Solves: S2's policy hazard (pinned policy), S3's and S7's action results, S6's quadratic replay and snapshot growth, S7's hand-written saga and unordered revisit, the flapping approval clock, repeat refunds after `dedupe_for`, and the own-writes hazard inside procedures (a pinned read is the pre-state by construction, so no `Writes` freeze is needed there). The step mode keeps the paper's own-writes invariant for live reads.

Does not solve: S5's per-message cost and S4's shared-state expiry (Idea 2). Latency of a single effect (reserve, recheck, `/act`) stays at a runtime round trip. The compensated-then-redeclared effect becomes an operator hold, not an automatic answer.

Costs. The reactive strengths are untouched in steps. In procedures they are opt-in per read with `ctx.watch`, which is the honest shape of S2: one premise should stay live and five should not. The guarantees table in paper Section 6.2 holds unchanged for steps. For procedures, "reactivity" becomes "a change to a watched key, the input, or an awaited key re-runs the procedure", and "recovery repeats nothing" gains "and replays nothing older than the last checkpoint". The engine gains one driver loop and two tables. The author gains one decision per step, step or procedure, and one per read inside a procedure, read or watch.

Risks. Pins keyed by content mean a procedure that reads the same row twice sees the same value. That is the own-writes invariant and it is right for "do X unless X is done", but someone expecting a refetch will be surprised. `ctx.read(..., fresh_for=)` is the escape. A journal keyed by input fingerprint restarts on any input change, so a step feeding a procedure should emit a small, stable output, and `@wf.procedure(input_key=("order_id", "amount_cents"))` names the fields that identify the journal when the output carries more. Automatic compensation can over-trigger if a watched read flaps around an admitted effect. The compensating action's own `settle` is the brake, and a compensation is itself an effect that a re-run which re-declares the original effect withdraws while it settles. Eager calls hold the read transaction for the tool's latency, bounded by `max_hold`, and a slow tool falls back to the pending path.

## 4. Idea 2: entities (a keyed procedure whose checkpoint is a relation)

### 4.1 Concept

An entity is sugar over a procedure plus one engine arm. `Entity("conversation", key="conversation_id", state=History)` declares a workflow whose cases come from `ctx.send`, `ctx.ask` and `Client.send`, keyed by the entity key. Its one procedure is generated:

```
state = ctx.checkpoint("state", init)
for event in ctx.events("*")[state.folded:]:
    state = await handler_for(event)(ctx, state, event)
    state = ctx.checkpoint("state", state, folded=state.folded + 1)
```

Serialization per key falls out of one case per key and one live run per (case, step). The checkpoint is exposed in `world` as `row:entity.conversation/<key>/<field>`, so a step reads it live and a procedure pins it. The engine owns the table, so there is no CDC. This is the "write two tables" idea the user floated, made precise: an entity's state is the second table, and it is written by the same transaction that records the fold.

An `ask` is an event with an id. The handler's return value for it is written to `result:ask:<entity>/<key>/<id>`. The sender awaits that key, with the usual `timeout=` through `race:`. A handler that raises `Reject(reason)` records no fold and the sender's await raises. That is Temporal's update validator. A reviewer's approval is the special case the engine already has.

State has a lifetime. `Entity(..., expire=timedelta(days=30))` resets the fold to `init` when no event has arrived for that long, as a temporal filter. A handler can `return init` to clear. Both give S4 the "while tickets are open" scope with a handful of lines, as Restate's `release` does.

### 4.2 S5 under entities

```python
conv = Entity("conversation", key="conversation_id", state=History)
orders = conv.view("support.orders", key="order_id", columns=("customer_id", "total_cents", "tracking_no"))

class History(BaseModel):
    customer_id: str
    messages: list[ChatMessage] = []

@conv.on("message")
async def reply(ctx: Ctx, state: History, msg: UserMessage) -> History:
    history = [SYSTEM, *state.messages, ChatMessage("user", msg.text)]
    answer = "Sorry, I could not work that out. A person will follow up."
    for _ in range(MAX_TURNS):
        step = await ctx.model(history, output=ModelTurn)
        if step.answer is not None:
            answer = step.answer
            break
        if step.tool == "lookup_order":
            row = ctx.read(orders, step.tool_arg, into=OrderSummary)          # pinned for this turn
            result = row.model_dump_json() if row and row.customer_id == state.customer_id else "no such order"
        else:
            result = await ctx.tool(track_shipment, step.tool_arg)
        history.append(ChatMessage("tool", result))
    await ctx.act(send_mail, Email(ref=ctx.key, purpose=f"reply:{msg.id}", customer_id=state.customer_id,
                                   subject="Re: your question", body=answer))
    return History(customer_id=state.customer_id, messages=[*history[1:], ChatMessage("assistant", answer)])
```

Client side: `client.send(conv, conversation_id, "message", UserMessage(id=..., text=...))`. The event id deduplicates redelivery. One case per conversation, one fold per message, history stored once as the latest checkpoint and shipped once per turn. A model or tool call completed before a crash is a ledger hit. An order that changes between messages changes nothing already answered, because the read was pinned in that fold. An order that changes mid-turn, before the fold records, re-runs the turn, which is the one place reactivity still helps. This is Restate's S5 line for line, with the reply at most once.

### 4.3 S4 under entities

```python
review = Entity("fraud_review", key="customer_id", state=Review, expire=timedelta(days=7))

@review.ask("verdict")
async def verdict(ctx: Ctx, state: Review, ask: ReviewAsk) -> tuple[Review, str]:
    if state.verdict is None:
        state.verdict = await ctx.model(fraud_prompt(ctx.key), output=str)
    return state.with_ticket(ask.ticket_id), state.verdict

@review.on("release")
async def release(ctx: Ctx, state: Review, r: Release) -> Review:
    state = state.without_ticket(r.ticket_id)
    return state if state.tickets else Review()          # last open ticket gone: forget the verdict

@wf.procedure
async def handle(ctx: Ctx, t: Ticket) -> Outcome:
    ...
    if remedy.amount_cents > 200_00:
        v = await ctx.ask(review, t.customer_id, ReviewAsk(ticket_id=t.ticket_id), timeout=timedelta(hours=1))
        if v != "low": ...
    await ctx.act(refund, Refund(order_id=t.order_id, amount_cents=remedy.amount_cents))   # dedupe_for=30d on the action
    ctx.send(review, t.customer_id, "release", Release(ticket_id=t.ticket_id))
```

The first ticket's ask runs the model, the rest read the stored verdict in order, the verdict dies with the last open ticket or after seven idle days, and the ask has a timeout. The refund still deduplicates by content across tickets, and `dedupe_for` lets the same amount be refunded again after the window.

### 4.4 Engine changes

- `Entity` compiles to a `Workflow` with a generated procedure, so the engine sees a case per key and the journaled mode of Idea 1.
- `world` gains an arm per declared entity field over `checkpoints` where `name = 'state'`, with the entity key parsed from the case id. Reads of it are ordinary `row:` keys.
- `events` gains `id` for deduplication and `kind` for `ask`. `current` gains `result:ask:` from the fold that consumed an ask event, with the handler's return value stored beside the checkpoint.
- `ctx.send` from a step is a declaration like a child: provisional until the sending run is done and not rolled back, then delivered. A delivered event is committed, so a step that later stops declaring it has an orphan with no compensation, listed for the operator. From a procedure it is delivered when the run records.
- `expire`: a temporal filter over the latest checkpoint's `at`. When it fires, the fold's effective state is `init`.
- Maintenance: keep the latest checkpoint per entity case, delete consumed events older than the retention window.

### 4.5 Solves, does not solve, costs

Solves: S5 at Restate's cost and shape. S4's scope and timeout. Operator-queryable application state as a real relation, which closes the DBOS gap and goes further, because the state table is incrementally maintained and any step can react to it. A reviewer inbox, a customer's open tickets and a conversation transcript are each one `SELECT`.

Does not solve: the footprint, Section 6. An entity handler that watches a live row keeps the turn reactive, which is sometimes wanted and sometimes a trap. The default is pinned.

Costs. A new noun. Per-key serialization means a hot key is a queue, as in Restate, and the engine's one-live-run-per-step rule is the lock. Events are now an engine-owned table with retention. The reactive model is not weakened: entities are cases, their checkpoints are keys, and steps that read them re-derive as always.

Risks. State shipped per fold is the whole state, so an entity with a large state needs the author to keep it small or split it, as Restate and DBOS users do. Ordering across keys is not guaranteed, only within a key. An `ask` from a step that is rolled back after its ask was folded has a committed handler run with no compensation, which is the same fact as any committed effect of a rolled-back step and is listed, not hidden.

## 5. Idea 3: the edges that close the remaining rows

These are smaller, and each closes a finding from the review.

- `ctx.child(..., timeout=)` and `ctx.first(*pendings, timeout=)`: a `race:` key over several refs. The `race:` arm already exists for one ref. S4's hung review and any "first of answer, child, timer" wait.
- `dedupe_for` on actions (Section 3.5). Without it, content identity is forever, which the review and the DBOS author both flagged.
- Deadlines carried across all runs of a journal (Section 3.5).
- Dict key order in outputs: store step outputs as the canonical JSON text, not `jsonb`, or document it. Minor.
- Rollout as a scenario: the brief's reviewer noted that code change mid-flight is the most promising property and the least exercised. Add the S1 rule change to the comparison as S8. mz-agents should win it outright, and the procedure mode keeps the win: a procedure's pins and ledger are content-keyed, so a new version replays against them with no position matching.

## 6. Product edges the scenarios exposed

### 6.1 Footprint

| | What you run | What you add to watch a table you do not own |
|---|---|---|
| DBOS | your process, Postgres you already have | a poller workflow, or Debezium and Kafka |
| Restate | one server binary, your process | a watcher object, or Debezium, Kafka and a Kafka subscription |
| Temporal | server cluster or Cloud, visibility store, worker | a polling activity, or Debezium, Kafka and a signal bridge |
| mz-agents today | Materialize, runtime process, endpoint process, a `CREATE SOURCE` per table | nothing more |
| mz-agents target | Materialize (emulator container or Cloud), `python app.py` | nothing more |

Two changes. First, an **embedded runtime**: `mz_agents.serve(endpoint)` runs the runtime loops and the endpoint in one process and invokes steps in-process, the way `DBOS.launch()` works. The HTTP protocol stays for multi-version rollout and for scaling endpoints separately. The single-runtime constraint is unchanged and is now a single process, which is also the DBOS and Restate shape. Second, **no CDC for cases and entities**: anything the application owns lives in the engine's tables. CDC is only for tables other teams own, and there Materialize's native Postgres source needs `wal_level=logical` and a publication, not Debezium or Kafka.

A Postgres-only mode is not on the table. The engine is incremental view maintenance plus temporal filters. On Postgres both would become a poller recomputing the views, which is the thing the model exists to avoid, and keeping two engines correct would cost more than the row is worth. mz-agents loses the footprint row to DBOS and Restate. It ties or beats self-hosted Temporal.

### 6.2 Operator experience

Everything the engine decides is already a view. What is missing is a surface. `mz-agents ps` lists cases with step, status, age and what each is waiting on. `mz-agents why <case>` shows the latest run's read set with recorded and current values, the first reason it re-ran, and every `held` reason for its effects. `mz-agents effects` is the outbox with `held`, `conflicts`, `unknown` and `uncompensated` sections and the `resolve`, `pause`, `retire` verbs. `mz-agents entity <name> <key>` prints state and unfolded events. Each is a query, so a Grafana panel or a BI tool gets the same thing. DBOS's `list_workflows` by attribute becomes a `WHERE` on jsonb output or on an entity column, and it is consistent as of a timestamp, which DBOS's is not.

### 6.3 How a newcomer learns which constructs re-run

The lesson becomes syntactic, and the SDK enforces what it can.

| You wrote | It re-runs when | You wanted |
|---|---|---|
| `@wf.step` with `ctx.read` | anything it read changes, until the case finishes | a decision that tracks the world |
| `@wf.step` with `ctx.pin` | that key never | a fact fixed at first sight |
| `@wf.procedure` with `ctx.read` | never for that key. Only awaited keys, watched rows and the input re-run it | a script |
| `@wf.procedure` with `ctx.watch` | that row changes | a script with one live guard |
| `@entity.on` | once per event, in order | a memory with one writer |

The runtime fills `ctx.reason` and `why` shows it, so every re-run is explained by name. `UsageError` catches a checkpoint in a step and a read-after-write of a declared field in a step. The paper's "be a function of what you read" stays the one rule, and procedures make its consequence local to the reads an author marked live.

## 7. Rescored

Difficulty 1 to 5 as in `COMPARISON.md`. The "today" column is the agent's own score from the comparison, with the blind review's score in parentheses where it differed.

| Scenario | Temporal | Restate | DBOS | mz-agents today | mz-agents target | What moves it |
|---|---|---|---|---|---|---|
| S1 refund with approval | 2 | 2 | 1 | 2 | **1** | procedure: pinned reads remove the own-writes reasoning, `settle=0` by default, result returned. Action declarations remain, so parity with DBOS, not better |
| S2 react to a chargeback | 4 | 4 (5) | 4 | 2 | **1** | procedure with one `watch`, pinned policy, `compensate=` on the refund, no revisit handler, deadline carried |
| S3 wait for a data condition | 3 (2) | 3 | 3 | 2 | **1** | action result gives the tracking number. The wait was already one line |
| S4 shared review, deduplicated refund | 4 | 2 | 2 (3) | 2 | **1** | entity `ask` with `expire` and `release`, `timeout=`, `dedupe_for` |
| S5 agent loop with tools | 2 (3) | 1 | 2 | 3 | **1** | entity per conversation, pinned tool reads, linear storage |
| S6 200-page accumulation | 2 | 1 | 1 | 3 | **1 to 2** | checkpoint makes it linear. 1 with eager calls, 2 without, because a page still costs an engine round trip |
| S7 saga across three bookings | 2 (1) | 2 (1) | 1 | 3 | **1** | result returned, `compensate=` on actions, `ctx.unwind`, cancel unwinds |
| S8 rule change under 1,000 waiting cases (proposed) | 4 | 4 | 3 | 1 | **1** | already won. Pins and ledger are content-keyed, so procedures keep it |

Cross-cutting rows, scored honestly, where mz-agents does not win:

| Row | Winner | mz-agents target | Why it still loses |
|---|---|---|---|
| Footprint | DBOS | one stateful system more than DBOS | Materialize is required. The emulator and embedded runtime shrink it to one container and one process, not to zero |
| Request-path latency | Restate, DBOS | seconds per effect | reserve, recheck and `/act` are a runtime round trip each, and a timer fires at timestamp granularity. The design is for minutes to days |
| Horizontal scale of the engine process | Temporal | one runtime | admission is single-writer per engine schema by design. Endpoints scale, the admitter does not |
| Maturity, languages, ecosystem | Temporal | Python, protocol version 0 | years of operations tooling and SDKs are not a design question |
| Memory per live premise | DBOS | proportional to live reads | a 120-day case keeps its watched keys indexed in Materialize for 120 days. Procedures shrink this to the watched keys only, but DBOS's `recv` costs one row |
| Concept count | DBOS | three constructs plus actions | step, procedure, entity, action, pin versus watch, and the gate. DBOS is step and workflow |
| "Email exactly once" | nobody | at most once, doubt to an operator | a different contract from the others' at least once, and neither is the spec's |

## 8. Recommendation

Build procedures first, as a mode of the existing step, in this order: `outbox.result` and `await ctx.act` returning it, pinned reads as inline-answered calls plus `ctx.pin` in steps, `ctx.checkpoint`, `compensate=` with the `compensations` view, deadlines carried across the journal, `dedupe_for`. Each slice ships alone and each closes a named finding. Then entities as sugar over a keyed procedure plus the `world` arm. Then the embedded runtime, eager calls and the CLI.

Why this and not the alternatives. Making every step journaled (own-writes option B, "become Temporal") throws away the one row nobody else can win. Keeping only steps and adding read-once as a tool (today's workaround) leaves S5, S6 and S7 quadratic or hand-written. Entities alone would fix S4 and S5 but not S2, S3, S6 or S7, and an entity handler needs journaled semantics anyway, so procedures are the dependency. Procedures are the smallest change that makes the model two-sided: a step says what should be true, a procedure says what should be done, and the boundary is one decorator. Every competitor's strength in the table is a special case of a journaled procedure with a key, and every mz-agents strength survives untouched in steps and in `ctx.watch`.

What this does not buy. The footprint and latency rows stay lost, and they should be conceded in the README rather than engineered around. The product is for processes that run for minutes to days against data other people change, and for agent work that must be fixed once done. With procedures and entities it is the best framework in the table at both, and it is honest about the two rows where a library over Postgres is the right answer.
