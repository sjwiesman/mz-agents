# The programming model: how an author says what should stay fixed

## The one question

Every input a step has is a recorded observation, and the engine's only policy question is when a newer observation may replace a recorded one. Today that policy is fixed per source kind (paper 3.4, own-writes plan):

| Observation | Replaced when | Author's knob |
|---|---|---|
| view row, events, upstream output | the source changes | none |
| tool answer | never, or on `fresh_for` expiry | `fresh_for` |
| model answer, timer, outcome, child result | never | none |
| any key an own admitted effect writes | never, for the declaring step | `Writes` |

Note the shape. Views are live and cannot be pinned. Tools are pinned and can be made live. The own-writes freeze is a pin with an automatic trigger. So the framework already has both policies, and the gap is that the author cannot choose between them for a view read, cannot choose for a region of code, and cannot keep anything across an `await` except by re-reading it.

Every idea below is a way to add a writer to the `frozen` relation (the own-writes plan's effective value: frozen if a row exists, else the ancestor's tentative write, else `current`). Idea 1 lets the author write it per read. Idea 2 lets a sealed region write it, and adds the two things a region needs that a read does not: permanent ownership of its declarations and a carried value. Idea 3 is a step-level default over 1 and 2. Idea 4 is the primitives S7 needs whatever else is chosen.

Each is judged on two axes. Can an author predict, from the code alone, what re-runs when something changes? Can the SDK or engine reject a misuse, rather than document it?

## Today's code, for reference

S2 `decide` (`comparisons/mz_agents/s2_chargeback.py:86-113`). Every read is live for 120 days: a lowered `auto_limit_cents` re-asks approval for a paid refund, and a decline reverses it.

```python
@wf.step
async def decide(ctx: Ctx, t: Ticket) -> Outcome:
    if need(ctx.read(payment_state, t.order_id, into=Chargeback), ...).open_chargeback:
        return out("chargeback")
    order = need(ctx.read(orders, t.order_id, into=OrderRow), ...)
    remedy = await ctx.model(remedy_prompt(t, order), output=Remedy)
    if remedy.kind != "refund" or not 0 < remedy.amount_cents <= order.total_cents:
        return out("reply_only")
    limit = need(ctx.read(policy, into=Policy), "refund policy").auto_limit_cents   # live for 120 days
    if remedy.amount_cents > limit:
        decision = await ctx.approval("refund", show=..., material=("order_id", "amount_cents"), ...)
        if decision.outcome != "approved":
            return out("declined", remedy.amount_cents)
    try:
        await ctx.confirmed(ctx.act(refund, Refund(order_id=t.order_id, amount_cents=remedy.amount_cents)))
    except EffectFailedError:
        return out("refund_failed", remedy.amount_cents)
    return out("refunded", remedy.amount_cents)
```

S5 (`s5_agent_loop.py:69-105`): two workflows. `converse` re-runs over all events and starts a child `s5_turn` per message with the whole history as input. The child exists so that its read of `support.orders` stops counting when it finishes.

```python
@chat.step
async def converse(ctx: Ctx, convo: Conversation) -> int:
    history: list[ChatMessage] = []
    for i, message in enumerate(ctx.events("message")):
        history.append(ChatMessage(role="user", content=message["text"]))
        result = await ctx.child(turn, f"{ctx.key}#{i}", TurnInput(..., history=list(history)), output=TurnResult)
        history.append(ChatMessage(role="assistant", content=result.reply))
    return len(history) // 2

@turn.step
async def answer(ctx: Ctx, t: TurnInput) -> TurnResult:
    history = [SYSTEM, *t.history]
    for _ in range(MAX_TURNS):
        step = await ctx.model(history, output=ModelTurn)
        ...  # lookup_order is ctx.read(orders, ...), track_shipment is ctx.tool(...)
    ctx.act(send_mail, Email(ref=t.conversation, purpose=f"reply:{t.index}", ...))
    ctx.finish()
    return TurnResult(reply=reply)
```

S6 (`s6_statement.py:49-69`): one loop, one tool call per page. Run k replays k-1 pages from the ledger. 200 pages took 202 runs and 20,705 intent rows.

```python
@wf.step
async def build(ctx: Ctx, req: StatementRequest) -> Statement:
    await ctx.sleep_until(month_end(req.month), name="month-closed")
    totals: dict[str, int] = defaultdict(int)
    cursor: str | None = None
    while True:
        page = await ctx.tool(list_page, req.customer_id, cursor)
        for inv in page.invoices:
            totals[inv.currency] += inv.total_cents
        if page.next_cursor is None:
            break
        cursor = page.next_cursor
    ctx.act(send_mail, Email(ref=ctx.key, purpose="statement", ...))
    ctx.finish()
    return Statement(...)
```

S7 (`s7_trip_saga.py:121-149`): `book` declares one booking at a time, recovers each reference by replaying the booking through a `@tool` under the effect's idempotency key (the outbox has no result column), and returns what it booked. `settle_trip` cancels newest first by hand. 149 lines against DBOS's 62.

## Idea 1: Read modes

### Concept

A read declares when its recorded observation may be replaced. Three modes:

- `live` (default, today): replaced whenever the source changes.
- `pin=True`: the first observation this (case, step) records is the one it keeps for the life of the case. Absence is an observation.
- `pin=<action>`: live until an effect of that action declared by this step is admitted, then fixed at the value the admitted run read. This is the own-writes freeze with the key set chosen by the step instead of by the action's `Writes`.

The rule an author reads: a live read re-runs the step when it changes. A pinned read never does.

### API

```python
limit = ctx.read(policy, into=Policy, pin=True)           # once, like a tool without fresh_for
order = ctx.read(orders, t.order_id, into=OrderRow, pin=refund)   # live until my refund is admitted
```

`pin=` is accepted by `ctx.read`, `ctx.case` and `ctx.events`. It is refused on `ctx.tool` (tools already have `fresh_for`, the inverse knob). One key may be read in one mode per step. Reading it twice in different modes raises `UsageError`.

### S2 under read modes

```python
@wf.step
async def decide(ctx: Ctx, t: Ticket) -> Outcome:
    # Live: the one fact this step keeps tracking after it has acted.
    if need(ctx.read(payment_state, t.order_id, into=Chargeback), ...).open_chargeback:
        return out("chargeback")
    # Live until the refund is admitted, so a raised limit still withdraws the approval
    # request. Fixed after, so a lowered limit cannot re-ask approval for money already paid.
    order = need(ctx.read(orders, t.order_id, into=OrderRow, pin=refund), ...)
    remedy = await ctx.model(remedy_prompt(t, order), output=Remedy)
    if remedy.kind != "refund" or not 0 < remedy.amount_cents <= order.total_cents:
        return out("reply_only")
    limit = need(ctx.read(policy, into=Policy, pin=refund), "refund policy").auto_limit_cents
    if remedy.amount_cents > limit:
        decision = await ctx.approval("refund", show=..., material=("order_id", "amount_cents"),
                                      queue="refunds", timeout=timedelta(hours=4))
        if decision.outcome != "approved":
            return out("declined", remedy.amount_cents)
    try:
        await ctx.confirmed(ctx.act(refund, Refund(order_id=t.order_id, amount_cents=remedy.amount_cents)))
    except EffectFailedError:
        return out("refund_failed", remedy.amount_cents)
    return out("refunded", remedy.amount_cents)
```

Two annotations fix the 120-day hazard. Note what the author had to do: find every read that feeds the decision and mark each one. `order.total_cents` is in the prompt, so forgetting its pin means an order edit after the refund builds a new prompt, misses the memo, and may withdraw the refund. The SDK cannot tell a forgotten pin from an intended live read.

### S5 under read modes

A pin is per (case, step, key). In a single long-lived `converse` step, an order looked up in turn 2 and again in turn 9 is one key with one pin, so turn 9 sees the turn-2 value. That is not "as of when it happened", it is "as of the first time this step looked". S5 therefore keeps its child per message. The only gain is inside the turn:

```python
@turn.step
async def answer(ctx: Ctx, t: TurnInput) -> TurnResult:
    ...
        if step.tool == "lookup_order" and step.tool_arg:
            row = ctx.read(orders, step.tool_arg, into=OrderSummary, pin=True)   # no mid-turn re-ask
```

S6 and S7 are unchanged: their reads are tool answers and outcomes, already pinned.

### Engine

- `intents.read` rows gain `mode` (`live`, `pin`, `pin:<action>`).
- `own_reads` becomes `pins(workflow, case_id, step, key, val, reason, at)`. The own-writes freeze writes it with `reason = effect:<id>`. Two new writers: the Invoker, when it records a run, copies every `mode = pin` read whose (case, step, key) has no pin yet. Admission's `_record_writes` also freezes the declaring run's `pin:<action>` reads for the admitted action, exactly as it freezes `Writes` keys.
- `frozen` reads `pins`. `rollback`, `due`, `depends`, `_fetch` are unchanged: they already consult `frozen` first.
- No recheck is needed for `pin=True`. A pin records what the step saw at `read_at`. If the world moved between `read_at` and recording, the pin holds a consistent earlier observation, which is what "first observation" means. The seal in Idea 2 needs a recheck because it makes declarations permanent. A pin makes nothing permanent except the observation.
- Operator view `pinned_reads(workflow, case_id, step, key, val, reason)`: the answer to "why did this case not react".

### Solves, does not solve

Solves S2's read-once. Removes the mid-turn re-ask in S5. Gives S1 a way to show the model `refunded_cents` without `Writes` (pin it). Does not touch S6's cost, S7's saga, S5's child-per-message, or action results.

### Costs and risks

Reactive strengths are untouched for unmarked reads. The guarantee "a change to any key read by the latest run re-runs that step, except keys frozen by its own effects" gains "or pinned by the step". The risk is the silent kind: a pinned chargeback flag never reacts and nothing says so except the operator view. Per-read annotation scatters the decision across the step, and each read is a place to get it wrong.

### Judgment

Predictable per read, but the reader must inspect every read. Checkable only for the mechanical rule (one mode per key per step). The semantic mistake, pinning something that should track the world, is unchecked.

## Idea 2: Phases, loops and carried state

### Concept

A **phase** is a region of a step that is a sub-transaction. While it runs, its reads are live and its declarations are provisional, exactly as today. When it completes, it **seals**: the engine rechecks that the run that completed it is still valid (the finish protocol of paper 3.3), and from the acceptance on:

1. Every read the phase made is pinned at the value the sealing run saw. Keys are pinned per phase, so the same key read in two phases has two pins.
2. Every declaration the phase made (effects, children, approvals, calls) is owned by the seal, not by the latest run. A later run that does not reach the phase does not withdraw them. Only cancelling the case does.
3. The phase's result is recorded. A later run that reaches the phase receives the result and does not execute the body.

Code outside any phase is as today: live reads, provisional declarations, re-run from the top. The rule an author reads: **inside a phase, the world is as it was when the phase sealed. Outside, the world is live.** A loop is a sequence of phases, one per iteration, whose carried state is the result of each.

### API

```python
result = await ctx.phase(name, fn, *args)          # fn(ctx, *args) -> T. Sealed once it returns.

loop = ctx.loop(name, init=State(...))              # each iteration is a phase; it.state is carried
async for it in loop:
    ...
    it.state = ...                                 # the carried value, recorded at the seal
    if done: it.stop()
loop.state                                         # the last carried value

each = ctx.each(name, items, init=State(...))       # one phase per item of a live list
async for it in each:                              # it.index, it.item, it.state
    ...

@wf.step(sealed=True)                              # the whole step is one phase: it decides once
```

The iterator form rather than a `with` block because Python cannot skip a block's body, and skipping is what makes sealed work free. A functional spelling (`ctx.fold(name, items, init, fn)`) is the same construct.

Rules the SDK enforces:

- Phase names are unique within a step and phases do not nest (`UsageError`).
- `it.state` and `fn`'s return must have a canonical JSON form (`UsageError`).
- `fn`'s arguments and `each`'s item are hashed into the seal. A later run that reaches a sealed phase with different arguments fails the run with `PhaseInputChanged`, naming the phase. The author put a live fact into a sealed computation's input. The fix is to read it inside the phase or pin it.
- A sealed phase that is replayed (see the hint below) must declare a subset of what it declared when it sealed, else `NondeterminismError`. This is the one determinism rule, and the engine checks it rather than documenting it.

### S2 under phases

```python
class Chosen(BaseModel):
    kind: Literal["refund", "reply_only", "declined"]
    amount_cents: int = 0


async def choose(ctx: Ctx, t: Ticket) -> Chosen:
    """Runs until a remedy is chosen, then never again. The order, the policy, the model's
    answer and the reviewer's answer stay as they were when the choice was made."""
    order = need(ctx.read(orders, t.order_id, into=OrderRow), f"order {t.order_id}")
    remedy = await ctx.model(remedy_prompt(t, order), output=Remedy)
    if remedy.kind != "refund" or not 0 < remedy.amount_cents <= order.total_cents:
        return Chosen(kind="reply_only")
    limit = need(ctx.read(policy, into=Policy), "refund policy").auto_limit_cents
    if remedy.amount_cents > limit:
        decision = await ctx.approval("refund", show={"ticket": t.body, "order_id": t.order_id,
                                                      "amount_cents": remedy.amount_cents},
                                      material=("order_id", "amount_cents"), queue="refunds",
                                      timeout=timedelta(hours=4))
        if decision.outcome != "approved":
            return Chosen(kind="declined", amount_cents=remedy.amount_cents)
    return Chosen(kind="refund", amount_cents=remedy.amount_cents)


@wf.step
async def decide(ctx: Ctx, t: Ticket) -> Outcome:
    # Outside the phase: live for the life of the case. A flip before the choice seals
    # withdraws the approval request. A flip after it withdraws the refund, which the
    # revisit handler (or Idea 4's declared undo) reverses.
    if need(ctx.read(payment_state, t.order_id, into=Chargeback), ...).open_chargeback:
        return out("chargeback")
    chosen = await ctx.phase("choose", choose, t)
    if chosen.kind != "refund":
        return out(chosen.kind, chosen.amount_cents)
    try:
        await ctx.confirmed(ctx.act(refund, Refund(order_id=t.order_id, amount_cents=chosen.amount_cents)))
    except EffectFailedError:
        return out("refund_failed", chosen.amount_cents)
    return out("refunded", chosen.amount_cents)
```

One boundary replaces per-read annotation. The question "which reads feed the decision" is answered by where the function boundary is, and the author cannot forget one read inside `choose`. The refund `act` sits outside the phase on purpose, so a chargeback can still withdraw it. Had the author put it inside, a chargeback could never withdraw it. The code says which.

### S5 under phases

One workflow, one step, no child, O(1) work per message.

```python
class History(BaseModel):
    messages: list[ChatMessage] = []


async def agent_loop(ctx: Ctx, customer_id: str, history: list[ChatMessage]) -> str:
    """Today's `answer` body without the mail and the finish."""
    ...


@chat.step
async def converse(ctx: Ctx, convo: Conversation) -> int:
    # The event list drives the loop and is read outside any phase, so a new message
    # re-runs the step. Each turn is a phase: its order lookups, model calls and reply
    # are live while the turn runs and fixed once the next turn starts or the step returns.
    turns = ctx.each("turns", ctx.events("message"), init=History())
    async for turn in turns:
        history = [*turn.state.messages, ChatMessage(role="user", content=turn.item["text"])]
        reply = await agent_loop(ctx, convo.customer_id, history)
        ctx.act(send_mail, Email(ref=ctx.key, purpose=f"reply:{turn.index}", customer_id=convo.customer_id,
                                 subject="Re: your question", body=reply))
        turn.state = History(messages=[*history, ChatMessage(role="assistant", content=reply)])
    return len(turns.state.messages) // 2
```

Trace. Message 0 arrives. Run 1 enters turn 0, the model call is absent, pending. The answer lands, run 2 replays turn 0 from the ledger, declares the mail, sets the state, and the iterator seals turn 0 as it finds no more items. The run is `done` with one seal declaration. The Sealer rechecks and accepts. Message 1 arrives. The events key changes, run 3 starts. The loop's resume hint says one turn is sealed with its state, so run 3 skips turn 0 and enters turn 1 with the recorded history. The mail for turn 0 is owned by the seal and is not an orphan although run 3 never declared it. If order X changes now, turn 0's read of it is pinned (and run 3 did not even make it), so nothing re-derives. If turn 1 is reading order X as it runs, that read is live and the turn re-asks the model, as the child does today.

What changes against today: 105 lines to about 45. No second workflow. The child input that carried the whole history is gone. The state carries the history, O(n) per seal, and maintenance keeps only the latest state per loop, so storage is O(n) not O(n²). `ctx.events` should gain a tail form (`events:<wf>/<case>/<name>/<from>`) so the loop reads only the unsealed suffix, otherwise the events key itself is O(n) per run.

### S6 under phases

```python
class Running(BaseModel):
    cursor: str | None = None
    pages: int = 0
    totals_cents: dict[str, int] = {}

    def add(self, page: InvoicePage) -> Running:
        totals = dict(self.totals_cents)
        for inv in page.invoices:
            totals[inv.currency] = totals.get(inv.currency, 0) + inv.total_cents
        return Running(cursor=page.next_cursor, pages=self.pages + 1, totals_cents=totals)


@wf.step
async def build(ctx: Ctx, req: StatementRequest) -> Statement:
    await ctx.sleep_until(month_end(req.month), name="month-closed")
    pages = ctx.loop("pages", init=Running())
    async for it in pages:
        # One iteration is one transaction: it reads one page and carries the totals.
        # Once the next iteration starts, this one is sealed and never executes again.
        page = await ctx.tool(list_page, req.customer_id, it.state.cursor)
        it.state = it.state.add(page)
        if page.next_cursor is None:
            it.stop()
    done = pages.state
    lines = "\n".join(f"{cur}: {cents / 100:.2f}" for cur, cents in sorted(done.totals_cents.items()))
    ctx.act(send_mail, Email(ref=ctx.key, purpose="statement", customer_id=req.customer_id,
                             subject=f"Your statement for {req.month}", body=lines))
    ctx.finish()
    return Statement(pages=done.pages, totals_cents=done.totals_cents)
```

Same loop text as DBOS, one line longer. Cost: still about one run per page, but each run skips the sealed pages, reads one tool answer, and ships a snapshot of a handful of keys. Intent rows go from 20,705 to about 1,000. Snapshot bytes per run are O(1) instead of O(k). A crash at page 150 resumes from the hint at page 150 with nothing refetched and nothing replayed.

### S7 under phases

`@wf.step(sealed=True)` on `book` says "this step decides once", which is true of a saga, but S7's problems are the missing action results and the hand-written unwind. Phases do not address either. See Idea 4.

### Engine

Tables. Two changes, which is roughly the "two tables" the user floated:

```sql
-- intents gains a phase: NULL outside any phase, else '<name>' or '<name>/<index>'.
ALTER TABLE intents ADD COLUMN phase text;

-- Accepted seals, written by the runtime after a recheck, like finishes.
CREATE TABLE seals (
    run_id     text,        -- the sealing run: its reads and declarations in this phase are what is sealed
    workflow   text, case_id text, step text,
    phase      text,
    input_hash text,        -- fn args or the each item, so a later run can detect drift
    state      jsonb,       -- the phase result or the loop's carried value
    at         mz_timestamp
);
```

Views.

- `sealed_reads(workflow, case_id, step, phase, key, val)`: reads of the sealing run tagged with the sealed phase. Derived, no copy, in the manner of the simplification plan's C5.
- `sealed_intents`: effect, child and write intents of sealing runs in sealed phases.
- Ownership. Today `live_intents` is the latest run's intents. It becomes the latest run's intents union `sealed_intents`. `orphans`, `versions`, the child arm of `cases`, and `approvals` consult the union. Sealed intents are never rolled back, because their reads are validated against their own pins.
- Effective value, in `rollback`, `due`, `depends` and `_fetch`: the step's own freeze, else `sealed_reads` on (case, step, phase, key), else the ancestor's tentative write, else `current`. One more arm in the existing `CASE`.
- `sealing`: latest runs with seal declarations not yet in `seals` and not in `rollback`. The runtime accepts them in a strictly later transaction. Under the simplification plan's B2 a seal is an internal `$seal` effect with `settle = 0`, and `finishing`, `sealing` and admission are one loop.
- `resume_hints`: per (case, step, loop or phase), the newest seal's index and state, served to the step as a hint. A hint is not a premise. The SDK reads it and user code never sees it, so a stale hint can only make the loop replay a sealed iteration against its pins, which is deterministic and whose declarations are already owned. Without this exemption every seal acceptance would re-run the step once more.
- Maintenance keeps sealing runs (an exclusion in `stale_runs`), deletes states of superseded loop seals, and deletes seals of cases that no longer exist.

Runtime and protocol.

- Snapshot gains `pinned: {phase: {key: val}}` and `hints: {key: val}`. `Read` gains `phase`. `InvokeResponse` gains `seals: [{phase, input_hash, state}]`.
- The Invoker warms hints and the pins of the newest sealed phase (one behind the hint is the only replay case), records `phase` on reads, and after recording a run with seal declarations performs the recheck and inserts `seals`, in the shape of finish acceptance.
- Verification: a response that declares in a sealed phase something the seal did not own is `NondeterminismError`. A response whose `input_hash` for a sealed phase differs from the seal's is `PhaseInputChanged`.

### Solves, does not solve

Solves S2's read-once at one boundary. Solves S5 as one step with O(1) per message and no quadratic input. Solves S6's quadratic replay and snapshot growth. Gives S1's `triage` and S7's `book` a one-word "decide once". Pinned reads (Idea 1) are the degenerate case: a phase around one read with no declarations, and the engine relation is the same. Does not give S7 action results or an unwind. Does not give child timeouts or first-of waits.

### Costs and risks

Reactive strengths: untouched outside phases. Inside a sealed phase "withdrawal is free" no longer applies, because the point of a seal is that its work stays. Cancellation still orphans everything, so the compensation path is unchanged. The guarantee "a run's declarations are the full statement of what the (case, step) wants" becomes "the latest run's unsealed declarations plus every sealed phase's declarations". The simplification plan's validity-versus-ownership distinction survives: sealed declarations are owned and always valid.

Costs: one column, one table, one more join in three views, a Sealer (or the B2 unification), protocol fields, and SDK iterator machinery. Comparable to the own-writes plan.

Risks, honestly:

- A seal outlives the path that reached it. S2 shows the good case. The surprising case is a phase inside an `if` on a live read: the branch flips, the phase is skipped, its declarations remain. Predictable from the rule, but it will surprise someone once. An operator view "sealed phases not on the latest run's path" makes it visible.
- Authors will seal too much. The chargeback read inside `choose` would silently end S2's reactivity. The SDK cannot know. What it can do is refuse a seal that pins a key read live elsewhere in the step (two modes of one key), which catches the common copy-paste.
- Carried state grows. S5's history is O(n) per seal. Maintenance keeps only the latest state, so storage is O(n) overall, but the write per seal is O(n). A conversation of 10,000 turns writes 50 MB of state in total. Acceptable, worth stating.
- The recheck window is the finish residue: a change committed between recheck and acceptance is treated as after the seal.

### Judgment

Predictable by region: a reader finds the phase boundaries and knows that nothing inside re-runs after sealing and everything outside does. Checkable: unique names, no nesting, JSON state, input drift, replay determinism of sealed phases. The last two are the determinism checks Temporal and DBOS cannot do at runtime without a replay test. The one unchecked mistake, sealing a fact that should stay live, is at least a single visible line rather than a scattered omission.

## Idea 3: A journaled mode a step can opt into

### The cheap form

`@wf.step(reads="pinned")`: every `ctx.read`, `ctx.case` and `ctx.events` in the step defaults to `pin=True`, and `ctx.watch(view, key, into=)` is the explicit live read. The step is blind to data except where it says otherwise, which is the Temporal contract, with signals spelled as `watch`.

S2 under it:

```python
@wf.step(reads="pinned")
async def decide(ctx: Ctx, t: Ticket) -> Outcome:
    if need(ctx.watch(payment_state, t.order_id, into=Chargeback), ...).open_chargeback:   # the one signal
        return out("chargeback")
    order = need(ctx.read(orders, t.order_id, into=OrderRow), ...)        # pinned
    ...
    limit = need(ctx.read(policy, into=Policy), "refund policy").auto_limit_cents   # pinned
    ...
```

This reads well for S2 and is Idea 1 with the default inverted, so it costs nothing beyond Idea 1. It does not help S6: tool answers are already pinned and the cost is replay, not invalidation. The loop text is unchanged and so are the 202 runs and 20k intents. It does not help S5 as one step: a pin is per (step, key), so turn 9 sees turn 2's order. It helps S7 not at all, whose reads are outcomes.

### The full form

A true journal: the endpoint runs the step as a resident coroutine, each `await ctx.x` is a journal entry keyed by position, the runtime pushes answers to the parked coroutine, and on a crash the function replays against the journal. This is Temporal inside mz-agents. It needs a push protocol to the endpoint, a stateful endpoint, positional determinism rules (same awaits in the same order), a versioning story for in-flight steps, and a second validation path, because a journaled step's reads are not premises. Nothing in S5, S6 or S7 needs it that Idea 2 does not give, and it would split the framework into two mental models with two sets of rules. Rejected.

### The optimization hiding in it

What the full form has that Idea 2 lacks is residency: the function stays in memory between awaits, so a 200-page loop is replayed only after a crash. That is separable from the journal. The endpoint can park a coroutine at a pending `await` keyed by (case, step, run), and on the next dispatch the runtime can offer to resume it instead of replaying, provided every key the parked run read is unchanged or pinned at the new `read_at`. The runtime already knows the read set and the effective values, so the check is one query. Resume is observationally identical to replay because replay is deterministic, and a crash falls back to replay. This cuts the replay cost of any step, reactive or not, without changing semantics, and it is an engine idea rather than a programming-model one. Noted for whoever takes that angle.

### Judgment

Predictable per step, which is coarser than per region and finer than per workflow. Checkable exactly as Idea 1. Low leverage on its own. Worth adding later as a default once Ideas 1 and 2 exist, for authors porting Temporal code who want a step to be "a program, plus these watches".

## Idea 4: The primitives S7 and S4 are missing

These change no replacement policy. They are needed under every idea above.

### Action results

The outbox gains a `result jsonb` column. The `outcome:` arm of `current` carries `{state, result}`. `ctx.confirmed(handle)` returns a `Confirmed[R]` with `.result` typed from the action's return annotation. The `booking_ref` replay tool and the S3 reship replay tool disappear. This is a bug fix against the `@action` docstring and the highest leverage per line in this document.

### Declared undo

```python
@action("travel.book_flight", **BOOKING,
        undo=Undo(cancel_flight, lambda booking, ref: Cancellation(trip_id=booking.trip_id, ref=ref)))
async def book_flight(args: Booking, idempotency_key: str) -> str: ...
```

An action may name its compensating action and how to build its arguments from the original args and the recorded result. Two consumers:

1. The engine. An orphaned effect of an action with `undo` gets a derived `undo:<action>` case, in the manner of `revisit`, newest admission first per case. The generated step waits for the orphan's outcome (it may still be executing), and if it is `confirmed`, declares the undo. S2's hand-written `reverse` handler becomes one line on the refund action. `revisit` stays for the cases where "unwanted" means something other than "undo it".
2. The saga below.

With undo recorded, the engine knows an effect has been compensated, and `ctx.confirmed` can raise `EffectUndoneError` for it. That closes the S2 flip-back bug (chargeback clears after the reversal, `decide` re-declares the confirmed refund and reports `refunded` while the money is gone): the step sees `EffectUndoneError` and decides whether to re-issue with `supersedes=`.

### Saga

```python
@wf.step
async def book_trip(ctx: Ctx, trip: Trip) -> str:
    try:
        async with ctx.saga("bookings") as saga:
            refs: dict[Kind, str] = {}
            for kind in ORDER:
                # Declares the booking, waits for its confirmation and returns its result.
                # On a permanent failure the saga declares the undo of every confirmed
                # booking, newest first, waits for each, then raises SagaFailed.
                refs[kind] = await saga.act(BOOK[kind], Booking(trip_id=trip.trip_id))
    except SagaFailed as f:
        mail = Email(ref=trip.trip_id, purpose="not-booked", customer_id=trip.traveller_id,
                     subject="We could not book your trip", body=f"The {f.failed.action} could not be booked.")
    else:
        mail = Email(ref=trip.trip_id, purpose="itinerary", customer_id=trip.traveller_id,
                     subject="Your trip is booked", body=", ".join(f"{k} {refs[k]}" for k in ORDER))
    ctx.act(send_mail, mail)
    ctx.finish()
    return mail.purpose
```

`ctx.saga` is SDK code over existing primitives plus action results and `Undo`. On replay, each `saga.act` re-declares the same effect (same content, same ID), reads its outcome from the ledger, and the failed one raises inside `__aexit__`, which declares the undos from the actions' `Undo` declarations, awaits each, and raises `SagaFailed`. Deterministic because every branch is on recorded outcomes. The bookings are never withdrawn, so no orphan and no revisit. Cancelling the case mid-saga orphans the confirmed bookings and the engine's derived undo cancels them, newest first. S7 goes from 149 lines to about 60, with one step and no replay tool.

### Child timeout and first-of

```python
verdict = await ctx.child(fraud_review, cid, FraudInput(...), output=FraudVerdict,
                          timeout=timedelta(hours=2))                     # ChildTimeoutError
winner = await ctx.first("verdict", review=ctx.child(...), human=ctx.approval(...))
winner.name, winner.value
```

The timeout is a race key over `result:case:`, which `_get_race` already implements for approvals and confirmations. `first` is the generalization of the race key from (key, deadline) to (keys): a `first:<wf>/<case>/<step>/<name>` arm of `current` that resolves to the present ref with the least `since`, absent until one is present. It is recorded like a race read, so a late arrival never replaces the winner. It is defined over keys that have a `since` (results, child results, outcomes, timers), not over world rows, which have none. The SDK refuses a view read in `first`.

### Deadlines carry from every earlier run

The flapping-flag bug: a run that returns early never reads the race key, and `timers` are warmed from the previous run only. Fix: warm `timers` as the minimum `fire_at` per key over every run of the (case, step). Runtime-only.

### Identity windows

Effect IDs and child keys are global forever, so a legitimate equal refund next year collapses into this year's. The S4 notes already found that putting a period into the key splits concurrent work at the boundary. The honest primitive is retirement, not bucketing: an effect's claim and a child's result are retired by maintenance once no case has declared them for a declared `retain` period on the action or workflow. That is an engine and retention question, outside this angle, and I only note that the API surface is one duration per declaration.

### Judgment

None of these changes what re-runs. The saga is library code whose every branch is on a recorded read, so the SDK can assert its own determinism. `first` is engine-recorded, so it has the race key's guarantee. Results are a column.

## Side by side

| | What re-runs, as the author reads it | What the SDK or engine rejects | S2 | S5 | S6 | S7 | Engine change |
|---|---|---|---|---|---|---|---|
| 1 Read modes | per read: live re-runs, pinned never | one mode per key per step | fixed, two annotations | child stays, no mid-turn re-ask | no change | no change | `mode` column, `pins` writers |
| 2 Phases | per region: inside a sealed phase nothing, outside everything | names, nesting, JSON state, input drift, replay determinism | fixed, one boundary | one step, O(1) per message | O(1) per page | decide-once only | `phase` column, `seals` table, ownership union, Sealer, hints |
| 3 Journal default | per step: nothing except watches | as Idea 1 | fixed | wrong as one step | no change | no change | none beyond Idea 1 |
| 4 Primitives | unchanged | saga determinism, `first` over world rows | flip-back closed by undo | | | about 60 lines, no replay tool | `result` column, `undo:` cases, `first:` arm, timer carry |

## Recommendation

Build Idea 2, with Idea 4's action results and declared undo beside it, and spell pinned reads as the one-read phase they are.

The reason is that a phase is the right unit of "work that stays as it was when it happened", and the other two ideas are either a special case of it or a default over it. A pinned read is a phase with one read and no declarations, and it shares the engine relation. A journaled step is a step whose every read defaults to pinned, and it shares the knob. Phases alone take S5 from two workflows and a quadratic child input to one step with O(1) per message, take S6 from 20k intents to 1k, and fix S2 at a single line, which is the one place an author must think. What phases do not fix, S7's results and unwind, is a column and a library, and Idea 4 gives both.

Phases also fit the engine as it is. The seal is the finish protocol applied to a prefix, and under the simplification plan's B2 it is literally a `$seal` effect through the existing gate. The pins are one more arm in the effective-value `CASE` the own-writes plan already introduces. Sealed ownership is the "owned declaration" primitive the simplification plan names. Nothing in the reactive path changes for code outside a phase, so S2, S3 and S4 keep their wins.

The determinism rule that phases add, "a replayed sealed phase declares a subset of what it sealed", is the only one in this document that resembles the burden Temporal and DBOS carry, and unlike theirs the engine checks it at runtime and names the phase. Together with `PhaseInputChanged`, the two failures an author can cause are loud. The one they can cause silently, sealing a fact that should track the world, is a single visible boundary in the code, which is as checkable as a semantic choice gets.

Order of work: action results first (a column, a bug fix, S3 and S7 benefit at once), then phases with `ctx.phase` and `ctx.loop`, then `ctx.each` with the events tail key, then `Undo` and `ctx.saga`, then `pin=` as sugar, then `first` and the child timeout. The journaled default and residency wait until there is a user asking for them.
