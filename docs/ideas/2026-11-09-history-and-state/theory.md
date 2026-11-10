# What "happened" means when validation never stops

Angle: first principles. The question is what a commit should be in a model where every run is a transaction whose read set is validated forever, and which reads should be premises (compared against the world until the case ends) versus history (recorded once, then fixed).

## 1. The problem stated as a database problem

A classic transaction has three phases: read, validate, write (Kung and Robinson [1]). Validation happens once. After it, the writes are facts, the reads are forgotten, and anyone who disagrees later writes new facts. History accretes. The past is never rewritten.

mz-agents keeps the read and validate phases and drops "once". That makes every step a materialized view over the world and over other steps' outputs, and every step's declarations a derived fact that the engine keeps consistent with its premises. In Datalog terms the whole workflow lives in one stratum. A change to any base fact can flow to any derived fact, and nothing is ever fixed except through two exits: a case finishes (its reads stop counting after a validated acceptance) or an effect commits (it becomes a fact the gate recorded, and if the derivation later disagrees, compensation reconciles the two).

Those two exits are the only places the system has a notion of "happened". Both are coarse. A finished case is a heavyweight stratum boundary, which is why S5 needed a case per chat turn. A committed effect is a fine boundary but it fixes only the effect, not the premises the decision rested on, which is why S2 re-asks approval for a refund already paid when the policy row changes. S6 has neither exit until the last page, so it replays every page on every run. S7 has committed effects whose compensation is wanted on a trigger (a sibling failed) that the engine does not treat as withdrawal.

So the missing primitive is a cheap, validated stratum boundary inside a case: a point after which a derived value becomes a base fact and its inputs become history.

## 2. Six principles

**P1. Premise or history is a property of a read's use, not of its key.** The same `refund_policy` row is a premise while the refund is being decided and history once it is decided. The same `orders` row is live for "should we reship" and fixed for "what did we tell the customer in turn 3". The engine cannot see which use a read serves, just as a database cannot see why a transaction read a row, which is why isolation levels are chosen per transaction and not inferred (Berenson et al. [2]). The boundary must be expressible by the author at the granularity of a sub-computation, and the engine must enforce whatever was expressed.

**P2. Finality follows irrevocability.** A read should stay a premise exactly as long as something it could change is still revocable. While a decision's consequences are an output nobody has acted on, an approval request in a queue, a child case or an effect inside its settle window, re-deriving the decision is free and withdrawal is free, so live premises cost nothing and buy reactivity. Once every consequence is irrevocable (an email was sent, a reply was delivered, a page was folded into a total that was then acted on), re-deriving the decision cannot change the world. It can only produce a different answer that the engine must then either ignore or compensate. Validating those premises buys only spurious re-runs and spurious orphans. The natural commit trigger for a decision is therefore the first irrevocable consequence it has, and the author's marker should name the sub-computation whose consequences those are.

**P3. Monotone facts are history by construction.** CALM (Hellerstein [3], Ameloot et al. [4]) says a computation needs no coordination if it is monotone: more input only ever adds output, never retracts it. In this engine the writer of each key fixes whether it is monotone. Model results, tool results without `fresh_for`, timers, effect outcomes, child results and the `events:` list are monotone: they go from absent to present (or append) and never retract. A step whose only inputs are monotone keys never has a conclusion retracted. Its re-runs only extend. World rows, step outputs and `fresh_for` tool results are non-monotone, and they are the only keys that can retract a conclusion. An author can make a non-monotone derivation monotone by naming its result: once "the remedy for ticket 7" is a named fact that appears once, everything below it is a lower stratum, fixed once the stratum above reads it (Apt, Blair and Walker [5]). Dedalus [6] makes the same move for all of Datalog by timestamping every fact: "what was true at t" is immutable by construction, and only "what is true now" is a view. mz-agents' insert-only tables already have this shape at the storage level. What is missing is a way for a step to read from the timeline instead of from `current`.

**P4. Retraction after action is a feature for states and a bug for events.** An external write is one of two kinds. A *state* the step maintains (a reservation, a hold, a refund that has a reversal, a shipment that has a recall) can be re-derived, and the diff between what was committed and what is now wanted is a reconciliation the engine should drive, in the manner of a saga [7]. An *event* the step caused (an email, a chat reply, a webhook, a booking the traveller already holds) is a fact about the past. Withdrawal is meaningless, and a decision that produced it should not be re-derived, because nothing can be done with a different answer except surface it. Helland's "accountants don't use erasers" [8] is the same observation. The action, not the step, knows which kind it is, and it says so by declaring an undo or not. Given that declaration the engine can classify every retraction: an orphaned state effect gets its undo, an orphaned event effect is a bug surfaced to an operator, and the author's fix for the bug is to commit the premises before the event.

**P5. A commit is validated like every other transition.** The paper's finish argument applies to any commit: a run's reads may stop counting only after a strictly later check that they still held, otherwise a change between `read_at` and recording is lost while the commit stands. Effects already use reserve-then-recheck. Finish is planned to use it, and the simplification plan makes finish an internal effect so there is one protocol. A stratum boundary should be the same internal effect. Without this a sealed value is a write made on a stale snapshot, which is the write skew that snapshot isolation permits and serializable isolation does not.

**P6. Re-execution should cost the change, not the history.** Self-adjusting computation (Acar, Blelloch and Harper [9]) and Adapton [10] re-evaluate only the thunks whose inputs changed, and memoize the rest by input identity. The incremental lambda calculus (Cai et al. [11]) derives a derivative of a fold so that a new element costs one step, not a replay. Replay-from-top with content-keyed memoization already gives the "re-evaluate by input identity" half: a model call with an unchanged prompt is a ledger hit. It lacks the other half: a fold prefix is recomputed in user code on every run and its inputs are shipped in every snapshot. The fix is to let the author name the prefix's result, record it, and never ship or re-read its inputs again. That is the same primitive as P3's stratum boundary. A sealed accumulator is a memoized thunk whose inputs have been released.

The principles meet at one object: a named sub-computation whose result, once validated, becomes a fact that only appears, whose inputs become history, and whose effects it continues to own. Call it a **seal**. The rest of this document is three designs around it and a fourth that puts the boundary elsewhere.

### What the triggers in the brief amount to

| Trigger | Verdict |
|---|---|
| An explicit marker | Right. It is the only way to express P1. Designs A and B. |
| An irrevocable effect committing | Right in principle (P2), and the engine can derive the frozen set from the bound run the way the own-writes freeze does. But "which reads fed this effect" must be read off program order, which is fragile under re-runs that branch differently. Design C offers it as an automatic variant and the recommendation prefers the marker. |
| A revocable effect committing | Wrong as a general trigger. The own-writes freeze is the correct special case: only the fields the effect itself changes freeze, because those are the reads whose change is self-caused. Every other premise must stay live or the chargeback after the refund is missed. |
| The next step starting, or a downstream consumer reading the output | Wrong for this engine. Downstream consumption is internal and revocable: the consumer's declarations are withdrawn for free and the engine already holds downstream while upstream re-decides (`step_blocked`). Fixing upstream at that point would give up reactivity for nothing. Design D shows what it looks like and why it is a worse default. |
| Time | A knob for observation frequency (`fresh_for`, settle windows), not for finality. Pinning "after T" is arbitrary. The case-level sleep in S2 is the one legitimate use, and it is really "the revocation window has closed". |

### Which default

Today every read is a premise. Option B in the own-writes plan ("freeze once acted") and option G ("freeze once acted, `reconsider=True` per read") were rejected because they give up reactivity after acting. The principles support that rejection with a sharper reason: the two defaults fail differently. Live-by-default fails loudly where it fails at all (a refund reversed, an approval re-asked, a conflict for an operator). Pinned-by-default fails silently (a chargeback missed), which is exactly how the replay frameworks behave and the thing the product exists to not do. Keep live as the default, make history a one-word opt-in around the decision, and make the engine report the symptom of a missing opt-in (an orphaned event effect) as a named operator view rather than as a compensation.

## 3. Prerequisites independent of the design

Two fixes that every design below assumes and that stand on their own.

**Action results are recorded.** `outbox` gains `result jsonb`, the `outcome:<effect_id>` key carries it, and `ctx.result(handle)` awaits the outcome and returns the typed result. S3 and S7 stop replaying the booking under its idempotency key to learn the reference. An undo (design C) receives the original's result.

**Deadlines are per (case, step, name), not per previous run.** A `deadlines` table (or the first `fire_at` across all runs of the (case, step)) fixes the flapping-clock problem: a run that returned early because the chargeback was open did not read the approval's race key, and today the next run that reaches it starts a fresh four hours.

## 4. Design A: pinned reads

**Concept.** A read may be declared history at the moment it is made. `ctx.read(view, key, into=T, pin=True)` returns the row and records it as a pinned read of this (case, step). The first present value the step observes is what the step reads for the rest of the case, and validation compares against that value, so no change to the row ever rolls the step back. It is the own-writes freeze with the author as the trigger instead of an admitted effect, and it is the dual of `fresh_for`: `fresh_for` turns a one-shot tool observation into a subscription, `pin` turns a subscription into a one-shot observation. In isolation-level terms the pinned key is read under snapshot isolation and every other key under eternal serializability.

**API.**

```python
limit = need(ctx.read(policy, into=Policy, pin=True), "refund policy").auto_limit_cents
```

Absent rows do not pin. A pinned read of a missing row is an ordinary live read of absence, and the first present value pins. Otherwise `need()` would fail the run once and the step would never see the row arrive.

**Engine.** Reuse `own_reads` with `effect_id = NULL` and a `source` column (`effect` or `pin`). The invoker inserts a pin row when it records a run whose response marks a present read as pinned and the step has no `frozen` row for that key. `frozen`, `rollback`, `due`, `depends` and `_fetch` are unchanged: they already serve and compare the frozen value. Protocol: the read entry gains `pin: true`. Nothing else moves.

**S2.** One word. The policy read is pinned. A lowered limit during the 120-day window changes nothing. The chargeback read stays live, the approval's identity is still its material, and the revisit handler still reverses a refund the step stops wanting.

**S5.** The step can become one looping step again if the order read inside the turn is pinned: `ctx.read(orders, step.tool_arg, into=OrderSummary, pin=True)`. The remaining inputs (`events:`, model results, tool results) are monotone, so no turn is ever retracted. Pinning is per (case, step, key), so a later turn that looks up the same order sees what the earlier turn saw. That is the right reading for a transcript ("what we told the customer") and the wrong one for "what is true now", and the author gets no way to have both in one step. Cost unchanged: each run replays every turn's transcript from the ledger and the snapshot carries every transcript, O(n²) bytes over the conversation.

**S6.** No help. Nothing in S6 is a changing premise. The cost is the replay and the snapshot, which pinning does not touch.

**S7.** No help beyond the recorded result.

**Solves.** The read-once problem (brief item: "S2 policy"), and it makes S5 correct as a single step. **Does not solve** S6, S7, the own-writes hazard (already handled by `Writes`), or the quadratic replay.

**Costs.** None to the reactive strengths for unpinned reads. A pinned value is the step's memory, so it never reflects a correction to the source row, including a correction the author would have wanted.

**Risks.** Authors over-pin because it makes re-runs go away, and lose the product. The hazard is silent. Mitigation: `pin` is refused on a view the same step also reads live, and the `reactivity` of a workflow is visible in the manifest (which views are pinned where).

## 5. Design B: seals, a validated commit inside a step

**Concept.** `await ctx.once(name, thunk)` runs `thunk` as a nested transaction inside the step. While the thunk is unfinished, everything it reads is a live premise of the run and everything it awaits suspends the run, exactly as today. When the thunk returns, the run declares a seal: an internal effect `$seal` keyed by (workflow, case, step, name) whose arguments are the returned value and the effects and children declared inside the thunk. The seal commits through the gate (settle zero, no `/act`, confirmed at the recheck), and from then on the key `once:<wf>/<case>/<step>/<name>` holds the value. A later run that finds the key present returns the value without running the thunk, so the thunk's reads are not in the new run's read set at all. They were premises of the old run, which the seal's appearance rolled back, and they died with it. The step keeps owning the effects and children the seal carries.

This is Moss's nested transaction [12] with the parent that never commits: the child commits relative to the step, the step may still re-decide everything outside the seal, and the case's cancellation still orphans the seal's effects. It is also the Datalog stratum of P3: the seal is a fact that only appears, and the derivation below it is fixed once the step above reads it. And it is Adapton's memoized thunk with its inputs released (P6).

Two pieces of sugar follow:

- `ctx.pin(view, key, into=T)` is `await ctx.once(f"pin:{view}/{key}", lambda: need(ctx.read(view, key, into=T)))`. Design A is a special case.
- `await ctx.fold(name, init, body, until=pred)` is a chain of seals `fold:<name>/<k>` where the key `fold:<name>` serves the newest confirmed one. Each iteration's seal supersedes the previous, which is the literal form of "stratum N is fixed once N+1 reads it", and maintenance deletes seal N once N+1 is confirmed. The step reads one small key however many iterations have run.

**API.**

```python
value = await ctx.once("remedy", lambda: choose(ctx, ticket))      # a decision, made once
state = await ctx.fold("pages", Running(), page, until=lambda s: s.done)   # a checkpointed loop
row   = await ctx.pin(policy, into=Policy)                          # one read, made once
```

Inside a thunk, `ctx.read(..., watch=True)` is a usage error: a read the author insists on watching cannot be sealed. That is the one guard against sealing the chargeback flag by accident.

**Engine.**

- Manifest: every step gets a generated internal action `$seal:<wf>/<step>` (like the check and handler workflows in `sdk/virtual.py`). Internal actions skip `/act`, are confirmed at the recheck, are excluded from global pauses, and are filtered out of revisit input (the simplification plan's B2 needs both rules for `$finish` already).
- `current_base` gains two arms: `once:<wf>/<case>/<step>/<name>` from confirmed `$seal` effects, value from the intent's `args.value`, and `fold:<wf>/<case>/<step>/<name>` from the confirmed seal with the greatest `k`.
- `live_intents` gains an arm: the effects and children listed in a confirmed seal's args count as declared by the sealing (case, step) while the step is live. The SDK also re-declares the `$seal` effect itself on every run that serves its value, so the seal is never an orphan while the step lives, and it is an orphan (and filtered from revisit) when the case is cancelled.
- The gate: nothing new. Reserve, recheck, `clear_to_run`, `depends` (a seal computed from an ancestor's provisional write waits for that write, for free), `step_blocked` and `waiting_on_ancestor` all apply.
- Maintenance: results no live run reads and no un-sealed run of a live case could read again are deletable after a grace period. Seal `k` of a fold is deletable once `k+1` is confirmed.
- Protocol: the response gains `seals: [{name, value, effects: [...], children: [...]}]` and the SDK recomputes the seal effect ID as it does for every effect.

The user's "two tables" instinct lands here. `intents` holds reads of `current`, validated forever. The seal rows (outbox plus the `$seal` intents) hold values read as of a `read_at`, stored because Materialize's retained history is bounded. A premise is a read of now. History is a read of then.

**S2.**

```python
class Choice(BaseModel):
    kind: Literal["refund", "reply_only", "declined"]
    amount_cents: int = 0


async def choose(ctx: Ctx, t: Ticket) -> Choice:
    order = need(ctx.read(orders, t.order_id, into=OrderRow), f"order {t.order_id}")
    remedy = await ctx.model(remedy_prompt(t, order), output=Remedy)
    if remedy.kind != "refund" or not 0 < remedy.amount_cents <= order.total_cents:
        return Choice(kind="reply_only")
    limit = need(ctx.read(policy, into=Policy), "refund policy").auto_limit_cents
    if remedy.amount_cents > limit:
        decision = await ctx.approval("refund", show={"ticket": t.body, "order_id": t.order_id,
                                                      "amount_cents": remedy.amount_cents},
                                      material=("order_id", "amount_cents"), queue="refunds",
                                      timeout=timedelta(hours=4))
        if decision.outcome != "approved":
            return Choice(kind="declined", amount_cents=remedy.amount_cents)
    return Choice(kind="refund", amount_cents=remedy.amount_cents)


@wf.step
async def decide(ctx: Ctx, t: Ticket) -> Outcome:
    # Live: the one fact about the order that should reopen the decision.
    if need(ctx.read(payment_state, t.order_id, into=Chargeback, watch=True),
            f"payment state of {t.order_id}").open_chargeback:
        return out(t, "chargeback")
    # History once made: the rule in force, the model's view, the reviewer's answer.
    choice = await ctx.once("remedy", lambda: choose(ctx, t))
    if choice.kind != "refund":
        return out(t, choice.kind, choice.amount_cents)
    try:
        await ctx.confirmed(ctx.act(refund, Refund(order_id=t.order_id, amount_cents=choice.amount_cents)))
    except EffectFailedError:
        return out(t, "refund_failed", choice.amount_cents)
    return out(t, "refunded", choice.amount_cents)
```

`notify` and the revisit handler are unchanged (or the handler disappears under design C). Trace: policy lowered during the 120-day window, nothing happens, since no live run reads the policy. Chargeback opens after the refund: `decide` re-runs, returns early, the refund is orphaned, the handler reverses it. Chargeback clears: `decide` re-runs, the seal is present, the same refund is re-declared and is already confirmed, the step reports `refunded`. The chargeback-cleared-after-reversal gap is unchanged, and it is design C's problem. While `choose` is waiting on the reviewer its reads are live, so a changed order total before the decision re-asks the model, which is the behaviour S2 wants before the refund.

**S5.** One case, one step, no children.

```python
async def agent_turn(ctx: Ctx, convo: Conversation, history: list[ChatMessage]) -> str:
    transcript = [SYSTEM, *history]
    for _ in range(MAX_TURNS):
        step = await ctx.model(transcript, output=ModelTurn)
        if step.answer is not None:
            return step.answer
        if step.tool == "lookup_order" and step.tool_arg:
            row = ctx.read(orders, step.tool_arg, into=OrderSummary)
            mine = row is not None and row.customer_id == convo.customer_id
            result = row.model_dump_json() if mine else "no such order"
        elif step.tool == "track_shipment" and step.tool_arg:
            result = await ctx.tool(track_shipment, step.tool_arg)
        else:
            result = "unknown tool"
        transcript.append(ChatMessage(role="tool", content=result))
    return "Sorry, I could not work that out. A person will follow up."


@chat.step
async def converse(ctx: Ctx, convo: Conversation) -> int:
    history: list[ChatMessage] = []
    for i, message in enumerate(ctx.events("message")):          # append-only, so monotone
        history.append(ChatMessage(role="user", content=message["text"]))
        reply = await ctx.once(f"turn:{i}", lambda: agent_turn(ctx, convo, history))
        history.append(ChatMessage(role="assistant", content=reply))
        ctx.act(send_mail, Email(ref=ctx.key, purpose=f"reply:{i}", customer_id=convo.customer_id,
                                 subject="Re: your question", body=reply))
    return len(history) // 2
```

During turn `i` the order read is live: an order that changes mid-turn re-asks the model with the new row, as the child did. Once turn `i` seals, its order read, its transcripts and its tool results are not read by any live run. A new message appends to `events:`, the step re-runs, turns `0..i` are served from `once:` keys (one small string each), and only turn `i+1` runs. Per run the snapshot is the event list plus `i` replies: O(n) small values, not O(n²) child inputs, and the model ledger for old turns is deletable. The mail is declared outside the seal from the sealed reply, so it is a deterministic function of history and is stable across runs. Declaring it inside the thunk also works, since the seal carries it.

**S6.**

```python
class Running(BaseModel):
    cursor: str | None = None
    pages: int = 0
    totals: dict[str, int] = {}
    done: bool = False

    def add(self, p: InvoicePage) -> Running:
        totals = dict(self.totals)
        for inv in p.invoices:
            totals[inv.currency] = totals.get(inv.currency, 0) + inv.total_cents
        return Running(cursor=p.next_cursor, pages=self.pages + 1, totals=totals, done=p.next_cursor is None)


@wf.step
async def build(ctx: Ctx, req: StatementRequest) -> Statement:
    await ctx.sleep_until(month_end(req.month), name="month-closed")

    async def page(acc: Running) -> Running:
        return acc.add(await ctx.tool(list_page, req.customer_id, acc.cursor))

    final = await ctx.fold("pages", Running(), page, until=lambda s: s.done)
    lines = "\n".join(f"{c}: {cents / 100:.2f}" for c, cents in sorted(final.totals.items()))
    ctx.act(send_mail, Email(ref=ctx.key, purpose="statement", customer_id=req.customer_id,
                             subject=f"Your statement for {req.month}", body=lines))
    ctx.finish()
    return Statement(pages=final.pages, totals_cents=final.totals)
```

Per page: the tool answer lands, the step re-runs, `page(acc_k)` returns `acc_{k+1}`, the run declares seal `k+1` and, optimistically continuing, the tool call for page `k+2`. Seal `k+1` confirms, `fold:pages` changes, the step re-runs reading one key. Two runs per page, each with a constant-size snapshot, about 400 runs and 400 intent rows for 200 pages against 202 runs and 20,705 rows today. Pages are never refetched because each is a recorded result until its seal supersedes it. A crash on page 150 resumes from `acc_149` without touching pages 1 to 149, or their payloads, at all.

**S7.** `ctx.result` removes the dedupe-replay tool, and nothing else improves. A seal does not express "undo these if that fails". That is design C.

**Solves.** S5 (one case, linear cost, correct), S6 (linear, checkpointed), S2's policy problem, read-once in general, and it subsumes design A. **Does not solve** S7's compensation, the chargeback-cleared-after-reversal gap, shared-identity expiry, or the own-writes hazard (unchanged, still `Writes`).

**Costs.** One gate round trip per seal, so one subscription tick of latency per decision or per fold iteration. A new concept for authors, though it replaces three workarounds (child per turn, tool-instead-of-view, "put the history in the input"). Reads inside a confirmed seal are not reactive, by construction, and the paper's reactivity guarantee gains the clause "except keys read only inside a confirmed seal". Everything else in Section 6.2 of the paper holds: no lost invalidation (a seal is validated by recheck), compensation detected exactly (seals carry their effects), own writes (unchanged), provisional values never commit (`depends` holds the seal).

**Risks.** Sealing a read that should have stayed live is silent unless the author wrote `watch=True`. The gate as the commit path for internal effects makes the gate's throughput the seal throughput, which is fine for decisions and turns and may be slow for a fold with thousands of iterations (batching several iterations per seal is the author's knob). The late-declarer and cascading-abort rules that the own-writes plan worked out for effects must hold for seals too, and they do by construction only if `$seal` goes through the same `admissible` ladder rather than a shortcut. Nested seals are allowed and the inner commits first, which the gate also gives for free, but the test matrix grows.

## 6. Design C: revocability on actions, and sagas as groups

**Concept.** An action declares whether its effect is a state or an event (P4) by declaring an undo or not.

```python
@action("payments.refund", key=("order_id",), settle=timedelta(seconds=30), undo=reverse_refund, ...)
async def refund(args: Refund, idempotency_key: str) -> None: ...

@action("payments.reverse_refund", key=("order_id",), ...)
async def reverse_refund(args: Refund, result: None, idempotency_key: str) -> None: ...
```

An undo is an action whose arguments are the original's arguments and recorded result. When an effect with an undo is orphaned, the engine declares the undo as an effect of a generated `undo:<action>` workflow, through the gate, with the same business key semantics. Revisit handlers remain for custom compensation and are no longer needed for the common case. When an effect *without* an undo is orphaned, nothing is compensated and the orphan appears in an `irrevocable_orphans` view for an operator: the engine has detected that a decision was retracted after an irrevocable act, which under P4 is a bug in the workflow, and the author's fix is a seal around the decision.

A **group** is an ordered set of effects declared under one name that the step wants all of or none of.

```python
try:
    async with ctx.group("bookings") as g:
        for kind in ORDER:
            refs[kind] = await ctx.result(g.act(BOOK[kind], Booking(trip_id=trip.trip_id)))
except GroupFailed as e:
    ...
```

A failure raised out of the group body (an `EffectFailedError` from `ctx.result`) marks the group failed in the run's declarations. The engine treats the committed members of a failed group as orphans, and their undos run newest-first: the undo of member `j` is held until the undo of every member admitted after `j` has confirmed. One generated conjunct in `admissible`, keyed by the group's member order from the outbox's `admitted` timestamps. That is Garcia-Molina and Salem's saga [7] with the trigger the saga paper had (a later sub-transaction failed) added to the trigger the engine already has (the whole no longer wants it). Cancellation of a case unwinds every group the same way, which Restate gets today and mz-agents does not.

**An automatic variant** of P2 falls out of the same declaration: when an event effect (no undo) of a run commits, every read of the bound run that precedes the effect in program order and is not `watch=True` is frozen for the step, through `own_reads`, exactly as the own-writes freeze records `Writes` fields today. This gives commit-by-consequence with no marker. It is not recommended as the primary mechanism because program order is read off a run that may have branched differently from its successor, and because it freezes everything before the mail in `notify` including reads the author meant as live. A seal says what it covers. The variant is cheap to add later as a lint ("this step re-ran after its own irrevocable effect and changed its output") rather than as a freeze.

**Engine.** `actions` manifest gains `undo`. `outbox` has `result` (prerequisite). A generated `undo:<action>` virtual workflow with one step, cased by orphaned effects with an undo, like `revisit:` today. `intents` gains `kind = 'group'` with `val = {name, members: [effect_id...], failed: bool}`. `orphans` gains an arm: members of a failed group of a live run. `admissible` gains the newest-first conjunct for undo effects of one group. `irrevocable_orphans` is a view over `orphans` minus actions with an undo.

**S2.** The revisit handler is deleted. `refund` declares `undo=reverse_refund`. A chargeback after the refund orphans the refund and the engine reverses it. The flip-back gap closes halfway: when the flag clears, `decide` re-declares the refund, which is confirmed but has a confirmed undo. The engine should treat an undone effect as `superseded` for its declarer, so `ctx.confirmed` raises and the step can choose to re-issue with `supersedes=`. That is a one-row rule in `effect_status`. Without design B the policy problem remains.

**S5.** The reply mail is an event with no undo. If the author writes the single-step loop without a seal, a changed order re-derives an old turn, the step declares a different `reply:i`, the committed one is orphaned, and it lands in `irrevocable_orphans` with the step and the key named. The engine has told the author what to seal. With design B's seal nothing is ever orphaned. C alone does not fix the cost.

**S6.** Nothing to compensate until the statement mail, and no irrevocable effect until then. C alone does nothing for S6.

**S7.**

```python
BOOKING = {"key": ("trip_id",), "settle": timedelta(seconds=5),
           "idempotency": Idempotent(ttl=timedelta(hours=24)), "retry": Retry(max_attempts=5, backoff=timedelta(seconds=2))}


@action("travel.cancel_flight", **BOOKING)
async def cancel_flight(args: Booking, ref: str, idempotency_key: str) -> None:
    await travel.cancel_flight(ref, idempotency_key)
# cancel_hotel, cancel_car alike


@action("travel.book_flight", undo=cancel_flight, **BOOKING)
async def book_flight(args: Booking, idempotency_key: str) -> str:
    return await _book(travel.book_flight, args, idempotency_key)
# book_hotel, book_car alike


@wf.step
async def book(ctx: Ctx, trip: Trip) -> Booked:
    refs: dict[str, str] = {}
    try:
        async with ctx.group("bookings") as g:
            for kind in ORDER:
                refs[kind] = await ctx.result(g.act(BOOK[kind], Booking(trip_id=trip.trip_id)))
    except GroupFailed as e:
        await ctx.undone(e.group)     # optional: wait for the cancellations before mailing
        return Booked(trip_id=trip.trip_id, traveller_id=trip.traveller_id, refs={}, failed=e.action)
    return Booked(trip_id=trip.trip_id, traveller_id=trip.traveller_id, refs=refs)


@wf.step(after=book)
async def settle_trip(ctx: Ctx, b: Booked) -> str:
    mail = (Email(ref=b.trip_id, purpose="itinerary", customer_id=b.traveller_id, subject="Your trip is booked",
                  body=", ".join(f"{k} {b.refs[k]}" for k in ORDER))
            if b.failed is None else
            Email(ref=b.trip_id, purpose="not-booked", customer_id=b.traveller_id,
                  subject="We could not book your trip", body=f"The {b.failed} could not be booked."))
    ctx.act(send_mail, mail)
    ctx.finish()
    return mail.purpose
```

Three fewer action declarations than today is not available (an action is still one call to one target), but the dedupe-replay tool, the hand-written reverse loop and the ordering constant are gone. Cancel order is newest-first by the gate's own record. A cancellation that fails is a failed undo effect, which keeps its claim and waits for an operator, as today. Operator cancellation of the trip case unwinds the bookings with no code.

**Solves.** S7, S2's reversal without a handler, the flip-back half-gap, and it turns "retracted after acted on" into a mechanical classification. **Does not solve** S5's cost, S6, or read-once.

**Costs.** Nothing to reactivity. Two new declarations (`undo`, `group`) and one new view. Compensation is still semantic and still may fail.

**Risks.** The newest-first conjunct must handle an undo whose predecessor's undo is `unknown`: it should hold, and surface, not proceed. Groups across steps are not expressible and should not be (a step's declarations are its own). The automatic variant, if ever built, needs the program-order caveat above resolved.

## 7. Design D: strata by step

**Concept.** The stratum boundary at the step. `@wf.step(seal=True)` makes a step's output a fact that appears once: the step's first done run is validated and accepted like a finish, and from then on its reads are history and its output is fixed. Downstream steps read a base fact. This is the trigger "the next step starting" from the brief and the literal Datalog picture, with one stratum per step.

**S2** must be restructured so that the live part is its own step:

```python
@wf.step(seal=True)
async def decide(ctx, t) -> Outcome: ...          # model, policy, approval, refund. Fixed once done.

@wf.step(after=decide)
async def watch(ctx, o: Outcome) -> Outcome:      # live for 120 days
    if o.kind == "refunded" and need(ctx.read(payment_state, o.order_id, into=Chargeback)).open_chargeback:
        await ctx.confirmed(ctx.act(reverse_refund, Refund(order_id=o.order_id, amount_cents=o.amount_cents)))
        return out(o, "reversed")
    await ctx.sleep(CHARGEBACK_WINDOW, name="chargeback-window")
    ctx.finish()
    return o
```

The reversal is now a decision of the watching step, not a compensation. That reads well. But the pre-refund half of S2 ("if the chargeback opens before the refund, withdraw the approval") requires `decide` to react, so `decide` cannot be sealed until the refund has committed, and the step-level knob cannot say that. The author ends up splitting `decide` into a sealed `choose` and a live `apply`, which is design B with worse ergonomics and an extra step hop.

**S5** becomes one sealed step per turn, which steps cannot express because the step graph is static. It falls back to a child per message. **S6** has one step and no help. **S7**: `book` sealed, `settle_trip` live, compensation still hand-written.

**Verdict.** The boundary at the step is too coarse for S2 and too coarse for S5 and S6. It is worth having only as the degenerate form of a seal that covers a whole step body, which design B gives as `once` around the body. Not recommended as a separate mechanism.

## 8. Recommendation

Build design B with design C alongside, in this order.

1. The two prerequisites: action results, and deadlines per (case, step, name).
2. `ctx.once` as a `$seal` internal effect through the existing gate, with `watch=True` as the guard. This is the one new concept, and it fixes S5 and S6 outright, S2's read-once problem, and subsumes pinned reads (`ctx.pin` as sugar). It is also the "two tables": reads of now in `intents`, reads of then in the seal record.
3. `ctx.fold` as superseding seals with a max-k arm, for S6 and for every accumulator.
4. `undo=` on actions and `irrevocable_orphans`, which deletes most revisit handlers and makes "retracted after acted on" a classification the engine performs instead of a footgun.
5. `ctx.group` for sagas, which finishes S7.

Why B over A: A is B restricted to single reads, with the "absent pins forever" wrinkle that B avoids by making `need()` fail the thunk. Why B over the automatic variant of C: the marker names what it covers, and "nothing checks the rule" was the reviewers' loudest complaint about the current model. Why B over D: the step is the wrong grain, as S2 shows. Why keep live as the default: the two defaults fail differently, and the product's claim is the one that fails loudly.

What the model becomes, in the paper's five-sentence form, with one sentence added: *A step may name a sub-computation and seal it. The seal commits through the gate like any effect, its value becomes a fact that only appears, the reads that produced it are history, and the effects it declared stay owned.* Everything else in the five sentences is unchanged, including reactivity as the default.

## References

[1] H. T. Kung and J. T. Robinson. On optimistic methods for concurrency control. ACM TODS 6(2), 1981.
[2] H. Berenson, P. Bernstein, J. Gray, J. Melton, E. O'Neil, P. O'Neil. A critique of ANSI SQL isolation levels. SIGMOD 1995.
[3] J. M. Hellerstein. The declarative imperative: experiences and conjectures in distributed logic. SIGMOD Record 39(1), 2010. See also J. M. Hellerstein and P. Alvaro, Keeping CALM: when distributed consistency is easy, CACM 63(9), 2020.
[4] T. J. Ameloot, F. Neven, J. Van den Bussche. Relational transducers for declarative networking. PODS 2011.
[5] K. R. Apt, H. A. Blair, A. Walker. Towards a theory of declarative knowledge. In Foundations of Deductive Databases and Logic Programming, 1988.
[6] P. Alvaro, W. R. Marczak, N. Conway, J. M. Hellerstein, D. Maier, R. Sears. Dedalus: Datalog in time and space. Datalog 2.0, 2011.
[7] H. Garcia-Molina and K. Salem. Sagas. SIGMOD 1987.
[8] P. Helland. Immutability changes everything. CIDR 2015.
[9] U. A. Acar, G. E. Blelloch, R. Harper. Adaptive functional programming. POPL 2002.
[10] M. A. Hammer, K. Y. Phang, M. Hicks, J. S. Foster. Adapton: composable, demand-driven incremental computation. PLDI 2014.
[11] Y. Cai, P. G. Giarrusso, T. Rendel, K. Ostermann. A theory of changes for higher-order languages: incrementalizing lambda-calculi by static differentiation. PLDI 2014.
[12] J. E. B. Moss. Nested Transactions: An Approach to Reliable Distributed Computing. MIT Press, 1985.
