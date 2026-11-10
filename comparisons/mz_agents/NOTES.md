# mz-agents

Written against the SDK in this repository (`mz_agents.sdk`, protocol 0). `endpoint.py` serves every workflow from one `Endpoint`. Running it needs Materialize, the mz-agents runtime and the endpoint process. The four Postgres tables are Materialize relations ingested by CDC (`support.orders`, `payments.payment_state`, `support.shipments`, `support.refund_policy`), bound with `wf.view`. Tickets, trips, statements and conversations are cases started from code with `Client.start`.

Types: the SDK validates dataclasses as well as pydantic models, so `Ticket`, `Remedy`, `ChatMessage`, `ModelTurn` and `InvoicePage` from `common/services.py` are used as they are. Pydantic models are defined only where the shared types do not fit: row projections (`Order` and `PaymentState` include the key column and `refunded_cents`, and a projection may name only readable columns), action args, and step outputs.

Lines of code exclude imports and blank lines. The first number counts comments and docstrings, the second does not. S2 and S4 reuse `s1_refund.py` (the refund and mail actions, `Outcome`, the prompt, the mail templates, `need`), so their counts exclude those. `endpoint.py` is 33 / 28.

Verified: the endpoint imports and its manifest builds. Throwaway `Simulation` runs on a local Materialize (real engine and runtime, scripted model, tools and actions) passed for every scenario: S1 under the limit with a lost `/act` response and a runtime restart (one refund applied), S1 approved and timed out, S2 chargeback during approval then cleared (the request left and re-entered the queue, the remedy was not re-asked), S2 chargeback after the refund (reversed), S3 delivered and late, S4 two tickets sharing one review and one refund, S5 two messages with a tool turn (no model call repeated), S6 200 pages with a restart at page 100 (200 fetches, none repeated), and S7 with the hotel failing (flight cancelled, car never attempted).

Email "exactly once" is at most once with an operator queue. `mail.send` is a `NotIdempotent` action: the gate admits it once and attempts it once. An attempt whose outcome is unclear becomes `unknown` and is never retried automatically.

## S1. Refund with approval

- **LOC:** 119 / 96 (includes the pieces S2 to S7 share)
- **Difficulty:** 2
- **How it works:** `decide` reads the order and the chargeback flag as view rows, asks `ctx.model(..., output=Remedy)`, and above `refund_policy.auto_limit_cents` awaits `ctx.approval(..., timeout=4h)`, whose `timed_out` outcome counts as declined. It then declares the refund with `ctx.act` and awaits `ctx.confirmed`. The idempotency key is the effect's content-derived ID, so a retry after a crash or a lost response reuses it. `notify` declares the mail and calls `ctx.finish()`. An `on_effect_failed` handler re-issues a refused mail once, an hour later, with `supersedes=`.
- **Gaps and workarounds:**
  - The model never sees `refunded_cents`, although `llm.remedy` takes the whole `PaymentState`. The refund changes that field. After the refund `decide` must run again to read its outcome, and it would then build a different prompt, miss the memo, possibly get a different remedy and stop declaring the refund, which the engine treats as unwanted. The documented rule today is that a decision must rest only on facts its own effects leave unchanged. Nothing enforces it. The planned own-writes freezing (`docs/plans/2026-11-06-own-writes.md`, option C) would let the step read the field.
  - A reviewer's "edited" answer is treated as a decline. Accepting it is a few more lines (`Remedy.model_validate(decision.edited)`).
- **Mid-flight code change:** If the limit is the data in `refund_policy`, the author updates the row and deploys nothing. Every waiting `decide` read it, so all 1,000 re-run within seconds. Cases now under the limit drop their approval request and refund after the settle window. Cases still over it keep the same request, because its identity is its material (order and amount), not its position. If the limit *logic* changes, the author deploys the endpoint with a new `code_version` and calls `Client.rollout(wf, live="v2")`. Each case re-runs its steps from the top on the new code. There is no history to replay, so no replay-compatibility rule and no version branches. Model calls replay from the ledger while their prompt is unchanged, approvals keep their answers and requests while their material is unchanged, and the four-hour deadline is carried over. The cost is in what the change touches: rewording the prompt re-asks the model for all 1,000 cases, and any that come back with a new amount open new approval requests. `rollout(..., drain=True)` keeps started cases on the old version instead, which needs the old endpoint kept running.

## S2. React to a chargeback

- **LOC:** 93 / 64
- **Difficulty:** 2
- **How it works:** `decide` reads `open_chargeback` first. Every read is a recorded premise, so when the CDC'd row changes the engine marks the run stale and invokes the step again. Before the refund is admitted, the re-run returns `chargeback` and no longer asks for approval or declares the refund: the approval leaves the queue as soon as the run is marked stale, and the refund is withdrawn inside its 30 second settle window. After the refund is admitted, the refund the step stopped declaring goes to the `@wf.revisit(decide)` handler, which waits for the refund's outcome (it may still be executing) and calls `reverse_refund`. If the flag clears first, the re-run asks for the same approval: same material, same request, and an answer already given still counts. The remedy is not re-asked because the flag is checked in code and kept out of the prompt.
- **How the change arrives:** Postgres to Materialize by CDC, then through the engine's incrementally maintained views to the runtime's `SUBSCRIBE`, then one invocation. Latency is the CDC lag plus a view update plus one step run, on the order of a second. I did not measure it against a real Postgres source. Nothing polls and a waiting case costs nothing while the row is unchanged. The payments system is not touched.
- **Gaps and workarounds:**
  - The case must stay open for the chargeback window, because a finished case's reads stop counting. `notify` sleeps 120 days. During that window every premise of `decide` stays live, not just the flag. If `refund_policy` is lowered, `decide` re-runs and asks a reviewer to approve a refund that was already made, and a decline or timeout then reverses it through the revisit handler. There is no way to read a view row once and pin it. The workaround the SDK allows is to read the policy through a `@tool` without `fresh_for`, whose answer is kept for the life of the case, but that means not reading the table as a view.
  - A flapping flag restarts the approval clock. Deadlines are carried only from the immediately previous run (`runtime/invoker.py`), and the run that returned early on the chargeback did not read the approval's race key. I confirmed this from the code, not in the simulation.
  - The customer can get two mails ("chargeback in progress", then "refunded", or the reverse). The mail is keyed by outcome, so the second is a new effect rather than a conflict. The earlier mail stays in the operator's `orphans` view although nothing is wrong. A flap shorter than the mail's 10 second settle window sends nothing.
  - Not handled: a chargeback that clears after the reversal. `decide` declares the original refund again, which is already confirmed, so the case reports `refunded` while the money was reversed. Detecting it would mean reading `refunded_cents`, which the own-writes rule forbids.

## S3. Wait for a data condition

- **LOC:** 55 / 40
- **Difficulty:** 2 (the wait itself is 1. The reship's tracking number is the hard part.)
- **How it works:** `follow_up` reads the shipment row and, unless it is delivered, awaits `ctx.sleep(7 days)`. The pending run has two premises: the row and the timer. Whichever changes first re-runs the step. It checks the row before the timer, so a delivery and the deadline arriving together resolve deterministically, and `ctx.finish()` stops any later re-run.
- **What a waiting case costs:** No process, poll or endpoint memory. A pending run row and a few intent rows in the engine's tables, plus their share of the indexed engine views in Materialize. The timer is a temporal filter (`mz_now() >= fire_at`), not a scheduler. A carrier update for an unrelated tracking number does not wake the case. I did not measure bytes per case.
- **Gaps and workarounds:** The runtime discards an action's return value. The outbox has no result column, and a step only learns that an effect was confirmed, although the `@action` docstring says the return value "is recorded". So the tracking number `carrier.reship` returns never reaches the step. The workaround is a `@tool` that replays `carrier.reship` with the reship effect's idempotency key, assuming the carrier answers a duplicate key with the original result within its dedup window. If the carrier treats it as a new request, the customer gets a second parcel. Alternatively the step could wait for the new number to appear in `support.orders`, but the step that reshipped must not decide on a field its own action changes.

## S4. Shared child work and deduplicated effects

- **LOC:** 65 / 48
- **Difficulty:** 2
- **How it works:** Above $200, `decide` awaits `ctx.child(fraud_review, customer_id, ...)`. A child case is named by (workflow, key), so the first ticket that needs it starts it and the others join and wait for the same result. The refund needs nothing: an effect's identity is (action, key fields, args) and is not scoped to a case, so two tickets that decide the same amount for one order declare one effect, admitted once under one idempotency key. The second ticket sees it confirmed. The simulation showed one review model call and one refund for two tickets.
- **Gaps and workarounds:**
  - The review is keyed by customer forever, so a ticket next year reuses this year's verdict. Keying by period instead splits concurrent tickets at the boundary. Ending it needs a key the spec does not give.
  - `ctx.child` has no timeout and there is no race or first-of primitive. A review that fails or hangs blocks every open ticket of that customer. Only approvals and confirmations take a timeout.
  - Different amounts for one order are a conflict that the gate holds for an operator (`Client.resolve_conflict`). That is a safe default, but each ticket asks the model separately, so with a non-deterministic model a conflict is the likely outcome.
  - Each ticket over the limit opens its own approval for the same refund.

## S5. An agent loop with tools

- **LOC:** 73 / 53
- **Difficulty:** 3
- **How it works:** A conversation is a case and each user message is an event (`ctx.events("message")`). `converse` re-runs on every event. For each message it awaits a child case `s5_turn` keyed `<conversation>#<index>`, passing the history so far. The child runs up to eight model turns. `lookup_order` is a `ctx.read` of `support.orders` (restricted to the customer's own orders), `track_shipment` is a `@tool`. The child declares the reply mail keyed by (conversation, `reply:<index>`) and finishes. Model and tool calls are memoized by content within the case, so replays never repeat them.
- **Gaps and workarounds:** The shorter design, one step looping over all messages as in `examples/assistant`, is unsafe once a tool is a live view. An order changing between messages would re-derive every earlier turn with the new row, ask the model new questions, and declare different replies for turns already answered. Those are conflicts held for an operator. A child per message is the workaround: a finished case's reads no longer count, so its turn is fixed. The costs are a case per message and a child input that carries the whole history, so storage grows quadratically with conversation length. During a turn the order read is still live, so an order changing mid-turn makes the turn re-ask the model (a new question, not a repeat). The conversation never finishes because the spec gives no end signal.

## S6. Paginated accumulation

- **LOC:** 44 / 32
- **Difficulty:** 3
- **How it works:** One step waits for the month to close (`ctx.sleep_until`), then loops: `await ctx.tool(list_page, customer, cursor)`. Each unanswered page ends the run. When its answer is recorded the step re-runs from the top, replays every earlier page from the ledger, and re-folds the totals. The accumulator is never stored. It is recomputed from recorded answers, so a crash at page 150 refetches nothing.
- **Gaps and workarounds:** The cost is quadratic. Run *k* replays *k-1* recorded pages, and each invocation's snapshot carries every key the previous run read, including all earlier page payloads. The simulation's 200-page run (20 invoices per page, local Materialize) recorded 202 runs with 20,705 intent rows and took 149 seconds, about 0.7 s per page throughout. At that size the per-run overhead dominates. With large pages the snapshot size would dominate (200 pages of 20 KB is 4 MB on the last invocation and about 400 MB across the case). There is no way to checkpoint an accumulator: a step's only memory is its recorded calls, steps are static so pagination cannot be split across them, and a child per page means 200 nested cases. Stale runs are pruned only when maintenance runs.

## S7. Saga across three bookings

- **LOC:** 90 / 73
- **Difficulty:** 3
- **How it works:** `book` declares one booking, awaits its confirmation, recovers its reference, and only then declares the next. Each await ends the run and the next run replays the confirmed ones. On `EffectFailedError` it returns the references made so far and which booking failed. `settle_trip` cancels them newest first, awaiting each cancellation before the next, then declares the failure or itinerary mail.
- **Gaps and workarounds:**
  - Action results are discarded (see S3), so the booking references `cancel_*` and the itinerary need are recovered with a `@tool` that replays the booking under the effect's idempotency key, assuming the provider answers with the original reference for 24 hours.
  - The framework's compensation hooks do not fit. A revisit handler fires when a step stops declaring an admitted effect, but a later failure does not make the step stop declaring the earlier bookings, and the handler receives the effects unordered. `on_effect_failed` sees only the failed effect, not what the saga already booked. Compensation is plain step code.
  - Step outputs are stored as jsonb, which sorts object keys, so the booking order in a returned dict is lost. The reverse order comes from a constant.
  - A cancellation that fails, or a booking whose outcome is `unknown`, fails the run, and the case waits for an operator.
  - Six action declarations, because an action is one call to one target.

## Strengths

1. **Reacting to data other teams write is native.** In S2 and S3 a read is a subscription. A chargeback or a delivery written to Postgres reaches the waiting step through CDC with no polling, signals, CDC consumer or change to the writing system. Withdrawing a pending approval or a not-yet-admitted refund needs no code, because the re-run simply stops asking.
2. **Effects are identified by content and pass through a gate.** The idempotency key is derived for you. Equal effects from different cases collapse into one (S4), conflicting ones are held for a person, settle windows absorb flapping decisions (S2), and a lost response after a crash was retried under the same key and applied once (S1).
3. **Code and policy changes reach waiting cases without replay constraints.** Calls are memoized by content, not position, so new code re-runs against the ledger. A change to a policy row re-decides 1,000 waiting cases with no deploy (S1).

## Pains

1. **Every read is a premise until the case finishes, and you must reason about fixed points.** The model cannot see `refunded_cents` (S1). A policy change during S2's 120-day chargeback window re-asks approval for a refund already made and can reverse it. A live tool view forced S5 into a child case per message. None of this is checked: the rules are documentation (own-writes) or discovered by tracing re-runs. There is no read-once for facts that should be pinned at decision time.
2. **Action return values are discarded.** S3 and S7 need what the target returned (a tracking number, booking references). The workaround, replaying the call through a tool under the same idempotency key, depends on the provider's dedup behavior and contradicts the `@action` docstring.
3. **Sequential and long-running control flow is awkward.** Replay from the top makes S6 quadratic in pages. Sagas get no help from the compensation hooks (S7). There is no timeout on `ctx.child` and no race primitive other than a timer paired with a premise (S4).
