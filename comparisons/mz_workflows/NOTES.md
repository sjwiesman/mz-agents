# mz-workflows

Written against the SDK in this repository (`mz_workflows.sdk`, protocol 2) and its one-body API: a workflow is one `@wf.run` body that re-runs from the top when something it read changes, `@wf.step` functions are fixed once they return, and a case ends only when the body returns `ctx.end(value)` or the case is stopped. A plain return keeps the case live, with its value as the current outcome. Each effect is declared with `ctx.maintain` (held while declared, undone when a run stops declaring it) or `ctx.commit` (sent once per case and business key, a fact once sent), chosen by one question: if the reason goes away, should it be taken back? `endpoint.py` serves S1 to S7 from one `Endpoint`, and `s8_rollout.py` is the second version S8 deploys beside it. Running them needs Materialize, the mz-workflows runtime and a worker process serving the endpoint. The four Postgres tables are Materialize relations ingested by CDC (`support.orders`, `payments.payment_state`, `support.shipments`, `support.refund_policy`), declared once with `view(...)`. Tickets, trips, statements and conversations are cases started from code with `Client.start`.

Types: the SDK validates dataclasses as well as pydantic models, so `Ticket`, `Remedy`, `ChatMessage`, `ModelTurn` and `InvoicePage` from `common/services.py` are used as they are. A view's row is a pydantic model, and action args and step results are pydantic models where the shared types do not fit.

Lines of code exclude imports and blank lines. The first number counts comments and docstrings, the second does not. S2, S4 and S8 reuse `s1_refund.py` (the views, the refund, reversal and mail actions, `Choice`, the prompt, the mail templates, `ask_approval` and `resolve`), so their counts exclude those. `endpoint.py` is 37 / 31.

Verified: `tests/examples/test_comparisons.py` runs every scenario in a `Simulation` (real engine and runtime on a local Materialize, scripted observables, the model's among them, and actions) and asserts the outcome the scenario requires: S1 under the limit with a lost action answer and a runtime restart (one refund applied), approved, and timed out; S2 with a chargeback during the approval that then clears (the request leaves and re-enters the queue, the remedy is not re-asked), and with a chargeback after the refund (reversed once by the refund's declared undo, and refunded again when the flag clears); S3 delivered and late; S4 two tickets sharing one review and one refund; S5 two messages with an observable turn and a restart (no model call repeated, each reply sent once, an order change after a turn does not re-derive it); S6 with a restart halfway (no answered page fetched again); S7 booked, with the hotel failing (flight cancelled, car never attempted), and booked then stopped by an operator before departure (car, hotel and flight cancelled in that order); S8 with gold and standard customers waiting and finished cases beside them.

Email "exactly once" is at most once with an operator queue. `mail.send` is a `NotIdempotent` action: the gate admits it once and attempts it once. An attempt whose outcome is unclear becomes `unknown` and is never retried automatically.

## Scores

| Scenario | Before the one-body API | Now | Lines now | Lines before |
|---|---|---|---|---|
| S1 refund with approval | 2 | **1** | 103 / 82 | 112 / 89 |
| S2 react to a chargeback | 3 | **2** | 39 / 23 | 88 / 58 |
| S3 wait for a data condition | 2 | **1** | 33 / 25 | 46 / 35 |
| S4 shared review, deduplicated refund | 2 | **1** | 45 / 29 | 65 / 48 |
| S5 agent loop with observables | 3 | **2** | 49 / 38 | 73 / 53 |
| S6 200-page accumulation | 3 | **2** | 45 / 36 | 44 / 32 |
| S7 saga across three bookings | 3 | **1** | 49 / 39 | 79 / 67 |
| S8 code change, 1,000 waiting | 2 | **1** | 44 / 19 | none |
| Sum | 20 | 11 | | |

"Before" is the reconciled review's score for the step-chain implementation (S2 is 3 there, not the 2 this file once gave, for the three wrong behaviors listed under S2 below). Both line counts are taken the same way, from the files as they are and as they were. S1 holds what S2 to S8 share, so its count grew while theirs shrank.

## S1. Refund with approval

- **Difficulty:** 1
- **How it works:** The `choose` step reads the order and the payment state with `ctx.rows(view)[key]`, asks the model through an observable whose answer is a `Remedy` (`ctx.observe(choose_remedy, ...)`), and above `refund_policy.auto_limit_cents` awaits `ctx.approval(..., timeout=4h)`, whose `timed_out` outcome counts as declined. The body awaits the step, then maintains the refund with `await ctx.maintain(refund, ...)`, commits the outcome mail with `ctx.commit(send_mail, ...)`, and returns `ctx.end(outcome)`, which commits the refund. The idempotency key is the effect's ID, so a retry after a crash or a lost response reuses it.
- **Gaps and workarounds:** None the scenario hits. The model now sees `refunded_cents`: `choose` is fixed once it returns, so the refund changing that field later does not re-decide it. `choose` reads only that field of the payment row, so S2's chargeback flag, checked in the body, never re-asks the model while the step waits. A reviewer's "edited" answer is treated as a decline.
- **Mid-flight code change:** See S8.

## S2. React to a chargeback

- **Difficulty:** 2
- **How it works:** The body reads `open_chargeback` first. A refund is reversible for the 120-day chargeback window and final after it, so the body maintains it with `commit_after=120 days` and returns `"refunded"` without ending: the case stays live and keeps watching the flag. A chargeback before the refund makes the run return `"chargeback"` without reaching `choose`: the step's approval leaves the queue and the refund is withdrawn inside its settle window. A chargeback after the refund makes the returning run omit the refund. The refund declares `undo=reverse_refund`, so once it is confirmed the engine reverses it with no handler code. If the flag clears before the refund, the body reaches `choose` again, which kept its model answer and its approval request with any answer. If it clears after the reversal, the body maintains the refund again and the engine pays it again under the effect's next issue. The mails are committed, so the refunded mail sent before the chargeback is not sent again. Once the refund has been confirmed for 120 days it is committed, and a later chargeback only mails.
- **How the change arrives:** Postgres to Materialize by CDC, then through the engine's views to the runtime's `SUBSCRIBE`, then one invocation. On the order of a second, not measured against a real Postgres source. Nothing polls.
- **Gaps and workarounds:**
  - The author must know that returning is what withdraws. A body that parked in a long wait after changing its mind would hold the refund instead.
  - The case never ends by itself. It reads the payment row for as long as it lives, and `client.stop` ends it, undoing a refund not committed yet.
  - The customer can get two mails ("chargeback in progress", then "refunded", or the reverse), and an earlier mail stays in the `orphans` view though nothing is wrong. A flap shorter than the mail's settle window sends nothing.
  - Fixed by the one-body API: a lower policy limit no longer re-asks approval for a refund already made (the policy is read inside `choose`, which is fixed), the approval clock survives a flapping flag (deadlines are timer seals), and a chargeback that clears after the reversal is reported instead of showing `refunded`.

## S3. Wait for a data condition

- **Difficulty:** 1
- **How it works:** The body awaits the reship for its tracking number, then `await ctx.rows(shipments).until(tracking_no, delivered, timeout=7 days)`: a read of the row plus a named deadline. The waiting run wakes when the row changes or the deadline fires. `until` returns the row, or None at the deadline, and the body mails the survey or the apology.
- **What a waiting case costs:** No process, poll or endpoint memory. A pending run and a few intent rows, and the deadline is a temporal filter. An update to another tracking number does not wake the case.

## S4. Shared child work and deduplicated effects

- **Difficulty:** 1
- **How it works:** Inside `choose`, a refund over $200 awaits `ctx.child(fraud_review, customer_id, customer_id, timeout=1h, retain=30 days)`. The child is named by (workflow, key), so every ticket of the customer joins one review, and the review returns `ctx.end(verdict)`, which gives every parent its result. `retain=` expires the verdict 30 days after the review ends, so a later ticket starts a fresh one. A maintained refund's identity is (action, key fields, args), not the case, so two tickets that choose the same amount for one order declare one effect, admitted once. A committed effect's identity is its case, which is why the refund is maintained until each ticket ends.
- **Gaps and workarounds:**
  - Each ticket over the limit opens its own approval for the same refund.
  - Different amounts for one order are a conflict the gate holds for an operator, or `on_conflict="first"` admits the earlier one.

## S5. An agent loop with observables

- **Difficulty:** 2
- **How it works:** `ctx.each("turns", ctx.events("message"), init=[])` runs each user message as one iteration: the agent loop of up to eight model turns, `lookup_order` as a read of `support.orders` restricted to the customer, `track_shipment` as an `@observable`, and the reply mail keyed by (conversation, `reply:<index>`). Each iteration runs inline as a sealed scope of the conversation's case and is fixed once it ends, with the history so far as its state. Each reply is committed. The body ends the case on a `closed` event, or after 30 days without a new message: it sleeps under a timer named for the number of replies, so each reply starts a new one.
- **Gaps and workarounds:** A run reads the loop's checkpoint and only the messages after the newest sealed turn (`events_since:`), so the intent rows per message stay flat and no run reads the whole conversation (`tests/examples/test_cost.py`). Each iteration's seal holds the history as its state, so storage still grows with the square of the conversation's length. Each model or observable hop is at least one engine cycle, which is slow for interactive chat.

## S6. Paginated accumulation

- **Difficulty:** 2
- **How it works:** The body waits for the month to close (`ctx.sleep_until`), then runs `ctx.loop("pages", init=Running())`. Each iteration awaits `ctx.observe(list_page, customer, cursor)`, folds the page into the running totals it leaves as its state, and calls `it.stop()` on the last page. A sealed iteration is a checkpoint: the run for page 150 starts from the totals of page 149 and reads nothing of the pages before it. A crash at page 150 fetches nothing again.
- **Gaps and workarounds:** The runtime answers each page's observation inside the invoke loop and runs the case again at once, and the Sealer seals the iterations one run ended in one write. A page still costs a run, a result and a fresh read, about 0.4 s on the emulator, and every fifth page waits for the subscriptions. 200 pages took 95 s, 202 runs and 1,846 intent rows, against 133 s with every call answered between runs. `test_s6_linear` holds the rows per page constant and each page fetched once. The phase 16 target of 26.5 s is missed.

## S7. Saga across three bookings

- **Difficulty:** 1
- **How it works:** Each booking action declares its cancellation as `undo=`, with `undo_args` building it from the booking's reference. A booking can be cancelled until departure, so the body maintains each one in order, awaiting each for its reference. On `EffectFailedError` it awaits `ctx.undo()`, which cancels this case's confirmed bookings newest first, one at a time, then mails the traveller and returns `ctx.end(None)`. Once all three are booked it commits the itinerary mail, sleeps until `departs_at`, and returns `ctx.end(refs)`, which commits the bookings. A cancelled booking is `compensated`, and awaiting it raises `EffectUndoneError`, an `EffectFailedError`, so every later run reaches `ctx.undo()` again and finds nothing left.
- **Gaps and workarounds:** A cancellation that fails raises from `ctx.undo()` and fails the run, and the case waits for an operator. A booking whose outcome is `unknown` does the same.
- **Cancelling a booked trip:** `client.stop("s7_trip_saga", trip_id)`, or `mz-workflows stop`, before departure ends the case, and each booking's declared cancellation runs, newest booking first. No code in the workflow. After departure the bookings are committed and stopping undoes nothing.

## S8. The code changes while 1,000 cases wait

- **Difficulty:** 1
- **How it works:** Version 2 of S1 doubles the auto-approve limit for gold customers. Only `choose` changes. The author deploys `s8_rollout:ENDPOINT` (code version `comparisons-2`) beside version 1 with `mz-workflows deploy`, restarts the runtime, starts workers serving it, and runs `mz-workflows rollout plan s1_refund --to comparisons-2 --endpoint comparisons.mz_workflows.s8_rollout:ENDPOINT` (`client.rollout(..., plan=True, endpoint=...)`). The plan runs version 2's bodies in its own process for each waiting case and its `choose` step with the reads they recorded and writes nothing. For the scenario it reports 612 unchanged and 388 whose approval is withdrawn and whose refund is declared, no model asked again and no committed effect undone (`test_plan_counts`, scaled to 20 cases). `rollout apply` then moves the cases. Each re-runs on version 2 against what it recorded. The model is not asked again, because the prompt is unchanged. A gold customer's request leaves the queue and the body refunds. A request still over the limit keeps its fingerprint, so any answer and the deadline are kept. A finished `choose` is fixed, so no refund already made is re-decided. No version branch. The rule the author keeps is stable identities: the steps, effects, timers and approvals version 2 means to keep have the identities version 1 gave them, and `rollout plan` checks it by reporting what each waiting case would withdraw, re-ask or declare.
- **Guards:** `apply` refuses, writing nothing, when the plan shows a confirmed effect that the new code would orphan and its undo would run, unless `--force`. Every run records its assigned version, so cases started while one version served the workflow move too, and a single version replaced by a new code version (`deploy --replace`) re-runs every open case on it. A field added with a default to an action's args leaves effect IDs unchanged. A canary moves a case together with its steps.
- **Gaps and workarounds:**
  - The plan dry-runs the next run of each case, with the results of the steps it would finish. Work a case does only after a person or a model answers is not previewed.
  - A single version replaced by a new code version moves its cases without a plan. Deploy the new version beside the old one to preview it.

## Strengths

1. **Reacting to data other teams write is native.** In S2 and S3 a read is a subscription. A chargeback or a delivery written to Postgres reaches the waiting body through CDC with no polling, signals or CDC consumer. Withdrawing a pending approval or a not-yet-admitted refund needs no code.
2. **Decisions are fixed where they should be and live where they should be.** A step is live until it returns and fixed after, so S1's model may see the field its refund changes, S2's policy is read once, and S5's turns are never re-derived. The body around the steps stays reactive until it returns `ctx.end`, and each effect says whether it may be taken back (`maintain`) or is a fact once sent (`commit`).
3. **Effects are identified by content, return results and declare their undo.** The idempotency key is derived for you, equal effects from different cases collapse into one (S4), the result of an effect is a value the body awaits (S3, S7), and a saga is `try` plus `ctx.undo()` (S7).

## Pains

1. **Long sequential loops are slow.** S6 costs a run and a fresh read per page, and the runs per page and rows per run are constant, but 200 pages still take a minute and a half where a replaying framework takes seconds.
2. **One runtime, no failover.** The runtime is one process per engine schema. A restart recovers everything, but while it is down nothing runs, and several runtimes against one schema can invoke one case twice and call one model twice. A single version replaced by a new code version moves every open case without the rollout guard.
3. **Some rules still live in the author's head.** Returning withdraws and waiting holds (S2). Each effect needs the maintain-or-commit question answered, and a committed effect is named by its case, so tickets that should share one refund maintain it (S4). Code before a `ctx.each` loop must be cheap and reach the loop on every run (S5). An approval asked inside a step is listed as `<case>/<scope>`, as in `t-1/step:choose:<hash>`, with `scope` beside it, so a reviewer's tooling must map it back to the ticket.

## Reactive scenarios and interleavings (S9, S10, `REACTIVITY.md`)

Lines here are counted without imports, blank lines, comments or docstrings.

- **S9. Fan-out whose membership changes** (`s9_recall_hold.py`). `Workflow("s9_recall_hold", cases=recalled_orders)`: each stay of a row is a case, which ends when the row leaves. The hold is maintained and declares `undo=release`, so a case that ends by its row leaving has its hold released. The customer mail is committed and stays sent. An order recalled again is a new case, which holds it and mails again.
- **S10. An entitlement that tracks a policy** (`s10_gold_perk.py`). A case per customer, live until it is stopped. A gold run maintains the grant, and a run that returns without it has it revoked by its undo. A customer who returns to gold maintains the grant again, and the engine grants it again under the effect's next issue.
- **Verified:** `tests/examples/test_reactivity.py`, `test_reactivity_windows.py` and `test_reactivity_membership.py` place a change at each point of S2, S3, S9 and S10 and assert what reached the services.
- **What the interleavings show against mz-workflows:**
  - A flag that opens and clears inside a settle window sends nothing, where S2 read literally asks for a reversal.
  - A status that is `delivered` and then `lost` before the body runs is never seen as delivered.
  - S3's body returns `ctx.end` on `delivered`. A correction inside the survey's settle window stops the survey only if it lands before the engine seals the case. Both outcomes were observed.
  - Mail sent for a decision that is later revised stays sent.
  - An order recalled, released and recalled again with an identical row is held again (`test_f_recalled_again_with_the_same_row`): the new case maintains the hold, and the engine does an effect it undid again under the next issue.
- **S11. Dunning** (`s11_dunning.py`, 44 lines). `Workflow("s11_dunning", cases=unpaid)` over the invoices with no payment, so a payment ends the case. The body sleeps with `ctx.sleep_until` to each day of the policy, counted from the due date, commits a reminder at each, and maintains the suspension, whose `undo=reinstate` runs when the case ends. Verified by `tests/examples/test_reactivity_dunning.py`: paid between reminders, suspended then paid, and an edited schedule that moves a waiting invoice's next reminder, which the other three versions do not follow. A run that waits only for time is the case's decision until its deadline, so moving the suspension day after the account was suspended lifts the suspension until the new day (`tests/scenarios/test_rules.py`).
