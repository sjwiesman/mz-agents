# Final decisions over shared state

**Proposal, with an executable Materialize reference.** Keep the current SDK and runtime during the experiment. Give a pure computation a second possible scope for its seal. A private step remembers one answer for its caller. A published decision binds an answer to a business key and makes it available as a permanent input to other computations. Any constraints on publishing that answer must pass in the same resolver ticket.

For [Tyco's trade booking application](https://blog.tycoworks.com/p/durable-execution-trading-workflows), use **ordered batches per symbol**. Compute a bounded set of decisions in an indexed SQL view, seal the entire set atomically and derive the book from the winners. Let approvals and expiration compete for one permanent answer per pending trade. This preserves admission priority, avoids a round trip per trade under contention and requires no application journal.

## What the application promises

The [trade machine](https://github.com/tycoworks/positions-app/blob/v3/backend/trades.ts) protects one lifecycle. The [limit gate](https://github.com/tycoworks/positions-app/blob/v3/backend/limits.ts) serializes checks on a symbol. The [SQL](https://github.com/tycoworks/positions-app/blob/v3/model/views.sql) already computes the accounting. Keep the SQL-facing positions, requests and limits API for tycostream. Replace the write path with the following facts.

| Binding | Created by | Contents |
| --- | --- | --- |
| Request per trade ID | Trusted ingress | Immutable signed quantity, symbol, identity of requester and original request timestamp |
| Admission per trade ID | A successful decision proposal | Booked, rejected or pending, evaluated price, applicable rule values, original admission timestamp |
| Answer per pending trade ID | First eligible reviewer or timer ticket | Vote or timeout, original native timestamp and reviewer provenance where applicable |

An unresolved request is visible as Requested. Only successful admissions count toward the book. An accepted pending trade holds capacity immediately, even before its workflow runs again. Booking, rejection and expiry are terminal. An approved hold becomes a booked quantity in the same view update. A denial or expiry removes the hold. No ordering or cleanup of two provider calls can leave a gap between release and booking.

Use the first closed request body for an ID. A retry with that body reads the existing status. Report a different body as a conflict. Validate quantities, supported symbols, rules and authentication at ingress. Treat temporary loss of price readiness as blocked. Authorize an answer against the immutable pending admission, including the reviewer policy. In the reference these are trusted writer preconditions. The fixtures use integer money, positive prices, one book and no identities. A real schema should include the book in every shared key and use exact amounts with an explicit scale.

**Priority.** Within a symbol, order unresolved requests by their original native timestamp and ticket. The ticket breaks ties within a timestamp. This defines priority at acceptance into Materialize, independent of HTTP arrival, worker speed and retry order. Only admission is ordered. A pending trade never blocks the next check. Disjoint symbols can publish concurrently. The application can acknowledge submission immediately and stream the eventual decision. Its Requested view may contain several waiting requests. The [original tests](https://github.com/tycoworks/positions-app/blob/v3/test/book-trade.test.js) also inspect Restate internals and expect a later queued request to stay unwritten. For that presentation, filter waiting rows from the UI. Preserve blind ingress.

**Pricing.** Use the mark and rules at the successful admission pin for a batch. Require their resolver versions to remain unchanged through the ticket's position in the closed order. The source app captures a price during request insertion inside its serialized check and reads limits separately. The proposed single cut removes the interval between those reads. A new quote before admission can invalidate a candidate. A later quote cannot reprice an admission. Record the rule identity and quote used in the permanent result for audit. The reference stores the decision, price and wait time.

**Risk policy.** Follow the source's admission-time test. With limit L, booked signed quantity Q, current mark P and pending buy and sell notionals B and S at their admission prices, the two available amounts are

```text
buy  = L - Q × P - B
sell = L + Q × P - S
```

Compare a request's positive absolute cost with its own side. Equality fits. Only a cost strictly above the approval threshold needs approval. A trade reducing exposure can pass even when the other side has no room.

This policy does **not** bound marked exposure at all times. The reference books −20 shares, reserves +60 at price 2 under a limit of 100, then moves the mark to 3. Approval results in +40 shares worth 120. If approval itself must satisfy the current limit, bind the timely vote first, then issue a separate guarded conversion decision against the current book, subtracting its own hold before checking the replacement. Specify refusal or renewed review on failure. Market movements alone can still take exposure outside a limit. Keep those alerts reactive. Do not silently change the original policy.

## What generalizes from step

[Current step replay](../../src/mz_workflows/sdk/worker.py) checks the owner, function and encoded arguments. On a miss it proposes a completed child. The [delivery gate](../../src/mz_workflows/runtime/sql/requests.sql) rechecks authority after reservation and copies the answer locally. A [previous experiment](2026-12-14-freezes.md) demonstrated two hazards of merging those phases. An application change can be invisible to the resolver, and an earlier unpublished producer can invalidate a consumer in the same closed batch. Keep that existing delivery contract.

| Property | Private step | Published decision |
| --- | --- | --- |
| Identity | Owner, helper, arguments | Decision name, business key including any generation |
| Source | Completed read-only helper | Certified candidate from a pinned view or pure root |
| Validation point | Fresh delivery read | Serial position of the entire winning ticket |
| Consumers | Owner replay | Indexed projections, workflows, external readers |
| Persistence | Reused for that call | Survives withdrawal, changed inputs, retries and checkpointing |

The shared operation is to **bind a value once**. Finalizing a root requires a stable identity independent of its changing evidence. Putting the available balance in a step's arguments would create another identity every time the balance changed. Publishing the current workflow return would let a later withdrawal erase a trade. Freezing the whole workflow would also strand maintained effects.

Keep the boundary narrow. A decision finalizes a pure result. A reactive workflow can read it, maintain a review item, or commit an external notification by trade ID. Only a published winner authorizes that work. External outcomes are still governed by provider receipts. A decision never freezes a collection of effects or turns an unresolved provider call into success.

### Proposed surface

Start with a runtime adapter for an indexed candidate view. Give it a static, deployment-owned mapping from one candidate group to result keys and validation keys. The trading example needs zero Python business logic. A worker can later supply the same typed output when the decision needs Python. Illustrative syntax for that second stage follows.

```python
@app.decision(over=checks, guard=book_by_symbol)
async def admission(ctx: Ctx, row: Check) -> Admission:
    if row.cost > row.room:
        return Admission.reject(row)
    return Admission.accept(row, pending=row.cost > row.threshold)
```

Here `checks` is keyed by the immutable trade ID. `book_by_symbol` is a registered validation contract selecting the symbol's shared version, quote and rule versions and answer generation from the pinned input. It is part of the trusted application schema. The runtime derives keys from that schema. A worker can supply only typed values for the authorized driver. The single-row example requires the baseline guard and an oldest-request driver if priority matters. For the ordered batch the SQL projection supplies all results at once.

Treat this spelling as provisional. It introduces no new imperative context call. First use existing indexed views to read final results through `ctx.rows`. A separate permanent relation under the prefix layer allows those views to exist **before** the graph adapter is installed. It also avoids a SQL deployment cycle through `workflow_outputs`. Keep ordinary workflow returns live. If two applications can share the adapter contract, add the pure-root registration as sugar over it. Do not expose raw conflict keys, unbounded counters, proposal tickets or sequence numbers in Python.

Initially permit only immutable inputs and indexed projections over resolver-owned facts with declared coverage. Include absence, all writers that can change a predicate, and insertions into aggregate groups. Guard the symbol even when no prior position exists. Reject unsupported graphs at deployment. An untracked CDC price, arbitrary live child, observation TTL, or clock predicate is insufficient evidence for a permanent decision. Pin a separately authorized immutable fact first or keep the computation reactive. Never infer coverage merely from the rows returned by a query.

## Admission experiments

[McSherry's transaction model](https://github.com/frankmcsherry/blog/blob/master/posts/2025-04-27.md) separates writing an intent from determining whether it commits. The [installed resolver](../../src/mz_workflows/runtime/sql/prefix.sql) already provides the necessary all-or-nothing tickets and closed ordering. The [reference views](../../tests/reference/booking.sql) consume indexed heads and cumulative totals. The [test adapter](../../tests/engine/test_booking.py) constructs proposals from one indexed read including the published prefix. All three modes share the following rules.

1. Submit requests with a fresh ticket and pin zero on the request key. A later binding conflicts even after compaction. The trusted adapter proposes an admission only for a closed request without an admission at its pin. Writing the admission key guards that absence. A new attempt must always get a fresh ticket.
2. Read the market key in each proposal. Publish the mark and rule changes through that same key. In production bind ordered feed revisions and avoid replacing a newer revision with a delayed older one. A losing market update must reread and retry if still applicable.
3. Guard every admission, including denials, against earlier answers for the symbol. The experiment uses an existing quota lane as a monotone generation. Each answer adds one. A zero-unit charge with ceiling equal to the observed total asserts that no answer intervened. A trusted answer binds its trade key at pin zero and increments that generation atomically. The reference assumes fewer than 2⁶³ answers per symbol. Replace the artificial ceiling with an explicit unconditional increment or prove a domain bound before generalizing.
4. A stale proposal leaves every key untouched. Its request remains eligible. A surviving business denial permanently settles the request. Retrying a denied trade requires a new business ID. Never run two different admission policies against the same book without a common conflict contract.

### A. One ordinary write per symbol

Every fitting admission writes a symbol version. A denial reads that version. All fitting proposals from a common pin contend, even when they would jointly fit. Denials may share a pin. Use this as the simple serializable baseline. Request priority still requires scheduling the oldest request first. OCC by itself orders successful attempts.

### B. Independent capacity checks

Use a monotone total of gross admitted costs on each side, alongside the existing answer guard. A fit charges its own side by cost with ceiling equal to gross total at the pin plus available room at the pin. Earlier same-side admissions consume room. Earlier opposite bookings can only increase it, and pending opposite trades leave it unchanged. The test can conservatively retry a fit. It cannot spend room twice under these assumptions.

A denial uses a zero charge against the observed **opposite** total. An earlier opposite booking might free enough capacity to admit the trade. An earlier same-side admission cannot make a denial fit. Pending opposite trades can cause unnecessary retries. Every answer invalidates both sides, including denials, since it can release a reservation or transfer it at a different mark. Counters never need refunds. The accounting views supply the new room at the next pin.

**Counterexample to priority equivalence.** At price 1, with limit 100 and approval threshold 40, submit +40, +40, +40, −40. In request order the third buy fails. With independent lanes the first two buys and the sell win together. The third buy retries against net +40 and succeeds. Both histories are serializable. The final book differs. Use this optimization only where any valid serial order is acceptable.

### C. Ordered SQL batch, recommended for this application

The [batch view](../../tests/reference/booking_batch.sql) limits each symbol to the earliest 32 unresolved requests before numbering them. [Mutual recursion](https://materialize.com/blog/recursion-in-materialize/) passes two remaining balances from one position to the next. A denial passes balances through unchanged. A hold consumes one side. A booking consumes one side and credits the other. The recurrence starts at the current indexed book and has a strictly increasing position. Completed trades enter through the starting balances. The recursive input contains only unresolved requests.

Publish every result in the window in **one** ticket with the baseline symbol write, market read and answer guard. An earlier winner on any dependency discards the whole window. New requests can only extend a closed request prefix. Concurrent attempts for the same window conflict on the symbol and result keys. A partial window may publish before it fills. Its successor starts from the newly derived book, including unresolved holds. SQL sees the full window at once, so positions in that window need no public sequence.

By induction over the positions, each row sees exactly the balances a sequential check would see at that mark. A successful ticket leaves those initial balances and rules valid at its serialization point. Induction over winning windows then gives request-order admission with intervening resolutions and marks ordered between windows. The shared timestamp and mark within one batch are part of this contract. A new quote or answer cannot split an already winning batch. A hot market can invalidate a whole window repeatedly. Bound the window, test smaller sizes under churn and measure starvation before adopting it. The bound limits recursive depth, with no corresponding guarantee about the work of maintaining the top 32 over a large backlog.

## Approvals and expiry

Use one answer slot for each immutable pending admission. Approval and rejection are direct blind writes after authorization. An indexed [temporal filter](https://materialize.com/docs/sql/functions/now_and_mz_now/) issues timer work when the original admission timestamp plus the frozen wait is reached. The runtime appends a timeout ticket even if the order feed is otherwise idle. The timer needs no Python business code. A workflow that also has reminders or escalation can use `ctx.sleep_until` for those independent tasks.

The effective decision depends on the **winning answer's original native timestamp**. The applicant's clock, reviewer payload, worker delivery time and assignment publication time have no authority.

| Closed winner | Outcome |
| --- | --- |
| Approval strictly before the deadline | Booked |
| Rejection strictly before the deadline | Rejected |
| Any answer at or after the deadline | Expired |
| No answer yet | Pending, including while a timeout is in flight |

Never accept an early timeout. Only the trusted due projection can supply one. Use the same Materialize time domain for both the due check and native assignment. Publish whole timestamps only when [subscription progress](https://materialize.com/docs/sql/subscribe/#progress) has passed them. An earlier vote waiting in the relay therefore beats a later timeout. Two simultaneous timely votes are ordered by ticket. A late vote may itself establish expiry before the timer runs. Resolving a trade invalidates potentially stale admissions on that symbol atomically. An answer and a batch at the same timestamp are ordered by ticket, so a batch before an expiry can still see its hold. This can delay reuse until a timeout is accepted. Exact release by wall-clock time would be a different requirement.

There is no separate replay log or persistent per-stream ordinal. The runtime still uses its internal closed prefix, immutable winners, and checkpoint. Keep one request, one admission and at most one answer with original timestamps per trade. Keep the latest market and symbol versions and cumulative counter totals. Retire whole losing proposals and superseded checkpoint data through normal maintenance. Retries use the permanent binding when individual verdicts have been retired. Retained state grows with trade count. Retaining every attempted interaction for audit would be additional application data.

## Evidence and reproduction

Run the [research suite](../../tests/engine/test_booking.py) with a local Materialize. The fixture creates and drops isolated databases. There is no change to the deployed engine, SDK or formal semantics.

```sh
MZ_REQUIRED=1 uv run pytest -qs tests/engine/test_booking.py
```

The deadline and guard fixtures inject synthetic native timestamps for exact races. They exercise earlier market changes, same-timestamp release before denial, a permanent rejection after release, the opposite-side guard, threshold equality, deadline equality, late responses, the mark change example, duplicate bindings and stale proposals through the installed checkpoint and maintenance path. A separate live timer test uses `SUBSCRIBE due_trades` during an idle prefix. A timeout invalidates a two-trade batch including a stale denial. The other symbol publishes in the same timestamp. The fresh batch admits both trades.

The wave comparison runs the installed prefix resolver and a live ordering subscription on v26.47.0. Every unresolved candidate is attempted once per round from a common pin. In ordered mode one ticket covers at most 32 decisions. Tied requests use deterministic ticket names and reverse insertion order. The test checks the resulting decisions after every round against a Python serial fold in winner order. Ordered mode also checks the exact original prefix. The 35-request case deliberately submits a duplicate first window. The checks cover specific schedules and a seeded mixed batch. They do not prove equivalence for every interleaving.

| Requests at one symbol | Ordinary OCC rounds / proposals | Independent lanes | Ordered SQL |
| --- | ---: | ---: | ---: |
| 20 buys, including a denial followed by smaller fits | 19 / 207 | 2 / 22 | 1 / 1 |
| 32 mixed buys and sells | 21 / 409 | 5 / 87 | 1 / 1 |
| 4 requests demonstrating priority | 3 / 9 | 2 / 5 | 1 / 1 |
| 35 across a window boundary with one duplicate | | | 2 / 3 |

One local sample for the 20 buys took 3,814 ms, 481 ms and 327 ms respectively. The 32 mixed requests took 4,534 ms, 1,381 ms and 365 ms. Timing starts after submitting and publishing the requests. It includes candidate reads, blind submission, relay closure, status reads and assertions. It excludes deployment, steady-state maintenance, WebSocket execution, external calls and UI delivery. A grouped proposal still writes a row per result. Treat the counts as evidence for reduced retry work. Single samples from synchronized bursts cannot establish production throughput or latency.

## Implementation gates

1. **Specify the contract before exposing it.** Add a serial reference for request binding, priority, admission, votes, expiry and compaction. Extend `formal/MODEL.md`, Lean and TLC alongside any installed semantic change. Prove that closed result keys never change, a losing group leaves no footprint, balances agree with the serial fold, unrelated symbols commute and an earlier eligible vote cannot lose to expiry. Include negative cases dropping the answer guard, the negative decision guard, a market read, window atomicity and original timestamps.
2. **Wire the SQL adapter first.** Install typed application projections after prefix bootstrap, before graph installation. Permit one policy per book. Index candidate windows by symbol and position, final results by trade ID, and timer work by deadline or trade ID. Subscribe to keys, reread the full group and prefix at one pin, and append a fresh ticket through the existing writer. Include the last attempted ticket in the hint identity so a loss with unchanged candidate bytes schedules a retry. Validate complete group shape and access permissions in the runtime. Replace fixture scans with keyed lookups. Reject unguarded definitions. No new worker connection to Materialize.
3. **Exercise end to end.** Bind request IDs and authenticated answers through a thin ingress adapter. Drive the existing trade grid from indexed views. Cover malformed input, duplicate and conflicting submissions, unauthorized votes, late timers, delayed relay publication, competing batches and rejections that stay final. Randomize mark and rule changes, arrivals during compaction, and tie order. Compare final views with the independent serial model after every closure. Port the business assertions in the upstream suite. Runtime restart, external venue execution and version upgrades remain outside this experiment.
4. **Measure before choosing the default window.** Rotate sizes 1, 4, 16, 32 and 64, including idle single requests, thousands of waiting requests, many independent symbols, one hot symbol and price updates faster than a worker round. Measure useful decisions per second, p50 and p99 time to decision, oldest waiting age, invalidated rows per winner, peak arrangement memory, checkpoint cost and no-progress intervals. Inspect query plans for keyed reads. Reject the optimization if it sacrifices priority, permits starvation under the target workload or makes low-load latency unacceptable. Benchmark an unchanged ordinary step alongside it.
5. **Generalize only what transfers.** Try inventory allocation with per-SKU reservations and no trading concepts. If the same trusted contract works, add a typed decision registration and indexed result reader, with protocol tests for unauthorized keys, null results, withdrawal and reuse. Keep the one-shot result mechanism separate from accounting policy. Retain ordinary steps for private answers and normal effects for provider work. Revisit the claims example only after a first-binding projection can supply its full contract.

The recommended next change is a SQL-only ordered admission adapter and a model of its validation boundary. Keep the independent-lane variant as a comparison for workloads that allow reordering. There is no evidence here that a general instruction journal, a new state machine API or a global transaction context is needed.
