# One admission rule for capacity, budgets and state machines

**Design with a working prototype.** Replace capacity admission, local allocations and budgets with one set of balances and one rule that decides who may move them. A policy yields what must be true and what changes. The engine tests it against current facts and balances at the cut where it decides. Nothing in the installed runtime changes yet.

The prototype is [decide.ddp](../../research/ddir/decide.ddp), [ledger.ddp](../../research/ddir/ledger.ddp) and a [Python API](../../research/ddir/ledger.py). The [tests](../../research/ddir/test_ledger.py) restate the examples in [Beyond IVM](https://github.com/frankmcsherry/blog/blob/master/posts/2026-11-20.md) as policies. Most of the blog's programs decline every request on an account when together they cost too much. This rule takes them in order, like the blog's `foldscan` variant.

## Why today's rule is narrow

Three mechanisms spend limited resources, each with its own balances, competition rule and lifetime.

| Mechanism | Test | Who goes first | How long a charge lasts |
| --- | --- | --- | --- |
| [Final decisions](../../src/mz_workflows/runtime/ddp/program/admission.ddp) | `gross * price <= room` | Ticket order | Forever, or until a review ends |
| [Local allocations](../../src/mz_workflows/runtime/ddp/program/allocations.ddp) | `(used + increase) * price <= limit - holds` | Smallest resource per partition, one per cut | Until released |
| [Budgets](../../src/mz_workflows/runtime/ddp/program/budgets.ddp) | `spent + units <= limit` | Smallest resource per lane, one per cut | Until settled, then for a window |

They all test one balance against one limit, and `Demand` joins the test to the charge. A policy cannot test an account it does not charge, compare two accounts, convert at a live rate, wait for a price, or post something when it is refused. The blog needs all of these.

## The API

Separate the test from the charge. A policy is a plain Python function of the driver. Each rule it yields tests something, moves a number, or does both. All tests must pass together, and then all the moves happen together.

```python
tokens = app.pool(over=plans, limit="tokens", window_ms=60_000)
running = app.pool("running", limit=2, reusable=True)
failures = app.counter("failures", window_ms=10_000)


def call_rules(team, estimate):
    yield tokens.take(team, estimate, estimate=True)    # today's Budget
    yield running.take(team, 1)                         # at most two in flight
    yield wait_for(failures.count(team) <= 1)           # circuit breaker
    yield failures.add(team, when="failed")
```

**A pool can run out.** It shows what is left. `take` lowers it, `add` raises it, and a take never makes it negative. A wallet with $10 reads as 10. A pool without a limit starts empty.

**A counter only counts.** It has no limit of its own. Use it for strikes, failures, signatures or cargo.

| Rule | Meaning |
| --- | --- |
| `pool.take(key, n)` | Use `n` if that much is left |
| `pool.add(key, n)` | Put `n` in |
| `counter.add(key, n)` | Count `n`. With `when="failed"`, count it only on that outcome |
| `require(test)` | Refuse the request if the test fails |
| `wait_for(test)` | Keep the request waiting until the test passes |
| `rule.otherwise(move)` | Make this move if this rule fails and the request is refused |

A test compares sums of whole-number multiples of `pool.left(key)`, `pool.used(key)`, `counter.count(key)` and `view.live(key).field`. The last one is a view's value when the engine decides, and it need not be the value the worker saw. A policy never sees any of these values. Branching on one raises an error. A price tick changes the answer without running Python or invalidating the worker's proof.

| Pool option | Meaning |
| --- | --- |
| `limit` | A number, or a field of the view in `over`, read at the pool's key |
| `price` | A field that values each unit at its current price |
| `window_ms` | What a request takes comes back after this long. Counters have it too |
| `reusable` | What a request takes comes back when the request ends |

`estimate=True` marks a take that the reported usage replaces.

**A penalty belongs to one rule.** Frank's cooldown is a strike for each overdraft.

```python
def pay(who, cents):
    yield require(strikes.count(who) <= 0)
    yield wallet.take(who, cents).otherwise(strikes.add(who))
```

Trying again during the cooldown fails the first rule only, so it adds no strike and the cooldown ends on time. With two payers, only the one who was short gets a strike. If several rules with penalties fail, each penalty applies.

**Options for the whole request.** They sit next to `rules=` on the workflow or observable, not inside the policy. A market order and a limit order can then share one `exposure` function.

| Option | Meaning |
| --- | --- |
| `wait` | If a pool is short, wait instead of refusing |
| `deadline` | When to stop waiting |
| `defer_ms` | Line up as if it arrived this much later |
| `reserve_after_ms` | How long others may pass before it holds its place. The default is zero, and `None` never holds |

One request cannot wait on one pool and refuse on another. Add an override to `take` if a real policy needs it.

A review keeps using `Until`, with an optional `timeout_ms`. A provider call settles as `done`, `failed` or `expired`, so authors never name those outcomes except in `when`. The prototype has no app, reviews or calls. It has `Pool`, `Counter` and `View`, and a `request(name, rules, ...)` function that takes the options above plus `settles_on` and `timeout_ms`.

### Names that change

| Today | New |
| --- | --- |
| `app.capacity(over=, limit=, price=)` | `app.pool(over=, limit=, price=)` |
| `capacity.consume` and `credit` | `pool.take` and `add` |
| `allocation=` on a workflow | `rules=` |
| `Budget(name, limit, window_ms)` | `app.pool(name, limit=, window_ms=)` |
| `budget=` and `calls=` | `rules=` |

### What the engine sees

The engine knows neither pools nor counters. It keeps one signed balance per name and key, and it counts what is used. Every test becomes a **condition**, a sum of facts and balances that must be at most zero. Every move becomes a **posting** with a cause. The cause is the grant, one failed condition, or a named outcome. A posting lasts forever, for a duration, or until the request settles.

### Outstanding work

A review or a call holds what it takes until it settles, and a hold might still be dropped. Each balance therefore has a high side that assumes every held take lands and a low side that assumes every held addition reverses. A positive multiplier reads the high side and a negative one reads the low side. A condition that passes then stays true however the holds settle, at fixed facts. This is why a pending sale cannot fund a purchase, and why an unconfirmed signature does not count toward a quorum. It also answers the [staffing counterexample](2026-12-15-awaitable-admission.md#which-predicates-are-safe).

Pools with a live price are the exception. A price move can take an approved position over its limit, as the [trading desk](../../README.md#value-each-unit-at-its-current-price) allows today.

## Waiting without starving

Small calls keep a pool nearly used up, so a request for 80 of 100 units never finds 80 free. Moving it to the front does not help. It still does not fit, and a small call takes each unit that comes back. Three rules together fix this.

**A place in line.** A request's place is its arrival time plus `defer_ms`. A batch job that defers by 60,000 can only be passed by requests that arrive in its first minute. After that everyone is behind it, however urgent. This replaces priority classes, where steady urgent work starves everything else. A place never changes, so nothing needs re-ranking as time passes. An edit keeps the arrival. Withdrawing gives it up.

**A reservation.** A waiting request counts like a hold to everyone behind it. This is the default. Set `reserve_after_ms` to let others pass for that long first, or to `None` to never reserve. Running work finishes, nothing new takes its room, and it fits. Requests ahead of it ignore the reservation, so two requests cannot wait for each other. A request reserves on all its pools, because holding only the short one lets the others fill up while it waits.

**Only when waiting can work.** The engine tests the conditions again without holds or expiring charges. If they still fail, the request waits without a reservation. A request for 150 of 100 units blocks nobody. A standing order waiting for a better price ties up no money until the price is right.

```python
request("nightly", call_rules("research", 80_000), wait=True, defer_ms=60_000, settles_on=("done", "failed"))
```

`reserve_after_ms` sets the tradeoff. In a simulation, small calls keep a pool of 100 about 88% busy and a request for 80 arrives every 150 cuts. Each runs for 10 cuts. Run `python -m research.ddir.ledger_fairness`.

| `reserve_after_ms` | Large request waits, median / worst | Small call waits, median / p95 / worst |
| --- | ---: | ---: |
| Never | 224 / 999 | 0 / 50 / 61 |
| 100 | 105 / 108 | 1 / 14 / 25 |
| 30 | 36 / 38 | 1 / 11 / 17 |
| Immediately, the default | 8.5 / 13 | 1.5 / 13 / 19 |

Pool use is 88% in every row. The worst small calls also improve, because without reservations several large requests pile up and then run back to back.

**An optional timeout.** A hold lasts until it is settled. A lost reply or a forgotten review therefore keeps its room, and the requests behind it wait. Set `timeout_ms`, counted from the grant, for a bound. The engine then settles the hold as `expired` without a message. Expiry wins a tie with a reply, and a later reply changes no balance.

An expired review drops what it held. A provider call may have run, so list `expired` in `settles_on` to keep the charge. An estimate then stands as the usage, and units of a reusable pool still come back. A call can outlive its hold and briefly exceed a concurrency limit, so choose a timeout longer than the action's own.

**What is guaranteed.** With the default reservation, equal deferral and fixed limits, a request is granted at the same time as if nobody had arrived after it. [Lean](../../formal/lean/Line.lean) proves it for any number of requests that only take from pools, and the tests check 75 requests across 25 random workloads. It relies on four things.

1. Every hold ends. The engine does not enforce this. A hold with no timeout and no settlement can block a pool forever.
2. Everyone who lowers a pool tests the same limit. A `take` always does. A policy that watches a counter through `require` can still be passed by one that adds without looking.
3. The request keeps its identity. A proposal that goes stale and is computed again must keep the original arrival, so the place belongs to the business key and not the worker's reply.
4. Reported usage stays within the estimate. The runtime already [rejects a larger report](../../src/mz_workflows/runtime/providers.py). The prototype does not check it.

## What it covers

| Case | Today | As a policy | Tested |
| --- | --- | --- | --- |
| Capacity, transfers, reviewed trades | Yes | `take` and `add`, held until `approved` | Yes |
| Rolling budget with measured usage | Yes | `take(..., estimate=True)` from a pool with a window | Yes |
| Blog: debits and deposits | Yes | `take` and `add` on a pool that starts empty | Yes |
| Blog: multi-leg transfer across currencies | No | Each leg multiplies units by a live rate | Yes |
| Blog: cooldown after an overdraft | No | `wallet.take(...).otherwise(strikes.add(who))` | Yes |
| Blog: pay £100 when it costs at most €120 | No | `wait_for(cost <= 12_000)` with a deadline | Yes |
| Blog: report large transfers | No | A SQL view over published postings | No |
| Concurrency limit, circuit breaker | No | The example above | Yes |
| Limit order, cap on all long positions together | No | `wait_for(price <= at_most)`, and `require` on a sum of `used` | Yes |
| Food and chemicals never share a trailer | No | Check one counter, add to another | Yes |
| Quorum, or a ratio such as loans to reserves | No | Compare counters | Yes |
| Calendar without overlaps | No | Aligned blocks, about `log(range)` counters per booking | Yes |

**What it cannot express.** Tests are linear and moves are fixed before the decision. That excludes counting distinct users under a seat limit, a peak over time with capacity above one, reachability, and choosing the best combination of requests. The product of two facts must be computed in a SQL view. A handwritten DDIR function with the same inputs and outputs as `decide` could cover some of these. Wait for a real need, because each one needs its own safety argument.

**A test binds only the policies that state it.** A pool's limit applies to every `take`. A rule across several balances, such as the loan ratio, does not stop another policy from draining the reserves. Rules shared by several policies need a common helper, or a later feature that attaches them to the pools.

## Evidence

- **Same bookings as today.** 60 random batches of 12 requests, with conflicting keys, reviews and credits on two partitions, give the same winners and payers as the installed `admit_ordered`.
- **At least the budget starts of today.** In 60 random cases every call the lane race starts is also granted when reservations are off. The new rule grants more, because the race stops at one call per lane per cut. With the default on, a waiting large call can hold back a small one that the race would start.
- **Same answers as a serial interpreter.** 150 cuts mix penalties, holds, timeouts, reservations, windows, waits, deadlines, live prices, missing facts and withdrawals. Decisions, reasons and balances match at every cut.
- **A formal model.** [Lean and TLC](../../formal/MODEL.md#shared-balances) check the hold claim, the rounds, the waiting guarantee, penalties and timeouts. Eleven deliberate faults each break the property they should.
- **The tests notice broken rules.** Nineteen deliberate faults were each caught, nine in the waiting and timeout rules and four in the penalties. A twentieth, keeping the end time of a settled hold, only wastes memory and changes no answer.

One worker, release build, milliseconds per cut at the median. Run `python -m research.ddir.ledger_latency`.

| Requests waiting on one pool | Unrelated pool changes | Limit moves, nobody fits | One is admitted | Cut after that |
| ---: | ---: | ---: | ---: | ---: |
| 100 | 7 | 8 | 9 | 10 |
| 1,000 | 10 | 13 | 33 | 32 |
| 10,000 | 23 | 72 | 320 | 296 |

These requests all reserve. Without reservations the times are about the same.

| New requests on one pool in one cut | New rule | Installed rule |
| ---: | ---: | ---: |
| 10 | 13 | 3 |
| 100 | 31 | 20 |
| 400 | 76 | 122 |

Other pools stay cheap. One busy pool costs about 60 microseconds per waiting request for each admission. The burst columns compare the whole prototype ledger with the installed ordering function alone, so they overstate the fixed cost of the new rule.

## Behavior changes

1. **Order.** Requests go by arrival plus deferral, then by ID. Budgets and local allocations stop using the smallest resource name. A waiting request reserves at once by default, so a later one passes it only if both fit. Room can sit idle while a large request waits.
2. **Unknown beats refused.** A missing fact leaves the request undecided even if another condition already fails. This matches capacity today and now applies everywhere.
3. **Refused beats waiting.** If one failed condition refuses and another waits, the request is refused.
4. **Additions need no backing.** `check_backing` counts units per capacity, which is meaningless across currencies. A policy that needs conservation checks it in Python, as `transaction` does in the tests.
5. **Waiting has a reason.** Each waiting request reports the tests that failed and by how much.

## Installing it

One set of balances serves three stages in each cut: final decisions, local allocations, then provider calls. A single pass is impossible. A local request can read a decision bound in the same cut, so its stage must follow. Call `decide` once per stage and pass the balances along.

1. **Model.** Done in the research suite for the rule itself. Move it into the main suite with each stage below. Still to model are key conflicts, live prices and passing balances between the three stages of a cut.
2. **Final decisions.** Replace `price_requests` and `admit_ordered`. Key conflicts already work in `decide`. Send conditions and postings over the wire in place of legs. Let `ctx.finalize` wait, and drop a waiting proposal when its driver changes. Keep its place.
3. **Budgets.** Treat provider calls as held requests in queue order. Write the hold only when a call gets a slot. That is safe because a call posts nothing else at the grant. Skip, refusal and measured usage become outcomes, and so does expiry if the policy sets a timeout. Expiry settles only the charge. The runtime still records the receipt. Cleanup keeps its own account.
4. **Local allocations.** A resize takes the increase or adds back the difference. Keep promotion, saga rights and warehouse counts, which this prototype does not model.
5. **SDK.** Reserve by default and keep the timeout optional. Add `app.pool`, `app.counter`, `view.live` and `rules=`, and make the name changes above. Reject two pools or counters with one name. Check live fields against the view's model. Delete `app.capacity`, `Budget` and the old balances and lanes. Publish what is left, the postings and the waiting reasons as indexed views.

Stages 2 and 3 can ship separately. Stage 4 carries the most risk.
