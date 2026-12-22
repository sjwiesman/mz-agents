# One admission rule for capacity, budgets and state machines

**Design with a working prototype.** Replace capacity admission, local allocations and budgets with one set of balances and one rule that decides who may move them. A request lists conditions and postings. The engine tests every condition against current facts and balances at the cut where it decides. Nothing in the installed runtime changes yet.

The prototype is [decide.ddp](../../research/ddir/decide.ddp), [ledger.ddp](../../research/ddir/ledger.ddp) and a [policy compiler](../../research/ddir/ledger.py). The [tests](../../research/ddir/test_ledger.py) restate the examples in [Beyond IVM](https://github.com/frankmcsherry/blog/blob/master/posts/2026-11-20.md) as policies. Most of the blog's programs decline every request on an account when together they cost too much. This rule takes them in order, like the blog's `foldscan` variant.

## Why today's rule is narrow

Three mechanisms spend limited resources, each with its own balances, competition rule and lifetime.

| Mechanism | Test | Who goes first | How long a charge lasts |
| --- | --- | --- | --- |
| [Final decisions](../../src/mz_workflows/runtime/ddp/program/admission.ddp) | `gross * price <= room` | Ticket order | Forever, or until a review ends |
| [Local allocations](../../src/mz_workflows/runtime/ddp/program/allocations.ddp) | `(used + increase) * price <= limit - holds` | Smallest resource per partition, one per cut | Until released |
| [Budgets](../../src/mz_workflows/runtime/ddp/program/budgets.ddp) | `spent + units <= limit` | Smallest resource per lane, one per cut | Until settled, then for a window |

They all test one balance against one limit, and `Demand` joins the test to the charge. A policy cannot test an account it does not charge, compare two accounts, convert at a live rate, wait for a price, or post something when it is refused. The blog needs all of these.

## The rule

Separate the test from the charge.

- A **condition** is a sum of facts and balances, each times a whole number, that must be at most zero. Facts come from indexed views. Balances belong to the engine.
- A **posting** moves an account when something happens: `grant`, `refuse`, or a named outcome such as `approved`. It lasts forever, for a duration, or until the outcome arrives.

A failed condition refuses the request or makes it wait, as the policy chooses. All conditions are tested together and all postings land together.

```python
tokens = Account("tokens", limit=lambda team: fact("plan", team), window=60_000, metered=True)
running = Account("running", limit=lambda team: 2, temporary=True)
failures = Account("failures")

def call(team, estimate):
    yield tokens.draw(team, estimate, wait=True)        # today's Budget
    yield running.draw(team, 1, wait=True)              # at most two in flight
    yield (failures[team] <= 1).or_wait()               # circuit breaker
    yield failures.post(team, 1, on="failed", lasts=10_000)
```

Charges are held while the call runs and land on `done` or `failed`. The `running` account is temporary, so its charge just ends. Policies stay trusted, synchronous functions of the driver. They return expressions, so they never see a live value. Branching on one raises an error. A price tick changes the answer without running Python or invalidating the worker's proof.

### Outstanding work

A hold might still be dropped. Each account therefore has a high balance that assumes every held charge lands and a low balance that assumes every held credit reverses. A positive multiplier reads the high side and a negative one reads the low side. A condition that passes then stays true however the holds settle, at fixed facts. This is why a pending sale cannot fund a purchase, and why an unconfirmed signature does not count toward a quorum. It also answers the [staffing counterexample](2026-12-15-awaitable-admission.md#which-predicates-are-safe).

Accounts with a live price are the exception. A price move can take an approved position over its limit, as the [trading desk](../../README.md#value-each-unit-at-its-current-price) allows today.

## Waiting without starving

Small calls keep an account nearly full, so a request for 80 of 100 units never finds 80 free. Moving it to the front does not help. It still does not fit, and a small call takes each unit that comes back. Three rules together fix this.

**A place in line.** A request's place is its arrival time plus its `patience` in milliseconds. A batch job with a patience of 60,000 can only be passed by requests that arrive in its first minute. After that everyone is behind it, however urgent. This replaces priority classes, where steady urgent work starves everything else. A place never changes, so nothing needs re-ranking as time passes. An edit keeps the arrival. Withdrawing gives it up.

**A reservation.** A waiting request counts like a hold to everyone behind it. This is the default. A policy can set `reserve_after` to let others pass for that long first, or to `None` to never reserve. Running work finishes, nothing new takes its room, and it fits. Requests ahead of it ignore the reservation, so two requests cannot wait for each other. A request reserves on all its accounts, because holding only the short one lets the others fill up while it waits.

**Only when waiting can work.** The engine tests the conditions again without holds or expiring charges. If they still fail, the request waits without a reservation. A request for 150 of 100 units blocks nobody. A standing order waiting for a better price ties up no money until the price is right.

```python
compile("nightly", call("research", 80_000), patience=60_000, on=("done", "failed"))
```

`reserve_after` sets the tradeoff. In a simulation, small calls keep a pool of 100 about 88% busy and a request for 80 arrives every 150 cuts. Each runs for 10 cuts. Run `python -m research.ddir.ledger_fairness`.

| `reserve_after` | Large request waits, median / worst | Small call waits, median / p95 / worst |
| --- | ---: | ---: |
| Never | 224 / 999 | 0 / 50 / 61 |
| 100 | 105 / 108 | 1 / 14 / 25 |
| 30 | 36 / 38 | 1 / 11 / 17 |
| Immediately, the default | 8.5 / 13 | 1.5 / 13 / 19 |

Pool use is 88% in every row. The worst small calls also improve, because without reservations several large requests pile up and then run back to back.

**An optional timeout.** A hold lasts until it is settled. A lost reply or a forgotten review therefore keeps its room, and the requests behind it wait. A policy that wants a bound can pass `timeout`, in milliseconds from the grant. The engine then settles the hold as `expired` without a message. Expiry wins a tie with a reply, and a later reply changes no balance.

By default an expired hold drops its charges. A provider call may have run, so list `expired` in `on` to keep them. A metered account then bills the estimate, and a temporary charge such as a concurrency slot still ends. A call can outlive its hold and briefly exceed a concurrency limit, so choose a timeout longer than the action's own.

**What is guaranteed.** With the default reservation, equal patience and fixed limits, a request is granted at the same time as if nobody had arrived after it. The tests check this on 75 requests across 25 random workloads. It relies on three things.

1. Every hold ends. The engine does not enforce this. A hold with no timeout and no settlement can block an account forever.
2. Everyone who uses an account tests the same limit. A policy that posts to an account without testing it, or tests a higher limit, can still get in the way.
3. The request keeps its identity. A proposal that goes stale and is computed again must keep the original arrival, so the place belongs to the business key and not the worker's reply.

## What it covers

| Case | Today | As a policy | Tested |
| --- | --- | --- | --- |
| Capacity, transfers, reviewed trades | Yes | `draw` and `credit`, held until `approved` | Yes |
| Rolling budget with measured usage | Yes | `draw` on a windowed, metered account | Yes |
| Blog: debits and deposits | Yes | The limit is a fact | Yes |
| Blog: multi-leg transfer across currencies | No | Each leg multiplies units by a rate fact | Yes |
| Blog: cooldown after an overdraft | No | `strikes.post(who, 1, on="refuse", lasts=...)` and `strikes[who] <= 0` | Yes |
| Blog: pay £100 when it costs at most €120 | No | `(cost <= 12_000).or_wait()` with a deadline | Yes |
| Blog: report large transfers | No | A SQL view over published postings | No |
| Concurrency limit, circuit breaker | No | The example above | Yes |
| Food and chemicals never share a trailer | No | Test one account, post to another | Yes |
| Quorum, or a ratio such as loans to reserves | No | Compare balances | Yes |
| Calendar without overlaps | No | Aligned blocks, about `log(range)` accounts per booking | Yes |

**What it cannot express.** Conditions are linear and postings are fixed before the decision. That excludes counting distinct users under a seat limit, a peak over time with capacity above one, reachability, and choosing the best combination of requests. The product of two facts must be computed in a SQL view. A handwritten DDIR function with the same inputs and outputs as `decide` could cover some of these. Wait for a real need, because each one needs its own safety argument.

**A condition binds only the policies that state it.** An account's limit applies to every `draw`. A rule across accounts, such as the loan ratio, does not stop another policy from draining the reserves. Rules shared by several policies need a common helper, or a later feature that attaches them to the accounts.

## Evidence

- **Same bookings as today.** 60 random batches of 12 requests, with conflicting keys, reviews and credits on two partitions, give the same winners and payers as the installed `admit_ordered`.
- **At least the budget starts of today.** In 60 random cases every call the lane race starts is also granted when reservations are off. The new rule grants more, because the race stops at one call per lane per cut. With the default on, a waiting large call can hold back a small one that the race would start.
- **Same answers as a serial interpreter.** 150 cuts mix holds, timeouts, reservations, windows, waits, deadlines, live prices, missing facts and withdrawals. Decisions, reasons and balances match at every cut.
- **The tests notice broken rules.** Sixteen deliberate faults were each caught, nine of them in the waiting and timeout rules. A seventeenth, keeping the end time of a settled hold, only wastes memory and changes no answer.

One worker, release build, milliseconds per cut at the median. Run `python -m research.ddir.ledger_latency`.

| Requests waiting on one account | Unrelated account changes | Limit moves, nobody fits | One is admitted | Cut after that |
| ---: | ---: | ---: | ---: | ---: |
| 100 | 7 | 8 | 9 | 10 |
| 1,000 | 10 | 13 | 33 | 32 |
| 10,000 | 23 | 72 | 320 | 296 |

These requests all reserve. Without reservations the times are about the same.

| New requests on one account in one cut | New rule | Installed rule |
| ---: | ---: | ---: |
| 10 | 13 | 3 |
| 100 | 31 | 20 |
| 400 | 76 | 122 |

Other accounts stay cheap. One busy account costs about 60 microseconds per waiting request for each admission. The burst columns compare the whole prototype ledger with the installed ordering function alone, so they overstate the fixed cost of the new rule.

## Behavior changes

1. **Order.** Requests go by arrival plus patience, then by ID. Budgets and local allocations stop using the smallest resource name. A waiting request reserves at once by default, so a later one passes it only if both fit. Room can sit idle while a large request waits.
2. **Unknown beats refused.** A missing fact leaves the request undecided even if another condition already fails. This matches capacity today and now applies everywhere.
3. **Refused beats waiting.** If one failed condition refuses and another waits, the request is refused.
4. **Credits need no backing.** `check_backing` counts units per capacity, which is meaningless across currencies. A policy that needs conservation checks it in Python, as `transfer` does in the tests.
5. **Waiting has a reason.** Each waiting request reports the conditions that failed and by how much.

## Installing it

One set of balances serves three stages in each cut: final decisions, local allocations, then provider calls. A single pass is impossible. A local request can read a decision bound in the same cut, so its stage must follow. Call `decide` once per stage and pass the balances along.

1. **Model.** Extend Admission and Capacity in TLA+ and the capacity lemmas in Lean with conditions, high and low balances, and ordered rounds. Prove the hold claim and the waiting guarantee above. The prototype only checks it on small random cases.
2. **Final decisions.** Replace `price_requests` and `admit_ordered`. Key conflicts already work in `decide`. Send conditions and postings over the wire in place of legs. Let `ctx.finalize` wait, and drop a waiting proposal when its driver changes. Keep its place.
3. **Budgets.** Treat provider calls as held requests in queue order. Write the hold only when a call gets a slot. That is safe because a call posts nothing else at the grant. Skip, refusal and measured usage become outcomes, and so does expiry if the policy sets a timeout. Expiry settles only the charge. The runtime still records the receipt. Cleanup keeps its own account.
4. **Local allocations.** A resize tests the increase and posts the difference. Keep promotion, saga rights and warehouse counts, which this prototype does not model.
5. **SDK.** Reserve by default and keep the timeout optional. Replace `app.capacity` and `Budget` with `app.account`, and delete the old balances and lanes. Publish balances, postings and waiting reasons as indexed views.

Stages 2 and 3 can ship separately. Stage 4 carries the most risk.
