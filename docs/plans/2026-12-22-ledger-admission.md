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
running = Account("running", limit=lambda team: 2)
failures = Account("failures")

def call(team, estimate):
    yield tokens.draw(team, estimate, wait=True)        # today's Budget
    yield running.draw(team, 1, wait=True)              # at most two in flight
    yield (failures[team] <= 1).or_wait()               # circuit breaker
    yield failures.post(team, 1, on="failed", lasts=10_000)
```

Policies stay trusted, synchronous functions of the driver. They return expressions, so they never see a live value. Branching on one raises an error. A price tick changes the answer without running Python or invalidating the worker's proof.

### Outstanding work

A hold might still be dropped. Each account therefore has a high balance that assumes every held charge lands and a low balance that assumes every held credit reverses. A positive multiplier reads the high side and a negative one reads the low side. A condition that passes then stays true however the holds settle, at fixed facts. This is why a pending sale cannot fund a purchase, and why an unconfirmed signature does not count toward a quorum. It also answers the [staffing counterexample](2026-12-15-awaitable-admission.md#which-predicates-are-safe).

Accounts with a live price are the exception. A price move can take an approved position over its limit, as the [trading desk](../../README.md#value-each-unit-at-its-current-price) allows today.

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
- **At least the budget starts of today.** In 60 random cases every call the lane race starts is also granted. The new rule grants more, because the race stops at one call per lane per cut.
- **Same answers as a serial interpreter.** 150 cuts mix holds, windows, waits, deadlines, live prices, missing facts and withdrawals. Decisions, reasons and balances match at every cut.
- **The tests notice broken rules.** Seven deliberate faults were each caught. One of them, letting a request see its own charge, made the rounds run forever.

One worker, release build, milliseconds per cut at the median. Run `python -m research.ddir.ledger_latency`.

| Requests waiting on one account | Unrelated account changes | Limit moves, nobody fits | One is admitted | Cut after that |
| ---: | ---: | ---: | ---: | ---: |
| 100 | 5 | 5 | 8 | 8 |
| 1,000 | 7 | 9 | 34 | 30 |
| 10,000 | 13 | 51 | 284 | 293 |

| New requests on one account in one cut | New rule | Installed rule |
| ---: | ---: | ---: |
| 10 | 9 | 3 |
| 100 | 23 | 14 |
| 400 | 63 | 116 |

Other accounts stay cheap. One busy account costs about 60 microseconds per waiting request for each admission. The burst columns compare the whole prototype ledger with the installed ordering function alone, so they overstate the fixed cost of the new rule.

## Behavior changes

1. **Order.** Requests go in priority order, then by ID. Budgets and local allocations stop using the smallest resource name. Later requests may pass one that waits, so a large request can starve.
2. **Unknown beats refused.** A missing fact leaves the request undecided even if another condition already fails. This matches capacity today and now applies everywhere.
3. **Refused beats waiting.** If one failed condition refuses and another waits, the request is refused.
4. **Credits need no backing.** `check_backing` counts units per capacity, which is meaningless across currencies. A policy that needs conservation checks it in Python, as `transfer` does in the tests.
5. **Waiting has a reason.** Each waiting request reports the conditions that failed and by how much.

## Installing it

One set of balances serves three stages in each cut: final decisions, local allocations, then provider calls. A single pass is impossible. A local request can read a decision bound in the same cut, so its stage must follow. Call `decide` once per stage and pass the balances along.

1. **Model.** Extend Admission and Capacity in TLA+ and the capacity lemmas in Lean with conditions, high and low balances, and ordered rounds. Prove the hold claim above. The prototype only checks it on small random cases.
2. **Final decisions.** Replace `price_requests` and `admit_ordered`. Key conflicts already work in `decide`. Send conditions and postings over the wire in place of legs. Let `ctx.finalize` wait, and drop a waiting proposal when its driver changes.
3. **Budgets.** Treat provider calls as held requests in queue order. Write the hold only when a call gets a slot. That is safe because a call posts nothing else at the grant. Skip, refusal and measured usage become outcomes. Cleanup keeps its own account.
4. **Local allocations.** A resize tests the increase and posts the difference. Keep promotion, saga rights and warehouse counts, which this prototype does not model.
5. **SDK.** Replace `app.capacity` and `Budget` with `app.account`, and delete the old balances and lanes. Publish balances, postings and waiting reasons as indexed views.

Stages 2 and 3 can ship separately. Stage 4 carries the most risk.
