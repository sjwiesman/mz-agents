# Replace admission, allocations and budgets with one ledger

The rule, its API and its evidence are in the [design](2026-12-22-ledger-admission.md). This is the order of work.

**Goal.** One set of balances and one rule decide every final decision, local allocation and provider call. `Capacity`, `Demand`, `Budget` and the code behind them are deleted, with no compatibility layer. Work happens on a new branch, `ledger-admission`, cut from `ddir-runtime` at `0022a185`. It never merges into `main`.

## Constraints from the installed code
- **Capacity can't be replaced in halves.** Final decisions and local allocations share the same `units`, so they switch together. Budgets keep their own state, so they go first.
- **One cut needs three passes:** final decisions, local allocations, then provider calls. Each pass can depend on the one before it. *Replaced after phase 6 by a single pass.*
- **Three passes can break the waiting guarantee.** A waiting call could be passed by a later final decision, because decisions run first. Each pass therefore counts the places held in the passes after it.
- **The worker protocol should not need to change.** The runtime already evaluates policies itself. Only the rows it sends to DDIR change.

## Phases (each ends with tests passing, a commit and a push)
1. **Branch.** Done. Copy over the rule, design doc, formal model and serial interpreter. Leave the prototype on the research branch.
2. **Rule and model.** Done. `hold_places` tests the requests left over from the last cut once, when a cut opens. `decide` takes the places held by other passes. The models are in the main suite and cover key conflicts, live prices, resizing and passes. The state program moves into the runtime with phase 3, because the wheel holds only installed programs.
3. **Provider calls.** Add `app.pool`, `app.counter`, `require`, `wait_for`, `otherwise` and `rules=` on actions and observables. A call takes its hold when it gets a worker slot, but keeps its place until then. Delete `Budget`, `budget=`, `calls=` and both `budgets.ddp` files.
4. **Decisions and allocations together.** Move `rules=` onto final workflows and `@app.allocation`. Keep reviews, pages, promotion, saga undo and warehouse counts. Delete `Capacity`, `Demand`, credit backing, the lane race, and the old functions and models.
5. **Waiting decisions.** Let `ctx.finalize` wait, with `deadline`, `defer_ms` and `reserve_after_ms`. The engine stores the proposal, drops it if something the worker read changes, and keeps its place. This replaces parking owners on a missing price.
6. **Finish.** Publish views for pool balances, counters and why each request waits. Port the six examples that use capacity and the three agents that use budgets. Rewrite the README, `docs/workflows.html` and `formal/MODEL.md`. Search for leftover old names.

## Behavior that changes
- A price or limit change no longer reruns the worker. The engine tests the current value when it decides.
- Requests go in arrival order. A waiting request reserves by default, so room can sit idle.
- `add` no longer needs a matching `take`. A policy that must conserve units checks that in Python.

## Checks
- Every pass is compared with the serial interpreter on random cuts. Each new rule gets a deliberate fault that must be caught.
- Before deleting old code, compare bookings and budget starts with it, and record its latency. Target: no slower at 100 requests per cut. The rule with all its state takes 15 ms, and the installed ordering function alone takes 8 ms. Known cost: about 150 ms per admission on an M-series laptop with 10,000 waiting on one pool.
- Materialize-backed tests run one file at a time in phases 3 to 6. They have not been run against this design yet.

## Decisions
1. **Live fields are declared on the view**, as in `app.view(..., live=["ask"])`. The bridge must know which fields to send before any policy runs.
2. **Long-lived allocations count as permanent use** when deciding whether a waiter may reserve. Otherwise one waiter could idle a pool for months. The cost: a large waiter can still be passed as small allocations are released.
3. **Undo keeps its own balance with the same limit**, as today, so a full pool can't block releasing a hold.
4. **Rules don't receive the workflow owner.** `Budget.partition` does today, but no example uses it.
5. **All estimated takes in one policy use the same number**, because a provider reply reports a single usage figure.

## Results by phase

**Phase 3, provider calls.** Provider calls follow the ledger and the budget code is gone. A call cannot be refused, so `require` and `otherwise` are errors in call rules. They arrive with decisions in phase 4. An undo takes only from pools that give units back.

The latency target is not met. The table gives the median time to close a cut in the whole direct program, with 8 workers and one shared pool.

| New calls per cut | Calls waiting | Budgets | Ledger |
| --- | --- | --- | --- |
| 1 | 0 | 7 ms | 9 ms |
| 100 | 0 | 26 ms | 39 ms |
| 400 | 0 | 78 ms | 123 ms |
| 1 | 2,000 | 8 ms | 11 ms |

The comparison is uneven. Budgets start one call per pool in each cut and the ledger starts as many as fit, up to the free workers. A policy travels and rests as one row. Sending a row per rule cost another 14 ms at 100 calls.

**Phase 4, decisions and allocations.** All three kinds of request share one ledger. `Capacity`, `Demand`, credit backing and the race for each partition are gone. The old booking order and the new one agreed on 60 random cuts before the old functions were deleted.

What allocation and decision rules may say:

- An allocation is tested again after a refusal and can be withdrawn. Its rules cannot use `otherwise`, `pool.add`, an estimate, a window or a reusable pool.
- A resize is tested as if the old target had been given back. A smaller amount always fits.
- A refusal stands until the same request fits. Before, new stock could clear a refusal before anyone saw it.
- A decision can use `require` and `otherwise`. `wait_for`, a missing price and `Until(timeout_ms)` are part of phase 5.

A cut decides in three passes. An earlier pass knows the requests of a later one from the last cut only, because this cut's calls depend on its decisions. The passes match a single queue exactly when every waiter holds its place and only calls are deferred. Otherwise an earlier pass can go first in two cases, which [ledger.ddp](../../src/mz_workflows/runtime/ddp/program/ledger.ddp) lists. No order can exceed a limit.

The tests compare 12 random runs with the serial interpreter. Ten deliberate faults in the pass rules each fail at least one test.

The DDIR optimizer never finished when two function calls indexed the same two outputs of a third, so the program filtered one copy. *The one-pass change removed that filter, and [upstream #1181](https://github.com/TimelyDataflow/differential-dataflow/pull/1181) fixes the optimizer.*

The latency target is still not met. The table gives the median time to close a cut and the one after it, with one shared pool.

| New requests per cut | Before | Ledger |
| --- | --- | --- |
| 1 decision | 14 ms | 18 ms |
| 100 decisions | 27 ms | 37 ms |
| 400 decisions | 82 ms | 85 ms |
| 1 allocation | 18 ms | 27 ms |
| 100 allocations | 44 ms | 67 ms |
| 400 allocations | 107 ms | 165 ms |

Decisions do equal work on both sides. Allocations do not. The old rules granted one allocation per partition in each cut, and the ledger grants every one that fits. Provider calls also got slower, because a cut now has three passes. With 100 new calls a cut takes 44 ms, up from 39 ms in phase 3.

**Phase 5, waiting decisions.** A final decision waits if its workflow sets `wait=True` and a pool is short, if a `wait_for` fails, or if a price or limit is missing. The engine keeps the whole proposal and tests it again at each cut without running the worker. `wait`, `defer_ms` and `reserve_after_ms` sit next to `rules=`, as they do for allocations and calls. `deadline` is an argument of `ctx.finalize`, because it depends on the row.

- An edit to something the worker read drops the proposal and runs the worker again. The workflow keeps its place in line until its key is bound or its row is confirmed gone.
- At the deadline the workflow publishes `otherwise`. No penalty is added.
- `Until(timeout_ms=...)` ends a review that long after the grant. It needs a release value for the label `expired`, and it wins a tie with a vote.
- A waiting decision sees the units an allocation gives back one cut late. Its place keeps them from anyone behind it.

The random comparison with the serial interpreter now includes waiting decisions and deadlines. Fourteen deliberate faults each fail at least one test. [Waiting.tla](../../formal/spec/Waiting.tla) models a kept proposal, and [Resolution.tla](../../formal/spec/Resolution.tla) now covers timeouts.

Decisions got slower, because each proposal now carries what the worker read in case it has to wait. The table uses the same measure as phase 4, with both sides run again on the same day. Allocations did not change.

| New decisions per cut | Decisions waiting | Phase 4 | Phase 5 |
| --- | --- | --- | --- |
| 1 | 0 | 18 ms | 22 ms |
| 100 | 0 | 35 ms | 45 ms |
| 400 | 0 | 84 ms | 109 ms |
| 1 | 2,000 | | 22 ms |
| 100 | 2,000 | | 50 ms |

**Phase 6, finish.** `mw.waiting_requests` has one row for each reason a request still waits: a balance, a field, a missing number or a free worker. It leaves out how far each rule is from passing, because that number changes for everyone in line whenever anyone is served. Nine deliberate faults in the view each fail at least one test.

The README, the coordination and protocol guides and the Python lessons of the interactive guide now teach pools, counters and rules. The runtime lessons of that guide still explain the SQL engine and say so.

The view adds 1 to 5 ms to a cut. The table gives the mean of two runs on each side, taken in turn on the same day. The latency target from before this work, no slower at 100 requests per cut, is still not met.

| New requests per cut | Waiting | Phase 5 | Phase 6 |
| --- | --- | --- | --- |
| 1 decision | 0 | 21 ms | 22 ms |
| 100 decisions | 0 | 44 ms | 47 ms |
| 400 decisions | 0 | 109 ms | 111 ms |
| 1 allocation | 0 | 26 ms | 28 ms |
| 100 allocations | 0 | 64 ms | 68 ms |
| 400 allocations | 0 | 166 ms | 171 ms |
| 1 decision | 2,000 | 22 ms | 24 ms |
| 100 decisions | 2,000 | 51 ms | 53 ms |

**After phase 6, one pass.** The three passes are gone. Decisions, allocations and calls stand in one line, and [ledger.ddp](../../src/mz_workflows/runtime/ddp/program/ledger.ddp) decides it once per cut. The passes existed because a call can depend on a final decision from the same cut. The workflow graph now learns of a final decision at the next cut, as it already did for allocations.

- The ordering exceptions of phase 4 are gone. The random comparison mixes all kinds of requests with deferrals, late reservations and withdrawals, and matches the serial interpreter at every cut.
- A waiting decision sees returned units in the same cut.
- A workflow that reads a final result sees it one cut later. The runtime counts a new decision as unfinished work until then.
- A call that goes ahead without a free worker counts as spent for the requests behind it in that cut. Before, a decision or allocation from the same cut could still take those units.

The model of the passes, their test and the places carried between cuts are deleted. The table gives the mean of two runs on each side, taken in turn on the same day.

| New requests per cut | Waiting | Three passes | One pass |
| --- | --- | --- | --- |
| 1 decision | 0 | 22 ms | 17 ms |
| 100 decisions | 0 | 46 ms | 39 ms |
| 400 decisions | 0 | 111 ms | 104 ms |
| 1 allocation | 0 | 28 ms | 22 ms |
| 100 allocations | 0 | 65 ms | 59 ms |
| 400 allocations | 0 | 171 ms | 164 ms |
| 1 decision | 2,000 | 23 ms | 18 ms |
| 100 decisions | 2,000 | 51 ms | 44 ms |

The latency target is still not met.

**After phase 6, no shortcut.** `decide` used to set aside requests that nobody else in the cut could help, so they skipped the rounds. Every request now goes through the rounds, and the Lean theorem `idle` is gone. The shortcut saved little and cost more than that whenever somebody was admitted. The table gives the mean of two runs on each side, with 2,000 requests waiting on what changes.

| What happens in the cut | With the shortcut | Without |
| --- | ---: | ---: |
| The limit moves and nobody fits | 20 ms | 22 ms |
| The limit moves and one request fits | 96 ms | 66 ms |
| A rate moves and stays too high | 20 ms | 17 ms |
| The limit moves and no request can ever fit | 20 ms | 22 ms |

A cut of 100 new decisions takes 38 ms instead of 40, and 100 allocations take 58 ms instead of 60.

**Undo balances.** `mw.waiting_requests` names the pool and sets `undo` when a request waits for the balance that undoing draws on. `mw.pool_balances` has its use in `undo_used`. Before, the views showed an internal name and no availability.

**Examples.** [Payments](../../examples/workflows/payments/app.py) waits for a rate, starts a cooldown after an overdraft and has a deadline. [Render farm](../../examples/workflows/renders/app.py) shows a place in line and a pause after failures. [Trailers](../../examples/workflows/trailers/app.py) keeps incompatible loads apart.

**After review.** A review of the pull request found five gaps. Each has a regression test that fails without its fix.

- **Refused undo.** The rules for undoing a hold count only while the undo is on offer. Before, an undo that the provider had refused for good could be given a worker it never released.
- **Negative amounts.** A live quantity or price below zero makes the request wait, as a missing one does. Before, taking -5 put 5 units into the pool. A hold on a priced pool can still shrink.
- **Recounts.** A new warehouse count retires the amount that was booked. Before, it retired the multiplier, so a live quantity of 5 left 4 units behind.
- **Pools of another app.** Rules are checked against the app's own pools and counters before they are compiled. Before, only the name was checked.
- **Rival holds.** Every refused owner of a resource is tested at each cut, and at most one wins. Before, the smallest request hid the others even if it could never fit.

A second review found five more, and each has a regression test too.

- **Blame.** A refusal goes to the owner whose rules failed. Before, it could be recorded against another owner of the same resource.
- **Names in the mirror.** Each owner that waits for a resource has rows of its own. Before, two owners could share a key and stop publication.
- **Negative prices of booked units.** A balance that values units at a negative price is unknown until the price recovers. Before, it showed room that nobody had.
- **Rival newcomers.** Every owner is tested, refused or not, so one that waits for more than there will ever be hides nobody.
- **Amounts with several live terms.** The engine holds their sum. Before, 15 less a live 10 held 15 until the review ended.

A third review found four more. Fixing them removed the account that rival owners competed for and the list of balances without a price.

- **Losing a resource.** An owner that loses starts over, as a later decision about the same key does. Before, it reserved units it would never take, and another commit could be refused for good.
- **Partial amounts.** The sign of an amount counts only when every number in it is known. Before, the mirror got two rows for one key and stopped.
- **Changes in the next millisecond.** A hold that changes one millisecond after its grant gets a place in line. Before, it waited for some other allocation to arrive.
- **Empty pools.** Every rule that reads a pool needs its price, whether or not anything is booked. Before, an empty pool showed room at a negative price.

Decisions take as long as before. Allocations got about 5% slower, because each request now carries its owner. The table gives the mean of two runs on each side, taken in turn on the same day.

| New requests per cut | Before the review | After |
| --- | --- | --- |
| 100 decisions | 42 ms | 43 ms |
| 1 allocation | 26 ms | 27 ms |
| 100 allocations | 64 ms | 67 ms |
| 400 allocations | 172 ms | 183 ms |

A fourth review found four more, and each stood for a wider pattern.

- **Refusals nobody can explain.** A waiting request kept its place after a later one won the resource it wanted. The same happened with a business key it claimed or had read as missing. It now leaves the line at that point. A call that found no worker and held no place could cause a refusal too. The request behind it now asks again.
- **Names in the mirror.** A pool can share its name with a live field, so the key of a waiting row now starts with the reason. A view name cannot contain a slash or a colon.
- **Duplicate live fields** are refused when the view is declared.
- **Compile time.** An amount indexes the balances it reads. A sum over 800 keys of a priced pool took 0.9 s to compile and takes 4 ms.

Earlier random tests never combined rivals, shared keys, live amounts, missing numbers and a full set of workers. [test_mixed.py](../../tests/ddir/test_mixed.py) does, and compares the whole program with a model of the contract at every cut. It catches the first two kinds of fault above, and each one from the two reviews before, when they are put back.

A separate review of the whole branch then found seven more.

- **Rival calls.** Every owner that wants the same provider call is tested, as with allocations, and at most one starts. Before, only the smallest request was tested, and one that could never fit hid the others. Each owner has a place of its own.
- **Calls that put units back.** Without a place, they no longer cause a refusal either.
- **Range.** Every number in a rule is at most 10^15, and a product with a price stops before it can wrap. Before, a large price could turn into free room, and the longest delay came first.
- **Rules that compare constants** show the reason `never`. Before, they waited without any.
- **`add` on a pool with a window** is an error. The units would come back twice.
- **Views of another app** are refused in rules, as its pools are.
- **Sampled pools** accept a line of zero units. A decision or call that reads one is an error, because it would wait for a count that nobody asks for.

The mixed test now also has rival calls, windows, estimates and calls that put units back.
