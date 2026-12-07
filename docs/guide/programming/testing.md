# Testing workflows

This page shows how to test workflows at three grains: a step or body in memory with `run_step`, the stability of a body under its own effects with `check_stable`, and the real engine with `Simulation`, including placing a data change at a chosen point in a case's life. It is for anyone writing tests for workflows.

| Observable | Runs | Needs Materialize | Use it to |
|---|---|---|---|
| `run_step` | A step or a body, in memory, through the endpoint's own invoke handler | No | Unit test decisions, given rows and answers |
| `check_stable` | A body, repeatedly, letting each declared effect happen in memory | No | Catch a body that withdraws its own effect |
| `Simulation` | The real engine and runtime against a scratch database, on a compressed clock | Yes | Test timing, the gate, undo, failures, interleavings and rollouts |

All three are imported from `mz_workflows.testing`.

## Unit test a step with `run_step`

```python
from mz_workflows.testing import run_step

ev = Evidence(order_id="o-1", customer_id="cust-1", total_cents=60000,
              intent=Intent(kind="damaged", claims=[]), tracking=None)

run = run_step(
    choose, ev,
    rows={
        payments: {"o-1": Payment(open_chargeback=False, refunded_cents=0)},
        policy: {"default": Policy(auto_limit_cents=20000, fraud_review_over_cents=100000)},
    },
    answers={decide: Remedy(kind="refund", amount_cents=50000, rationale="damaged")},
)
assert run.status == "pending"                       # it waits for a person
assert [r.name for r in run.requests] == ["refund"]
```

Run it again with the approval answered:

```python
run = run_step(choose, ev, rows=..., answers={decide: ..., "refund": "approved"})
assert run.status == "done" and run.output["kind"] == "refund"
```

`rows` maps each view to its rows: a mapping from key to row, or a list of rows carrying the key column. A view with no entry has no rows.

`answers` answers what the code waits on:

| Waits on | Answer key | Answer value |
|---|---|---|
| An observation | The observable or its name | The result, or a callable taking the args |
| An approval | Its name | A `Decision`, or `"approved"`, `"rejected"` or `"edited"` |
| An awaited effect | The action or its name | The action's result |
| A child | The workflow or its name | The child's output. Without an answer, a served child runs in memory |

An answer that is an exception is an error result: the call raises, or the effect fails.

The returned `StepRun` has `status` (`"done"`, `"pending"`, `"failed"`), `output`, `error`, `effects` (each a `LocalEffect` with decoded args), `requests` (each a `LocalRequest` nothing answered), `reads` and `logs`. `run.effects_of(refund)` lists the args of one action's effects.

Pass a workflow to run its whole body on one input: `run_step(wf, ticket, ...)`. Steps, iterations and children run inline. `now=` sets `ctx.now` and does not move: a timer whose deadline is at or before `now` fires, and the case runs again to see it, while a later one never fires. An effect answered with an `OutcomeUnknownError` ends `unknown`, so the code that handles `EffectUnknownError` can be tested in memory. `events=` maps event names to payloads.

What `run_step` does not model: durations never pass, there is no gate (an effect happens as soon as it is answered), and nothing is written anywhere.

## Check stability with `check_stable`

A body must not change its mind because its own effect happened. If it declares a refund because `refunded_cents` is zero, and the refund sets `refunded_cents`, the next run stops declaring the refund, and an accepted run would withdraw it. `check_stable` finds that.

```python
from mz_workflows.testing import check_stable


def refunded(world, r: Refund) -> None:
    world.table(payments).update(r.order_id, refunded_cents=r.amount_cents)


check_stable(
    wf, ticket,
    world={orders: {"o-1": Order(total_cents=9000, tracking_no=None)},
           payments: {"o-1": Payment(open_chargeback=False, refunded_cents=0)},
           policy: {"default": Policy(auto_limit_cents=20000, fraud_review_over_cents=100000)}},
    answers={classify: Intent(kind="damaged", claims=[]),
             decide: Remedy(kind="refund", amount_cents=4000, rationale="damaged"),
             write_reply: "Sorry about the lid."},
    apply={refund: refunded},
    endpoint=ENDPOINT,
)
```

It runs the body, lets every declared effect happen through `apply` (which changes the in-memory world as the action would), runs again, and repeats until no new effect is declared. It raises `AssertionError` naming the first declaration that went away and the reads that changed. The fix is usually to make the decision inside a [step](steps.md).

## Run the real engine with `Simulation`

```python
from datetime import timedelta
from mz_workflows.testing import Simulation


def test_refund_after_approval() -> None:
    with Simulation(wf, fraud_review, actions=[refund, reverse, send_email], observables=[track, classify, decide, risk_vote, write_reply],
                    views=[orders, payments, policy, signals]) as sim:
        sim.table(orders).insert({"order_id": "o-1", "total_cents": 60000, "tracking_no": None})
        sim.table(payments).insert({"order_id": "o-1", "open_chargeback": False, "refunded_cents": 0})
        sim.table(policy).insert({"policy_id": "default", "auto_limit_cents": 20000, "fraud_review_over_cents": 100000})
        sim.observable(classify).returns(Intent(kind="damaged", claims=[]))
        sim.observable(decide).returns(Remedy(kind="refund", amount_cents=50000, rationale="damaged"))
        sim.observable(write_reply).returns("Sorry about the lid.")
        sim.action(refund).succeeds(lambda r: sim.table(payments).update(r.order_id, refunded_cents=r.amount_cents))

        sim.cases(wf).insert({"case_id": "case-1", "order_id": "o-1", "customer_id": "cust-1",
                              "channel": "email", "body": "Cracked lid, refund $500"})
        sim.settle()
        (request,) = sim.approvals("refunds")
        sim.respond(request, "approved")
        sim.advance(timedelta(minutes=1))            # past the refund's settle window

        assert [r.amount_cents for r in sim.action(refund).applied()] == [50000]
        assert sim.outcome(wf, "case-1")["kind"] == "refund"   # the case lives on
```

- A `Simulation` creates a scratch database, deploys the engine, runs the real runtime, and connects in-process workers serving your workflows to it. It drops the database on `close`. It needs a Materialize, from `url=` or `$MZ_URL`.
- Observables, a model behind one included, are scripted with `sim.observable(t).returns(...)` or `.raises(...)`, and `sim.observable(t).calls()` lists what each was asked. Actions are scripted with `sim.action(a).succeeds(...)`, `.fails()`, `.unknown()` or `.runs(body)`.
- Writes return at once. Call `sim.settle()` to wait until the runtime has nothing left to do, and `sim.advance(by)` to let time pass and then settle.
- `sim.settle()` raises `AssertionError` when the engine has **notices**: a commit declared again with other args after it was sent. It usually means a cases view whose rows never leave. `sim.notices()` lists them as (workflow, case_id, action, key).
- `sim.action(a).calls()` lists every attempt the target received. `.applied()` lists what a deduplicating target would have applied, one per idempotency key whose write ran, also when its call then raised.

### Compressed time

Materialize's clock cannot be stopped, so time is compressed instead of faked. Every duration the SDK uses is divided by `time_scale` (default 600: ten minutes take one second). `sim.advance(timedelta(minutes=10))` waits one real second at the default. Absolute times are not scaled: `ctx.sleep_until` waits for the real wall-clock time. A scale that makes the durations a test cares about shorter than about a second of real time makes the test flaky.

## Place a change at a chosen point

The behavior that matters most is what happens when data changes at a particular moment in a case's life: before the decision, while a person is deciding, inside a settle window, after the effect was confirmed. Test each **interleaving** by settling to a point, changing a row, and settling again.

```python
def test_chargeback_while_the_reviewer_decides(sim: Simulation) -> None:
    open_ticket(sim, "case-2", "o-2", dollars=300)
    sim.settle()
    (request,) = sim.approvals("refunds")              # the case waits for a person

    sim.table(payments).update("o-2", open_chargeback=True)
    sim.settle()
    assert sim.approvals("refunds") == []              # the request left the queue
    assert sim.action(refund).calls() == []

    sim.table(payments).update("o-2", open_chargeback=False)
    sim.settle()
    sim.respond(request, "approved")                   # the answer still counts
    sim.advance(timedelta(minutes=1))
    assert len(sim.action(refund).applied()) == 1


def test_chargeback_after_the_refund(sim: Simulation) -> None:
    open_ticket(sim, "case-3", "o-3", dollars=40)
    sim.advance(timedelta(minutes=1))
    assert len(sim.action(refund).applied()) == 1

    sim.table(payments).update("o-3", open_chargeback=True)
    sim.advance(timedelta(minutes=1))
    assert len(sim.action(reverse).applied()) == 1     # the refund was undone
```

Useful points to place a change:

- before the first run, so the decision sees it
- while a step waits on a model, an observable or a person
- inside an effect's settle window, before the gate sends it, where the change withdraws the effect at no cost
- after the effect is confirmed, where the change undoes a maintained effect and leaves a committed one
- after the case ended, where the change does nothing.

Share one `Simulation` across a module with a fixture and give each test its own case IDs and rows, because starting a simulation deploys the whole engine.

## Test how a case ends

A case ends when its row leaves the cases view, when it is stopped, or when its body returns `ctx.end`. Test each ending, and what it does to maintained and committed effects:

```python
def test_departure_undoes_the_hold_and_keeps_the_mail(sim: Simulation) -> None:
    sim.cases(recalls).insert({"order_id": "o-5", "shipped": True})
    sim.advance(timedelta(minutes=1))
    assert len(sim.action(hold_order).applied()) == 1
    assert len(sim.action(send_email).applied()) == 1

    sim.cases(recalls).delete("o-5")                    # the recall is lifted
    sim.advance(timedelta(minutes=1))
    assert len(sim.action(release_order).applied()) == 1   # the maintained hold is undone
    assert len(sim.action(send_email).applied()) == 1      # the committed mail stays


def test_stop(sim: Simulation) -> None:
    sim.cases(recalls).insert({"order_id": "o-6", "shipped": False})
    sim.advance(timedelta(minutes=1))
    sim.stop(recall_hold, "o-6")                        # as if the row left
    sim.settle()
    assert len(sim.action(release_order).applied()) == 1


def test_a_second_recall_is_a_new_case(sim: Simulation) -> None:
    sim.cases(recalls).insert({"order_id": "o-7", "shipped": False})
    sim.settle()
    sim.cases(recalls).delete("o-7")
    sim.settle()
    sim.cases(recalls).insert({"order_id": "o-7", "shipped": False})
    sim.settle()
    assert sim.stays(recall_hold, "o-7") == ["o-7", "o-7~1"]
```

- `sim.outcome(wf, key)` is the case's current outcome, what its newest done run returned. It reads a live case.
- `sim.result(wf, key)` is how the case ended: `status` `"done"` once it ended with `ctx.end`, `"failed"` when its latest run raised, and `None` otherwise.
- `sim.stop(wf, key)` stops a case, as `Client.stop`.
- `sim.stays(wf, key)` lists the case IDs of a row's stays, oldest first.

For a workflow with a cases view, `key` is the row key, and these read or stop the row's newest stay.

### Inject failures and crashes

- `sim.fail_requests("act", after_running=True)` lets the next action body run and loses its answer, so the target wrote and the runtime cannot tell. Without `after_running` the body does not run and the worker fails the item. `timeout=True` makes the item pass its deadline, `refuse=True` makes the worker refuse it as something it does not serve, which parks that work until a restart, and `times=` repeats the fault. The same works for `"invoke"` and `"observe"`.
- `sim.kill_worker(sim.workers[0])` disconnects one worker as a crash does: what it was running gets no answer. `sim.stop_workers()` takes every worker away, or those of one `code_version`, so that work waits, and `sim.start_workers()` brings them back. `Simulation(..., workers=2)` connects two workers of each code version, so a killed worker's work has another to go to.
- `sim.restart()` stops the runtime and starts a new one on the same database, as after a crash. Work in flight is recovered by the ordinary loops.
- `sim.action(a).unknown()` makes every call raise `OutcomeUnknownError`, and `.fails(permanent=False)` raises `RetryableError`. Neither writes.
- `sim.action(a).lost_response()` writes and then raises `TimeoutError`, the case a lost response leaves: `applied()` lists the write though the call raised.

### Test an unknown effect and its decision

```python
def test_lost_email_needs_an_operator(sim: Simulation) -> None:
    sim.fail_requests("act", after_running=True)       # the email is sent, the answer lost
    open_ticket(sim, "case-4", "o-4", dollars=40)
    sim.advance(timedelta(minutes=1))

    (e,) = [u for u in sim.client.unknown_effects() if u.action == "email.send"]
    assert sim.describe(wf, "case-4").status == "waiting"   # the case waits for a decision
    sim.client.decide(e.effect_id, "done", by="test")
    sim.settle()
    assert sim.describe(wf, "case-4").status == "live"
```

`sim.client` is a `Client` on the simulation's database, for operations `Simulation` does not mirror: `unknown_effects`, `decide`, `pause`, `resume` and `resolve_conflict`.

### Test a code change

```python
sim.deploy(v2.wf, code_version="v2", actions=[refund, reverse, send_email], views=[orders, payments, policy])
print(sim.rollout(wf, "v2", plan=True))   # what would change, nothing written
sim.rollout(wf, "v2")                     # RolloutRefused if it undoes confirmed work
sim.settle()
```

`replace=True` replaces every deployed version, as `mz-workflows deploy --replace` does. `sim.retire("sim")` removes a version once nothing names it, as `mz-workflows retire` does.

## Inspect a case

`sim.describe(wf, case_id)` returns the same `CaseDescription` as `mz-workflows why`. `sim.output(wf, case_id, step, *args)` returns a step's sealed output. `sim.effects(action)` lists every effect of an action with its status. See [Testing reference](../reference/testing.md).

## Related

- [Reference: testing](../reference/testing.md)
- [Steps](steps.md)
- [Handling effect outcomes](effect-outcomes.md)
