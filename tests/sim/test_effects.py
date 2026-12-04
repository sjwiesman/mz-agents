"""Effects through the real engine and runtime: how outcomes and transport faults
are classified, budgets, checks, settle windows and conflicts.

One Simulation serves the module. Each test uses its own case IDs, and the
action bodies look up per-ID behavior in OUTCOMES. The bodies commit their
effect and stay live, and a test reads what a case decided as its outcome.
"""

from __future__ import annotations

import time
from collections.abc import Iterator
from datetime import timedelta
from decimal import Decimal

import pytest
from pydantic import BaseModel

from mz_workflows import (
    Action,
    Budget,
    Ctx,
    EffectAbandonedError,
    EffectError,
    Idempotent,
    OutcomeUnknownError,
    PermanentError,
    Rate,
    Retry,
    RetryableError,
    Workflow,
    action,
    observable,
    view,
)
from mz_workflows.protocol.identity import effect_key
from mz_workflows.testing import Simulation

pytestmark = pytest.mark.usefixtures("mz")


class Job(BaseModel):
    mode: str
    amount: int


class Args(BaseModel):
    id: str
    amount: int = 0


class Health(BaseModel):
    healthy: bool


class Noise(BaseModel):
    n: int


class Ledger(BaseModel):
    balance: Decimal


jobs = view("s.jobs", key="id", row=Job)
health = view("s.health", key="provider", row=Health)
noise = view("s.noise", key="id", row=Noise)
ledger = view("s.ledger", key="id", row=Ledger)
wf = Workflow("jobs", cases=jobs, grace=timedelta(0))

RETRY = Retry(max_attempts=3, backoff=timedelta(seconds=1))


@action("t.idem", key=("id",), idempotency=Idempotent(ttl=timedelta(hours=1)), retry=RETRY)
def idem(args: Args, idempotency_key: str) -> None: ...


@action("t.once", key=("id",), retry=RETRY)
def once(args: Args, idempotency_key: str) -> None: ...


@action("t.ping", key=("id",), budget=Budget(rate=Rate(2, per=timedelta(hours=2))))
def ping(args: Args, idempotency_key: str) -> None: ...


@action("t.pay", key=("id",), budget=Budget(value=lambda a: a.amount, value_limit=250, window=timedelta(days=1)))
def pay(args: Args, idempotency_key: str) -> None: ...


@action("t.payout", key=("id",), settle=timedelta(hours=1), idempotency=Idempotent(ttl=timedelta(hours=1)))
def payout(args: Args, idempotency_key: str) -> None: ...


@payout.hold_while
def bank_down(ctx: Ctx, args: Args) -> bool:
    row = ctx.rows(health).get("bank")
    return row is None or not row.healthy  # Fails closed: no health row, no payouts.


@action("t.claim", key=("id",), settle=timedelta(minutes=30))
def claim(args: Args, idempotency_key: str) -> None: ...


@action("t.slow", key=("id",), settle=timedelta(hours=1))
def slow(args: Args, idempotency_key: str) -> None: ...


@action("t.debit", key=("id",))
def debit(args: Args, idempotency_key: str) -> None: ...


@observable("t.lookup", retry=Retry(max_attempts=2))
def lookup(key: str) -> str:
    raise NotImplementedError


class Reship(BaseModel):
    order_id: str


@action("t.reship", key=("order_id",), idempotency=Idempotent(ttl=timedelta(hours=1)), retry=RETRY)
def reship(args: Reship, idempotency_key: str) -> str:
    raise NotImplementedError


reships = Workflow("reships")


@action("t.ship_once", key=("order_id",))
def ship_once(args: Reship, idempotency_key: str) -> str:
    raise NotImplementedError


SHIPPED: dict[str, list[str]] = {}  # order -> the outcome of each call: a tracking number, or "unknown".


def ship_scripted(args: Reship, idempotency_key: str) -> str:
    plan = SHIPPED[args.order_id]
    outcome = plan.pop(0) if len(plan) > 1 else plan[0]
    if outcome == "unknown":
        raise OutcomeUnknownError("the carrier timed out")
    return outcome


shipper = Workflow("shipper")


@shipper.run
async def ship_body(ctx: Ctx, inp: dict) -> str:
    try:
        return ctx.end(await ctx.commit(ship_once, Reship(order_id=ctx.key)))
    except EffectAbandonedError as e:
        return ctx.end(f"abandoned by {e.decided_by}")


# Commits a shipment without awaiting it and stays live, reporting its outcome: the declaration itself
# follows an operator's decision on an `unknown` shipment.
forgetter = Workflow("forgetter")


@forgetter.run
async def forget_body(ctx: Ctx, inp: dict) -> object:
    o = ctx.commit(ship_once, Reship(order_id=ctx.key)).outcome
    return None if o is None else [o.state, o.result]


@reships.run
async def resend(ctx: Ctx, inp: dict) -> str:
    return await ctx.commit(reship, Reship(order_id=ctx.key))


@action(
    "t.window",
    key=("id",),
    idempotency=Idempotent(ttl=timedelta(minutes=10)),
    retry=Retry(max_attempts=50, backoff=timedelta(minutes=1)),
)
def window(args: Args, idempotency_key: str) -> None: ...


@action("t.first", key=("id",), settle=timedelta(hours=1), on_conflict="first")
def first(args: Args, idempotency_key: str) -> None: ...


@action("t.lost", key=("id",), idempotency=Idempotent(ttl=timedelta(hours=1)), retry=RETRY)
def lost(args: Args, idempotency_key: str) -> None: ...


@action("t.lostonce", key=("id",), retry=RETRY)
def lostonce(args: Args, idempotency_key: str) -> None: ...


@action("t.single", key=("id",), idempotency=Idempotent(ttl=timedelta(hours=1)))
def single(args: Args, idempotency_key: str) -> None: ...


ACTIONS = {
    a.name.removeprefix("t."): a
    for a in (idem, once, ping, pay, payout, claim, slow, debit, window, first, lost, lostonce, single)
}
SHARED = {"claim": "shared", "first": "shared-first"}
SEEN: list[Decimal] = []


@wf.run
async def go(ctx: Ctx, job: Job) -> object:
    if job.mode == "observable":
        return await ctx.observe(lookup, ctx.key)
    if job.mode == "slow":
        ctx.rows(noise).get("n")  # A premise the effect does not depend on.
    if job.mode == "debit":
        row = ctx.rows(ledger).get("acct")
        assert row is not None
        SEEN.append(row.balance)
    key = SHARED.get(job.mode, ctx.key)
    try:
        # Raise on unknown: these cases test how outcomes are classified, not operators' decisions.
        await ctx.commit(ACTIONS[job.mode], Args(id=key, amount=job.amount), on_unknown="raise")
    except EffectError as e:
        return e.state
    return "confirmed"


# Per case ID, the outcome of each successive call: ok, retryable, permanent,
# unknown, or boom (an exception the action does not classify).
OUTCOMES: dict[str, list[str]] = {}
ERRORS = {
    "retryable": RetryableError,
    "permanent": PermanentError,
    "unknown": OutcomeUnknownError,
    "boom": RuntimeError,
}


def scripted(args: Args, idempotency_key: str) -> None:
    plan = OUTCOMES.get(args.id) or ["ok"]
    outcome = plan.pop(0) if len(plan) > 1 else plan[0]
    if outcome != "ok":
        raise ERRORS[outcome](outcome)


@pytest.fixture(scope="module")
def sim() -> Iterator[Simulation]:
    with Simulation(
        wf,
        reships,
        shipper,
        forgetter,
        actions=[*ACTIONS.values(), reship, ship_once],
        observables=[lookup],
        views=[health, noise, ledger],
    ) as sim:
        for a in (idem, once, window):
            sim.action(a).runs(scripted)
        for a in (lost, lostonce):
            sim.action(a).lost_response()
        sim.action(reship).runs(lambda args, key: "TRK-1")
        sim.action(ship_once).runs(ship_scripted)
        sim.observable(lookup).returns(lambda key: f"answer for {key}")
        yield sim


def start(sim: Simulation, case: str, mode: str, amount: int = 0) -> None:
    sim.cases(wf).insert({"id": case, "mode": mode, "amount": amount})


def calls(sim: Simulation, a: Action, case: str) -> list[str]:
    """The idempotency keys of every call the target received for `case`."""
    return [k for args, k, _ in sim.action(a).log if args.id == case]


def output(sim: Simulation, case: str) -> object:
    return sim.outcome(wf, case)


@pytest.mark.parametrize(
    "mode, outcomes, attempts, final",
    [
        ("idem", ["retryable", "ok"], 2, "confirmed"),
        ("idem", ["retryable"], 3, "failed"),
        ("idem", ["permanent"], 1, "failed"),
        ("idem", ["unknown", "ok"], 2, "confirmed"),
        ("idem", ["unknown"], 3, "unknown"),
        ("idem", ["boom", "ok"], 2, "confirmed"),
        ("once", ["retryable", "ok"], 2, "confirmed"),
        ("once", ["unknown"], 1, "unknown"),
        ("once", ["boom"], 1, "unknown"),
    ],
)
def test_action_outcomes(sim: Simulation, mode: str, outcomes: list[str], attempts: int, final: str) -> None:
    """Retries reuse the idempotency key. A not-idempotent action whose outcome is
    unknown is never called again."""
    case = f"{mode}-{'-'.join(outcomes)}"
    OUTCOMES[case] = list(outcomes)
    start(sim, case, mode)
    sim.settle()
    keys = calls(sim, ACTIONS[mode], case)
    assert len(keys) == attempts and len(set(keys)) == 1
    assert output(sim, case) == final


@pytest.mark.parametrize(
    "case, mode, fault, calls_made, final",
    [
        ("lost-request", "idem", {"status": 503}, 1, "confirmed"),
        ("lost-response", "idem", {"timeout": True, "after_running": True}, 2, "confirmed"),
        ("ran-then-503", "once", {"status": 503, "after_running": True}, 1, "unknown"),
        ("timed-out", "once", {"timeout": True}, 0, "unknown"),
        # A lost response is no answer, so it does not use up max_attempts=1: only the window bounds it.
        ("lost-single", "single", {"timeout": True, "after_running": True}, 2, "confirmed"),
        ("503-single", "single", {"status": 503, "after_running": True, "times": 2}, 3, "confirmed"),
    ],
)
def test_act_transport_faults_are_unknown(
    sim: Simulation, case: str, mode: str, fault: dict, calls_made: int, final: str
) -> None:
    """A 5xx or timeout on /act may or may not have run the body: an idempotent
    action is retried with the same key, any other is final `unknown`."""
    sim.fail_requests("/act", **fault)
    start(sim, case, mode)
    sim.settle()
    assert len(calls(sim, ACTIONS[mode], case)) == calls_made
    assert output(sim, case) == final


@pytest.mark.parametrize("mode, attempts", [("lost", 3), ("lostonce", 1)])
def test_a_lost_response_is_an_applied_write(sim: Simulation, mode: str, attempts: int) -> None:
    """A body that writes and then times out has written: `applied()` lists the write once, and the
    effect ends `unknown`, never `failed`."""
    case = f"lost-{mode}"
    start(sim, case, mode)
    sim.settle()
    assert len(calls(sim, ACTIONS[mode], case)) == attempts
    assert [a.id for a in sim.action(ACTIONS[mode]).applied() if a.id == case] == [case]
    assert output(sim, case) == "unknown"


def test_commit_returns_result(sim: Simulation) -> None:
    """`await ctx.commit(...)` returns what the action body returned."""
    sim.start(reships, "c1", {})
    sim.settle()
    assert sim.outcome(reships, "c1") == "TRK-1"


def test_result_survives_lost_act_response(sim: Simulation) -> None:
    """The body ran but its answer was lost: the retry's result is recorded."""
    sim.fail_requests("/act", status=503, after_running=True)
    sim.start(reships, "c2", {})
    sim.settle()
    assert sim.outcome(reships, "c2") == "TRK-1"
    assert len([a for a in sim.action(reship).calls() if a.order_id == "c2"]) == 2


@pytest.mark.parametrize("path, mode", [("/invoke", "observable"), ("/observe", "observable"), ("/act", "idem")])
def test_endpoint_refusals_park_until_restart(sim: Simulation, path: str, mode: str) -> None:
    """A 4xx records nothing and is not retried until the runtime restarts."""
    case = f"refused-{path.strip('/')}"
    sim.fail_requests(path, status=401)
    start(sim, case, mode)
    sim.settle()
    assert sim.outcome(wf, case) is None
    if mode == "idem":
        assert calls(sim, idem, case) == []

    sim.restart()
    sim.settle()
    assert output(sim, case) in ("confirmed", f"answer for {case}")


def attempts(sim: Simulation, case: str) -> list[int]:
    """The logical times of the `attempting` rows of the effect of `case`."""
    return [
        int(r[0])
        for r in sim._query(
            "SELECT at::text FROM outbox WHERE state = 'attempting' AND args ->> 'id' = %s ORDER BY at", [case]
        )
    ]


def test_restart_does_not_extend_window(sim: Simulation) -> None:
    """The idempotency window runs from the effect's first attempt in the outbox,
    so a runtime that resumes the effect after a restart sends nothing outside
    it."""
    OUTCOMES["window-1"] = ["unknown"]
    start(sim, "window-1", "window")
    deadline = time.monotonic() + 30
    while not attempts(sim, "window-1"):
        assert time.monotonic() < deadline, "the effect was never attempted"
        time.sleep(0.05)
    time.sleep(timedelta(minutes=6) / sim.time_scale / timedelta(seconds=1))
    sim.restart()
    sim.settle()
    ttl_ms = timedelta(minutes=10) / sim.time_scale / timedelta(milliseconds=1)
    made = attempts(sim, "window-1")
    assert output(sim, "window-1") == "unknown"
    assert [t for t in made if t - made[0] >= ttl_ms] == []


def test_sweep_recovers_stuck_effects_without_a_restart(sim: Simulation) -> None:
    """An effect left `admitted` or `attempting` for longer than stuck_effects
    allows is recovered by the running runtime's sweep."""
    old = str(sim._now() - 10 * 60 * 1000)

    def plant(effect_id: str, action: Action, case: str, state: str) -> None:
        sim._sql(
            "INSERT INTO outbox (workflow, effect_id, action, key, args, state, at) "
            "VALUES ('jobs', %s, %s, %s, %s::jsonb, %s, %s::text::mz_timestamp)",
            [effect_id, action.name, f'["{case}"]', f'{{"id": "{case}", "amount": 0}}', state, old],
        )

    def state(effect_id: str) -> str:
        return sim._query("SELECT state FROM effect_state WHERE effect_id = %s", [effect_id])[0][0]

    plant("d" * 32, once, "swept-once", "attempting")
    plant("e" * 32, idem, "swept-gone", "admitted")
    deadline = time.monotonic() + 30
    while (state("d" * 32), state("e" * 32)) != ("unknown", "released"):
        assert time.monotonic() < deadline, (state("d" * 32), state("e" * 32))
        time.sleep(0.1)
    assert calls(sim, once, "swept-once") == []


def test_observable_transport_faults_are_retried(sim: Simulation) -> None:
    sim.fail_requests("/observe", status=503)
    sim.fail_requests("/invoke", status=503)
    start(sim, "observable-503", "observable")
    sim.settle()
    assert output(sim, "observable-503") == "answer for observable-503"


def test_observable_error_retries_after_expiry(sim: Simulation) -> None:
    """An observable's error result expires after error_retry. The call opens again, and
    the body re-runs on the new answer."""
    down = {"observable-expiry"}

    def answer(key: str) -> str:
        if key in down:
            raise PermanentError("down")
        return f"answer for {key}"

    sim.observable(lookup).returns(answer)
    try:
        start(sim, "observable-expiry", "observable")
        sim.settle()
        res = sim.result(wf, "observable-expiry")
        assert res is not None and res.status == "failed"
        down.clear()
        sim.advance(timedelta(minutes=6))
        assert output(sim, "observable-expiry") == "answer for observable-expiry"
    finally:
        sim.observable(lookup).returns(lambda key: f"answer for {key}")


def test_rate_and_value_budgets(sim: Simulation) -> None:
    """Over budget, an effect waits until spend leaves the window."""
    for i in range(3):
        start(sim, f"ping-{i}", "ping")
        start(sim, f"pay-{i}", "pay", 100)
    sim.settle()

    def admitted(a: Action) -> int:
        return sum(e["status"] == "confirmed" for e in sim.effects(a))

    assert (admitted(ping), admitted(pay)) == (2, 2)

    sim.advance(timedelta(hours=2))  # The rate window passes. The value window (a day) does not.
    assert (admitted(ping), admitted(pay)) == (3, 2)


def test_hold_while(sim: Simulation) -> None:
    start(sim, "po-1", "payout", 500)
    sim.advance(timedelta(hours=1))
    assert sim.action(payout).calls() == []  # No health row: the hold fails closed.

    sim.table(health).insert({"provider": "bank", "healthy": True})
    sim.settle()
    assert output(sim, "po-1") == "confirmed" and len(calls(sim, payout, "po-1")) == 1

    # A hold that re-engages inside the settle window blocks admission again.
    start(sim, "po-2", "payout", 10)
    sim.settle()
    sim.table(health).update("bank", healthy=False)
    sim.advance(timedelta(hours=1))
    assert calls(sim, payout, "po-2") == []
    sim.table(health).update("bank", healthy=True)
    sim.settle()
    assert len(calls(sim, payout, "po-2")) == 1


def test_settle_window_survives_reruns(sim: Simulation) -> None:
    """A re-run that declares the same effect keeps its first emission time, so
    unrelated changes cannot postpone it forever."""
    sim.table(noise).insert({"id": "n", "n": 0})
    start(sim, "slow-1", "slow")
    sim.advance(timedelta(minutes=40))
    sim.table(noise).update("n", n=1)
    sim.advance(timedelta(minutes=40))  # 80 minutes since emission, 40 since the re-run.
    assert len(calls(sim, slow, "slow-1")) == 1


def test_a_conflict_waits_for_an_operator(sim: Simulation) -> None:
    """Different args under one key: neither runs until one is chosen. A pause while both are declared
    keeps the first from being admitted before the second exists."""
    sim.client.pause(action=claim.name)
    start(sim, "conflict-a", "claim", 1)
    start(sim, "conflict-b", "claim", 2)
    sim.settle()
    sim.client.resume(action=claim.name)
    sim.advance(timedelta(minutes=30))
    assert sim.action(claim).calls() == []

    chosen = next(e for e in sim.effects(claim) if e["args"] == {"id": "shared", "amount": 2})
    sim.client.resolve_conflict(claim.name, effect_key(["id"], chosen["args"]), chosen["effect_id"], resolver="ops")
    sim.settle()
    assert [a.amount for a in sim.action(claim).calls()] == [2]
    assert output(sim, "conflict-b") == "confirmed" and output(sim, "conflict-a") == "superseded"


def test_on_conflict_first(sim: Simulation) -> None:
    """With on_conflict="first", the version declared first runs and the other is
    superseded, with no operator."""
    start(sim, "first-a", "first", 300)
    sim.settle()
    start(sim, "first-b", "first", 250)
    sim.advance(timedelta(hours=1))
    assert [a.amount for a in sim.action(first).applied()] == [300]
    assert output(sim, "first-a") == "confirmed" and output(sim, "first-b") == "superseded"


def test_numerics_keep_every_digit(sim: Simulation) -> None:
    """A numeric with more digits than a double reaches user code and the
    engine's `row:` keys exactly."""
    sim.table(ledger).insert({"id": "acct", "balance": Decimal("12345678901234567.01")})
    start(sim, "acct", "debit")
    sim.settle()
    assert set(SEEN) == {Decimal("12345678901234567.01")} and all(isinstance(b, Decimal) for b in SEEN)
    row = sim.client.conn.execute("SELECT val FROM world_rows WHERE key = 'row:s.ledger/acct/balance'").fetchone()
    assert row is not None and row["val"] == Decimal("12345678901234567.01")


twin = Workflow("twin")


@action("t.twin", key=("id",), idempotency=Idempotent(ttl=timedelta(hours=1)))
def twin_act(args: Args, idempotency_key: str) -> None: ...


@twin.run
async def twin_go(ctx: Ctx, inp: dict) -> str:
    await ctx.commit(twin_act, Args(id=ctx.key))
    return ctx.end("ok")


def test_two_runtimes_admit_once(mz: str) -> None:
    """Two runtimes on one engine each see every effect eligible. Each effect is
    executed once."""
    with Simulation(twin, actions=[twin_act], runtimes=2) as sim:
        for i in range(8):
            sim.start(twin, f"t{i}", {})
        sim.settle(timedelta(seconds=90))  # Eight subscriptions on a loaded emulator.
        ids = [a.id for a in sim.action(twin_act).calls()]
        assert sorted(ids) == [f"t{i}" for i in range(8)]
        assert all((r := sim.result(twin, f"t{i}")) is not None and r.output == "ok" for i in range(8))


def shipped(sim: Simulation, order: str) -> list[str]:
    """The idempotency keys of every call of `t.ship_once` for `order`."""
    return [k for args, k, _ in sim.action(ship_once).log if args.order_id == order]


def unknown_of(sim: Simulation, order: str) -> str:
    """The `unknown` effect of `order`, once there is one."""
    deadline = time.monotonic() + 30
    while True:
        found = [u for u in sim.client.unknown_effects() if u.args.get("order_id") == order and u.decision is None]
        if found:
            return found[0].effect_id
        assert time.monotonic() < deadline, f"no unknown effect for {order}"
        time.sleep(0.05)


@pytest.mark.parametrize(
    "order, choice, result, outcomes, output, calls",
    [
        ("d-done", "done", "TRK-op", ["unknown"], "TRK-op", 1),
        ("d-abandon", "abandon", None, ["unknown"], "abandoned by ops", 1),
        ("d-reissue", "reissue", None, ["unknown", "TRK-2"], "TRK-2", 2),
    ],
)
def test_an_unknown_effect_waits_for_an_operators_decision(
    sim: Simulation, order: str, choice: str, result: str | None, outcomes: list[str], output: str, calls: int
) -> None:
    """Awaiting an `unknown` effect waits for a decision: `done` returns the recorded result, `abandon`
    raises EffectAbandonedError, and `reissue` sends the next issue under a new idempotency key."""
    SHIPPED[order] = list(outcomes)
    case = sim.start(shipper, order, {})
    eid = unknown_of(sim, order)
    sim.settle()
    desc = case.describe()
    assert desc.status == "waiting" and any("decision" in n for n in desc.notes.values()), desc.notes
    assert sim.result(shipper, order) is None
    sim.client.decide(eid, choice, by="ops", result=result, note="checked the carrier")  # ty: ignore[invalid-argument-type]
    assert case.result(timedelta(seconds=60)).output == output
    keys = shipped(sim, order)
    assert len(keys) == calls and len(set(keys)) == calls
    (decided,) = [u for u in sim.client.unknown_effects() if u.effect_id == eid]
    assert (decided.decision, decided.decided_by) == (choice, "ops")
    with pytest.raises(ValueError, match="already has a decision"):
        sim.client.decide(eid, "abandon", by="ops")


def test_decide_refuses_an_effect_that_is_not_unknown(sim: Simulation) -> None:
    SHIPPED["d-ok"] = ["TRK-ok"]
    assert sim.start(shipper, "d-ok", {}).result(timedelta(seconds=60)).output == "TRK-ok"
    eid = sim._query("SELECT effect_id FROM effect_state WHERE args ->> 'order_id' = 'd-ok'")[0][0]
    with pytest.raises(ValueError, match="not unknown: confirmed"):
        sim.client.decide(eid, "done", by="ops")


def test_an_unawaited_unknown_effect_follows_a_reissue_decision(sim: Simulation) -> None:
    """A body that never awaits its commit: the shipment ends `unknown`, the run is done and waits for
    nothing, and once an operator chooses `reissue` the declaration names the next issue, which is sent
    under a new idempotency key."""
    SHIPPED["u-reissue"] = ["unknown", "TRK-9"]
    case = sim.start(forgetter, "u-reissue", {})
    eid = unknown_of(sim, "u-reissue")
    sim.settle()
    assert case.describe().status == "live" and sim.outcome(forgetter, "u-reissue") is None
    sim.client.decide(eid, "reissue", by="ops")
    sim.settle()
    assert sim.outcome(forgetter, "u-reissue") == ["confirmed", "TRK-9"]
    keys = shipped(sim, "u-reissue")
    assert len(keys) == 2 and len(set(keys)) == 2
