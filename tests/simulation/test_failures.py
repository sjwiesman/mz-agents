"""What happens to one row when its code or its worker fails, and to the rows next to it."""

from dataclasses import replace

import pytest

from .clock import execute, now
from .generate import isolation, order, price, refund, stock, trip
from .run import World, run
from .schedule import Edit, Fault, Mood, Schedule, Worker

ROWS = (price(3), order("x", "price"), order("y", "price", 2, sku="b"), price(4, "b"))


def failures(schedule: Schedule):
    """Each failure that was ever visible, with the time of its commit, and the end of the run."""

    async def main():
        world = World(schedule, None)
        seen: list[tuple[int, str, str]] = []

        def look():
            for failure in world.db.failures():
                item = (failure["since"] - 1_800_000_000_000, failure["kind"], failure["reason"])
                if item not in seen:
                    seen.append(item)

        world.db.watchers.append(look)
        return await world.run(), seen

    return execute(main)


def test_an_error_is_visible_and_waits_for_a_change():
    """The code fails on this price. Nobody retries, and the next price brings the answer."""
    broken = replace(Schedule((price(-1), *ROWS[1:], price(5, at=700))), clerk=0)
    result, seen = failures(broken)
    assert not result.broken
    [(_, kind, reason)] = seen
    assert kind == "raised" and reason.startswith("ValueError")
    # The message can hold private data, so it stays in the log of the worker.
    assert "negative" not in reason
    assert result.reached["raise in total"] == 1
    assert result.answers[("fulfil", "x")] == "5"


def test_a_row_that_kills_workers_is_given_up_after_three():
    poison = replace(Schedule((price(-2), *ROWS[1:]), workers=(Worker(), Worker()), slots=2), clerk=0)
    result, seen = failures(poison)
    assert not result.broken
    assert result.answers[("fulfil", "y")] == "8"
    assert result.reached["raise in total"] == 3
    [(at, kind, _)] = seen
    # One second and then ten lie between the three.
    assert kind == "lost" and 11_000 < at < 13_000


def test_repairs_across_worker_losses():
    """Sweep repairs across each crash, both before and after the runtime learns of it."""
    plan = Schedule((price(-2), *ROWS[1:]), clerk=0, fence_ms=20, calm=14_000)
    crashes = []

    async def observe():
        world = World(plan, None)

        def crash(worker):
            crashes.append(now())
            world.network.crash(worker)

        world.provider.crash = crash
        return await world.run()

    control = execute(observe)
    assert not control.broken and len(crashes) == 3
    for attempt, at in enumerate(crashes, 1):
        for delay in (0, 400):
            repaired = replace(plan, edits=(*plan.edits, price(5, at=at + delay)))
            result, seen = failures(repaired)
            assert not result.broken, (attempt, delay, result.broken)
            assert result.reached["raise in total"] == attempt
            assert result.reached["an evaluation retried after its pause"] == attempt
            assert result.answers[("fulfil", "x")] == "5"
            assert result.answers[("fulfil", "y")] == "8"
            if attempt == len(crashes):
                assert bool(seen) == bool(delay)


@pytest.mark.parametrize("how,kind", [("raise", "raised"), ("crash", "lost")])
def test_a_person_can_retry(how, kind):
    """The code works the second time, or the fourth, and only a person can know that it might."""
    times = 1 if how == "raise" else 3
    schedule = Schedule(ROWS, moods=(Mood("fulfil", "x", how, times),))
    result, seen = failures(schedule)
    assert not result.broken
    assert [item[1] for item in seen] == [kind]
    assert result.reached["a person retried a failure"] == 1
    assert result.answers[("fulfil", "x")] == "3"


def test_an_idempotent_action_goes_out_again_under_its_operation():
    """The worker dies after the letter is out. The same operation goes to the next worker, and nobody is asked."""
    schedule = Schedule((order("x", "mail"),), faults=(Fault(0, "acted", 1, "kill"),))
    result = run(replace(schedule, clerk=0))
    assert not result.broken
    assert result.answers[("fulfil", "x")] == "letter for x"


@pytest.mark.parametrize("then", ["fails", "deleted"])
def test_a_failing_row_keeps_what_it_held(then):
    """The order no longer needs its shelf, but the run that would say so fails. Deleting the row gives it back."""
    edits = [price(-1), stock(3), order("x", "hold", 2), order("x", "price", at=400)]
    if then == "deleted":
        edits.append(Edit(900, "app.orders", "x"))

    async def main():
        world = World(replace(Schedule(tuple(edits)), clerk=0), None)
        return await world.run(), world.kept("reserve")

    result, kept = execute(main)
    assert not result.broken
    assert kept == ({"x": 2} if then == "fails" else {})


@pytest.mark.parametrize("kind", ["ship", "mail"])
@pytest.mark.parametrize("how", ["done", "refused"])
@pytest.mark.parametrize("back", [False, True])
def test_what_is_settled_for_good_cannot_change(kind, how, back):
    """The order asks for more once its van has left. It says so in mw.failures until it asks for the old number."""
    edits = [order("x", kind, 2), order("x", kind, 3, at=500)] + [order("x", kind, 2, at=900)] * back
    moods = (Mood(kind, "x", "refuse"),) if how == "refused" else ()
    result, seen = failures(Schedule(tuple(edits), moods=moods, clerk=0))
    assert not result.broken
    [(at, name, reason)] = seen
    assert name == "stuck" and 500 <= at < 700 and '"units":2' in reason
    right = "refused" if how == "refused" else {"ship": "van for x", "mail": "letter for x"}[kind]
    assert result.answers == ({("fulfil", "x"): right} if back else {})


def test_a_refused_undo_leaves_the_answer_alone():
    """The order now asks for a price and gets it. The shelf that it had stays, and somebody has to look at it."""
    edits = (price(3), stock(3), order("x", "hold", 2), order("x", "price", at=400))
    result, seen = failures(Schedule(edits, moods=(Mood("undo reserve", "x", "refuse"),)))
    assert not result.broken
    assert {kind for _, kind, _ in seen} == {"refused"}
    assert result.answers[("fulfil", "x")] == "3"


@pytest.mark.parametrize("how", ["late", "stray", "crash", "unknown"])
def test_a_person_settles_a_lost_refund(how):
    """The shipment is refused and the refund of the charge has no answer. The saga ends once somebody has one."""
    result, _ = failures(Schedule((trip("x"),), moods=refund("x", how)))
    assert not result.broken
    assert result.reached["a person settled a call"]
    # Only a refund that has happened gets a receipt.
    assert (result.reached["a person settled an undo"] > 0) == (how in ("late", "stray"))


@pytest.mark.parametrize("kind,answer", [("ship", "van for x"), ("mail", "letter for x")])
def test_a_request_can_land_after_everybody_gave_up(kind, answer):
    """The handler times out and the outcome is unknown. Then the van goes out after all, and only once."""
    schedule = Schedule((order("x", kind),), moods=(Mood(kind, "x", "stray", 1),))
    result = run(schedule)
    assert not result.broken
    assert result.reached["a call took effect after the runtime had given up on it"] == 1
    assert result.answers[("fulfil", "x")] == answer


def test_a_slow_person_leaves_the_letter_to_the_engine():
    """Nobody settles the outcome within a second, so the letter goes out again under the same operation."""
    schedule = Schedule((order("x", "mail"),), faults=(Fault(0, "acted", 1, "kill"),), clerk=3000)
    result = run(schedule)
    assert not result.broken
    assert result.reached["an idempotent action went out again"] == 1
    assert result.answers[("fulfil", "x")] == "letter for x"


def test_a_job_can_meet_a_worker_that_has_just_left():
    """A run that got its room runs again a millisecond later, on the same worker. The connection closes before the
    next cut, so the runtime learns of the loss and of the new job at once. The job goes back and runs elsewhere.
    """
    schedule = Schedule((stock(3), order("x", "hold", 2)), faults=(Fault(0, "at", 111, "kill"),), jitter=1)
    result = run(schedule)
    assert not result.broken
    assert result.reached["a run was assigned to a worker that had left"] == 1
    assert result.answers[("fulfil", "x")] == "held"


def test_a_silent_worker_loses_its_job():
    """It holds its connection and says nothing. The other worker takes over when the lease is up."""
    schedule = Schedule(
        ROWS[:2], workers=(Worker(), Worker()), slots=2, faults=(Fault(0, "send", 2, "stall", 60_000),), calm=1500
    )
    result = run(schedule)
    assert not result.broken
    assert result.answers[("fulfil", "x")] == "3"


# Two processes with three workers each. The orders are long enough to share a process.
CROWD = tuple(Worker(at=20 * i, process=1 + i % 2) for i in range(6))


def crowd(*edits: Edit, moods: tuple[Mood, ...] = (), clerk: int = 0, **changes) -> Schedule:
    schedule = Schedule((price(3), *edits), workers=CROWD, slots=6, moods=moods, clerk=clerk, tick=20)
    return replace(schedule, calm=max(edit.at for edit in edits) + 1000, **changes)


def test_a_row_is_not_given_up_for_its_neighbors():
    """One order crashes its process every time. The others share its first two processes, and all get an answer."""
    # The fee takes a while, so that the healthy orders are still there when the process dies.
    healthy = [order(f"y{i}", "fee", sku=f"s{i}", at=at) for at in (300,) for i in range(5)]
    again = [order(f"z{i}", "fee", sku=f"t{i}", at=at) for i, at in enumerate((1290, 1300, 1310, 1320))]
    result, seen = failures(crowd(*healthy, *again, order("x", "price", at=300), moods=(Mood("fulfil", "x", "crash"),)))
    assert not result.broken
    assert [kind for _, kind, _ in seen] == ["lost"]
    assert result.reached["crash in fulfil"] == 3 and result.reached["a process died with several workers"] >= 2
    assert all(("fulfil", edit.key) in result.answers for edit in (*healthy, *again))


@pytest.mark.parametrize("change", ["edit", "retry"])
def test_a_row_that_kills_processes_stays_alone(change):
    """New units or a person let it run again. It has cost two processes, so it does not get company for that."""
    edits = [order("x", "price", at=300)]
    if change == "edit":
        edits += [order("x", "price", 2 + i, at=5000 + 2000 * i) for i in range(4)]
    moods = (Mood("fulfil", "x", "crash", 6 if change == "edit" else 3),)
    result, _ = failures(crowd(*edits, moods=moods, clerk=100 if change == "retry" else 0))
    assert not result.broken
    assert result.reached["a job ran alone"] >= (4 if change == "edit" else 2)
    assert ("fulfil", "x") in result.answers


def test_a_letter_that_kills_processes_goes_out_alone():
    """The engine sends it again and again, because it is idempotent. From the third time on nobody is beside it."""
    result = run(crowd(order("x", "mail", at=300), moods=(Mood("mail", "x", "crash", 4),)))
    assert not result.broken
    assert result.reached["crash in mail"] == 4 and result.reached["a job ran alone"] >= 3
    assert result.answers[("fulfil", "x")] == "letter for x"


def test_a_slow_row_keeps_its_company():
    """Three timeouts are its own fault. They say nothing about its process, so it is never alone."""
    result, seen = failures(crowd(order("x", "fee", at=300), moods=(Mood("fee", "a", "hang"),)))
    assert not result.broken
    assert [kind for _, kind, _ in seen] == ["unanswered"]
    assert result.reached["a job ran alone"] == 0


@pytest.mark.parametrize("seed", range(10))
def test_isolation_lifetimes(seed):
    """Exercise overlapping arrivals, suspended owners, retirement and re-use across a sweep of loss timings."""
    result = run(isolation(seed))
    assert not result.broken, result.broken
    assert {("fulfil", "quote"), ("fulfil", "x")} <= result.answers.keys()
    if seed < 4:
        assert result.reached["a suspended job answered alone under contention"]
        assert result.reached["work started while an isolated job rested"]
        assert ("fulfil", "other") in result.answers
        event = (
            "a process loss arrived during suspension",
            "a process loss coincided with suspension",
            "an evaluation suspended after a process loss",
            "a process loss arrived during suspension",
        )[seed]
        assert result.reached[event]
    elif seed == 4:
        assert result.reached["a duplicate driver kept its history"]
    elif seed == 5:
        assert result.reached["a blocked driver kept its history"]
    elif seed == 6:
        assert result.reached["a job retired with process losses"]
    elif seed == 7:
        assert result.reached["an assignment outlived its driver"]
    elif seed == 8:
        assert result.reached["a person retried a failure"]
    else:
        assert result.reached["a reply cleared one process death"] >= 2
        assert not result.reached["a job ran alone"]
