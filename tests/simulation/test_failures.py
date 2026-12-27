"""What happens to one row when its code or its worker fails, and to the rows next to it."""

from dataclasses import replace

import pytest

from .clock import execute
from .generate import order, price, stock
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


def test_a_repaired_row_runs_after_its_pause():
    """The third loss is just over. The next pause lasts a hundred seconds, so one worker pays at most that often."""
    repaired = replace(Schedule((price(-2), *ROWS[1:], price(5, at=400))), clerk=0)
    result, _ = failures(repaired)
    assert not result.broken
    assert result.reached["raise in total"] == 1
    assert result.answers[("fulfil", "x")] == "5"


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


def test_a_refused_undo_leaves_the_answer_alone():
    """The order now asks for a price and gets it. The shelf that it had stays, and somebody has to look at it."""
    edits = (price(3), stock(3), order("x", "hold", 2), order("x", "price", at=400))
    result, seen = failures(Schedule(edits, moods=(Mood("undo reserve", "x", "refuse"),)))
    assert not result.broken
    assert {kind for _, kind, _ in seen} == {"refused"}
    assert result.answers[("fulfil", "x")] == "3"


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
    schedule = Schedule((stock(3), order("x", "hold", 2)), faults=(Fault(0, "at", 106, "kill"),), jitter=1)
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
