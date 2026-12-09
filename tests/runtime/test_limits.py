"""Adaptive limits: the invoke limit per connection, throttle limits per target, and the global invoke cap
across pools, driven with synthetic timings and no clock."""

from __future__ import annotations

import asyncio
import itertools
import random
from typing import Any

from mz_workflows.protocol.v2 import pb
from mz_workflows.runtime.dispatch import Dispatcher, Kind, Throttled
from mz_workflows.runtime.limits import InvokeLimit, TargetLimits
from mz_workflows.runtime.local import stub
from mz_workflows.runtime.registry import Registry
from mz_workflows.sdk.worker import Capacity
from tests.runtime.test_dispatch import MANIFEST, POOL, never

TICK = 0.1
B = MANIFEST.model_copy(update={"code_version": "b"})


def drive(limit: InvokeLimit, answer: Any, ticks: int, per_tick: int = 89, start: float = 0.0) -> list[int]:
    """Records `per_tick` answers from `answer()` spread over each tick, ticks, and returns the limit after
    each tick. 89 answers a tick is a full core of the mixed workload."""
    values = []
    now = start
    for _ in range(ticks):
        for i in range(per_tick):
            limit.record(now + TICK * i / per_tick, *answer())
        now += TICK
        limit.tick(now)
        values.append(limit.value)
    return values


def turns(values: list[int]) -> int:
    """How often the direction of movement changes."""
    steps = [b - a for a, b in itertools.pairwise(values) if b != a]
    return sum(1 for a, b in itertools.pairwise(steps) if (a > 0) != (b > 0))


def test_a_cpu_bound_body_runs_at_two() -> None:
    limit = InvokeLimit(64, headroom=2)
    assert limit.value == 2  # It starts at the headroom.
    limit.value = 12
    values = drive(limit, lambda: (100, 2000, 0), 20)
    assert values[-1] == 2 and values[:10] == list(range(11, 1, -1))
    assert turns(values) == 0


def test_a_fetch_heavy_body_runs_at_wait_over_cpu_plus_headroom() -> None:
    limit = InvokeLimit(64, headroom=2)
    values = drive(limit, lambda: (0, 250, 6200), 40)
    assert values[-1] == 27  # ceil(6200 / 250) + 2
    assert values[:3] == [3, 4, 5]  # One step a tick.


def test_the_mixed_workload_settles_at_five_or_six_without_turning() -> None:
    """Half the bodies spend 2 ms on the CPU, half 0.25 ms around a 6.2 ms fetch."""
    rng = random.Random(7)

    def answer() -> tuple[int, int, int]:
        return (rng.randint(0, 300), 2000, 0) if rng.random() < 0.5 else (rng.randint(0, 300), 250, 6200)

    limit = InvokeLimit(64, headroom=2)
    values = drive(limit, answer, 100)
    assert set(values[10:]) <= {5, 6}
    assert turns(values) == 0


def test_the_limit_moves_only_past_the_dead_band_and_then_to_the_target() -> None:
    limit = InvokeLimit(64, headroom=2)
    limit.value = 5
    # ceil(1000 / 250) + 2 = 6: one away, so it stays.
    assert drive(limit, lambda: (0, 250, 1000), 10) == [5] * 10
    # ceil(1250 / 250) + 2 = 7: two away, so it moves, and goes all the way.
    assert drive(limit, lambda: (0, 250, 1250), 4, start=2.0) == [6, 7, 7, 7]


def test_it_does_not_rise_while_answers_queue_but_still_falls() -> None:
    limit = InvokeLimit(64, headroom=2)
    assert drive(limit, lambda: (600, 250, 6200), 10) == [2] * 10  # Mean queued over twice mean CPU.
    limit.value = 40
    assert drive(limit, lambda: (600, 250, 6200), 3, start=1.0) == [39, 38, 37]


def test_the_limit_is_capped_at_the_ceiling() -> None:
    limit = InvokeLimit(8, headroom=2)
    assert drive(limit, lambda: (0, 250, 6200), 20)[-1] == 8
    nothing = InvokeLimit(0, headroom=2)
    assert drive(nothing, lambda: (0, 250, 6200), 5) == [0] * 5
    one = InvokeLimit(1, headroom=2)
    assert one.value == 1 and drive(one, lambda: (0, 2000, 0), 3) == [1] * 3


def test_an_empty_window_holds_and_a_window_with_no_cpu_goes_to_the_ceiling() -> None:
    limit = InvokeLimit(16, headroom=2)
    limit.value = 9
    assert limit.target(0.0) is None
    limit.tick(0.0)
    assert limit.value == 9
    limit.record(0.0, 0, 0, 0)
    assert limit.target(0.0) == 2  # No CPU and no wait.
    limit.record(0.0, 0, 0, 500)
    assert limit.target(0.0) == 16  # Waits with no CPU.
    assert limit.target(2.5) is None  # Answers older than the window leave it.


def test_the_window_keeps_the_last_200_answers() -> None:
    limit = InvokeLimit(64, headroom=0)
    for _ in range(200):
        limit.record(0.0, 0, 250, 6200)
    assert limit.target(0.0) == 25
    for _ in range(200):
        limit.record(0.0, 0, 1000, 0)
    assert limit.target(0.0) == 1


def test_a_target_halves_on_throttled_once_a_window_and_recovers_by_one() -> None:
    targets = TargetLimits(lambda key: 16, window=2.0)
    key = (Kind.OBSERVE, "model")
    assert targets.limit(key) is None and targets.room(key) is None
    for _ in range(10):
        targets.take(key)
    assert targets.throttled(key, 0.0) and targets.limit(key) == 5  # Half of the 10 in flight.
    assert not targets.throttled(key, 1.0) and targets.limit(key) == 5  # Sent under the old limit.
    assert targets.room(key) == -5
    assert targets.tick(1.9) == [] and targets.limit(key) == 5
    assert targets.tick(2.0) == [key] and targets.limit(key) == 6
    assert targets.throttled(key, 2.5) and targets.limit(key) == 3  # Half of the limit, below what is in flight.
    for _ in range(10):
        targets.give(key)
    assert targets.throttled(key, 4.5) and targets.limit(key) == 1  # Never below 1.
    assert targets.throttled(key, 6.5) and targets.limit(key) == 1
    now = 6.5
    while targets.limit(key) is not None:
        now += 2.0
        targets.tick(now)
    assert now == 6.5 + 2.0 * 15  # One a window, lifted at the ceiling.


def test_a_throttled_answer_limits_its_target() -> None:
    async def scenario() -> None:
        d = Dispatcher(Registry([MANIFEST]).pool_of, tick_interval=None, clock=lambda: 0.0)
        throttle = asyncio.Event()

        async def answer(kind: str, message: Any) -> Any:
            await throttle.wait()
            if message.observable == "model":
                return pb.ObserveResult(throttled=pb.Throttled(retry_after_ms=10))
            return pb.ObserveResult(result=b"null")

        await stub(d, MANIFEST, answer, capacity=Capacity(observe=8))
        leases = [d.try_lease(POOL, Kind.OBSERVE, target="model") for _ in range(4)]
        sent = [d.send(lease, pb.Observe(observable="model")) for lease in leases if lease is not None]
        assert len(sent) == 4
        throttle.set()
        for future in sent:
            try:
                await future
            except Throttled:
                pass
        key = (Kind.OBSERVE, "model")
        assert d.targets.limit(key) == 2
        a, b = d.try_lease(POOL, Kind.OBSERVE, target="model"), d.try_lease(POOL, Kind.OBSERVE, target="model")
        assert a is not None and b is not None
        assert d.try_lease(POOL, Kind.OBSERVE, target="model") is None
        assert d.waits_for(Kind.OBSERVE, "model") == key and d.room(POOL, key) == 0
        assert d.try_lease(POOL, Kind.OBSERVE, target="other") is not None  # Other targets are not held back.
        heard: list[tuple] = []
        d.listeners.append(lambda pool, kind, room: heard.append((pool, kind, room)))
        a.release()
        assert (POOL, key, 1) in heard
        await d.close()

    asyncio.run(scenario())


def test_timings_move_a_connection_s_invoke_limit_on_each_tick() -> None:
    async def scenario() -> None:
        now = [0.0]
        d = Dispatcher(Registry([MANIFEST]).pool_of, tick_interval=None, clock=lambda: now[0])
        timing = pb.Timing(cpu_us=250, wait_us=6200)
        await stub(d, MANIFEST, lambda kind, m: pb.RoundResult(timing=timing), capacity=Capacity(invoke=64))
        (conn,) = d.pools[POOL]
        assert conn.limits[Kind.INVOKE] == 16 and conn.invoke.value == 2  # Welcome said 16.
        for _ in range(10):
            lease = d.try_lease(POOL, Kind.INVOKE)
            assert lease is not None
            await d.send(lease, pb.Invoke())
        for _ in range(20):
            now[0] += TICK
            d.tick()
        assert conn.invoke.value == 16  # The target is 27, capped at what Welcome said.
        await d.close()

    asyncio.run(scenario())


def test_the_global_cap_keeps_one_for_each_waiting_pool_and_is_never_exceeded() -> None:
    async def scenario() -> None:
        d = Dispatcher(Registry([MANIFEST, B]).pool_of, limits={Kind.INVOKE: 3}, headroom=8, tick_interval=None)
        waiting: dict[str, float] = {}
        d.demands.append(lambda pool, kind: waiting.get(pool) if kind is Kind.INVOKE else None)
        await stub(d, MANIFEST, never)
        await stub(d, B, never)
        held = [d.try_lease(POOL, Kind.INVOKE) for _ in range(3)]
        assert all(held) and d.try_lease(POOL, Kind.INVOKE) is None and d.invokes() == 3
        waiting["b"] = 1.0
        assert d.try_lease("b", Kind.INVOKE) is None  # The cap is spent.
        heard: list[tuple] = []
        d.listeners.append(lambda pool, kind, room: heard.append((pool, kind, room)))
        first = held.pop()
        assert first is not None
        first.release()
        assert heard[0] == ("b", Kind.INVOKE, 1)  # The waiting pool hears first.
        assert d.room(POOL, Kind.INVOKE) == 0 and d.try_lease(POOL, Kind.INVOKE) is None  # Kept for b.
        got = d.try_lease("b", Kind.INVOKE)
        assert got is not None and d.invokes() == 3
        # Once b holds one, the next credit goes to whoever waited longest.
        waiting[POOL] = 0.5
        heard.clear()
        second = held.pop()
        assert second is not None
        second.release()
        assert [pool for pool, kind, _ in heard if kind is Kind.INVOKE][:1] == [POOL]
        assert d.try_lease(POOL, Kind.INVOKE) is not None and d.invokes() == 3
        assert d.try_lease("b", Kind.INVOKE) is None
        await d.close()

    asyncio.run(scenario())


def test_an_invoke_lease_goes_to_the_connection_with_most_room_under_its_limit() -> None:
    async def scenario() -> None:
        d = Dispatcher(Registry([MANIFEST]).pool_of, tick_interval=None)
        await stub(d, MANIFEST, never)
        await stub(d, MANIFEST, never)
        low, high = d.pools[POOL]
        low.invoke.value, high.invoke.value = 2, 5
        leases = [d.try_lease(POOL, Kind.INVOKE) for _ in range(3)]
        assert [lease.connection for lease in leases if lease] == [high, high, high]
        assert d.room(POOL, Kind.INVOKE) == 4
        await d.close()

    asyncio.run(scenario())
