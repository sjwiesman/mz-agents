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
        other = d.try_lease(POOL, Kind.OBSERVE, target="other")
        assert other is not None
        waiting = asyncio.create_task(d.lease(POOL, Kind.OBSERVE, target="model"))
        await asyncio.sleep(0)
        assert not waiting.done()
        a.release()
        got = await asyncio.wait_for(waiting, 1)
        assert got is not None
        for lease in (got, b, other):
            lease.release()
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


def test_the_global_cap_gives_idle_pools_priority() -> None:
    async def scenario() -> None:
        d = Dispatcher(Registry([MANIFEST, B]).pool_of, limits={Kind.INVOKE: 3}, headroom=8, tick_interval=None)
        await stub(d, MANIFEST, never)
        await stub(d, B, never)
        first, second, third = (d.try_lease(POOL, Kind.INVOKE) for _ in range(3))
        assert first and second and third
        a = asyncio.create_task(d.lease(POOL, Kind.INVOKE))
        b = asyncio.create_task(d.lease("b", Kind.INVOKE))
        await asyncio.sleep(0)
        first.release()
        assert d.try_lease(POOL, Kind.INVOKE) is None
        got_b = await asyncio.wait_for(b, 1)
        assert got_b and not a.done() and d.invokes() == 3
        second.release()
        got_a = await asyncio.wait_for(a, 1)
        assert got_a and d.invokes() == 3
        for lease in (got_a, got_b, third):
            lease.release()
        await d.close()

    asyncio.run(scenario())


def test_one_invoke_credit_serves_two_waiting_pools_in_order() -> None:
    async def scenario() -> None:
        d = Dispatcher(Registry([MANIFEST, B]).pool_of, limits={Kind.INVOKE: 1}, tick_interval=None)
        await stub(d, MANIFEST, never)
        await stub(d, B, never)
        held = d.try_lease(POOL, Kind.INVOKE)
        assert held
        offline, a, b = (asyncio.create_task(d.lease(pool, Kind.INVOKE)) for pool in ("offline", POOL, "b"))
        await asyncio.sleep(0)
        held.release()
        first = await asyncio.wait_for(a, 1)
        assert first and not b.done() and d.invokes() == 1
        first.release()
        second = await asyncio.wait_for(b, 1)
        assert second and not offline.done() and d.invokes() == 1
        second.release()
        offline.cancel()
        await asyncio.gather(offline, return_exceptions=True)
        assert d.invokes() == 0
        await d.close()

    asyncio.run(scenario())


def test_lifting_a_target_limit_when_all_workers_are_busy() -> None:
    async def scenario() -> None:
        d = Dispatcher(Registry([MANIFEST]).pool_of, limits={Kind.ACT: 2}, clock=lambda: 10.0, tick_interval=None)
        await stub(d, MANIFEST, never, capacity=Capacity(act=1))
        key = (Kind.ACT, "write")
        held = d.try_lease(POOL, Kind.ACT, target="write")
        assert held and d.targets.throttled(key, 0)
        waiting = asyncio.create_task(d.lease(POOL, Kind.ACT, target="write"))
        await asyncio.sleep(0)
        d.tick()
        assert d.targets.limit(key) is None and not waiting.done()
        held.release()
        got = await asyncio.wait_for(waiting, 1)
        assert got
        got.release()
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


def test_replacing_a_row_as_its_lease_arrives_releases_the_credit() -> None:
    from mz_workflows.ddir.engine import Mirror
    from mz_workflows.runtime.dispatch import Lease
    from mz_workflows.runtime.watch import Waiting, WorkQueue

    async def scenario() -> None:
        d = Dispatcher(Registry([MANIFEST, B]).pool_of, limits={Kind.INVOKE: 1}, tick_interval=None)
        await stub(d, MANIFEST, never)
        await stub(d, B, never)
        held = d.try_lease(POOL, Kind.INVOKE)
        assert held
        mirror = Mirror("due", lambda key, pool: (key, pool))
        ran = []

        async def handle(row: tuple, lease: Lease | None = None) -> None:
            if lease is None:
                raise Waiting(row[1], Kind.INVOKE, key=row[0])
            assert lease.pool == row[1]
            ran.append(row)

        async def now() -> int:
            return mirror.frontier

        q = WorkQueue("invoke", mirror, lambda r: r[0], handle, capacity=d, now=now, concurrency=1)
        mirror._add("case", POOL, 0, 1)
        mirror._advance(1)
        queue = asyncio.create_task(q.run())
        try:
            async with asyncio.timeout(2):
                while not q.waiting():
                    await asyncio.sleep(0)
                held.release()
                assert d.invokes() == 1
                mirror._add("case", POOL, 1, -1)
                mirror._add("case", "b", 1, 1)
                mirror._advance(2)
                while not ran:
                    await asyncio.sleep(0)
            assert ran == [("case", "b")]
            assert d.invokes() == 0 and not d.waiting()
        finally:
            queue.cancel()
            await asyncio.gather(queue, return_exceptions=True)
            await d.close()

    asyncio.run(scenario())
