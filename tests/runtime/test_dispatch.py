"""The dispatcher: leases, losses, suspects, poison, overdue credits and drains, against scripted workers."""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from mz_workflows.protocol import Manifest
from mz_workflows.protocol.session import memory_pair
from mz_workflows.protocol.v2 import pb
from mz_workflows.runtime.dispatch import POISON_LOSSES, Dispatcher, Kind, Lost, NotSent, Refused, Throttled
from mz_workflows.runtime.local import Stub, stub
from mz_workflows.runtime.registry import Registry
from mz_workflows.sdk.worker import Capacity

MANIFEST = Manifest.model_validate(
    {
        "protocol": 2,
        "sdk": {"name": "t", "version": "1"},
        "code_version": "v",
        "build": "b",
        "workflows": [{"name": "w"}],
    }
)
OTHER = MANIFEST.model_copy(update={"build": "c"})
POOL = "v"


def dispatcher(**kw: Any) -> Dispatcher:
    return Dispatcher(Registry([MANIFEST]).pool_of, **kw)


def ok(kind: str, message: Any) -> Any:
    if kind == "invoke":
        return pb.RoundResult()
    return pb.ObserveResult(result=b"null") if kind == "observe" else pb.ActResult(result=b"null")


def never(kind: str, message: Any) -> None:
    return None


def test_a_worker_is_admitted_only_with_a_deployed_manifest() -> None:
    async def scenario() -> None:
        d = dispatcher()
        refused = await stub(d, OTHER, ok)
        await refused.ended()
        assert not refused.connected and refused.closed is not None and refused.closed.code == 4404
        assert "not deployed" in refused.closed.reason and not d.connected(POOL)
        accepted = await stub(d, MANIFEST, ok)
        assert accepted.connected and d.connected(POOL)
        await d.close()

    asyncio.run(scenario())


def test_a_first_message_that_is_no_hello_closes_the_connection() -> None:
    async def scenario() -> None:
        d = dispatcher()
        worker_end, runtime_end = memory_pair()
        serving = asyncio.create_task(d.serve(runtime_end))
        worker_end.send(pb.WorkerMessage(draining=pb.Draining()).SerializeToString())
        await serving
        with pytest.raises(Exception) as closed:
            await worker_end.recv()
        assert getattr(closed.value, "code", None) == 4400

    asyncio.run(scenario())


def test_capacity_is_the_least_of_what_each_side_allows() -> None:
    async def scenario() -> None:
        d = dispatcher(limits={Kind.INVOKE: 2})
        await stub(d, MANIFEST, never, capacity=Capacity(invoke=8, observe=1, act=0))
        assert (d.room(POOL, Kind.INVOKE), d.room(POOL, Kind.OBSERVE), d.room(POOL, Kind.ACT)) == (2, 1, 0)
        first, second = d.try_lease(POOL, Kind.INVOKE), d.try_lease(POOL, Kind.INVOKE)
        assert first is not None and second is not None and d.try_lease(POOL, Kind.INVOKE) is None
        assert d.try_lease(POOL, Kind.ACT) is None
        first.release()
        first.release()  # Giving back twice gives back once.
        assert d.room(POOL, Kind.INVOKE) == 1
        await d.close()

    asyncio.run(scenario())


def test_leases_go_to_the_connection_with_the_most_room() -> None:
    async def scenario() -> None:
        d = dispatcher()
        await stub(d, MANIFEST, never, capacity=Capacity(invoke=2))
        await stub(d, MANIFEST, never, capacity=Capacity(invoke=2))
        leases = [d.try_lease(POOL, Kind.INVOKE) for _ in range(4)]
        assert all(leases) and d.try_lease(POOL, Kind.INVOKE) is None
        assert len({lease.connection.name for lease in leases[:2] if lease}) == 2
        await d.close()

    asyncio.run(scenario())


def test_a_waiting_lease_is_served_in_arrival_order_and_times_out() -> None:
    async def scenario() -> None:
        d = dispatcher()
        await stub(d, MANIFEST, never, capacity=Capacity(observe=1))
        held = d.try_lease(POOL, Kind.OBSERVE)
        assert held is not None
        assert await d.lease(POOL, Kind.OBSERVE, timeout=0.05) is None
        first = asyncio.create_task(d.lease(POOL, Kind.OBSERVE))
        second = asyncio.create_task(d.lease(POOL, Kind.OBSERVE))
        await asyncio.sleep(0.01)
        assert d.waiting()
        held.release()
        got = await asyncio.wait_for(first, 1)
        assert got is not None and not second.done()
        got.release()
        again = await asyncio.wait_for(second, 1)
        assert again is not None
        again.release()
        # A waiter for a pool with no worker gets its lease when one connects.
        late = asyncio.create_task(d.lease("nowhere", Kind.OBSERVE, timeout=0.05))
        assert await late is None
        await d.close()

    asyncio.run(scenario())


def test_listeners_hear_free_credit_and_pool_changes() -> None:
    async def scenario() -> None:
        d = dispatcher()
        heard: list[tuple] = []
        pools: list[tuple] = []
        d.listeners.append(lambda pool, kind, room: heard.append((pool, kind, room)))
        d.pool_listeners.append(lambda pool, connected: pools.append((pool, connected)))
        worker = await stub(d, MANIFEST, ok, capacity=Capacity(act=1))
        assert pools == [(POOL, True)] and (POOL, Kind.ACT, 1) in heard
        heard.clear()
        lease = d.try_lease(POOL, Kind.ACT)
        assert lease is not None
        await d.send(lease, pb.Act())
        assert (POOL, Kind.ACT, 1) in heard  # The answer gave the credit back.
        worker.kill()
        await worker.ended()
        assert pools == [(POOL, True), (POOL, False)]
        await d.close()

    asyncio.run(scenario())


def test_an_item_on_a_connection_that_closes_is_lost_and_one_never_handed_over_is_not_sent() -> None:
    async def scenario() -> None:
        d = dispatcher()
        worker = await stub(d, MANIFEST, never)
        sent, unsent = d.try_lease(POOL, Kind.OBSERVE), d.try_lease(POOL, Kind.OBSERVE)
        assert sent is not None and unsent is not None
        answer = d.send(sent, pb.Observe())
        worker.kill()
        with pytest.raises(Lost) as lost:
            await answer
        assert lost.value.closed and not unsent.alive
        with pytest.raises(NotSent):
            d.send(unsent, pb.Observe())
        assert d.sent[Kind.OBSERVE] == 1
        await d.close()

    asyncio.run(scenario())


def test_a_message_too_large_for_the_worker_is_refused_unsent() -> None:
    async def scenario() -> None:
        d = dispatcher()
        await stub(d, MANIFEST, ok, max_message_bytes=64)
        lease = d.try_lease(POOL, Kind.ACT)
        assert lease is not None
        with pytest.raises(Refused) as refused:
            d.send(lease, pb.Act(args=b"x" * 100))
        assert refused.value.type == "too_large" and d.sent[Kind.ACT] == 0
        assert d.room(POOL, Kind.ACT) == Capacity().act  # The credit came back.
        await d.close()

    asyncio.run(scenario())


@pytest.mark.parametrize(
    "error, raised",
    [
        (pb.ItemError.BAD_REQUEST, Refused),
        (pb.ItemError.NOT_FOUND, Refused),
        (pb.ItemError.CODE_VERSION, Refused),
        (pb.ItemError.TOO_LARGE, Refused),
        (pb.ItemError.INTERNAL, Lost),
        (pb.ItemError.DEADLINE, Lost),
    ],
)
def test_item_errors(error: Any, raised: type[Exception]) -> None:
    """A refusal says the body did not run. An internal failure or a missed deadline says nothing about
    the body, so it is a lost answer."""

    async def scenario() -> None:
        d = dispatcher()
        await stub(d, MANIFEST, lambda kind, m: pb.ActResult(error=pb.ItemError(type=error, message="no")))
        lease = d.try_lease(POOL, Kind.ACT)
        assert lease is not None
        with pytest.raises(raised) as e:
            await d.send(lease, pb.Act())
        if raised is Lost:
            assert isinstance(e.value, Lost) and not e.value.closed
        await d.close()

    asyncio.run(scenario())


def test_a_throttled_answer_raises_throttled() -> None:
    async def scenario() -> None:
        d = dispatcher()
        await stub(d, MANIFEST, lambda kind, m: pb.ObserveResult(throttled=pb.Throttled(retry_after_ms=1500)))
        lease = d.try_lease(POOL, Kind.OBSERVE)
        assert lease is not None
        with pytest.raises(Throttled) as throttled:
            await d.send(lease, pb.Observe())
        assert throttled.value.retry_after == 1.5
        await d.close()

    asyncio.run(scenario())


def test_a_kept_lease_sends_again_and_is_given_back_by_its_holder() -> None:
    async def scenario() -> None:
        d = dispatcher()
        await stub(d, MANIFEST, ok, capacity=Capacity(invoke=1))
        lease = d.try_lease(POOL, Kind.INVOKE)
        assert lease is not None
        await d.send(lease, pb.Invoke(), keep=True)
        assert d.try_lease(POOL, Kind.INVOKE) is None
        await d.send(lease, pb.Invoke(round=2), keep=True)
        lease.release()
        assert d.room(POOL, Kind.INVOKE) == 1
        await d.close()

    asyncio.run(scenario())


def test_an_overdue_item_keeps_its_credit_until_its_terminal_message() -> None:
    """An item with no answer `timeout` seconds after it was sent is lost and told to stop. Its connection
    gets no more work of that kind until the terminal message arrives, and a late `ok` reaches `late`."""

    async def scenario() -> None:
        d = dispatcher(timeout=0.05)
        release = asyncio.Event()

        async def slow(kind: str, message: Any) -> Any:
            await release.wait()
            return ok(kind, message)

        await stub(d, MANIFEST, slow)
        late: list[Any] = []
        lease = d.try_lease(POOL, Kind.ACT)
        assert lease is not None
        with pytest.raises(Lost) as lost:
            await d.send(lease, pb.Act(), late=late.append)
        assert not lost.value.closed
        assert d.try_lease(POOL, Kind.ACT) is None  # Overdue: no more acts go there.
        other = d.try_lease(POOL, Kind.OBSERVE)  # Other kinds still do.
        assert other is not None
        other.release()
        release.set()
        for _ in range(100):
            if late:
                break
            await asyncio.sleep(0.01)
        assert len(late) == 1 and late[0].result == b"null"
        assert d.try_lease(POOL, Kind.ACT) is not None
        await d.close()

    asyncio.run(scenario())


def test_a_draining_worker_gets_no_new_work_and_its_losses_do_not_count() -> None:
    async def scenario() -> None:
        d = dispatcher()
        worker = await stub(d, MANIFEST, never)
        lease = d.try_lease(POOL, Kind.INVOKE, key="case")
        assert lease is not None
        answer = d.send(lease, pb.Invoke())
        worker.drain()
        while d.connected(POOL):
            await asyncio.sleep(0.01)
        assert d.try_lease(POOL, Kind.INVOKE) is None
        worker.kill()
        with pytest.raises(Lost):
            await answer
        assert d.losses("case") == 0
        await d.close()

    asyncio.run(scenario())


async def _lose(d: Dispatcher, key: str) -> Stub:
    """Sends the item `key` to a new worker that dies with it in flight."""
    worker = await stub(d, MANIFEST, never)
    lease = d.try_lease(POOL, Kind.INVOKE, key=key)
    assert lease is not None
    answer = d.send(lease, pb.Invoke())
    worker.kill()
    with pytest.raises(Lost):
        await answer
    await worker.ended()
    return worker


def test_an_item_lost_with_its_connection_is_a_suspect_and_then_poison() -> None:
    """A suspect runs only on a connection with no act leased or in flight, and no act is leased there
    while it runs. After POISON_LOSSES losses in a row it is poison. An answer clears the count."""

    async def scenario() -> None:
        d = dispatcher()
        await _lose(d, "case")
        assert d.losses("case") == 1 and not d.poisoned("case")
        await stub(d, MANIFEST, ok, capacity=Capacity(invoke=4, act=4))
        act = d.try_lease(POOL, Kind.ACT)
        assert act is not None
        assert d.try_lease(POOL, Kind.INVOKE, key="case") is None  # An act is leased there.
        assert d.try_lease(POOL, Kind.INVOKE, key="other") is not None
        waiting = asyncio.create_task(d.lease(POOL, Kind.INVOKE, key="case"))
        await asyncio.sleep(0.01)
        assert not waiting.done()
        act.release()
        suspect = await asyncio.wait_for(waiting, 1)
        assert suspect is not None
        assert d.try_lease(POOL, Kind.ACT) is None  # No act beside a suspect.
        await d.send(suspect, pb.Invoke())
        assert d.losses("case") == 0 and d.try_lease(POOL, Kind.ACT) is not None
        await d.close()

        d = dispatcher()
        for n in range(1, POISON_LOSSES + 1):
            await _lose(d, "bad")
            assert d.losses("bad") == n
        assert d.poisoned("bad")
        d.forget("bad")
        assert not d.poisoned("bad")
        await d.close()

    asyncio.run(scenario())


def test_closing_loses_what_is_in_flight_without_blame() -> None:
    async def scenario() -> None:
        d = dispatcher()
        worker = await stub(d, MANIFEST, never)
        lease = d.try_lease(POOL, Kind.INVOKE, key="case")
        assert lease is not None
        answer = d.send(lease, pb.Invoke())
        await d.close()
        with pytest.raises(Lost):
            await answer
        await worker.ended()
        assert d.losses("case") == 0 and worker.closed is not None and worker.closed.code == 1012
        late = await stub(d, MANIFEST, ok)
        assert not late.connected  # A closing dispatcher admits nobody.

    asyncio.run(scenario())
