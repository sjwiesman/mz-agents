"""The engine goes on while the dataflow works on earlier cuts, and while shards still read what came of them."""

import asyncio
from base64 import b64encode
from collections import deque

import pytest

from mz_workflows.sdk.app import App
from mz_workflows_contracts.protocol import runtime_pb2 as pb
from mz_workflows_contracts.protocol.packet_pb2 import Cause
from mz_workflows_contracts.protocol.session import LEAVE, VERSION, ProtocolError
from mz_workflows_runtime.bridge import Cut
from mz_workflows_runtime.codec import Change, Term, Update
from mz_workflows_runtime.engine import LOOKUPS, Close, Engine, Fence, Follow, Settled, Tell
from mz_workflows_runtime.inputs import AssignmentId, Completion, Settlement
from mz_workflows_runtime.journal import Connected, Fenced, Flush, Gone, Idle, Received, Results, Told
from mz_workflows_runtime.messages import Message
from mz_workflows_runtime.registry import load
from mz_workflows_runtime.server import Server, Tail
from mz_workflows_runtime.shard import Shard

EDIT: Change = "rows", Update(("app.orders", "a"), "1")


class Dataflow(Server):
    """It says what a test tells it to."""

    def __init__(self):
        self.epoch = self.complete = 0
        self.opened: list[tuple[str, Tail]] = []
        self.floors: dict[str, int] = {}
        self.committed: list[list[Change]] = []

    async def tail(self, name: str) -> Tail:
        self.opened.append((name, Tail()))
        return self.opened[-1][1]

    async def commit(self, rows=(), through=None, packs=()) -> int:
        assert through is not None and through > self.epoch
        self.committed.append([*rows, *(row for pack in packs for row in pack)])
        self.epoch = through
        return through

    async def trim(self, floors: dict[str, int]):
        self.floors |= floors


class Desk:
    """An engine with some shards, and what came of each entry. A test decides when a message arrives."""

    def __init__(self, ahead: int, shards: int):
        self.db, self.effects = Dataflow(), []
        self.messages: dict[tuple[int | None, int | None], deque[Message]] = {}

        def emitter(sender: int | None):
            async def emit(effect):
                if isinstance(effect, Tell):
                    self.messages.setdefault((sender, effect.to), deque()).append(effect.message)
                else:
                    self.effects.append(effect)

            return emit

        self.engine = Engine(self.db, "session", 2, 30, ahead, shards, emitter(None))
        self.shards = [Shard(self.db, "session", i, shards, True, emitter(i)) for i in range(shards)]
        app = App("overlap")

        @app.observable()
        async def ask(zone: str) -> str:
            return zone

        self.build = load(app.build_artifact())

    async def start(self):
        for part in (self.engine, *self.shards):
            await part.start()
        artifact = b64encode(self.build.artifact).decode()
        await self.step(Cut(1, [("builds", Update((self.build.fingerprint, ""), artifact))]))
        await self.pass_on()
        await self.results(1)
        await self.pass_on()

    async def step(self, *entries, shard: int | None = None) -> list:
        self.effects.clear()
        for entry in entries:
            await (self.engine if shard is None else self.shards[shard]).step(entry)
        return list(self.effects)

    async def arrive(self, sender: int | None, to: int | None):
        """The next message between these two is there."""
        message = self.messages[sender, to].popleft()
        await (self.engine if to is None else self.shards[to]).step(Told(sender, message))

    async def pass_on(self, *shards: int):
        """Everything that waits between the engine and these shards arrives."""
        while pairs := [
            (sender, to)
            for (sender, to), waiting in self.messages.items()
            if waiting and (not shards or sender in shards or to in shards)
        ]:
            await self.arrive(*pairs[0])

    async def join(self, peer: int, shard: int = 0):
        hello = pb.Frame(hello=pb.Hello(version=VERSION, manifest=self.build.fingerprint)).SerializeToString()
        await self.step(Connected(peer, peer), Received(peer, hello), shard=shard)

    async def results(self, time: int, **rows: tuple[int, int, Term]) -> list:
        """Everything through this time is complete, with one row for each of these outputs."""
        for name, tail in self.db.opened:
            if name in rows:
                slot, at, value = rows[name]
                tail.pending.append(Update((slot, at), value, 1, at))
            tail.upper = time + 1
        effects = await self.step(Results(time))
        for shard in range(len(self.shards)):
            if self.shards[shard].flying:
                effects += await self.step(Results(time), shard=shard)
        return effects


def check(ahead: int = 2, shards: int = 1):
    def decorate(test):
        def run():
            async def main():
                desk = Desk(ahead, shards)
                await desk.start()
                await test(desk)

            asyncio.run(main())

        run.__name__, run.__doc__ = test.__name__, test.__doc__
        return run

    return decorate


@check()
async def test_only_so_many_cuts_wait_for_results(desk: Desk):
    cuts = [Cut(time, [EDIT]) for time in (10, 20, 30)]
    assert await desk.step(*cuts) == [Follow(10), Follow(20)]
    await desk.pass_on()
    await desk.results(10)
    assert [cut.time for cut in desk.engine.flying] == [10, 20]
    # The cut is over once the shard has read it too.
    await desk.pass_on()
    assert [cut.time for cut in desk.engine.flying] == [20, 30]
    # One entry can answer for several.
    await desk.results(30)
    await desk.pass_on()
    assert not desk.engine.flying
    with pytest.raises(ProtocolError, match="results"):
        await desk.step(Results(40))


@check(shards=2)
async def test_a_cut_is_over_when_every_shard_has_read_it(desk: Desk):
    await desk.step(Cut(10, [EDIT]), Cut(20, [EDIT]), Cut(30, [EDIT]))
    await desk.pass_on()
    await desk.results(20)
    await desk.pass_on(1)
    assert [cut.time for cut in desk.engine.flying] == [10, 20]
    await desk.pass_on(0)
    assert [cut.time for cut in desk.engine.flying] == [30]


@check(shards=3)
async def test_all_shards_share_the_places_of_a_build(desk: Desk):
    for shard in (1, 2, 0):
        await desk.join(7 + shard, shard)
        await desk.pass_on()
    # Only two of them fit. The number of a slot says which shard has it.
    assert [list(shard.slots) for shard in desk.shards] == [[], [4], [5]]
    assert desk.effects == [Close(7, Cause.CAUSE_FULL, "no slot is free")]


@check()
async def test_a_leaving_worker_can_get_a_job_from_an_earlier_cut(desk: Desk):
    await desk.join(7)
    await desk.pass_on()
    await desk.step(Cut(10, []))
    await desk.pass_on()
    await desk.step(Received(7, LEAVE), Flush(), shard=0)
    await desk.pass_on()
    await desk.step(Cut(20, []))
    await desk.pass_on()
    assert [cut.time for cut in desk.engine.flying] == [10, 20]
    # The dataflow still has the slot until 20.
    assert not any(isinstance(effect, Close) for effect in await desk.results(10))
    assert not any(isinstance(effect, Close) for effect in await desk.results(20, transfer=(1, 15, ())))
    [shard] = desk.shards
    assert shard.slots[1].epoch == 15 and shard.events == [Settlement(AssignmentId(1, 15), disposition="transferred")]
    assert await desk.step(Flush(), shard=0) == []
    await desk.pass_on()
    assert Fence(1) in desk.effects
    assert await desk.step(Fenced(1, 25), Cut(30, [])) == [Follow(30)]
    await desk.pass_on()
    assert Close(7, Cause.CAUSE_LEFT, "goodbye") in await desk.results(30)
    assert not shard.slots


@check(shards=2)
async def test_history_stays_for_jobs_that_can_still_come(desk: Desk):
    await desk.join(7, shard=1)
    await desk.pass_on()
    await desk.step(Cut(10, [EDIT]), Cut(20, [EDIT]))
    await desk.pass_on()
    await desk.results(10)
    await desk.pass_on()
    assert {desk.db.floors[name] for name in LOOKUPS} == {10}
    await desk.results(20, transfer=(3, 15, ()))
    await desk.pass_on(0)
    assert {desk.db.floors[name] for name in LOOKUPS} == {10}
    await desk.pass_on(1)
    assert {desk.db.floors[name] for name in LOOKUPS} == {15}


@check()
async def test_nothing_is_settled_before_the_last_results(desk: Desk):
    await desk.join(7)
    await desk.pass_on()
    await desk.step(Cut(10, [EDIT]), Idle(1), Fenced(1, 15), Cut(20, []))
    assert [cut.time for cut in desk.engine.flying] == [10, 20]
    await desk.pass_on()
    await desk.results(10)
    await desk.pass_on()
    assert Settled(1) not in desk.effects
    # They bring a job, so there is something left to do.
    await desk.results(20, transfer=(1, 20, ()))
    await desk.pass_on()
    assert Settled(1) not in desk.effects and desk.engine.jobs == 1


@check()
async def test_a_place_is_free_once_a_worker_leaves_or_ends(desk: Desk):
    build = desk.build.fingerprint
    await desk.join(7)
    await desk.pass_on()
    assert desk.engine.staying[build] == 1
    await desk.step(Received(7, LEAVE), Received(7, LEAVE), Flush(), shard=0)
    await desk.pass_on()
    assert desk.engine.staying[build] == 0
    # It has left the count already, however it ends.
    await desk.step(Gone(7), Flush(), shard=0)
    await desk.pass_on()
    assert desk.engine.staying[build] == 0 and not desk.shards[0].peers


@check(shards=2)
async def test_a_worker_can_end_while_its_slot_is_on_the_way(desk: Desk):
    await desk.join(7, shard=1)
    await desk.arrive(1, None)
    await desk.step(Gone(7), shard=1)
    await desk.pass_on()
    [slot] = desk.shards[1].closed
    assert not slot.open and desk.shards[1].slots[slot.number].closed
    await desk.step(Flush(), shard=1)
    await desk.pass_on()
    await desk.step(Cut(10, []))
    # The dataflow hears of the slot and its end at once.
    assert [row.diff for name, row in desk.db.committed[-1] if name == "workers"] == [1, -1]
    await desk.pass_on()
    await desk.results(10)
    assert not desk.shards[1].slots


@check()
async def test_a_worker_can_end_before_the_engine_knows_its_build(desk: Desk):
    other, desk.build = desk.build, load(App("other").build_artifact())
    await desk.join(7)
    await desk.pass_on()
    assert desk.engine.joining
    await desk.step(Gone(7), shard=0)
    await desk.pass_on()
    assert not desk.engine.joining
    await desk.step(Fenced(1, 5), Cut(10, []))
    await desk.pass_on()
    assert not desk.shards[0].slots and desk.engine.staying[other.fingerprint] == 0


@check(shards=2)
async def test_tickets_do_not_repeat_across_shards(desk: Desk):
    for shard in range(2):
        await desk.join(7 + shard, shard)
    await desk.pass_on()
    await desk.step(Cut(10, []))
    await desk.pass_on()
    for name, tail in desk.db.opened:
        if name == "transfer":
            tail.pending += [Update((slot, 10), (), 1, 10) for slot in (2, 3)]
    await desk.results(10)
    for shard, slot in ((0, 2), (1, 3)):
        # Only a finished run needs a ticket.
        desk.shards[shard].events = [Completion(AssignmentId(slot, 10), 0)]
        await desk.step(Flush(), shard=shard)
    await desk.pass_on()
    await desk.step(Fenced(1, 15), Fenced(2, 15), Cut(20, []))
    finishes = {row.key: row.value for name, row in desk.db.committed[-1] if name == "finish" and row.diff > 0}
    assert finishes == {(2, 10): (1, 0), (3, 10): (2, 0)}
