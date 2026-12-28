"""Work out which workers can serve each build, without asking the runtime.

The first digest that arrives for a deployed build and language counts for the rest of the session, and it can be a
wrong one. A digest means nothing to the runtime, so the answers of a worker come from the code that it really runs.
A build without a worker that fits keeps its work waiting. Everything else goes on.
"""

from collections import defaultdict
from dataclasses import dataclass
from typing import TYPE_CHECKING

from mz_workflows_contracts.protocol.packet_pb2 import Cause
from mz_workflows_runtime.inputs import Greeting, Slot

from .clock import now
from .schedule import Worker

if TYPE_CHECKING:
    from .run import World

PYTHON = "python"


@dataclass
class Refusal:
    cause: "Cause"
    reason: str


class Builds:
    def __init__(self, world: "World"):
        self.world = world
        # When each build was deployed, and when each peer said hello.
        first = world.db.active
        self.deployed = {first: -1}
        self.heard: dict[int, int] = {}
        # The digest that counts for a build and a language.
        self.pins: dict[tuple[str, str], str] = {}
        # What the workers that belong to a build really run, now or before.
        self.codes: dict[str, set[int]] = defaultdict(set)
        # The slots that count against the limit of a build.
        self.slots: dict[str, set[int]] = defaultdict(set)
        self.active = [first]
        # The builds that sent somebody away for a digest.
        self.contested: set[tuple[str, str]] = set()

    def deploy(self, fingerprint: str):
        self.deployed.setdefault(fingerprint, now())

    def activate(self, fingerprint: str):
        if fingerprint in self.active and self.served(fingerprint):
            self.world.reach("a build with a worker became active again")
        if self.served(fingerprint) and not self.served(self.active[-1]):
            self.world.reach("work went on after a build that had no worker")
        self.active.append(fingerprint)

    def hello(self, peer: int):
        self.heard.setdefault(peer, now())

    def admit(self, greeting: Greeting, slot: Slot | None, refusal: Refusal | None):
        """Compare one decision of the runtime with what the protocol says."""
        reach, build = self.world.reach, greeting.build
        code = self.world.network.chairs[greeting.peer].peer.worker.code
        source = build, greeting.language
        cause = refusal and refusal.cause
        if build not in self.deployed or (refusal and refusal.reason.endswith("is not deployed")):
            # A hello waits for one look at the database. It can miss what is deployed after the hello.
            late = self.deployed.get(build, now()) >= self.heard[greeting.peer]
            want = Cause.CAUSE_REFUSED if late else None
            reach("a worker came before its build")
        elif greeting.code and self.pins.setdefault(source, greeting.code) != greeting.code:
            want = Cause.CAUSE_REFUSED
            self.contested.add(source)
            reach("refused a worker with another digest")
        elif len(self.slots[build]) >= self.world.schedule.slots:
            want = Cause.CAUSE_FULL
            reach("refused a worker of a full build")
        else:
            want = None
            if not greeting.code:
                reach("a worker had no digest")
            elif source in self.contested:
                reach("a matching worker followed a refused one")
            self.codes[build].add(code)
        if cause != want or (slot is None) != (refusal is not None):
            self.world.result.broke(
                "admitted",
                f"build {self.world.numbers.get(build)} got a worker with digest {greeting.code!r} at {now()}. "
                f"The runtime says {refusal or slot}, expected {want and Cause.Name(want)}",
            )
        if slot:
            self.slots[build].add(slot.number)

    def left(self, slot: int):
        for slots in self.slots.values():
            slots.discard(slot)

    def fit(self, fingerprint: str) -> list[Worker]:
        """The workers that stay and have the digest that counts. Late in a run every hello is true."""
        pin = self.pins.get((fingerprint, PYTHON))
        return [
            worker
            for worker in self.world.schedule.workers
            if worker.build == self.world.numbers[fingerprint] and not worker.until and pin in (None, str(worker.code))
        ]

    def served(self, fingerprint: str) -> bool:
        return bool(self.fit(fingerprint))
