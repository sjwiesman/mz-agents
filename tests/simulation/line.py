"""Follow the line of waiting jobs in plain Python, and compare every assignment with it.

The dataflow finds the oldest jobs in an index of counts. Here a dict holds the line, and sorting it says who is
next. Both start from the same facts, which jobs could run and which workers are busy or free.
"""

from collections import Counter
from collections.abc import Collection, Iterator, Mapping
from itertools import islice

from mz_workflows_runtime.server import Server, Tail

# A service is ("", resource) here, as in the output for the engine. An evaluation is (workflow, key).
PROBES = """
output "line_ready" = ready_jobs | map((job, _) -> (job match (Service (r -> ("", r)), Evaluate (o -> o)), ()));
output "line_free" = free;
output "line_busy" = slots(slot, process) * occupied(slot, _) |- (slot, process);
output "line_started" = assigned | map((id : AssignmentId, (job, _)) ->
    (id.slot, job match (Service (r -> ("", r)), Evaluate (o -> o))));
"""


def seats(free: Collection[int], busy: Collection[int], homes: Mapping[int, int]) -> Iterator[int]:
    """The free slots in the order in which they get jobs. Each goes to the process that runs the fewest by then."""
    load, left = Counter(homes[slot] for slot in busy), set(free)
    while left:
        slot = min(left, key=lambda slot: (load[homes[slot]], slot))
        left.remove(slot)
        load[homes[slot]] += 1
        yield slot


class Line:
    def __init__(self, broke, reach):
        self.broke, self.reach = broke, reach
        self.tails: dict[str, Tail] = {}
        # The jobs that could run, the free slots, and since when each job has waited.
        self.ready: set[tuple[str, str]] = set()
        self.free: set[int] = set()
        self.busy: set[int] = set()
        # The process of every slot there ever was, as the network knows it.
        self.homes: dict[int, int] = {}
        self.waiting: dict[tuple[str, str], int] = {}

    async def follow(self, db: Server):
        self.tails = {name: await db.tail(f"line_{name}") for name in ("ready", "free", "busy", "started")}

    def check(self, epoch: int):
        """Go through the times that have closed. A deadline can start work between two cuts."""
        moments: dict[int, dict[str, list]] = {}
        for name, tail in self.tails.items():
            for row in tail.drain(epoch):
                moments.setdefault(row.time, {}).setdefault(name, []).append(row)
        for at in sorted(moments):
            self.close(at, **moments[at])

    def close(self, at: int, ready: list = [], free: list = [], busy: list = [], started: list = []):  # noqa: B006
        for facts, rows in ((self.ready, ready), (self.free, free), (self.busy, busy)):
            for row in rows:
                (facts.add if row.diff > 0 else facts.remove)(row.key)
        if self.waiting.keys() - self.ready:
            self.reach("a job left the line before a worker took it")
        self.waiting = {job: self.waiting.get(job, at) for job in self.ready}
        # Jobs that arrive together can go in any order, except that a service goes first.
        turns = {job: (since, bool(job[0])) for job, since in self.waiting.items()}
        slots = list(islice(seats(self.free, self.busy, self.homes), len(turns)))
        right = sorted(zip(slots, sorted(turns.values()), strict=False))
        pairs = sorted((row.key, row.value) for row in started if row.diff > 0)
        jobs = {job for _, job in pairs}
        if len(jobs) < len(pairs) or [(slot, turns.get(job)) for slot, job in pairs] != right:
            self.broke("in order", f"at {at} {pairs} started, and the turns were {right}")
        if len(pairs) > 1:
            self.reach("several jobs started at once")
        if slots != sorted(self.free)[: len(slots)]:
            self.reach("a job went past a busier process")
        if pairs and len({since for since, _ in turns.values()}) > 1 and len(turns) > len(pairs):
            self.reach("a job started while younger ones waited")
        for job in jobs & self.waiting.keys():
            del self.waiting[job]
