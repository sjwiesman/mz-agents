"""Follow the line of waiting jobs in plain Python, and compare every assignment with it.

The dataflow finds the oldest jobs in an index of counts. Here a dict holds the line, and sorting it says who is
next. Both start from the same facts, which jobs could run and which workers are busy or free.

Who has to run alone is worked out here from how each job ended. A ledger keeps the losses of every job, and who ran
in the same process at the time.
"""

from collections import Counter
from collections.abc import Collection, Iterator, Mapping, Sequence
from dataclasses import dataclass
from itertools import islice

from mz_workflows_runtime.inputs import ANSWERED, DIED
from mz_workflows_runtime.server import Server, Tail

Job = tuple[str, str]

# A service is ("", resource) here, as in the output for the engine. An evaluation is (workflow, key).
NAME = 'job match (Service (r -> ("", r)), Evaluate (o -> o))'
PROBES = f"""
output line_ready = ready_jobs | map((job, _) -> ({NAME}, ()));
output line_slots = slots;
let active_names = current_build | map((_, build) -> (build, ()));
let eligible_workers = connected | map((slot, (build, _)) -> (build, slot))
    | join(active_names, (_, (slot, _)) -> (slot, ()));
let assigned_slots = assigned | map((id : AssignmentId, _) -> (id.slot, id));
output line_wrong_build = assigned_slots(s, id) * !eligible_workers(s, _) |- (s, id);
output line_busy = hosted(id, _) * held(id, job) |- (id, job)
    | map((id : AssignmentId, job) -> (id.slot, {NAME}));
output line_started = assigned | map((id : AssignmentId, (job, _)) -> (id, {NAME}));
output line_alone = alone | map((job, _) -> ({NAME}, ()));
output line_done = done;
output line_drivers = source_rows | map(((s, k), _) -> (s, k))
    | join(drivers, (_, (k, fn)) -> ((fn, k), ()));
output line_blocked = blocked_drivers;
output line_bound = bound_drivers;
output line_requested = evaluations | map((o, _) -> (o, ())) | distinct;
output line_deaths = deaths_kept | map((job, n) -> ({NAME}, n));
output line_needed = concerned | map((job, _) -> ({NAME}, ()));
output line_strikes = strikes_now | map((o, s : Strike) -> (o, (s.at, s.own, s.deaths)));
output line_parked = (giving_up | map((o, _) -> (o, ()))) + (spent_calls | map((r, _) -> (("", r), ())));
"""


def seats(free: Collection[int], busy: Collection[int], homes: Mapping[int, int]) -> Iterator[int]:
    """The free slots in the order in which they get jobs. Each goes to the process that runs the fewest by then."""
    load, left = Counter(homes[slot] for slot in busy), set(free)
    while left:
        slot = min(left, key=lambda slot: (load[homes[slot]], slot))
        left.remove(slot)
        load[homes[slot]] += 1
        yield slot


def places[T](
    slots: Collection[int], busy: Mapping[int, bool], homes: Mapping[int, int], alone: Sequence[T], others: Sequence[T]
) -> list[tuple[int, T]]:
    """Which slot gets which job. Both lines start with the job that has waited longest.

    busy has every slot with a job, also that of a worker that leaves, and whether the job runs alone.
    """
    load = Counter(homes[slot] for slot in busy)
    taken = {homes[slot] for slot, lone in busy.items() if lone}
    rooms = {homes[slot] for slot in slots}
    free = set(slots) - busy.keys()
    most = len(rooms | taken)
    if others:
        most = -(-most // 4)
    # The emptiest processes are kept free for the jobs that run alone.
    kept = sorted(rooms - taken, key=lambda room: (load[room], room))[: max(min(len(alone), most - len(taken)), 0)]
    pairs = [
        (min(slot for slot in free if homes[slot] == room), job)
        for room, job in zip(kept, alone, strict=False)
        if not load[room]
    ]
    closed = taken.union(kept)
    return pairs + list(zip(seats({s for s in free if homes[s] not in closed}, busy, homes), others, strict=False))


@dataclass
class Run:
    job: Job
    process: int
    # Whether another job ran in the process at any time during this one.
    company: bool
    isolated: bool
    contested: bool = False


@dataclass
class Losses:
    """What happened to a job since it was last needed."""

    # Dead processes in a row.
    deaths: int = 0
    # Every other end, also an answer. An observable can fail with one.
    others: int = 0
    # Whether the last end was that of a process with several jobs.
    crowd: bool = False
    paused: bool = False


class Line:
    def __init__(self, broke, reach):
        self.broke, self.reach = broke, reach
        self.tails: dict[str, Tail] = {}
        # The jobs that could run, the slots, those with a job, and since when each job has waited.
        self.ready: set[Job] = set()
        self.slots: set[int] = set()
        self.busy: dict[int, Job] = {}
        # The process of every slot there ever was, as the network knows it.
        self.homes: dict[int, int] = {}
        self.waiting: dict[Job, int] = {}
        # Outcomes arrive before the dataflow closes their timestamps. Apply them at the matching done pulse.
        self.outcomes: dict[tuple[int, int], int | None] = {}
        self.drivers: Counter[Job] = Counter()
        self.blocked: set[str] = set()
        self.bound: set[Job] = set()
        self.requested: set[Job] = set()
        self.needed: set[Job] = set()
        self.deaths: dict[Job, int] = {}
        self.expected: set[Job] = set()
        self.published_queue: dict[Job, tuple[int, bool]] = {}
        self.published_jobs: dict[tuple[int, int], Job] = {}
        self.after_match: dict[int, Job] = {}
        self.admitted: dict[int, str] = {}
        self.build = ""
        # Who runs alone according to the dataflow, and what it should know about that.
        self.alone: set[Job] = set()
        self.runs: dict[tuple[int, int], Run] = {}
        self.losses: dict[Job, Losses] = {}
        # Earliest legal retry of each outstanding evaluation, in logical milliseconds.
        self.retry_at: dict[Job, int] = {}

    def publication(self, batch: dict[str, list[tuple]]):
        """Reconstruct the SQL projection solely from the effects seen by the writer."""
        for _, fn, key, _, since, alone, _ in batch.get("evaluation_versions", []):
            self.queue_version((fn, key), since, alone)
        for _, resource, _, since, alone, *_ in batch.get("service_versions", []):
            self.queue_version(("", resource), since, alone)
        for _, slot, at, since, _, fn, key, _ in batch.get("evaluation_attempts", []):
            self.published_jobs[slot, at] = (fn, key)
            assert since <= at
        for _, slot, at, since, _, resource, *_ in batch.get("service_attempts", []):
            self.published_jobs[slot, at] = ("", resource)
            assert since <= at
        for _, slot, at, end, _ in batch.get("finishes", []):
            assert at < end
            del self.published_jobs[slot, at]
        for _, slot, _, fingerprint, _ in batch.get("slot_history", []):
            self.admitted[slot] = fingerprint
        for _, slot, _ in batch.get("retirements", []):
            del self.admitted[slot]

    def queue_version(self, job: Job, since: int | None, alone: bool):
        if since is None:
            del self.published_queue[job]
        else:
            self.published_queue[job] = since, alone

    def check_publication(self, epoch: int):
        want = {job: (since, job in self.alone) for job, since in self.waiting.items()}
        running = {slot: job for (slot, _), job in self.published_jobs.items()}
        if self.published_queue != want or running != self.after_match or len(running) != len(self.published_jobs):
            self.broke("introspection", f"at {epoch} the published queue or occupied slots disagree with the scheduler")
        if {s for s, build in self.admitted.items() if build == self.build} != self.slots:
            self.broke("introspection", f"at {epoch} the published slots disagree with the active build")

    async def follow(self, db: Server):
        names = (
            "ready",
            "slots",
            "busy",
            "started",
            "wrong_build",
            "alone",
            "needed",
            "strikes",
            "parked",
            "drivers",
            "blocked",
            "bound",
            "requested",
            "deaths",
            "done",
        )
        self.tails = {name: await db.tail(f"line_{name}") for name in names}

    def ended(self, id: tuple[int, int], fate: int | None):
        """The engine says how a job ended. Nobody ran it if the fate is None."""
        run = self.runs.pop(id)
        if fate is None:
            return
        losses = self.losses.setdefault(run.job, Losses())
        if run.isolated and not run.company:
            self.reach("a job ran alone")
            if run.contested and fate == ANSWERED:
                self.reach("an isolated retry answered under contention")
                if losses.paused:
                    self.reach("a suspended job answered alone under contention")
        losses.crowd = fate == DIED and run.company
        if fate == DIED:
            losses.deaths += 1
        else:
            losses.others += 1
        if losses.crowd and losses.deaths > 1:
            self.reach("a job with company was lost twice")
        if fate == ANSWERED:
            if losses.deaths == 1:
                self.reach("a reply cleared one process death")
            losses.deaths = 0
            losses.paused = False

    def check(self, epoch: int):
        """Go through the times that have closed. A deadline can start work between two cuts.

        Apply driver changes and outcomes at their own cut, even when the source is already ahead.
        """
        moments: dict[int, dict[str, list]] = {}
        for name, tail in self.tails.items():
            for row in tail.drain(epoch):
                moments.setdefault(row.time, {}).setdefault(name, []).append(row)
        for at in sorted(moments):
            self.close(at, **moments[at])

    def close(self, at: int, **changes: list):
        lost = set()
        for row in changes.get("done", ()):
            if row.diff > 0:
                fate = self.outcomes.pop(row.key)
                if fate == DIED:
                    lost.add(self.runs[row.key].job)
                self.ended(row.key, fate)
        for row in changes.get("drivers", ()):
            self.drivers[row.key] += row.diff
            if not self.drivers[row.key]:
                del self.drivers[row.key]
        for name in ("ready", "slots", "alone", "needed", "blocked", "bound", "requested"):
            facts = getattr(self, name)
            for row in sorted(changes.get(name, ()), key=lambda row: row.diff):
                (facts.add if row.diff > 0 else facts.discard)(row.key)
        for row in sorted(changes.get("busy", ()), key=lambda row: row.diff):
            if row.diff > 0:
                self.busy[row.key] = row.value
            else:
                del self.busy[row.key]
        suspended = {row.key for row in changes.get("requested", ()) if row.diff < 0}
        self.history(at, lost, suspended, changes.get("deaths", []))
        # An input can change before the loss is recorded. The pause still
        # applies even when there is no failure to publish.
        for row in sorted(changes.get("strikes", ()), key=lambda row: row.diff):
            if row.diff < 0:
                self.retry_at.pop(row.key, None)
                continue
            lost_at, own, deaths = row.value
            if max(own, deaths) >= 3:
                pause = 100_000
            elif own + deaths == 1:
                pause = 1_000
            else:
                pause = 10_000
            self.retry_at[row.key] = lost_at + pause
        if self.waiting.keys() - self.ready:
            self.reach("a job left the line before a worker took it")
        self.waiting = {job: self.waiting.get(job, at) for job in self.ready}
        for row in changes.get("wrong_build", ()):
            if row.diff > 0:
                self.broke("active build", f"slot {row.key} starts work at {at} without the active build")
        self.match(at, [row for row in changes.get("started", ()) if row.diff > 0])
        for row in changes.get("parked", ()):
            losses = self.losses.get(row.key, Losses())
            if row.diff > 0 and losses.others < 3 and (losses.crowd or losses.deaths < 3):
                self.broke("own fault", f"at {at} {row.key} was given up after {losses}")

    def history(self, at: int, lost: set[Job], suspended: set[Job], updates: list):
        # Derive isolation independently of the runtime's death count and alone flag.
        # A provider has a resource lifetime. An evaluation has a driver even while it waits.
        running = {run.job for run in self.runs.values()}
        for job in running:
            if job[0] and job not in self.drivers:
                self.reach("an assignment outlived its driver")
        for job, losses in list(self.losses.items()):
            live = job in self.needed
            if job[0]:
                live = (job in self.drivers or job[0] in self.blocked) and job not in self.bound
            if not live and job not in running:
                if losses.deaths:
                    self.reach("a job retired with process losses")
                del self.losses[job]
            elif job[0] and losses.deaths and job not in self.requested and not losses.paused:
                losses.paused = True
                if job not in lost:
                    self.reach("an evaluation suspended after a process loss")
                elif job in suspended:
                    self.reach("a process loss coincided with suspension")
                else:
                    self.reach("a process loss arrived during suspension")
                if self.drivers[job] > 1:
                    self.reach("a duplicate driver kept its history")
                if job[0] in self.blocked and job not in self.drivers:
                    self.reach("a blocked driver kept its history")
        for row in sorted(updates, key=lambda row: row.diff):
            if row.diff < 0:
                self.deaths.pop(row.key, None)
            else:
                self.deaths[row.key] = row.value
        counts = {job: losses.deaths for job, losses in self.losses.items() if losses.deaths}
        self.expected = {job for job, n in counts.items() if n >= 2}
        if counts != self.deaths:
            self.broke("death history", f"at {at} retained {self.deaths}, expected {counts}")
        if self.expected != self.alone:
            self.broke("alone", f"at {at} isolated {self.alone}, expected {self.expected}")

    def match(self, at: int, started: list):
        # Isolated jobs of one age go in Job order. The empty workflow
        # of a service sorts before every evaluation, like its variant.
        turns = {
            job: (since, bool(job[0]), job if job in self.expected else None) for job, since in self.waiting.items()
        }
        lines = [sorted(turns[job] for job in turns if (job in self.expected) == lone) for lone in (True, False)]
        lone = {slot: job in self.expected for slot, job in self.busy.items()}
        right = sorted(places(self.slots, lone, self.homes, *lines))
        pairs = sorted((row.key[0], row.value) for row in started)
        self.after_match = self.busy | dict(pairs)
        jobs = {job for _, job in pairs}
        if len(jobs) < len(pairs) or [(slot, turns.get(job)) for slot, job in pairs] != right:
            self.broke("in order", f"at {at} {pairs} started, and the turns were {right}")
        if len(pairs) > 1:
            self.reach("several jobs started at once")
        free = self.slots - self.busy.keys()
        if not any(lone.values()) and not lines[0]:
            slots = list(islice(seats(free, self.busy, self.homes), len(turns)))
            if slots != sorted(free)[: len(slots)]:
                self.reach("a job went past a busier process")
        elif lines[0] and lines[1] and any(self.homes[slot] == self.homes[other] for slot in free for other in lone):
            self.reach("a process was kept free for a job that runs alone")
        if pairs and len(set(self.waiting.values())) > 1 and len(turns) > len(pairs):
            self.reach("a job started while younger ones waited")
        for job in jobs & self.waiting.keys():
            del self.waiting[job]
        for row in started:
            self.begin(at, row.key, row.value)
        for run in self.runs.values():
            if run.isolated and self.waiting:
                run.contested = True

    def begin(self, at: int, id: tuple[int, int], job: Job):
        """See who is in the process already, and whether this job may join."""
        if (due := self.retry_at.get(job)) is not None:
            if at < due:
                self.broke("retry delay", f"{job} started at {at} before {due}")
            else:
                self.reach("an evaluation retried after its pause")
        process = self.homes[id[0]]
        others = [run for run in self.runs.values() if run.process == process]
        if self.expected.difference(self.ready, self.busy.values()):
            self.reach("work started while an isolated job rested")
        run = self.runs[tuple(id)] = Run(job, process, bool(others), job in self.expected)
        for other in others:
            other.company = True
        if others and any(other.isolated for other in (run, *others)):
            self.broke("alone", f"at {at} {job} joined {[other.job for other in others]} in process {process}")
