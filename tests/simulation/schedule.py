"""One run as data. A saved schedule keeps its meaning when the generator changes."""

import json
from dataclasses import asdict, dataclass, field, replace
from typing import Any

# What a fault does to the worker process or to the frame at hand.
PROCESS = ("kill", "cut", "stall")
FRAME = ("garbage", "empty", "repeat", "previous", "truncate", "corrupt")


@dataclass(frozen=True)
class Edit:
    """Commit one row at this time. No row deletes the key."""

    at: int
    table: str
    key: str
    row: dict[str, Any] | None = None


@dataclass(frozen=True)
class Fault:
    """Strike one worker at the nth event of a kind.

        send   before it sends a frame. The first is the hello
        recv   after a frame arrived and before the worker sees it
        act    after a provider got a call and before the call takes effect
        acted  after the call took effect and before the worker knows
        at     at a time, where nth is in milliseconds
        sent   ms after the nth frame is out, which still arrives. Only for kill and cut

    kill ends the process. cut ends the connection and leaves the process running, and the runtime hears of it
    after ms. stall pauses one worker. freeze pauses all lanes on its connection for ms.
    The other actions change what is sent.
    corrupt changes one field of the message, and ms says which and how.

    A corrupt fault can name the change instead, as corrupt.changes does. Then nth counts the messages that allow it.
    """

    worker: int
    event: str
    nth: int
    action: str
    ms: int = 0
    field: str = ""


@dataclass(frozen=True)
class Mood:
    """What one piece of user code does for one key, the first so many times. Zero times means always.

    raise    any exception         refuse   a definite no
    unknown  it cannot tell        retry    not now, and nothing happened
    hang     no answer in time     invalid  a value of the wrong type
    late     it takes effect, and the answer misses the timeout
    stray    no answer in time, and it takes effect after that
    crash    the process dies
    """

    site: str
    key: str
    how: str
    times: int = 0
    # Only this version of the code has the defect. Zero means that every one has it.
    code: int = 0


@dataclass(frozen=True)
class Worker:
    """It starts at one time and can go for good at another, as when somebody scales up and down.

    Workers with the same process number die together. Zero stands for a process of its own.
    """

    at: int = 0
    # The version of the code that really runs, and the build that it claims to be.
    code: int = 1
    build: int = 1
    # Zero means that it stays. Otherwise it is asked to leave at this time, or killed.
    until: int = 0
    killed: bool = False
    process: int = 0

    def stays(self, workers: "tuple[Worker, ...]") -> bool:
        """Whether an equal worker is there at the end."""
        return any((w.code, w.build, w.until) == (self.code, self.build, 0) for w in workers)


@dataclass(frozen=True)
class Switch:
    """Activate a build at this time. Somebody deploys it so many milliseconds earlier.

    Nobody checks here whether it has a worker. The build that is active at the start is 1.
    """

    at: int
    build: int
    ahead: int = 0


@dataclass(frozen=True)
class Schedule:
    edits: tuple[Edit, ...]
    workers: tuple[Worker, ...] = (Worker(),)
    faults: tuple[Fault, ...] = ()
    moods: tuple[Mood, ...] = ()
    switches: tuple[Switch, ...] = ()
    # The most workers of one build.
    slots: int = 1
    jitter: int = 0
    # A dead worker starts again after this long.
    restart: int = 50
    # The faults end here. From then on every worker is healthy.
    calm: int = 1000
    # How long a person takes to settle an unknown outcome. Zero means that nobody does.
    clerk: int = 100
    batch: int = 128
    # Materialize reports progress at least this often.
    tick: int = 100
    # How many bytes each direction of a connection carries in a millisecond. Zero means any number.
    rate: int = 0
    note: str = field(default="", compare=False)
    # Additional application declarations and source behavior. Old schedules run the original shop.
    workload: str = "shop"
    # Independently delay subscription progress, fences and publication.
    progress_ms: int = 0
    fence_ms: int = 0
    publish_ms: int = 0
    # Workers answer within the millisecond. Only the fence query takes a tick.
    fast: bool = False

    def dump(self) -> str:
        raw = asdict(self)
        if not self.fast:
            del raw["fast"]
        # An unused field would give an old schedule another digest, and so another issue.
        for fault in raw["faults"]:
            if not fault["field"]:
                del fault["field"]
        return json.dumps(raw, indent=1)

    @classmethod
    def load(cls, text: str) -> "Schedule":
        raw = json.loads(text)
        kinds = {"edits": Edit, "workers": Worker, "faults": Fault, "moods": Mood, "switches": Switch}
        for edit in raw.get("edits", ()):
            # Earlier generators could only copy orders, and named the order alone.
            if edit["table"] == "app.copies" and not edit["key"].startswith("app."):
                edit["key"] = f"app.orders/{edit['key']}"
        return cls(**raw | {name: tuple(kind(**item) for item in raw.get(name, ())) for name, kind in kinds.items()})

    def served(self) -> bool:
        """Whether a worker runs the build that is active at the end. Without one, its work rightly waits forever.

        The first worker of a build decides which code is right. If the only one with that code left, the runtime
        would rightly refuse the others.
        """
        last = max(self.switches, key=lambda switch: (switch.at, switch.build), default=None)
        return any(worker.build == (last.build if last else 1) for worker in self.workers) and all(
            worker.stays(self.workers) for worker in self.workers
        )

    def supplied(self) -> bool:
        """Preserve the premise that the final supply can admit every competing request."""
        if self.workload not in ("booking", "market", "lookup"):
            return True
        rows = {}
        for edit in sorted(self.edits, key=lambda e: e.at):
            rows[edit.table, edit.key] = edit.row
        units = (rows.get(("app.stock", "all")) or {}).get("units", 0)
        # Even withdrawn holds may already have been promoted.
        drivers = {
            (e.table, e.key)
            for e in self.edits
            if e.table in ("app.bookings", "app.holds", "app.sales") and e.row is not None
        }
        return units >= len(drivers)

    def smaller(self):
        """Every schedule with one thing less, except those that only wait for a worker."""
        return (less for less in self._smaller() if less.supplied() and (less.served() or not self.served()))

    def _smaller(self):
        """The ones that save most come first."""
        for name in ("edits", "faults", "moods", "switches"):
            items = getattr(self, name)
            for size in sorted({len(items) // 2, 1}, reverse=True):
                for i in range(0, len(items), size) if size else ():
                    yield replace(self, **{name: items[:i] + items[i + size :]})
        if self.workload == "programs":
            # Keep block indices stable. Removing a call makes its whole subtree unreachable.
            for i, edit in enumerate(self.edits):
                if edit.table != "app.programs" or not edit.row:
                    continue
                for index, block in enumerate(edit.row["blocks"]):
                    for position in range(len(block)):
                        blocks = list(edit.row["blocks"])
                        blocks[index] = block[:position] + block[position + 1 :]
                        smaller = replace(edit, row=dict(edit.row, blocks=blocks))
                        yield replace(self, edits=(*self.edits[:i], smaller, *self.edits[i + 1 :]))
        for i in range(len(self.workers) if len(self.workers) > 1 else 0):
            # The faults of the workers after this one move along.
            faults = tuple(replace(f, worker=f.worker - (f.worker > i)) for f in self.faults if f.worker != i)
            yield replace(self, workers=self.workers[:i] + self.workers[i + 1 :], faults=faults)
        plain = Schedule(())
        for name in (
            "jitter",
            "slots",
            "batch",
            "restart",
            "clerk",
            "calm",
            "tick",
            "rate",
            "progress_ms",
            "fence_ms",
            "publish_ms",
        ):
            if getattr(self, name) != getattr(plain, name):
                yield replace(self, **{name: getattr(plain, name)})
        for name in ("edits", "workers", "switches"):
            items = getattr(self, name)
            for i, item in enumerate(items):
                if item.at:
                    yield replace(self, **{name: (*items[:i], replace(item, at=0), *items[i + 1 :])})
        for i, worker in enumerate(self.workers):
            if worker.process:
                yield replace(self, workers=(*self.workers[:i], replace(worker, process=0), *self.workers[i + 1 :]))
        for i, fault in enumerate(self.faults):
            for change in ({"ms": 0}, {"nth": fault.nth // 2}, {"nth": fault.nth - 1}):
                less = replace(fault, **change)
                if less != fault and less.nth > 0:
                    yield replace(self, faults=(*self.faults[:i], less, *self.faults[i + 1 :]))
