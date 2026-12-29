"""Translate scheduler changes and ordered listener events into typed SQL facts.

A cut can close earlier timer transitions. Only the final timestamp receives
the cut's worker events and activation. Each earlier timestamp gets its own
publication and the activation that was in force then.
"""

from collections import defaultdict
from collections.abc import Iterator
from typing import Any

from .codec import Term, Update, checked
from .inputs import LOOKUP, Command, Lost, Settlement, Slot, WorkerEvent
from .providers import COMMAND

TAILS = (
    "evaluation_queue",
    "service_queue",
    "isolation",
    "evaluation_starts",
    "service_starts",
    "lease_starts",
    "evaluation_ends",
)
VERBS = ("observe", "maintain", "commit", "promote", "undo", "sample", "lookup")
AGE = (int, range(2))
EVALUATION_QUEUE = (*AGE, str)
OWNER = (str, str)
SERVICE = (OWNER, str, range(len(VERBS)))
SERVICE_QUEUE = (*AGE, str, str, str, range(len(VERBS)))
HEARTBEAT_MS = 5000

type Batch = dict[str, list[tuple]]


def versions(rows: list[Update]) -> Iterator[tuple[Term, Term | None]]:
    """One head per key, including a withdrawal only if there is no replacement."""
    heads: dict[Term, Term | None] = {}
    for row in rows:
        if row.diff == -1:
            heads.setdefault(row.key, None)
        elif row.diff == 1 and heads.get(row.key) is None:
            heads[row.key] = row.value
        else:
            raise ValueError("ambiguous scheduler delta")
    yield from heads.items()


def service_fields(details: tuple) -> tuple:
    (workflow, key), handler, kind = details
    # The sampler has a synthetic owner. Its resource identifies the partition.
    return workflow or None, key if workflow else None, handler, VERBS[kind]


class Introspection:
    def __init__(self, session: str, limit: int):
        self.session, self.limit = session, limit
        self.received = self.published = self.number = self.activation = 0
        self.events: list[tuple] = []
        self.event_id = 0

    def event(self, process: int, slot: int | None, build: str | None, cause: str):
        self.event_id += 1
        self.events.append((self.event_id, process, slot, build, cause))

    def batch(
        self,
        stamp: int,
        delta: dict[str, list[Update]],
        replies: list[WorkerEvent] | None,
    ) -> Batch:
        rows: Batch = defaultdict(list)

        def add(table: str, *values: Any):
            rows[table].append((self.session, *values))

        if replies is not None:
            for event_id, *event in self.events:
                add("worker_events", event_id, stamp, *event)
            self.events.clear()
            for reply in replies:
                match reply:
                    case Slot(slot, build, process, True):
                        add("slot_history", slot, process, build, stamp)
                    case Slot(slot, _, _, False):
                        add("retirements", slot, stamp)
                    case Lost() | Settlement():
                        add("finishes", *reply.id, stamp, reply.outcome_code())

        for key, value in versions(delta.pop("evaluation_queue", [])):
            fields = (None,) * 3
            if value is not None:
                since, alone, fn = checked(EVALUATION_QUEUE, value)
                fields = since, bool(alone), fn
            add("evaluation_versions", *checked(OWNER, key), stamp, *fields)
        for key, value in versions(delta.pop("service_queue", [])):
            fields = (None,) * 6
            if value is not None:
                since, alone, workflow, name, handler, kind = checked(SERVICE_QUEUE, value)
                fields = since, bool(alone), *service_fields(((workflow, name), handler, kind))
            add("service_versions", checked(str, key), stamp, *fields)
        for process, phase in versions(delta.pop("isolation", [])):
            add("isolation_versions", checked(int, process), stamp, phase)

        for channel in ("evaluation_starts", "service_starts", "lease_starts", "evaluation_ends"):
            for row in delta.pop(channel, []):
                if row.diff < 0:
                    continue
                assignment = checked((int, int), row.key)
                if channel == "evaluation_starts":
                    (since, alone), owner, fn = checked((AGE, OWNER, str), row.value)
                    add("evaluation_attempts", *assignment, since, bool(alone), *owner, fn)
                elif channel == "service_starts":
                    (since, alone), resource, details = checked((AGE, str, SERVICE), row.value)
                    add("service_attempts", *assignment, since, bool(alone), resource, *service_fields(details))
                elif channel == "lease_starts":
                    add("lease_starts", *assignment, checked(int, row.value))
                else:
                    add("finishes", *assignment, stamp, checked(str, row.value))

        for disposition in ("send", "skip", "transfer"):
            for row in delta.get(disposition, []):
                if row.diff < 0:
                    continue
                operation = None
                if disposition == "send":
                    command = Command(*checked(COMMAND, row.value))
                    operation = command.prior if command.kind == LOOKUP else command.operation
                add("authorizations", *checked((int, int), row.key), stamp, disposition, operation)
        return dict(rows)

    def sample(self, batch: Batch, stamp: int, activation: int | None, business: bool):
        if activation is not None:
            self.activation = activation
        if not self.number:
            batch["runtimes"] = [(self.session, self.limit)]
        if batch or business or activation is not None or stamp - self.published >= HEARTBEAT_MS:
            self.number += 1
            self.published = stamp
            batch["samples"] = [(self.session, self.number, self.received, stamp, self.activation)]
