"""Append verified trace batches and inspect the SQL work sets."""

from dataclasses import dataclass, replace
from graphlib import TopologicalSorter
from typing import LiteralString

import psycopg

from tests.reference.db import insert
from tests.reference.trace import Decision


@dataclass(frozen=True)
class Read:
    key: str
    value: str


@dataclass(frozen=True)
class Call:
    child: str


@dataclass(frozen=True)
class Node:
    eid: str
    key: str
    result: str | None
    slots: tuple[Read | Call, ...] = ()
    holds: tuple[str, ...] = ()
    waits: tuple[str, ...] = ()


@dataclass(frozen=True)
class Work:
    due: tuple[str, ...] = ()
    repairs: tuple[tuple[str, int, str], ...] = ()
    requests: tuple[str, ...] = ()
    publish: tuple[str, ...] = ()


class Trace:
    def __init__(self, db: psycopg.Connection, owner: str = "case"):
        self.db = db
        self.owner = owner
        self.inputs: dict[str, str] = {}
        self.version = 0
        self.nodes: dict[str, Node] = {}

    def rows(self, query: LiteralString) -> list[tuple]:
        return self.db.execute(query, (self.owner,)).fetchall()

    def facts(self, **values: str) -> None:
        self.set_inputs(values)

    def set_inputs(self, values: dict[str, str], *, fresh: bool = True) -> None:
        self.inputs.update(values)
        self.version += 1
        insert(self.db, "facts", [(k, self.version, v, fresh) for k, v in values.items()])

    def record(self, *nodes: Node) -> None:
        batch = {n.eid: n for n in nodes}
        if len(batch) != len(nodes) or batch.keys() & self.nodes.keys():
            raise ValueError("duplicate evaluation")
        known = self.nodes | batch
        order: TopologicalSorter[str] = TopologicalSorter()
        reads, edges, declarations, waits = [], [], [], []
        for n in nodes:
            order.add(n.eid)
            incomplete = bool(n.waits)
            for pos, slot in enumerate(n.slots):
                if isinstance(slot, Read):
                    reads.append((n.eid, pos, slot.key, slot.value))
                else:
                    if slot.child not in known:
                        raise ValueError("unknown child")
                    if known[slot.child].result is None:
                        if pos != len(n.slots) - 1 or n.waits:
                            raise ValueError("continued after suspension")
                        incomplete = True
                    order.add(n.eid, slot.child)
                    edges.append((n.eid, pos, slot.child))
            if incomplete != (n.result is None):
                raise ValueError("invalid suspension")
            declarations.extend((n.eid, r) for r in n.holds)
            waits.extend((n.eid, len(n.slots), r) for r in n.waits)
        order.prepare()
        with self.db.transaction():
            insert(self.db, "evaluations", [(n.eid, n.key, n.result) for n in nodes])
            insert(self.db, "witnesses", reads)
            insert(self.db, "children", edges)
            insert(self.db, "declarations", declarations)
            insert(self.db, "waits", waits)
        self.nodes.update(batch)

    def attempt(self, seq: int, eid: str) -> None:
        assert eid in self.nodes
        insert(self.db, "attempts", [(self.owner, seq, eid)])

    def repair(self, eid: str) -> None:
        """Append the selected path, including ancestors of a partial repair."""
        path = self.rows("SELECT eid, pos, is_root, replacement FROM repair_path WHERE owner = %s")
        ids = {parent: eid if root else f"{eid}/{parent}" for parent, _, root, _ in path}
        assert eid in ids.values()
        copies = []
        for parent, pos, _, replacement in path:
            old = self.nodes[parent]
            slot = old.slots[pos]
            assert isinstance(slot, Call)
            if replacement is None:
                replacement = ids[slot.child]
            else:
                previous, new = self.nodes[slot.child], self.nodes[replacement]
                assert previous.key == new.key and previous.result == new.result
            slots = (*old.slots[:pos], Call(replacement), *old.slots[pos + 1 :])
            copies.append(replace(old, eid=ids[parent], slots=slots))
        self.record(*copies)

    def accept(self) -> None:
        [(seq,)] = self.rows("SELECT seq FROM publishable WHERE owner = %s")
        insert(self.db, "acceptances", [(self.owner, seq)])

    def work(self) -> Work:
        def keys(query: LiteralString) -> tuple[str, ...]:
            return tuple(k for (k,) in self.rows(query))

        return Work(
            keys("SELECT node_key FROM due_nodes WHERE owner = %s ORDER BY 1"),
            tuple(self.rows("SELECT eid,pos,replacement FROM repairable WHERE owner = %s ORDER BY 1,2")),
            keys("SELECT request FROM requested WHERE owner = %s ORDER BY 1"),
            keys("SELECT eid FROM publishable WHERE owner = %s"),
        )

    def decision(self) -> Decision:
        [(value,)] = self.rows("SELECT result FROM standing WHERE owner = %s")
        reads = frozenset(self.rows("SELECT k, expected FROM accepted_reads WHERE owner = %s"))
        holds = frozenset(k for (k,) in self.rows("SELECT resource FROM desired WHERE owner = %s"))
        return Decision(value, reads, holds)
