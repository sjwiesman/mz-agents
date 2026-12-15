"""Logical deltas at stable boundaries. Full snapshots here are test instrumentation."""

import json
import os
from pathlib import Path

import pytest
from psycopg import sql

from tests.reference.db import insert, scratch
from tests.reference.graph import Call, Node, Read, Trace, Work


def span(nodes: list[Node], lo: int, width: int, end: int) -> Call:
    # The transition advances its integer input by one. The last leaf stops.
    key = f"seed/{lo}/{width}/in={lo}"
    result = f"{'stop' if lo + width == end else 'continue'}:{lo + width}"
    if width == 1:
        nodes.append(Node(key, key, result, (Read(f"x{lo}", "0"),), (f"hold{lo}",)))
    else:
        half = width // 2
        left = span(nodes, lo, half, end)
        right = span(nodes, lo + half, half, end)
        nodes.append(Node(key, key, result, (left, right)))
    return Call(key)


VIEWS = ("members", "retained", "demanded", "invalid_evaluations", "desired", "retirement_candidates")


class Meter:
    def __init__(self, t: Trace):
        self.t = t
        self.previous: dict[str, set[tuple]] = {}
        self.changes: dict[str, dict[str, int]] = {}

    def measure(self, name: str) -> dict[str, int]:
        delta = {}
        for view in VIEWS:
            rows = self.t.db.execute(sql.SQL("SELECT * FROM {}").format(sql.Identifier(view))).fetchall()
            current = set(rows)
            assert len(rows) == len(current)
            delta[view] = len(current ^ self.previous.get(view, set()))
            self.previous[view] = current
        self.changes[name] = delta
        return delta


@pytest.mark.parametrize("size", [64, 256, 1024])
def test_span_cost(mz: str, size: int) -> None:
    with scratch(mz, "graph.sql", "retention.sql") as db:
        t = Trace(db)
        meter = Meter(t)
        t.set_inputs({f"x{i}": "0" for i in range(size)})
        nodes: list[Node] = []
        roots = [span(nodes, 0, 1, size)]
        lo = 1
        while lo < size:
            roots.append(span(nodes, lo, lo, size))
            lo *= 2
        t.record(*nodes, Node("base", "loop", f"stop:{size}", tuple(roots)))
        t.attempt(1, "base")
        t.accept()
        initial = meter.measure("initial")
        assert initial["members"] == 2 * size - len(roots) + 1
        assert initial["desired"] == size
        assert t.work() == Work()

        first = nodes[0]
        t.facts(x0="waiting")
        t.record(
            Node("open", first.key, None, (Read("x0", "waiting"),), waits=("answer",)),
            Node("suspended", "loop", None, (Call("open"),)),
        )
        t.attempt(2, "suspended")
        assert t.work() == Work(requests=("answer",))
        paused = meter.measure("suspend")
        assert paused["members"] == paused["desired"] == paused["retirement_candidates"] == 0
        assert paused["retained"] == 2

        # The changed leaf is in the largest span. Its reads remain relevant to validity only.
        pos = size // 2 + 1
        leaf = next(n for n in nodes if n.key == f"seed/{pos}/1/in={pos}")
        t.set_inputs({f"x{pos}": "changed"})
        passive = meter.measure("passive_edit")
        assert passive["invalid_evaluations"] == size.bit_length() - 1
        assert sum(passive.values()) == passive["invalid_evaluations"]
        assert t.work() == Work(requests=("answer",))

        insert(db, "receipts", [("answer", "go")])
        assert t.work() == Work((first.key,))
        t.facts(x0="0")
        t.attempt(3, "base")
        assert t.work() == Work((leaf.key,))
        resumed = meter.measure("resume")
        assert resumed["demanded"] <= size.bit_length() + 2

        t.record(Node("fixed", leaf.key, leaf.result, (Read(f"x{pos}", "changed"),), leaf.holds))
        assert len(t.work().repairs) == 1
        t.repair("converged")
        t.attempt(4, "converged")
        assert t.work() == Work(publish=("converged",))
        t.accept()
        repaired = meter.measure("converge")
        assert repaired["desired"] == 0
        assert repaired["members"] == 2 * size.bit_length()
        assert repaired["retirement_candidates"] == size.bit_length()
        assert t.work() == Work()

        t.facts(x0="stop")
        t.record(
            Node("stop", first.key, "stop:1", (Read("x0", "stop"),), first.holds),
            Node("short", "loop", "stop:1", (Call("stop"),)),
        )
        t.attempt(5, "short")
        t.accept()
        stopped = meter.measure("early_stop")
        assert stopped["desired"] == size - 1
        assert len(meter.previous["retained"]) == 2
        assert t.work() == Work()

        plans = {}
        for table, column, value in [
            ("reusable", "node_key", leaf.key),
            ("due_nodes", "owner", t.owner),
            ("repair_path", "owner", t.owner),
            ("invalid_evaluations", "eid", leaf.eid),
        ]:
            query = sql.SQL("EXPLAIN PLAN FOR SELECT * FROM {} WHERE {} = %s").format(
                sql.Identifier(table), sql.Identifier(column)
            )
            plan = db.execute(query, (value,)).fetchone()
            assert plan and "Index Lookup" in plan[0], plan
            plans[table] = plan[0].replace(db.info.dbname, "scratch")

        if directory := os.getenv("MZ_STAGE0_REPORT"):
            report = {"size": size, "symmetric_difference": meter.changes, "lookup_plans": plans}
            Path(directory, f"spans-{size}.json").write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
