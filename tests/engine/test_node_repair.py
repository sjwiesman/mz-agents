"""Ordered demand and early cutoff on immutable child evidence."""

import pytest

from tests.reference.db import scratch
from tests.reference.graph import Call, Node, Read, Trace, Work
from tests.reference.trace import review


@pytest.mark.parametrize("parent_owns", [False, True], ids=["transition", "compute"])
def test_repair(mz: str, parent_owns: bool) -> None:
    with scratch(mz, "graph.sql") as db:
        t = Trace(db)
        t.facts(guard="on", route="A", A="yes", B="yes")
        guard = Read("guard", "on")
        t.record(
            Node("c1", "child", "true", (Read("route", "A"), Read("A", "yes")), () if parent_owns else ("hold",)),
            Node("p1", "parent", "approved", (guard, Call("c1")), ("hold",) if parent_owns else ()),
        )
        t.attempt(1, "p1")
        assert t.work() == Work(publish=("p1",))
        t.accept()
        original = review(t.inputs, parent_owns=parent_owns)
        assert t.decision() == original
        assert t.work() == Work()

        t.facts(guard="off", route="B")
        assert t.work() == Work(("parent",))
        t.facts(guard="on")
        assert t.work() == Work(("child",))
        t.record(Node("c2", "child", "true", (Read("route", "B"), Read("B", "yes"))))
        repair = Work(repairs=(("p1", 1, "c2"),))
        assert t.work() == repair
        t.facts(B="no")
        assert t.work() == Work(("child",))
        assert t.decision() == original
        t.facts(B="yes")
        assert t.work() == repair
        # Equal result alone would keep the old dependency on A.
        expected = review(t.inputs, parent_owns=parent_owns)
        assert original.result == expected.result and original.reads != expected.reads
        wrong = {(k, t.inputs[k]) for k, _ in original.reads}
        t.repair("p2")
        t.attempt(2, "p2")
        assert t.work() == Work(publish=("p2",))
        assert t.decision() == original
        t.accept()
        assert t.decision() == expected
        t.facts(A="no")
        assert t.work() == Work()
        t.facts(B="no")
        assert t.work() == Work(("child",))
        # Refreshing only the old keys misses B, even with the new route value.
        t.facts(A="yes")
        assert all(t.inputs[k] == v for k, v in wrong)
        assert not all(t.inputs[k] == v for k, v in expected.reads)
        assert t.work() == Work(("child",))
        t.record(Node("c3", "child", "false", (Read("route", "B"), Read("B", "no"))))
        assert t.work() == Work(("parent",))
        assert review(t.inputs, parent_owns=parent_owns).result == "denied"


def test_ordered_siblings_and_shared_grandchild(mz: str) -> None:
    with scratch(mz, "graph.sql") as db:
        t = Trace(db)
        t.facts(x="1", y="1", tail="before")
        t.record(
            Node("leaf", "shared", "ok", (Read("x", "1"),)),
            Node("l", "left", "ok", (Call("leaf"),)),
            Node("r", "right", "ok", (Call("leaf"), Read("y", "1"))),
            Node("p", "root", "ok", (Call("l"), Call("r"), Read("tail", "before"))),
        )
        t.attempt(1, "p")
        t.accept()
        t.facts(x="2", y="2", tail="after")
        assert t.work() == Work(("shared",))
        t.record(Node("leaf2", "shared", "ok", (Read("x", "2"),)))
        assert t.work() == Work(repairs=(("l", 0, "leaf2"),))
        t.repair("p2")
        t.attempt(2, "p2")
        assert t.work() == Work(repairs=(("r", 0, "leaf2"),))
        # Replacing one edge alone cannot validate the later read.
        t.repair("p3")
        t.attempt(3, "p3")
        assert t.work() == Work(("right",))
        t.facts(y="1")
        assert t.work() == Work(("root",))
        t.facts(tail="before")
        assert t.work() == Work(publish=("p3",))
        t.accept()
        assert t.decision().reads == {("x", "2"), ("y", "1"), ("tail", "before")}
        t.set_inputs({"x": "2"}, fresh=False)
        assert t.work() == Work(("shared",))
        t.facts(x="2")
        assert t.work() == Work()


def test_suspended_path_and_late_attempt(mz: str) -> None:
    from tests.reference.db import insert

    with scratch(mz, "graph.sql") as db:
        t = Trace(db)
        t.facts(guard="on")
        t.record(
            Node("sleep", "child", None, waits=("quote",)),
            Node("pending", "root", None, (Read("guard", "on"), Call("sleep"))),
            Node("new", "root", "skip", (Read("guard", "off"),)),
            Node("late", "root", "late"),
        )
        t.attempt(1, "pending")
        assert t.work() == Work(requests=("quote",))
        t.facts(guard="off")
        assert t.work() == Work(("root",))
        t.attempt(3, "new")
        t.attempt(2, "late")
        insert(db, "receipts", [("quote", "done")])
        assert t.work() == Work(publish=("new",))
        t.accept()
        assert t.decision().result == "skip"
        assert t.work() == Work()


def test_reject_malformed_proofs_before_append(mz: str) -> None:
    from graphlib import CycleError

    with scratch(mz, "graph.sql") as db:
        t = Trace(db)
        with pytest.raises(CycleError):
            t.record(Node("a", "a", "ok", (Call("b"),)), Node("b", "b", "ok", (Call("a"),)))
        with pytest.raises(ValueError, match="unknown child"):
            t.record(Node("a", "a", "ok", (Call("missing"),)))
        with pytest.raises(ValueError, match="invalid suspension"):
            t.record(Node("a", "a", "ok", waits=("x",)))
        assert db.execute("SELECT * FROM reusable").fetchall() == []
