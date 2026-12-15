"""Readiness, standing intent, wait demand and confirmed operations are independent."""

import psycopg

from tests.reference.db import insert, scratch
from tests.reference.graph import Node, Read, Trace, Work
from tests.reference.trace import book


def publish(t: Trace) -> None:
    [(seq,)] = t.rows("SELECT seq FROM acceptable WHERE owner = %s")
    insert(t.db, "acceptances", [(t.owner, seq)])


def eligible(t: Trace) -> list[tuple]:
    return t.rows("SELECT resource, action FROM eligible WHERE owner = %s ORDER BY 1")


def test_backfill_and_authoritative_departure(mz: str) -> None:
    with scratch(mz, "graph.sql", "ownership.sql", "retention.sql") as db:
        t = Trace(db)
        t.record(Node("old", "invoice", "short", holds=("hold",)), Node("gone", "absent", "departure"))
        insert(db, "departures", [("gone",)])
        t.attempt(1, "old")
        assert not t.rows("SELECT seq FROM acceptable WHERE owner = %s")
        insert(db, "membership", [(t.owner, 1, True, True)])
        publish(t)
        assert eligible(t) == [("hold", "set")]
        insert(db, "operations", [(t.owner, "hold", 1, "applied")])
        assert eligible(t) == []
        insert(db, "membership", [(t.owner, 2, False, False)])
        t.attempt(2, "gone")
        assert not t.rows("SELECT seq FROM acceptable WHERE owner = %s")
        assert t.rows("SELECT result FROM workflow_outputs WHERE owner = %s") == [("short",)]
        assert not t.rows("SELECT eid FROM current_decisions WHERE owner = %s")
        assert eligible(t) == []
        assert set(db.execute("SELECT eid FROM retained")) == {("old",), ("gone",)}
        # A new reader has neither the original trace objects nor an admission queue.
        with psycopg.connect(mz, dbname=db.info.dbname, autocommit=True) as fresh:
            restarted = Trace(fresh)
            assert restarted.decision() == t.decision()
            assert restarted.work() == t.work()
            assert eligible(restarted) == []
            assert not restarted.rows("SELECT seq FROM acceptable WHERE owner = %s")

        # One real disappearance after backfill. A restored key must keep its resource.
        other = Trace(db, "restored")
        other.record(Node("kept", "restored", "short", holds=("keep",)))
        insert(db, "membership", [(other.owner, 1, True, True)])
        other.attempt(1, "kept")
        publish(other)
        insert(db, "operations", [(other.owner, "keep", 1, "applied")])
        insert(db, "membership", [(other.owner, 2, False, False)])
        assert eligible(other) == []
        insert(db, "membership", [(other.owner, 3, True, True), (t.owner, 3, True, False)])
        publish(t)
        assert not t.rows("SELECT result FROM workflow_outputs WHERE owner = %s")
        assert t.rows("SELECT present FROM current_decisions WHERE owner = %s") == [(False,)]
        assert db.execute("SELECT owner, resource, action FROM eligible").fetchall() == [(t.owner, "hold", "clear")]
        assert db.execute("SELECT eid FROM retirement_candidates").fetchall() == [("old",)]
        insert(db, "operations", [(t.owner, "hold", 2, "cleared")])
        assert eligible(t) == []


def test_partial_booking_and_late_confirmation(mz: str) -> None:
    with scratch(mz, "graph.sql", "ownership.sql", "retention.sql") as db:
        t = Trace(db)
        insert(db, "membership", [(t.owner, 1, True, True)])
        t.facts(allowed="yes")
        t.record(Node("draft", "trip", None, (Read("allowed", "yes"),), ("hotel", "later"), ("hotel",)))
        t.attempt(0, "draft")
        assert eligible(t) == [("hotel", "set")]
        assert not t.rows("SELECT seq FROM acceptable WHERE owner = %s")
        t.record(Node("first", "trip", None, (Read("allowed", "yes"),), ("hotel", "flight"), ("hotel", "flight")))
        t.attempt(1, "first")
        receipts: dict[str, str] = {}
        assert t.work() == Work(requests=tuple(sorted(book(receipts).waits)))
        assert eligible(t) == [("flight", "set"), ("hotel", "set")]
        assert not t.rows("SELECT result FROM workflow_outputs WHERE owner = %s")
        insert(db, "operations", [(t.owner, "hotel", 1, "applied")])
        receipts["hotel"] = "applied"
        insert(db, "receipts", [("hotel", "applied")])
        assert t.work() == Work(requests=tuple(book(receipts).waits))
        assert eligible(t) == [("flight", "set")]
        t.facts(allowed="no")
        assert t.work() == Work(("trip",))
        assert eligible(t) == []
        t.facts(allowed="yes")
        insert(db, "operations", [(t.owner, "flight", 1, "unknown")])
        assert eligible(t) == []
        assert t.work() == Work(requests=("flight",))
        receipts["flight"] = "refused"
        insert(db, "operations", [(t.owner, "flight", 2, "refused")])
        insert(db, "receipts", [("flight", "refused")])
        assert t.work() == Work(("trip",))
        t.set_inputs(receipts)
        t.record(
            Node(
                "caught",
                "trip",
                "unavailable",
                (Read("allowed", "yes"), Read("hotel", "applied"), Read("flight", "refused")),
                ("hotel", "flight"),
            )
        )
        t.attempt(2, "caught")
        publish(t)
        assert t.decision() == book(receipts)
        assert eligible(t) == []
        # A subsequent completed path sees the definitive refusal before declaring either resource.
        t.record(Node("release", "trip", "unavailable", (Read("flight", "refused"),)))
        t.attempt(3, "release")
        assert eligible(t) == []
        publish(t)
        assert eligible(t) == [("hotel", "clear")]
        insert(db, "operations", [(t.owner, "hotel", 2, "cleared")])
        assert eligible(t) == []
        # The provider resolves another operation after its declaration was dropped.
        insert(db, "operations", [(t.owner, "car", 1, "unknown")])
        assert eligible(t) == []
        insert(db, "operations", [(t.owner, "car", 2, "applied")])
        assert eligible(t) == [("car", "clear")]


def test_feedback(mz: str) -> None:
    with scratch(mz, "graph.sql", "ownership.sql") as db:
        insert(db, "dependencies", [("review", "invoices"), ("notify", "review")])
        assert db.execute("SELECT consumer FROM dependency_cycles").fetchall() == []
        insert(db, "dependencies", [("review", "notify")])
        assert set(db.execute("SELECT consumer FROM dependency_cycles")) == {("review",), ("notify",)}

        # A separate grant removes its own driver through the external system.
        t = Trace(db, "grant")
        t.record(Node("present", "grant", "yes", holds=("access",)), Node("gone", "absent", "departure"))
        insert(db, "departures", [("gone",)])
        held = False
        actions = []
        for seq in range(1, 5):
            insert(db, "membership", [(t.owner, seq, True, not held)])
            t.attempt(seq, "gone" if held else "present")
            publish(t)
            [(resource, action)] = eligible(t)
            actions.append(action)
            held = action == "set"
            insert(db, "operations", [(t.owner, resource, seq, "applied" if held else "cleared")])
        assert actions == ["set", "clear", "set", "clear"]
