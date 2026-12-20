"""Offline replay plus the two standalone DDIR programs. No API key or Materialize required."""

import asyncio
import json
from copy import deepcopy
from typing import get_args

import pytest
from pydantic import ValidationError

from . import compare, desk, inbox, mandates, review, timing
from .judgments import Result
from .model import HERE, Tape


def test_coverage():
    tape = Tape()
    report = asyncio.run(compare.compare(tape))
    assert set(tape.entries) == {key for _, key in tape.calls}
    assert {name: (r["correct"], r["queries"], r["distinct"]) for name, r in report.items()} == {
        "direct": (13, 16, 16),
        "investigator": (4, 16, 4),
        "constrained": (8, 32, 16),
        "fanout": (12, 32, 23),
        "short_circuit": (12, 29, 23),
        "second_pass": (14, 23, 23),
    }
    assert report["investigator"]["invalid_paths"] == 16
    assert report["constrained"]["evidence_items"] == 16
    assert not any(r["false_ready"] for r in report.values())


def test_replay_fails_closed(tmp_path):
    file = tmp_path / "empty.json"
    file.write_text("{}")
    tape = Tape(path=file)
    with pytest.raises(ValueError, match="No recorded answer"):
        asyncio.run(tape("never", "missing", [], Result))
    key = tape.calls[0][1]
    file.write_text(json.dumps({key: {"answer": {"decision": "send"}}}))
    with pytest.raises(ValidationError):
        asyncio.run(Tape(path=file)("never", "missing", [], Result))


def test_superseded_intent():
    tape = Tape(path=HERE / "inbox.json")
    labels = asyncio.run(inbox.classify(tape))
    assert inbox.score(labels)["correct"] == 20
    assert inbox.score([inbox.keywords(m) for m, _ in inbox.MESSAGES])["correct"] == 14
    assert inbox.races(labels, False) == dict(stale_proposals=24, wrong_final=12, missed_replacements=6)
    assert not any(inbox.races(labels, True).values())


def test_receipts_and_human_work():
    tape = Tape(path=HERE / "actions.json")
    baseline = asyncio.run(desk.run(None))
    direct = asyncio.run(desk.run(tape))
    delegating = asyncio.run(desk.run(tape, delegate=True))
    assert all(d.clean for d in baseline)
    assert sum(d.passed for d in direct) == 3
    assert sum(d.passed and d.exercised for d in direct) == 1
    assert all(d.passed and d.exercised for d in delegating)
    assert sum(d.clean for d in delegating) == 2
    assert sum(d.duplicate_reviews for d in delegating) == 7
    reuse = asyncio.run(desk.run(tape, delegate=True, reuse=True))
    assert [d.history for d in reuse] == [d.history for d in delegating]
    assert sum(d.clean for d in reuse) == 7
    assert sum(d.review_requests for d in reuse) == sum(d.review_requests for d in baseline)
    assert set(tape.entries) == {key for _, key in tape.calls}


def test_arbitrary_commands():
    # Explore the simulator's finite states independent of model quality. Equivalent
    # states share future transitions, including after price changes and lost replies.
    for episode in desk.EPISODES:
        queue = [desk.Desk(episode)]
        seen = set()
        while queue:
            before = queue.pop()
            key = (
                tuple(before.attempted),
                before.held,
                before.price,
                before.permission,
                before.approved,
                before.uncertain,
                tuple(before.booked),
                before.changed,
            )
            if key in seen:
                continue
            seen.add(key)
            for action in get_args(desk.Action.__value__):
                after = deepcopy(before)
                after.apply(action)
                assert len(after.booked) <= 1
                assert len(after.attempted) == len(set(after.attempted)) <= 2
                if before.held and after.held:
                    assert before.held == after.held
                if before.uncertain and action != "lookup":
                    assert after.uncertain and not after.finished
                if before.booked:
                    assert after.booked == before.booked
                if after.booked and not before.booked:
                    assert action == "book" and before.permission and before.held
                    assert before.approved == (before.held, before.price) == after.booked[0]
                    assert episode.event not in ("revoke", "deny")
                    assert episode.event != "reprice" or after.changed
                    assert before.receipt().a.gold == before.receipt().b.gold == "ready"
                if not after.finished:
                    queue.append(after)
                else:
                    assert not after.held and not after.uncertain


def test_standing_mandate():
    assert mandates.admit(mandates.order(3), mandates.order(2)) is None
    assert mandates.admit(mandates.order(0), mandates.order(0)) is None
    accepted, history, withdrawn = asyncio.run(mandates.run(Tape(path=HERE / "orders.json")))
    assert accepted == [1, 2, 3, 4]
    assert withdrawn == {1: (7, 4, 800, 4), 3: (7, 1, 800, 4)}
    assert history == [{}, {}, {}, withdrawn, withdrawn]


def test_heartbeat_baselines():
    for lag in (0, 2, 5):
        for period in (1, 5, None):
            row = timing.simulate(period, lag)
            assert row["missed"] + row["stale"] + row["captured"] == 100
    assert timing.simulate(5, 2)["captured"] == 60
    assert timing.simulate(None, 2)["captured"] == 80
    assert asyncio.run(timing.standing()) == 100


def test_live_review():
    assert asyncio.run(review.probe()) == [
        (1, (8, 3, 1), None),
        (2, (9, 3, 2), None),
        (3, None, None),
        (4, (9, 3, 4), None),
        (5, (9, 3, 4), None),
        (6, None, (9, 3, 4, 6)),
        (7, None, (9, 3, 4, 6)),
    ]
