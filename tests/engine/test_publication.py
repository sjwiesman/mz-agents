"""Publishing events: the runtime gives each event sent the next ordinal of its stream, once, and a published
position never changes."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Callable
from typing import Any

import pytest

from mz_workflows.runtime.db import Database, Pool
from mz_workflows.runtime.events import BATCH, Publisher, Submission, merge_producers
from tests.engine.harness import Engine

WF = "price_check"


def submit(
    e: Engine,
    case: str,
    event_id: str,
    payload: Any,
    *,
    producer: str = "p",
    seq: int = 0,
    at: int | None = None,
    name: str = "msg",
) -> None:
    """Inserts an inbox row as a client's send does, stamped `at` (logical ms) or now."""
    stamp = "now()" if at is None else f"{int(at)}::mz_timestamp"
    e.execute(
        "INSERT INTO event_inbox (workflow, case_id, name, event_id, payload, producer, producer_seq, at) "
        f"VALUES (%s, %s, %s, %s, %s::jsonb, %s, %s, {stamp})",
        [WF, case, name, event_id, json.dumps(payload), producer, seq],
    )


def publish(e: Engine, case: str) -> None:
    async def run() -> None:
        pool = Pool(Database(e.url, e.schema), size=1)
        try:
            await Publisher(pool).handle_case((WF, case))
        finally:
            await pool.close()

    asyncio.run(run())


def positions(e: Engine, case: str, name: str = "msg") -> list[tuple[int, str, Any]]:
    rows = e.query(
        "SELECT ordinal, event_id, payload::text FROM event_positions "
        "WHERE workflow = %s AND case_id = %s AND name = %s ORDER BY ordinal",
        [WF, case, name],
    )
    return [(int(o), i, json.loads(p)) for o, i, p in rows]


def head(e: Engine, case: str, name: str = "msg") -> tuple[int, int] | None:
    rows = e.query(
        "SELECT count, first_since::text FROM stream_heads WHERE workflow = %s AND case_id = %s AND name = %s",
        [WF, case, name],
    )
    return None if not rows else (int(rows[0][0]), int(rows[0][1]))


def sub(event_id: str, producer: str, seq: int, at: int) -> Submission:
    return Submission("msg", event_id, "null", producer, seq, at)


def test_each_producer_keeps_its_order_and_producers_merge_by_time() -> None:
    # p sent a then b, stamped out of order; q's c was stamped between them.
    order = merge_producers([sub("b", "p", 2, 1), sub("a", "p", 1, 5), sub("c", "q", 1, 3), sub("d", "q", 2, 3)])
    assert [s.event_id for s in order] == ["c", "d", "a", "b"]
    # Equal times fall back to producer, then sequence, then event ID.
    order = merge_producers([sub("y", "q", 1, 7), sub("x", "p", 1, 7)])
    assert [s.event_id for s in order] == ["x", "y"]


def test_a_late_event_goes_after_every_published_one(engine: Engine, ns: str) -> None:
    case = f"{ns}-late"
    submit(engine, case, f"{ns}-a", "a", producer="p", seq=1)
    submit(engine, case, f"{ns}-b", "b", producer="q", seq=1)  # Two producers, possibly at one time.
    publish(engine, case)
    first = positions(engine, case)
    assert sorted(p for _, _, p in first) == ["a", "b"] and [o for o, _, _ in first] == [0, 1]
    since = head(engine, case)
    assert since is not None and since[0] == 2

    # Stamped before everything published, yet published after it.
    submit(engine, case, f"{ns}-c", "c", producer="r", seq=1, at=1)
    publish(engine, case)
    assert positions(engine, case) == [*first, (2, f"{ns}-c", "c")]
    assert head(engine, case) == (3, since[1])  # The first event's submission time stays the stream's.


def test_a_repeated_send_is_published_once_and_equal_payloads_twice(engine: Engine, ns: str) -> None:
    case = f"{ns}-dup"
    submit(engine, case, f"{ns}-a", {"n": 1}, seq=1)
    submit(engine, case, f"{ns}-a", {"n": 1}, seq=1)  # A retry of one send.
    submit(engine, case, f"{ns}-b", {"n": 1}, seq=2)  # The same payload, sent again on purpose.
    publish(engine, case)
    publish(engine, case)  # A second run, as after a lost acknowledgement, publishes nothing more.
    assert positions(engine, case) == [(0, f"{ns}-a", {"n": 1}), (1, f"{ns}-b", {"n": 1})]

    submit(engine, case, f"{ns}-a", {"n": 1}, seq=1)  # A retry after publication.
    publish(engine, case)
    assert len(positions(engine, case)) == 2


def test_an_event_id_sent_with_two_payloads_quarantines_its_stream(engine: Engine, ns: str) -> None:
    case = f"{ns}-conflict"
    submit(engine, case, f"{ns}-a", 1, seq=1)
    publish(engine, case)
    submit(engine, case, f"{ns}-a", 2, seq=2)  # The same ID, another payload.
    submit(engine, case, f"{ns}-b", 3, seq=3)
    submit(engine, case, f"{ns}-c", 4, seq=1, name="other")
    publish(engine, case)
    assert positions(engine, case) == [(0, f"{ns}-a", 1)]  # Published stays; nothing more of it is.
    assert engine.query("SELECT event_id FROM event_conflicts WHERE event_id = %s", [f"{ns}-a"]) == [(f"{ns}-a",)]
    assert positions(engine, case, "other") == [(0, f"{ns}-c", 4)]  # Another stream goes on.


def test_a_backlog_is_published_in_batches_without_gaps(engine: Engine, ns: str) -> None:
    case = f"{ns}-many"
    n = BATCH + 10
    values = ", ".join(f"('{WF}', '{case}', 'msg', '{ns}-{i:04d}', '{i}'::jsonb, 'p', {i}, now())" for i in range(n))
    engine.execute(
        "INSERT INTO event_inbox (workflow, case_id, name, event_id, payload, producer, producer_seq, at) "
        f"VALUES {values}"
    )
    submit(engine, case, f"{ns}-x", "x", producer="p", seq=0, name="other")
    publish(engine, case)
    assert positions(engine, case) == [(i, f"{ns}-{i:04d}", i) for i in range(n)]
    assert positions(engine, case, "other") == [(0, f"{ns}-x", "x")]
    assert engine.query("SELECT count(*) FROM unpublished_events WHERE case_id = %s", [case]) == [(0,)]


def _between_read_and_insert(monkeypatch: pytest.MonkeyPatch, write: Callable[[], None]) -> None:
    """Runs `write` after the publisher has read what to publish and before it inserts, as a write still in
    flight from an earlier handler, or a send, lands."""
    from mz_workflows.runtime import events

    real = events.logical_now
    done: list[bool] = []

    async def late(conn: Any) -> int:
        if not done:
            done.append(True)
            write()
        return await real(conn)

    monkeypatch.setattr(events, "logical_now", late)


def test_an_insert_that_lands_meanwhile_is_not_published_again(
    engine: Engine, ns: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    case = f"{ns}-flight"
    submit(engine, case, f"{ns}-a", "a", seq=1)

    def landed() -> None:  # The insert of a handler whose connection dropped commits now.
        engine.execute(
            "INSERT INTO event_positions (workflow, case_id, name, ordinal, event_id, payload, submitted, at) "
            "SELECT workflow, case_id, name, 0, event_id, payload, at, now() FROM event_inbox WHERE event_id = %s",
            [f"{ns}-a"],
        )

    _between_read_and_insert(monkeypatch, landed)
    publish(engine, case)
    assert positions(engine, case) == [(0, f"{ns}-a", "a")]


def test_a_conflict_sent_meanwhile_stops_the_batch(engine: Engine, ns: str, monkeypatch: pytest.MonkeyPatch) -> None:
    case = f"{ns}-meanwhile"
    submit(engine, case, f"{ns}-a", "a", seq=1)
    _between_read_and_insert(monkeypatch, lambda: submit(engine, case, f"{ns}-a", "other", seq=2))
    publish(engine, case)
    assert positions(engine, case) == []
