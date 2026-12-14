"""Concurrent application writers use the same indexed append statement."""

from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

import psycopg
import pytest

from mz_workflows.runtime import journal
from tests.reference.db import scratch


def test_atomic_positions(mz):
    with scratch(mz) as db:
        journal.install(db)
        start = Barrier(8, timeout=20)

        def compete(i):
            request = "retry" if i < 4 else str(i)
            with psycopg.connect(mz, dbname=db.info.dbname, autocommit=True) as conn:
                start.wait()
                return journal.append(conn, "room", request, "team-" + request)

        with ThreadPoolExecutor(max_workers=8) as threads:
            positions = list(threads.map(compete, range(8)))
        assert len(set(positions[:4])) == 1
        assert sorted(positions[3:]) == [1, 2, 3, 4, 5]
        assert journal.append(db, "room", "retry", "team-retry") == positions[0]
        with pytest.raises(ValueError, match="different"):
            journal.append(db, "room", "retry", "other")
        assert journal.claim(db, "stage", "x", "blue")
        assert not journal.claim(db, "stage", "y", "red")
        assert journal.claim(db, "stage", "x", "blue")
        with db.transaction(), pytest.raises(ValueError, match="autocommit"):
            journal.append(db, "other", "1", "test")
        plan = db.execute("EXPLAIN PLAN FOR " + journal.SELECT_NEXT, {"stream": "room", "request": "0", "body": "v"})
        [(text,)] = plan.fetchall()
        for name in ("journal_head_idx", "journal_request_idx"):
            assert name + " (lookup)" in text, text
