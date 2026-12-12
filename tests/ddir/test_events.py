"""Events on the ddir engine: the store, its only writer, publishes an event as it records it. An event ID is
published once, an event ID sent with another stream or payload is refused, and both hold after a restart from
the write-ahead log."""

from __future__ import annotations

import asyncio
from pathlib import Path

import pytest

from mz_workflows.ddir.server import DdirServer, server_binary
from mz_workflows.ddir.store import Store, Wal
from mz_workflows.runtime.events import EventConflict
from tests.ddir.test_gate import started

pytestmark = pytest.mark.skipif(server_binary() is None, reason="set $MZ_WORKFLOWS_DDIR_SERVER")

STREAM = ("w", "c1", "msg")


def test_an_event_id_is_published_once_and_a_conflict_refused_across_a_restart(tmp_path: Path) -> None:
    async def main() -> None:
        wal_path = tmp_path / "wal"
        server = DdirServer()
        engine = await started(server)
        store = Store(engine)
        store.wal = Wal(wal_path)
        engine.before_send = store.wal.commit
        try:
            await engine.write(store.record_event(*STREAM, {"n": 1}, "a"))
            assert store.record_event(*STREAM, {"n": 1}, "a") == []  # A retry of one send.
            await engine.write(store.record_event(*STREAM, {"n": 1}, "b"))  # The same payload, sent again.
            with pytest.raises(EventConflict):
                store.record_event(*STREAM, {"n": 2}, "a")
            with pytest.raises(EventConflict):
                store.record_event("w", "c2", "msg", {"n": 1}, "a")
            with pytest.raises(EventConflict):
                store.record_event(*STREAM, {"n": True}, "a")  # As JSON, true is not 1.
            assert [p for p, _ in store.events[STREAM]] == [{"n": 1}, {"n": 1}]
            store.wal.close()
        finally:
            await engine.close()
            server.stop()

        server = DdirServer()
        engine = await started(server)
        try:
            restored = Store(engine)
            await engine.write(restored.replay(Wal(wal_path).read()))
            assert [p for p, _ in restored.events[STREAM]] == [{"n": 1}, {"n": 1}]
            assert restored.record_event(*STREAM, {"n": 1}, "b") == []
            with pytest.raises(EventConflict):
                restored.record_event(*STREAM, {"n": 3}, "b")
        finally:
            await engine.close()
            server.stop()

    asyncio.run(main())
