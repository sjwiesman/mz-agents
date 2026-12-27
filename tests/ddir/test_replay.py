"""The journal of a session decides everything that the engine does."""

import asyncio
import os
import stat
import subprocess
import sys

import pytest
from psycopg.conninfo import make_conninfo
from pydantic import BaseModel

from mz_workflows import App, Ctx
from mz_workflows.sdk.worker import serve
from mz_workflows_runtime.bridge import Cut
from mz_workflows_runtime.codec import Items, Update
from mz_workflows_runtime.deployment import install
from mz_workflows_runtime.engine import Engine
from mz_workflows_runtime.journal import (
    Boot,
    Connected,
    Disconnected,
    Expired,
    Fenced,
    Idle,
    Received,
    decode,
    encode,
    read,
    writer,
)
from mz_workflows_runtime.listener import Drain, SessionError, claim, listen
from mz_workflows_runtime.replay import Fingerprint
from tests.reference.db import scratch


class Load(BaseModel):
    id: str
    zone: str
    pallets: int


def test_entries_survive_the_file(tmp_path):
    entries = [
        Boot("4f1c", b"\x00\xff", 2, 30.0),
        Cut(100, [("rows", Update(("a", "k"), ("é", (1, -2), ()), -1, 7)), ("constants", Update("", 1))]),
        Connected(1),
        Received(1, b"\x08\x01"),
        Fenced(3, 140),
        Expired(1, 100),
        Idle(4),
        Disconnected(1),
    ]
    assert [decode(encode(entry)) for entry in entries] == entries
    path = tmp_path / "log"
    record = writer(path, 1 << 20)
    for entry in entries:
        record(entry)
    assert stat.S_IMODE(path.stat().st_mode) == 0o600
    with path.open("a") as file:
        file.write('["Cut",1')
    assert list(read(path)) == entries
    with pytest.raises(FileExistsError):
        writer(path, 1 << 20)
    # A full journal keeps a prefix, which still replays.
    short = writer(tmp_path / "short", len(encode(entries[0])) + 1)
    for entry in entries:
        short(entry)
    assert list(read(tmp_path / "short")) == entries[:1]
    # JSON cannot tell a list from a tuple, and DDIR can.
    with pytest.raises(ValueError, match="list"):
        encode(Cut(1, [("rows", Update("k", Items((1, 2))))]))


def loads() -> App:
    """Holds against a shared pool, and permanent calls."""
    app = App("loads")
    source = app.view("app.loads", "id", Load)
    docks = app.pool("docks", limit=6)

    @app.action(key="id", rules=lambda load: [docks.take("all", load.pallets)])
    async def hold(load: Load) -> str:
        return load.zone

    @hold.undo
    async def release(receipt: str) -> None:
        pass

    @app.action(key="self")
    async def notify(zone: str) -> str:
        return "told " + zone

    @app.workflow(over=source, maintain=[hold], commit=[notify])
    async def plan(ctx: Ctx, load: Load) -> str:
        zone = await ctx.maintain(hold, load)
        return await ctx.commit(notify, zone)

    return app


def test_replay_repeats_a_live_session(mz, tmp_path, monkeypatch):
    path = tmp_path / "log"
    live = Fingerprint()
    start = Engine.__init__

    def watched(self, db, deployed, session, workers, timeout, emit):
        async def seen(effect):
            live.see(effect)
            await emit(effect)

        start(self, db, deployed, session, workers, timeout, seen)

    monkeypatch.setattr(Engine, "__init__", watched)

    async def run():
        app = loads()
        with scratch(mz) as db:
            db.execute("CREATE SCHEMA app")
            db.execute("CREATE TABLE app.loads(id text,zone text,pallets int)")
            db.execute("INSERT INTO app.loads SELECT i::text,'west',1 + i % 3 FROM generate_series(1,8) i")
            install(db, app.build_artifact())
            drain = Drain()
            url = make_conninfo(mz, dbname=db.info.dbname)
            async with asyncio.timeout(60), listen(url, workers=3, drain=drain, journal=path) as address:
                workers = [asyncio.create_task(serve(app, address)) for _ in range(3)]
                await drain.wait()
                db.execute("DELETE FROM app.loads WHERE id IN ('1','2','3')")
                await drain.wait()
                db.execute("UPDATE app.loads SET zone='east'")
                await drain.wait()
                for worker in workers:
                    worker.cancel()
                await asyncio.gather(*workers, return_exceptions=True)

    asyncio.run(run())
    assert live.effects > 50
    replays = [
        subprocess.run(
            [sys.executable, "-m", "mz_workflows_runtime.cli", "replay", str(path), "--dataflow-workers", str(threads)],
            env={**os.environ, "PYTHONHASHSEED": str(threads)},
            capture_output=True,
            text=True,
            check=True,
        )
        for threads in (1, 2, 4)
    ]
    assert [r.stderr.splitlines()[-1] for r in replays] == [str(live)] * 3
    assert len({r.stdout for r in replays}) == 1


def test_only_one_session_can_claim_a_database(mz):
    async def run():
        app = loads()
        with scratch(mz) as db:
            db.execute("CREATE SCHEMA app")
            db.execute("CREATE TABLE app.loads(id text,zone text,pallets int)")
            install(db, app.build_artifact())
            url = make_conninfo(mz, dbname=db.info.dbname)
            # A session without a worker has done nothing, so another may follow it.
            for _ in range(2):
                async with listen(url):
                    pass
            await claim(url, "first", [])
            with pytest.raises(SessionError):
                await claim(url, "second", [])
            with pytest.raises(SessionError):
                async with listen(url):
                    pass
            async with listen(url, allow_repeats=True):
                pass
            await claim(url, "third", ["first", "second"])

    asyncio.run(run())
