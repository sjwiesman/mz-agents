"""Drive the real wire one indexed decision at a time to expose admission races."""

import asyncio
from contextlib import asynccontextmanager

import pytest
from psycopg.conninfo import make_conninfo
from pydantic import BaseModel
from websockets.asyncio.server import ServerConnection, serve

from examples.workflows.invoices.demo import demonstrate
from mz_workflows import App, Ctx, EffectFailed, Operation
from mz_workflows.protocol import runtime_pb2 as pb
from mz_workflows.protocol.session import ProtocolError, decode
from mz_workflows.runtime import engine
from mz_workflows.runtime.install import install
from mz_workflows.sdk import worker
from tests.reference.db import scratch


def test_demo(mz):
    with scratch(mz) as db:
        asyncio.run(demonstrate(make_conninfo(mz, dbname=db.info.dbname)))


class Row(BaseModel):
    mode: str


def application(sent, calls):
    app = App("effects")
    driver = app.view("app.driver", "id", Row, readiness="app.coverage")

    @app.action("maintain", key=lambda value: value.split("/")[0])
    async def hold(op: Operation[str, str]) -> str:
        sent.append(op)
        if op.target and op.target.endswith("/lost"):
            raise TimeoutError
        if op.target == "a/refuse":
            raise EffectFailed("declined")
        return op.id

    @app.action("commit", key=lambda value: value.split("/")[0])
    async def send(op: Operation[str, str | None]) -> str | None:
        sent.append(op)
        if op.key == "lost":
            raise TimeoutError
        return None

    @app.workflow(over=driver, actions=[hold, send])
    async def decide(ctx: Ctx, row: Row) -> str:
        calls.append(row.mode)
        if row.mode == "all":
            ctx.commit(send, "unrelated")
            a = ctx.maintain(hold, "a/lost")
            b = ctx.commit(send, "lost")
            try:
                first, second, again = await ctx.all(a, b, a)
            except EffectFailed as e:
                return str(e)
            assert first == again and second is None
            assert await a == first
            assert await ctx.all() == ()
            assert await ctx.commit(send, "next/" + first) is None
            return first
        if row.mode == "fail":
            await ctx.maintain(hold, "b")
            raise RuntimeError("failed replacement")
        if row.mode.startswith("send"):
            ctx.commit(send, row.mode)
        elif row.mode != "empty":
            try:
                return await ctx.maintain(hold, row.mode)
            except EffectFailed as e:
                return str(e)
        return row.mode

    return app


@asynccontextmanager
async def connection(app, *, batch_size=128):
    ready = asyncio.Future[ServerConnection]()

    async def accept(socket):
        hello = decode(await socket.recv(), "hello")
        assert hello.hello.manifest == app.manifest
        ready.set_result(socket)
        await socket.wait_closed()

    async with serve(accept, "127.0.0.1", 0, max_size=8 << 20) as server:
        task = asyncio.create_task(
            worker.serve(app, f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}/connect", batch_size=batch_size)
        )
        try:
            yield await asyncio.wait_for(ready, 5)
        finally:
            server.close()
            await task


@asynccontextmanager
async def harness(mz):
    sent, calls = [], []
    app = application(sent, calls)
    with scratch(mz) as db:
        db.execute("CREATE SCHEMA app")
        db.execute("CREATE TABLE app.events (id text, rev int, mode text)")
        db.execute("""CREATE VIEW app.driver AS SELECT id,mode FROM (
            SELECT *,max(rev) OVER (PARTITION BY id) AS newest FROM app.events
        ) versions WHERE rev=newest AND mode IS NOT NULL""")
        db.execute("CREATE TABLE app.flags (rev int,ready bool)")
        db.execute("CREATE VIEW app.coverage AS SELECT ready FROM app.flags ORDER BY rev DESC LIMIT 1")
        db.execute("INSERT INTO app.flags VALUES (1,true)")
        install(db, app)
        url = make_conninfo(mz, dbname=db.info.dbname)
        async with await engine.connect(url) as writer, connection(app) as socket:

            async def tick():
                return await engine.step(writer, socket, app, "decide:i")

            async def drain():
                for _ in range(16):
                    if not await tick():
                        return
                raise AssertionError("work did not converge")

            async def resolve(op, answer):
                await engine.resolve(writer, app, op.id, answer, evidence="provider audit 42")

            def event(rev, mode):
                db.execute("INSERT INTO app.events VALUES ('i',%s,%s)", (rev, mode))

            def rows(query):
                return db.execute(query).fetchall()

            yield event, tick, drain, resolve, rows, sent, calls


def test_gates_and_lifetime(mz):
    async def run():
        async with harness(mz) as (event, tick, drain, _resolve, rows, sent, _calls):
            event(1, "send/one")
            assert await tick() and await tick()
            assert rows("SELECT target FROM eligible") == [('"send/one"',)]
            event(2, "a")
            assert not rows("SELECT * FROM eligible")
            await drain()
            assert [o.target for o in sent] == ["a"]
            first_hold = sent[-1].id
            event(3, "empty")
            assert await tick() and await tick()
            assert rows("SELECT target FROM eligible") == [(None,)]
            event(4, "a")
            assert not rows("SELECT * FROM eligible")
            await drain()
            assert len(sent) == 1
            event(5, "a/refuse")
            await drain()
            assert rows("SELECT value FROM workflow_outputs") == [("declined",)]
            assert sent[-1].previous == "a" and sent[-1].receipt == first_hold
            event(6, "a")
            await drain()
            assert rows("SELECT value FROM workflow_outputs") == [(first_hold,)]
            event(7, "a/new")
            await drain()
            assert sent[-1].previous == "a" and sent[-1].target == "a/new"
            event(8, "fail")
            with pytest.raises(ProtocolError, match="RuntimeError"):
                await drain()
            assert [o.target for o in sent] == ["a", "a/refuse", "a/new", "b"]
            assert not rows("SELECT * FROM eligible")
            event(9, "empty")
            event(9, "empty")
            await drain()
            rows("INSERT INTO app.flags VALUES (2,false) RETURNING rev")
            event(10, None)
            await drain()
            assert len(sent) == 4
            rows("INSERT INTO app.flags VALUES (3,true) RETURNING rev")
            await drain()
            assert sorted(o.key for o in sent if o.target is None) == ["a", "b"]
            event(11, "a")
            await drain()
            assert rows("SELECT value FROM workflow_outputs") == [(sent[-1].id,)]
            assert sent[-1].id != first_hold
            assert len({o.id for o in sent}) == len(sent)
            event(12, "send/one")
            await drain()
            event(13, "send/two")
            await drain()
            assert rows("SELECT target,admitted FROM conflicts") == [('"send/two"', '"send/one"')]
            assert [o.target for o in sent if o.key == "send"] == ["send/one"]

    asyncio.run(run())


def test_all_and_partial_success(mz):
    async def run():
        async with harness(mz) as (event, tick, drain, resolve, rows, sent, calls):
            event(1, "all")
            await drain()
            assert sorted(o.key for o in sent) == ["a", "lost"]
            by_key = {op.key: op for op in sent}
            await resolve(by_key["lost"], pb.Outcome(result="null"))
            assert not await tick()
            assert calls == ["all"]
            assert rows("SELECT subkey FROM pending JOIN latest USING(eid)") == [("a",)]
            await resolve(by_key["a"], pb.Outcome(result='"voucher"'))
            with pytest.raises(ValueError, match="not unresolved"):
                await resolve(by_key["a"], pb.Outcome(result='"voucher"'))
            assert await tick()
            assert rows("SELECT target FROM eligible") == [('"next/voucher"',)]
            await drain()
            assert [o.target for o in sent[2:]] == ["next/voucher", "unrelated"]
            assert rows("SELECT value FROM workflow_outputs") == [("voucher",)]
            event(2, "empty")
            await drain()
            assert sent[-1].target is None and sent[-1].receipt == "voucher"

    asyncio.run(run())


def test_stale_wait_and_late_confirmation(mz):
    async def run():
        async with harness(mz) as (event, tick, drain, resolve, rows, sent, calls):
            event(1, "all")
            assert await tick() and await tick()
            assert len(sent) == 1
            event(2, "empty")
            assert not rows("SELECT * FROM await_demand")
            await drain()
            assert len(sent) == 1
            event(3, "b/lost")
            await drain()
            assert len(sent) == 2
            event(4, None)
            await drain()
            await resolve(sent[1], pb.Outcome(result='"late"'))
            await drain()
            assert sent[-1].target is None and sent[-1].receipt == "late"
            assert not rows("SELECT * FROM workflow_outputs")
            assert calls.count("all") == 1

    asyncio.run(run())


def test_refusal_waits_for_sibling(mz):
    async def run():
        async with harness(mz) as (event, tick, drain, resolve, rows, sent, calls):
            event(1, "all")
            await drain()
            by_key = {op.key: op for op in sent}
            await resolve(by_key["lost"], pb.Outcome(refusal="second"))
            assert not await tick()
            await resolve(by_key["a"], pb.Outcome(refusal="first"))
            await drain()
            assert rows("SELECT value FROM workflow_outputs") == [("first",)]
            assert calls == ["all", "all"]
            assert len(sent) == 3 and sent[-1].target == "unrelated"

    asyncio.run(run())


def test_lost_acknowledgments(mz, monkeypatch):
    async def run():
        async with harness(mz) as (event, _tick, drain, _resolve, rows, sent, _calls):
            original = engine.insert
            revision = 0
            for boundary in ("attempts", "acceptances", "operations", "outcomes"):
                for after in (False, True):
                    revision += 1
                    key = f"send{revision}"
                    event(revision, key)

                    async def interrupted(db, table, batch, boundary=boundary, after=after):
                        if table == boundary and not after:
                            raise ConnectionError
                        await original(db, table, batch)
                        if table == boundary:
                            raise ConnectionError

                    with monkeypatch.context() as patch:
                        patch.setattr(engine, "insert", interrupted)
                        with pytest.raises(ConnectionError):
                            await drain()

                    # Lost admission acknowledgment prevents even the first send.
                    # Lost receipt acknowledgment must never cause a second send.
                    await drain()
                    actual = [op.id for op in sent if op.key == key]
                    history = rows("SELECT subkey,operation,evidence FROM operation_history")
                    [(operation, evidence)] = [(op, ev) for k, op, ev in history if k == key]
                    assert actual == ([] if boundary == "operations" and after else [operation])
                    parked = (boundary == "operations" and after) or (boundary == "outcomes" and not after)
                    assert (evidence is None) == parked

    asyncio.run(run())


def test_interrupted_publication_and_wire(mz, monkeypatch):
    async def run():
        async with harness(mz) as (event, tick, drain, _resolve, rows, sent, calls):
            append = engine.append
            send = ServerConnection.send
            receive = ServerConnection.recv

            async def lose_proposal(*args):
                await append(*args)
                raise ConnectionError

            async def lose_request(socket, message, *args, **kwargs):
                if pb.Frame.FromString(message).HasField("act"):
                    raise ConnectionError
                await send(socket, message, *args, **kwargs)

            async def lose_reply(socket, *args, **kwargs):
                message = await receive(socket, *args, **kwargs)
                if isinstance(message, bytes) and pb.Frame.FromString(message).HasField("outcome"):
                    raise ConnectionError
                return message

            event(1, "send1")
            with monkeypatch.context() as patch:
                patch.setattr(engine, "append", lose_proposal)
                with pytest.raises(ConnectionError):
                    await tick()
            assert rows("SELECT action FROM work") == [("publish",)]
            with monkeypatch.context() as patch:
                patch.setattr(ServerConnection, "send", lose_request)
                with pytest.raises(ConnectionError):
                    await drain()
            assert calls == ["send1"] and sent == []
            event(2, "send2")
            with monkeypatch.context() as patch:
                patch.setattr(ServerConnection, "recv", lose_reply)
                with pytest.raises(ConnectionError):
                    await drain()
            assert not await tick()
            assert len(sent) == 1 and sent[0].target == "send2"
            assert rows("SELECT subkey FROM unresolved ORDER BY subkey") == [("send1",), ("send2",)]

    asyncio.run(run())
