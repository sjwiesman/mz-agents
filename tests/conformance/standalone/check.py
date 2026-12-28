"""Run a worker that knows only the protobuf messages against an installed runtime.

scripts/check_standalone.sh runs this where only the wheels of the contracts and the runtime are
installed. It is a script and not a pytest module, because the environment of the other tests has the
SDK. The version, the artifact and its ID are spelled out here instead of taken from the helpers of the
contracts package, so a change to the wire format has to change this file.
"""

import asyncio
import hashlib
import json
import os
import subprocess
import sys
from collections.abc import Generator
from contextlib import asynccontextmanager, contextmanager
from importlib.util import find_spec
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any, LiteralString
from uuid import uuid4

import psycopg
from psycopg import sql
from psycopg.conninfo import make_conninfo
from websockets.asyncio.client import ClientConnection, connect
from websockets.typing import Subprotocol

import mz_workflows_contracts
from mz_workflows_contracts import application_pb2 as app, rules_pb2 as rules, schema_pb2 as schema
from mz_workflows_contracts.protocol import packet_pb2 as packets, runtime_pb2 as pb

URL = os.environ.get("MZ_URL", "postgresql://materialize@localhost:16875/materialize")
RUNTIME = [sys.executable, "-I", "-m", "mz_workflows_runtime.cli"]
ABSENT = ["mz_workflows", "mz_workflows_host", "greenlet", "pydantic", "examples", "tests"]
CHECKOUT = Path(__file__).resolve().parents[3]
VERSION = 8

TEXT = schema.Type(text=schema.Text())
INTEGER = schema.Type(integer=schema.Integer())


def record(**fields: schema.Type) -> schema.Schema:
    columns = [schema.Field(name=name, type=fields[name]) for name in sorted(fields)]
    return schema.Schema(root=schema.Type(record=schema.Record(fields=columns)))


# Each order books a truck for its zone. The trucks have room for five boxes in total.
ARTIFACT = app.Application(
    version=1,
    build="conformance",
    views=[
        app.View(name="app.orders", key_column="id", row=record(boxes=INTEGER, zone=TEXT)),
        app.View(name="app.rates", key_column="zone", row=record(price=INTEGER)),
    ],
    functions=[
        app.Function(
            name="ship",
            workflow=app.Workflow(over="app.orders"),
            result=schema.Schema(root=TEXT),
            views=["app.rates"],
            commit=["book"],
        )
    ],
    actions=[
        app.Action(
            name="book",
            target=schema.Schema(root=TEXT),
            identity=schema.Identity(),
            provider=app.Provider(receipt=schema.Schema(root=TEXT), timeout_ms=5000, rules=app.RuleSettings()),
        )
    ],
    pools=[app.Pool(name="trucks", fixed=5)],
).SerializeToString(deterministic=True)
MANIFEST = hashlib.sha256(ARTIFACT).hexdigest()

OUTPUT = "SELECT row_key, value FROM mw.workflow_outputs ORDER BY row_key"
HISTORY = "SELECT owner, action, subkey, result, status FROM mw.operation_history"
POOLS = "SELECT pool, pool_key, pool_limit, used FROM mw.pool_balances"
WAITING = "SELECT row_key, action, reason, name, needs, available FROM mw.waiting_requests"
FAILURES = "SELECT row_key, kind, reason FROM mw.failures"


def check_environment():
    present = [name for name in ABSENT if find_spec(name)]
    assert not present, f"not isolated: {present}"
    installed = Path(mz_workflows_contracts.__path__[0]).resolve()
    assert not installed.is_relative_to(CHECKOUT / "packages"), "this checks installed wheels, not the checkout"


@contextmanager
def installation(artifact: Path) -> Generator[tuple[psycopg.Connection, str]]:
    """A scratch database where the CLI of the runtime has installed the artifact."""
    name = f"conformance_{uuid4().hex}"
    with psycopg.connect(URL, autocommit=True, connect_timeout=10) as admin:
        admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
        try:
            url = make_conninfo(URL, dbname=name)
            with psycopg.connect(url, autocommit=True) as db:
                db.execute("CREATE SCHEMA app")
                db.execute("CREATE TABLE app.orders (id text, boxes int, zone text)")
                db.execute("CREATE TABLE app.rates (zone text, price int)")
                db.execute("INSERT INTO app.orders VALUES ('A', 3, 'West')")
                db.execute("INSERT INTO app.rates VALUES ('West', 4), ('East', 8)")
                subprocess.run([*RUNTIME, "install", str(artifact), "--url", url], check=True, timeout=60)
                stored = db.execute("SELECT artifact, fingerprint FROM mw.deployment").fetchall()
                assert stored == [(ARTIFACT, MANIFEST)]
                yield db, url
        finally:
            admin.execute(sql.SQL("DROP DATABASE {} CASCADE").format(sql.Identifier(name)))


@asynccontextmanager
async def running(url: str):
    """The runtime in a process of its own. It gets a database URL and nothing about the application."""
    process = await asyncio.create_subprocess_exec(
        *RUNTIME, "run", "--port", "0", "--url", url, stdout=asyncio.subprocess.PIPE
    )
    try:
        assert process.stdout
        address = (await process.stdout.readline()).decode().strip()
        assert address.startswith("ws://"), "the runtime did not start"
        yield address, process
    finally:
        if process.returncode is None:
            process.terminate()
        await process.wait()


class Over(Exception):
    def __init__(self, end: packets.Ended):
        super().__init__(end.reason)
        self.cause, self.reason = end.cause, end.reason


class Worker:
    """The only worker of a process. Each message on the socket is a packet that names the worker, and the first
    one brings its hello. Its frames are short, so each is one piece and no limit is near."""

    def __init__(self, socket: ClientConnection):
        self.socket = socket
        self.greeted = False

    async def send(self, frame: bytes):
        kind: dict[str, Any] = {"data": packets.Data(piece=frame)} if self.greeted else {"open": frame}
        self.greeted = True
        await self.socket.send(packets.Packet(worker=1, **kind).SerializeToString())

    async def recv(self) -> bytes:
        while True:
            message = await self.socket.recv()
            assert isinstance(message, bytes)
            packet = packets.Packet.FromString(message)
            assert packet.worker == 1
            if packet.HasField("end"):
                raise Over(packet.end)
            if packet.HasField("data"):
                assert not packet.data.more
                return packet.data.piece


@asynccontextmanager
async def enter(address: str):
    async with connect(address, subprotocols=[Subprotocol("mz-workflows.process.1")]) as socket:
        yield Worker(socket)


async def receive(socket: Worker) -> pb.Frame:
    raw = await socket.recv()
    assert isinstance(raw, bytes)
    return pb.Frame.FromString(raw)


async def send(socket: Worker, pin: pb.Frame, **message: Any):
    """Every response echoes the ID and the assignment of its request."""
    await socket.send(pb.Frame(id=pin.id, assignment=pin.assignment, **message).SerializeToString())


async def evaluate(socket: Worker, pin: pb.Frame, fault: str):
    """Read the rate, book a truck under a rule and return the receipt with the price."""
    assert (pin.invoke.fn, pin.invoke.owner.partition(":")[0]) == ("ship", "ship")
    order = json.loads(pin.invoke.args)
    boxes, zone = order["boxes"], order["zone"]

    read = pb.Fact(fetch=pb.Fetch(fn="ship", source="app.rates", key=zone))
    await send(socket, pin, batch=pb.Batch(first=1, facts=[read]))
    rate = json.loads((await receive(socket)).values.payload)

    take = rules.Take(pool="trucks", key="all", units=rules.Amount(constant=boxes))
    declaration = pb.Declaration(
        action="book", kind="commit", payload=json.dumps(zone), rules=rules.Rules(rules=[rules.Rule(take=take)])
    )
    # The declaration is fact 2, and the wait names it by that number.
    wait = pb.Fact(fetch=pb.Fetch(fn="ship", effects=[2]))
    await send(socket, pin, batch=pb.Batch(first=2, facts=[pb.Fact(declare=declaration), wait]))
    [receipt] = (await receive(socket)).values.answers

    if receipt.HasField("result") or fault == "forged result":
        truck = json.loads(receipt.result or '"forged"')
        end = pb.End(result=json.dumps(f"{truck}/{boxes * rate['price']}"))
    else:
        end = pb.End(suspended=True)
    first = 5 if fault == "skipped fact" else 4
    await send(socket, pin, batch=pb.Batch(first=first, facts=[pb.Fact(end=end)]))
    await send(socket, pin, finish=pb.Finish(count=first))


async def serve(address: str, calls: list[tuple[str, ...]], fault: str = ""):
    """Answer the runtime until it closes the connection."""
    async with enter(address) as socket:
        await socket.send(pb.Frame(hello=pb.Hello(manifest=MANIFEST, version=VERSION)).SerializeToString())
        while True:
            pin = await receive(socket)
            match pin.WhichOneof("message"):
                case "invoke":
                    await evaluate(socket, pin, fault)
                case "act":
                    calls.append((pin.act.owner, pin.act.action, pin.act.key, pin.act.target))
                    await send(socket, pin, outcome=pb.Outcome(result=f'"truck-{len(calls)}"'))
                case other:
                    raise AssertionError(f"unexpected message: {other}")


async def expect(db: psycopg.Connection, query: LiteralString, expected: list[tuple]):
    rows = []
    for _ in range(400):
        rows = db.execute(query).fetchall()
        if rows == expected:
            return
        await asyncio.sleep(0.05)
    raise AssertionError((query, rows, expected))


async def rejects(address: str, hello: pb.Hello):
    async with enter(address) as socket:
        await socket.send(pb.Frame(hello=hello).SerializeToString())
        try:
            await socket.recv()
        except Over as end:
            assert end.cause == packets.Cause.CAUSE_REFUSED, end
        else:
            raise AssertionError("the runtime gave work to a worker it should reject")


async def check_outputs(artifact: Path):
    calls: list[tuple[str, ...]] = []
    with installation(artifact) as (db, url):
        async with asyncio.timeout(90), running(url) as (address, _):
            await rejects(address, pb.Hello(manifest="0" * 64, version=VERSION))
            await rejects(address, pb.Hello(manifest=MANIFEST, version=VERSION - 1))
            async with asyncio.TaskGroup() as group:
                worker = group.create_task(serve(address, calls))
                await expect(db, OUTPUT, [("A", "truck-1/12")])
                await expect(db, HISTORY, [("ship:A", "book", "West", '"truck-1"', "result")])
                await expect(db, POOLS, [("trucks", "all", 5, 3)])
                # Two boxes still fit, so the rule keeps this order from the provider.
                db.execute("INSERT INTO app.orders VALUES ('B', 3, 'East')")
                await expect(db, WAITING, [("B", "book", "balance", "trucks/all", 3, 2)])
                await expect(db, OUTPUT, [("A", "truck-1/12")])
                worker.cancel()
    assert calls == [("ship:A", "book", "West", '"West"')]


async def check_rejected(artifact: Path, fault: str, reason: str):
    """Bad evidence is never published. The runtime goes on, and an honest worker does the job."""
    calls: list[tuple[str, ...]] = []
    with installation(artifact) as (db, url):
        async with asyncio.timeout(90), running(url) as (address, _):
            if fault == "forged result":
                # Only the dataflow can tell. It lets workers try three times and then gives up on the row.
                async with asyncio.TaskGroup() as group:
                    worker = group.create_task(serve(address, calls, fault))
                    await expect(db, FAILURES, [("A", "lost", reason)])
                    worker.cancel()
                db.execute("INSERT INTO mw.retries SELECT workflow, row_key FROM mw.failures")
            else:
                try:
                    await serve(address, calls, fault)
                except Over as end:
                    assert (end.cause, end.reason) == (packets.Cause.CAUSE_FAILED, reason), end
            assert db.execute(OUTPUT).fetchall() == db.execute(HISTORY).fetchall() == calls == []
            async with asyncio.TaskGroup() as group:
                worker = group.create_task(serve(address, calls))
                await expect(db, OUTPUT, [("A", "truck-1/12")])
                await expect(db, FAILURES, [])
                worker.cancel()
    assert calls == [("ship:A", "book", "West", '"West"')]


def main():
    check_environment()
    with TemporaryDirectory() as directory:
        artifact = Path(directory) / "app.pb"
        artifact.write_bytes(ARTIFACT)
        asyncio.run(check_outputs(artifact))
        # The relay sees the gap. Only DDIR can tell that the receipt in the result is made up.
        asyncio.run(check_rejected(artifact, "skipped fact", "invalid fact sequence"))
        asyncio.run(check_rejected(artifact, "forged result", "the reply contradicts itself"))
    print("standalone conformance: ok")


if __name__ == "__main__":
    main()
