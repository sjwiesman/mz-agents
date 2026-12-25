"""Drive any runtime as a worker that knows only the protobuf messages, and inspect its SQL views.

Nothing here starts a process, reads a log or imports a runtime. Whoever runs the scenarios supplies a
Runtime, and check.py has one for a command line. A scenario creates a scratch database with the views of
the application, and the runtime installs the schema mw there and serves an endpoint. The version, the
artifacts and their IDs are spelled out here instead of taken from the helpers of the contracts package,
so a change to the wire format has to change this file.

    scenario   artifact   what it shows
    outputs    SHIPPING   handshake mismatches, a result, its receipt, a balance and a request that waits
    rejected   SHIPPING   bad evidence closes the connection before a publication or a provider call
    evidence   EVIDENCE   values that are easy to confuse stay distinct on the wire and in SQL
"""

import asyncio
import hashlib
import json
import os
from collections import defaultdict
from collections.abc import Generator
from contextlib import AbstractAsyncContextManager, contextmanager
from dataclasses import dataclass, field
from typing import Any, LiteralString, Protocol
from uuid import uuid4

import psycopg
from psycopg import sql
from psycopg.conninfo import make_conninfo
from websockets.asyncio.client import ClientConnection, connect
from websockets.exceptions import ConnectionClosed

from mz_workflows_contracts import application_pb2 as app, rules_pb2 as rules, schema_pb2 as schema
from mz_workflows_contracts.protocol import runtime_pb2 as pb

URL = os.environ.get("MZ_URL", "postgresql://materialize@localhost:16875/materialize")
VERSION = 5


class Runtime(Protocol):
    def install(self, url: str, artifact: bytes) -> None:
        """Install the artifact in a database that has the views of the application."""
        ...

    def run(self, url: str) -> AbstractAsyncContextManager[str]:
        """Serve one worker at the address that this yields. Nothing is published after it exits."""
        ...


TEXT = schema.Type(text=schema.Text())
INTEGER = schema.Type(integer=schema.Integer())
NULL = schema.Type(scalar=schema.Type.NULL)


def record(**fields: schema.Type) -> schema.Schema:
    columns = [schema.Field(name=name, type=fields[name]) for name in sorted(fields)]
    return schema.Schema(root=schema.Type(record=schema.Record(fields=columns)))


# Each order books a truck for its zone. The trucks have room for five boxes in total.
SHIPPING = app.Application(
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
SHIPPING_TABLES: list[LiteralString] = [
    "CREATE TABLE app.orders (id text, boxes int, zone text)",
    "CREATE TABLE app.rates (zone text, price int)",
    "INSERT INTO app.orders VALUES ('A', 3, 'West')",
    "INSERT INTO app.rates VALUES ('West', 4), ('East', 8)",
]

# blank returns null for each row. inspect reads one key and says what it saw. request calls the provider
# under an estimate of four tokens. decide proposes a value that a review has to confirm.
EVIDENCE = app.Application(
    version=1,
    build="evidence",
    views=[
        app.View(name="app.blanks", key_column="id", row=record(id=TEXT)),
        app.View(name="app.notes", key_column="id", row=record(note=TEXT), readiness="app.notes_ready"),
        app.View(name="app.probes", key_column="id", row=record(id=TEXT, key=TEXT, source=TEXT)),
        app.View(name="app.proposals", key_column="id", row=record(timeout_ms=INTEGER)),
        app.View(name="app.requests", key_column="id", row=record(id=TEXT)),
        app.View(name="app.reviews", key_column="id", row=record(outcome=TEXT)),
    ],
    functions=[
        app.Function(name="blank", workflow=app.Workflow(over="app.blanks"), result=schema.Schema(root=NULL)),
        app.Function(
            name="decide",
            decision=app.Decision(over="app.proposals"),
            result=schema.Schema(root=TEXT),
            views=["app.reviews"],
        ),
        app.Function(
            name="inspect",
            workflow=app.Workflow(over="app.probes"),
            result=schema.Schema(root=TEXT),
            views=["app.notes"],
            outputs=["blank"],
        ),
        app.Function(
            name="request",
            workflow=app.Workflow(over="app.requests"),
            result=schema.Schema(root=TEXT),
            commit=["call"],
        ),
    ],
    actions=[
        app.Action(
            name="call",
            target=schema.Schema(root=TEXT),
            identity=schema.Identity(),
            provider=app.Provider(receipt=schema.Schema(root=TEXT), timeout_ms=5000, rules=app.RuleSettings()),
        )
    ],
    pools=[app.Pool(name="tokens", fixed=10)],
).SerializeToString(deterministic=True)
EVIDENCE_TABLES: list[LiteralString] = [
    "CREATE TABLE app.blanks (id text)",
    "CREATE TABLE app.notes (id text, note text)",
    "CREATE TABLE app.notes_ready (ready boolean)",
    "CREATE TABLE app.probes (id text, source text, key text)",
    "CREATE TABLE app.proposals (id text, timeout_ms int)",
    "CREATE TABLE app.requests (id text)",
    "CREATE TABLE app.reviews (id text, outcome text)",
    "INSERT INTO app.blanks VALUES ('A')",
    "INSERT INTO app.notes_ready VALUES (false)",
    "INSERT INTO app.probes VALUES ('absent', '@blank', 'Z'), ('blocked', 'app.notes', 'Z'), ('null', '@blank', 'A')",
    "INSERT INTO app.proposals VALUES ('timeout', 1500), ('vote', 3600000)",
    "INSERT INTO app.requests VALUES ('omitted'), ('partial'), ('refused'), ('unknown'), ('zero')",
]
# How the provider answers each request. Neither an absent usage nor an empty refusal is a default.
OUTCOMES = {
    "omitted": pb.Outcome(result='"ok"'),
    "partial": pb.Outcome(result='"ok"', usage=1),
    "refused": pb.Outcome(refusal="", usage=0),
    "unknown": pb.Outcome(unknown="connection lost"),
    "zero": pb.Outcome(result='"ok"', usage=0),
}

OUTPUT = "SELECT row_key, value FROM mw.workflow_outputs ORDER BY row_key"
HISTORY = "SELECT owner, action, subkey, result, status FROM mw.operation_history"
POOLS = "SELECT pool, pool_key, pool_limit, used FROM mw.pool_balances"
WAITING = "SELECT row_key, action, reason, name, needs, available FROM mw.waiting_requests"

# The text of a JSON null is null, and SQL NULL has no text. The driver returns None for both values.
RESULTS = "SELECT row_key, value::text FROM mw.workflow_outputs WHERE workflow = %s ORDER BY row_key"
# A balance of zero may have no row. The history and the balance change in one commit.
SETTLED = """
SELECT subkey, status, result, refusal, coalesce(used, 0), coalesce(held, 0)
FROM mw.operation_history LEFT JOIN mw.pool_balances ON pool = 'tokens' AND pool_key = subkey
ORDER BY subkey, settled_at"""
OPERATIONS = "SELECT DISTINCT subkey, operation FROM mw.operation_history"
UNKNOWN = "SELECT operation, owner, action, action_key, target::text, reason FROM mw.unknown_outcomes"
PENDING = "SELECT admission_id, proposed::text FROM mw.pending_decisions WHERE row_key = 'vote'"
DECIDED = "SELECT row_key, value::text FROM mw.final_outputs ORDER BY row_key"
REVIEWED = "SELECT row_key, status, resolution::text FROM mw.final_bindings ORDER BY row_key"
LASTED = "SELECT current_epoch - epoch FROM mw.final_bindings WHERE row_key = 'timeout'"


def manifest(artifact: bytes) -> str:
    return hashlib.sha256(artifact).hexdigest()


@contextmanager
def installation(
    runtime: Runtime, artifact: bytes, tables: list[LiteralString]
) -> Generator[tuple[psycopg.Connection, str]]:
    """A scratch database where the runtime has installed the artifact."""
    name = f"conformance_{uuid4().hex}"
    with psycopg.connect(URL, autocommit=True, connect_timeout=10) as admin:
        admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
        try:
            url = make_conninfo(URL, dbname=name)
            with psycopg.connect(url, autocommit=True) as db:
                db.execute("CREATE SCHEMA app")
                for statement in tables:
                    db.execute(statement)
                runtime.install(url, artifact)
                yield db, url
        finally:
            admin.execute(sql.SQL("DROP DATABASE {} CASCADE").format(sql.Identifier(name)))


async def receive(socket: ClientConnection) -> pb.Frame:
    raw = await socket.recv()
    assert isinstance(raw, bytes)
    return pb.Frame.FromString(raw)


async def send(socket: ClientConnection, pin: pb.Frame, **message: Any):
    """Every response echoes the ID and the assignment of its request."""
    await socket.send(pb.Frame(id=pin.id, assignment=pin.assignment, **message).SerializeToString())


class Call:
    """One invocation. It numbers the facts, and nothing else about them is hidden."""

    def __init__(self, socket: ClientConnection, pin: pb.Frame):
        self.socket, self.pin, self.count = socket, pin, 0
        self.fn, self.args = pin.invoke.fn, json.loads(pin.invoke.args)
        workflow, _, self.key = pin.invoke.owner.partition(":")
        assert workflow == self.fn

    async def tell(self, *facts: pb.Fact):
        await send(self.socket, self.pin, batch=pb.Batch(first=self.count + 1, facts=facts))
        self.count += len(facts)

    async def ask(self, *facts: pb.Fact) -> pb.Values:
        """The last fact is a fetch, which the runtime answers."""
        await self.tell(*facts)
        reply = await receive(self.socket)
        assert (reply.id, reply.assignment) == (self.pin.id, self.pin.assignment)
        assert reply.WhichOneof("message") == "values", reply
        return reply.values

    async def request(self, action: str, target: str, take: rules.Take) -> pb.Answer:
        """Declare a commit under one rule and wait for its receipt."""
        policy = rules.Rules(rules=[rules.Rule(take=take)])
        declaration = pb.Declaration(action=action, kind="commit", payload=json.dumps(target), rules=policy)
        # The number of the declaration is also its ID, by which the wait names it.
        wait = pb.Fetch(fn=self.fn, effects=[self.count + 1])
        [answer] = (await self.ask(pb.Fact(declare=declaration), pb.Fact(fetch=wait))).answers
        return answer

    async def end(self, **outcome: Any):
        await self.tell(pb.Fact(end=pb.End(**outcome)))
        await send(self.socket, self.pin, finish=pb.Finish(count=self.count))


class Application(Protocol):
    async def evaluate(self, call: Call) -> None: ...

    def act(self, act: pb.Act) -> pb.Outcome: ...


async def serve(address: str, artifact: bytes, application: Application):
    """Answer the runtime until it closes the connection."""
    async with connect(address) as socket:
        hello = pb.Hello(manifest=manifest(artifact), version=VERSION)
        await socket.send(pb.Frame(hello=hello).SerializeToString())
        while True:
            pin = await receive(socket)
            match pin.WhichOneof("message"):
                case "invoke":
                    await application.evaluate(Call(socket, pin))
                case "act":
                    await send(socket, pin, outcome=application.act(pin.act))
                case other:
                    raise AssertionError(f"unexpected message: {other}")


async def expect(db: psycopg.Connection, query: LiteralString, expected: list[tuple], *args: str):
    rows = []
    for _ in range(400):
        rows = db.execute(query, args or None).fetchall()
        if rows == expected:
            return
        await asyncio.sleep(0.05)
    raise AssertionError((query, args, rows, expected))


async def refuses(address: str, hello: pb.Hello):
    async with connect(address) as socket:
        await socket.send(pb.Frame(hello=hello).SerializeToString())
        try:
            await socket.recv()
        except ConnectionClosed as closed:
            assert closed.rcvd and closed.rcvd.code == 1008, closed
        else:
            raise AssertionError("the runtime gave work to a worker it should reject")


@dataclass
class Shipping:
    """Read the rate, book a truck under a rule and return the receipt with the price."""

    fault: str = ""
    injected: bool = False
    calls: list[tuple[str, ...]] = field(default_factory=list)

    async def evaluate(self, call: Call):
        assert call.fn == "ship"
        boxes, zone = call.args["boxes"], call.args["zone"]
        rate = json.loads((await call.ask(pb.Fact(fetch=pb.Fetch(fn="ship", source="app.rates", key=zone)))).payload)
        take = rules.Take(pool="trucks", key="all", units=rules.Amount(constant=boxes))
        receipt = await call.request("book", zone, take)
        self.injected = bool(self.fault)
        if self.fault == "skipped fact":
            call.count += 1
        if receipt.HasField("result") or self.fault == "forged result":
            truck = json.loads(receipt.result or '"forged"')
            await call.end(result=json.dumps(f"{truck}/{boxes * rate['price']}"))
        else:
            await call.end(suspended=True)

    def act(self, act: pb.Act) -> pb.Outcome:
        self.calls.append((act.owner, act.action, act.key, act.target))
        return pb.Outcome(result=f'"truck-{len(self.calls)}"')


async def outputs(runtime: Runtime):
    shipping = Shipping()
    with installation(runtime, SHIPPING, SHIPPING_TABLES) as (db, url):
        async with asyncio.timeout(90), runtime.run(url) as address:
            await refuses(address, pb.Hello(manifest="0" * 64, version=VERSION))
            await refuses(address, pb.Hello(manifest=manifest(SHIPPING), version=VERSION - 1))
            async with asyncio.TaskGroup() as group:
                worker = group.create_task(serve(address, SHIPPING, shipping))
                await expect(db, OUTPUT, [("A", "truck-1/12")])
                await expect(db, HISTORY, [("ship:A", "book", "West", '"truck-1"', "result")])
                await expect(db, POOLS, [("trucks", "all", 5, 3)])
                # Two boxes still fit, so the rule keeps this order from the provider.
                db.execute("INSERT INTO app.orders VALUES ('B', 3, 'East')")
                await expect(db, WAITING, [("B", "book", "balance", "trucks/all", 3, 2)])
                await expect(db, OUTPUT, [("A", "truck-1/12")])
                worker.cancel()
    assert shipping.calls == [("ship:A", "book", "West", '"West"')]


async def rejected(runtime: Runtime, fault: str):
    """Bad evidence closes the connection before the runtime publishes anything or calls the provider."""
    shipping = Shipping(fault)
    with installation(runtime, SHIPPING, SHIPPING_TABLES) as (db, url):
        async with asyncio.timeout(60), runtime.run(url) as address:
            try:
                await serve(address, SHIPPING, shipping)
            except ConnectionClosed:
                pass
        # The runtime has stopped, so nothing can still be on its way.
        assert shipping.injected, "the runtime closed the connection before the fault"
        assert db.execute(OUTPUT).fetchall() == db.execute(HISTORY).fetchall() == shipping.calls == []


@dataclass
class Evidence:
    """Record what the runtime says, with the presence of each field, and pass it on in the result."""

    reads: defaultdict[str, list[tuple[bool, str | None]]] = field(default_factory=lambda: defaultdict(list))
    answers: defaultdict[str, list[tuple[str, str]]] = field(default_factory=lambda: defaultdict(list))
    calls: list[tuple[str, str]] = field(default_factory=list)

    async def evaluate(self, call: Call):
        match call.fn:
            case "blank":
                await call.end(result="null")
            case "inspect":
                await self.inspect(call)
            case "request":
                await self.request(call)
            case "decide":
                release = {"expired": '"released"', "no": '"rejected"'}
                terms = pb.Until(source="app.reviews", accept="yes", release=release)
                terms.timeout_ms = call.args["timeout_ms"]
                await call.end(final=pb.Final(result='"granted"', pending=terms))
            case other:
                raise AssertionError(f"unexpected function: {other}")

    async def inspect(self, call: Call):
        fetch = pb.Fetch(fn="inspect", source=call.args["source"], key=call.args["key"])
        reply = await call.ask(pb.Fact(fetch=fetch))
        payload = reply.payload if reply.HasField("payload") else None
        self.reads[call.key].append((reply.blocked, payload))
        if reply.blocked:
            await call.end(suspended=True)
        else:
            await call.end(result=json.dumps("missing" if payload is None else f"present {payload}"))

    async def request(self, call: Call):
        take = rules.Take(pool="tokens", key=call.key, units=rules.Amount(constant=4), estimate=True)
        answer = await call.request("call", call.key, take)
        # Only a saga acquires a success, and this action has no inverse.
        assert not answer.acquired
        kind = answer.WhichOneof("terminal")
        if kind is None:
            await call.end(suspended=True)
            return
        text = getattr(answer, kind)
        self.answers[call.key].append((kind, text))
        if kind == "unknown":
            await call.end(paused=True)
        else:
            await call.end(result=json.dumps(f"{kind} {text}"))

    def act(self, act: pb.Act) -> pb.Outcome:
        assert not (act.HasField("previous") or act.HasField("receipt")), act
        assert (act.owner, act.action, act.target) == (f"request:{act.key}", "call", json.dumps(act.key))
        self.calls.append((act.key, act.operation))
        return OUTCOMES[act.key]


async def check_reads(db: psycopg.Connection, seen: Evidence):
    """Read a missing key, a JSON null and a key of a source that is not ready."""
    found = [("absent", '"missing"'), ("null", '"present null"')]
    await expect(db, RESULTS, found, "inspect")
    async with asyncio.timeout(20):
        while not seen.reads["blocked"]:
            await asyncio.sleep(0.05)
    await expect(db, RESULTS, found, "inspect")
    # Nothing but the readiness changes, so the same key is now known to be missing.
    db.execute("UPDATE app.notes_ready SET ready = true")
    await expect(db, RESULTS, [found[0], ("blocked", '"missing"'), found[1]], "inspect")
    assert seen.reads["blocked"] == [(True, None), (False, None)], seen.reads
    assert seen.reads["absent"][-1] == (False, None), seen.reads
    assert seen.reads["null"][-1] == (False, "null"), seen.reads


async def check_requests(db: psycopg.Connection, seen: Evidence):
    """Settle five calls. An omitted usage bills the estimate of four, and zero gives all of it back."""
    before = [
        ("omitted", "result", '"ok"', None, 4, 0),
        ("partial", "result", '"ok"', None, 1, 0),
        ("refused", "refusal", None, "", 0, 0),
        ("unknown", "unknown", None, "connection lost", 4, 0),
    ]
    zero = ("zero", "result", '"ok"', None, 0, 0)
    await expect(db, SETTLED, [*before, zero])
    results = [("omitted", '"result \\"ok\\""'), ("partial", '"result \\"ok\\""'), ("refused", '"refusal "')]
    last = ("zero", '"result \\"ok\\""')
    await expect(db, RESULTS, [*results, last], "request")

    # The worker, the history and the question for a person all name the same operation.
    operations = dict(seen.calls)
    assert len(seen.calls) == len(operations) == len(OUTCOMES), seen.calls
    operation = operations["unknown"]
    await expect(db, UNKNOWN, [(operation, "request:unknown", "call", "unknown", '"unknown"', "connection lost")])
    async with asyncio.timeout(20):
        while not seen.answers["unknown"]:
            await asyncio.sleep(0.05)
    db.execute("INSERT INTO mw.settlements (operation, receipt) VALUES (%s, '\"found\"')", (operation,))
    await expect(db, RESULTS, [*results, ("unknown", '"result \\"found\\""'), last], "request")
    await expect(db, SETTLED, [*before, ("unknown", "result", '"found"', None, 4, 0), zero])
    await expect(db, UNKNOWN, [])

    assert dict(db.execute(OPERATIONS).fetchall()) == operations
    assert len(seen.calls) == len(OUTCOMES), "an action was sent again"
    # Settling keeps the operation, and the reader runs again once.
    assert seen.answers == {
        "omitted": [("result", '"ok"')],
        "partial": [("result", '"ok"')],
        "refused": [("refusal", "")],
        "unknown": [("unknown", "connection lost"), ("result", '"found"')],
        "zero": [("result", '"ok"')],
    }, seen.answers


async def check_reviews(db: psycopg.Connection):
    """A review that times out and a vote for the label expired release the same value. Only a vote has a proof."""
    await expect(db, DECIDED, [("timeout", '"released"')])
    await expect(db, REVIEWED, [("timeout", "resolved", None), ("vote", "pending", None)])
    [(admission, proposed)] = db.execute(PENDING).fetchall()
    assert proposed == '"granted"'
    db.execute("INSERT INTO app.reviews VALUES (%s, 'expired')", (admission,))
    await expect(db, DECIDED, [("timeout", '"released"'), ("vote", '"released"')])
    await expect(db, REVIEWED, [("timeout", "resolved", None), ("vote", "resolved", '{"outcome":"expired"}')])
    [(lasted,)] = db.execute(LASTED).fetchall()
    assert lasted >= 1500, lasted


async def evidence(runtime: Runtime):
    seen = Evidence()
    with installation(runtime, EVIDENCE, EVIDENCE_TABLES) as (db, url):
        async with asyncio.timeout(90), runtime.run(url) as address, asyncio.TaskGroup() as group:
            worker = group.create_task(serve(address, EVIDENCE, seen))
            await check_reads(db, seen)
            await check_requests(db, seen)
            await check_reviews(db)
            worker.cancel()
