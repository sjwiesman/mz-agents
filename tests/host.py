"""A DDIR runtime for tests, with the interface that Materialize gives to a container.

It runs the program on a private DDIR server and outlives every engine. It answers like the host of a runtime, and
refuses what that one refuses. Its log, its tables and its rules for time are kept in plain Python here, so it shows
mistakes in how the engine uses the interface. It shows none in the host itself.
"""

import ast
import asyncio
import json
import re
from collections import Counter, defaultdict
from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any
from unittest.mock import patch

from aiohttp import web

from mz_workflows_runtime.codec import Term, Update, term
from mz_workflows_runtime.host import parse
from mz_workflows_runtime.install import relation
from mz_workflows_runtime.server import Server, Tail, server
from mz_workflows_runtime.sources import Source

TOKEN = "secret"
type Row = tuple[Any, Any]
type Changes = dict[str, list[tuple[Row, int, int]]]


class Crash(Exception):
    """The engine dies here, so it never sees an answer."""


class Follower:
    """One stream of changes. It gets a line for each new upper bound."""

    def __init__(self, names: list[str], start: int):
        self.names, self.start = names, start
        self.lines: asyncio.Queue[tuple[int, Changes]] = asyncio.Queue()


class Collections:
    """Some collections that are complete up to the same time."""

    def __init__(self):
        self.upper = 0
        self.history: list[tuple[int, Changes]] = []
        self.followers: list[Follower] = []

    def close(self, upper: int, changes: Changes):
        assert upper > self.upper
        self.upper = upper
        self.history.append((upper, changes))
        for follower in self.followers:
            self.send(follower, upper, changes)

    def send(self, follower: Follower, upper: int, changes: Changes):
        picked = {name: [row for row in changes.get(name, []) if row[1] >= follower.start] for name in follower.names}
        follower.lines.put_nowait((upper, {name: rows for name, rows in picked.items() if rows}))

    def contents(self, name: str) -> Counter[Row]:
        found: Counter[Row] = Counter()
        for _, changes in self.history:
            for row, _, diff in changes.get(name, ()):
                found[row] += diff
        return found

    def follow(self, names: list[str], start: int | None) -> Follower:
        if start is None:
            follower = Follower(names, 0)
            held = {name: [(row, self.upper - 1, n) for row, n in self.contents(name).items() if n] for name in names}
            follower.lines.put_nowait((self.upper, {name: rows for name, rows in held.items() if rows}))
        else:
            follower = Follower(names, start)
            for upper, changes in self.history:
                if upper > start:
                    self.send(follower, upper, changes)
        self.followers.append(follower)
        return follower


class Runtime:
    def __init__(self, now: Callable[[], Awaitable[int]], source: Callable[[], AsyncIterator[tuple[int, Changes]]]):
        """source yields an upper bound and the changes of the relations before it, as ((key, value), time, diff)."""
        self.now, self.source = now, source
        self.manifest: dict[str, Any] | None = None
        self.db: Server
        self.inputs, self.outputs = Collections(), Collections()
        self.columns: dict[str, list[list[str]]] = {}
        # Changes of the relations that the program has not seen yet.
        self.unread: list[tuple[str, Row, int, int]] = []
        self.committed = 0
        self.kept: Counter[tuple[str, str, str]] = Counter()
        self.floor = self.held = 0
        # What is told about each commit, for a table or a test.
        self.watchers: list[Callable[[int, Changes], Awaitable[None]]] = []
        self.commits = 0
        # Called with the number of a commit, before and after it.
        self.fault: Callable[[int, str], None] = lambda n, when: None
        self.lock = asyncio.Lock()
        self.tails: dict[str, Tail] = {}
        self.tasks: list[asyncio.Task] = []
        self.running = asyncio.Event()
        self.closing = asyncio.Event()

    @asynccontextmanager
    async def serve(self, socket: Path) -> AsyncGenerator[dict[str, str]]:
        """Yield the environment of a container."""
        app = web.Application(client_max_size=1 << 30, middlewares=[self.guard])
        app.add_routes(
            [
                web.put("/program", self.install),
                web.get("/status", self.status),
                web.post("/events", self.commit),
                web.get("/events", self.in_effect),
                web.get("/changes", self.changes),
                web.post("/lookup", self.lookup),
                web.post("/hold", self.hold),
                web.get("/now", self.time),
            ]
        )
        runner = web.AppRunner(app, shutdown_timeout=0.1)
        await runner.setup()
        await web.UnixSite(runner, str(socket)).start()
        try:
            yield {"MZ_DDIR_RUNTIME_URL": f"unix:{socket}", "MZ_DDIR_RUNTIME_TOKEN": TOKEN}
        finally:
            for task in self.tasks:
                task.cancel()
            await asyncio.gather(*self.tasks, return_exceptions=True)
            await runner.cleanup()

    @web.middleware
    async def guard(self, request: web.Request, handler) -> web.StreamResponse:
        if request.headers.get("Authorization") != f"Bearer {TOKEN}":
            return web.Response(status=401)
        if request.path not in ("/program", "/status", "/now") and not self.running.is_set():
            return web.Response(status=503, text="the program is starting")
        try:
            return await handler(request)
        except Crash:
            assert request.transport
            request.transport.abort()
            return web.Response()

    async def install(self, request: web.Request) -> web.Response:
        manifest = await request.json()
        if self.manifest is not None:
            if manifest != self.manifest:
                return web.Response(status=409, text="the runtime has a different program")
            return web.Response()
        program = manifest["program"]
        outputs = set(re.findall(r"^output (\w+)", program, re.M))
        inputs = set(re.findall(r"^input (\w+)", program, re.M))
        tables = [name for schema in manifest["outputs"].values() for name in schema]
        assert len(tables) == len(set(tables))
        assert outputs == {*tables, *manifest["lookups"]}
        assert not manifest["events"].keys() & manifest["inputs"].keys()
        assert inputs == manifest["events"].keys() | manifest["inputs"].keys()
        assert manifest["clock"] == "events"
        self.manifest = manifest
        started = asyncio.Event()
        self.tasks += [
            asyncio.create_task(self.run(program, tuple(sorted(inputs)), started)),
            asyncio.create_task(self.follow_source()),
        ]
        return web.Response()

    async def run(self, program: str, inputs: tuple[str, ...], started: asyncio.Event):
        assert self.manifest
        async with server(program, inputs) as db:
            self.db = db
            self.columns = {
                name: columns for tables in self.manifest["outputs"].values() for name, columns in tables.items()
            }
            self.tails = {name: await db.tail(name) for name in self.columns}
            self.committed = await self.now() - 1
            await self.close([], self.committed)
            self.running.set()
            await asyncio.Event().wait()

    async def follow_source(self):
        async for upper, changes in self.source():
            self.unread.extend((name, *change) for name, rows in changes.items() for change in rows)
            self.inputs.close(upper, changes)

    async def close(self, rows: list, time: int):
        # The outputs are complete at a time only once the relations are.
        while self.inputs.upper <= time:
            await asyncio.sleep(0.002)
        feeds = [
            f"feed mw {name} {spell(key)} val={spell(value)} diff={diff} time={at}"
            for name, (key, value), at, diff in self.unread
            if at <= time
        ]
        self.unread = [change for change in self.unread if change[2] > time]
        if feeds:
            await self.db.request("\n".join(["open", *feeds, "shut"]))
        await self.db.advance(rows, time)
        changes: Changes = defaultdict(list)
        for name, tail in self.tails.items():
            for row in tail.drain(time):
                changes[name].append(((row.key, row.value), row.time, row.diff))
                width = sum(len(part) if isinstance(part, tuple) else 1 for part in (row.key, row.value))
                assert width == len(self.columns[name]), (name, row)
        for watch in self.watchers:
            await watch(time, changes)
        self.outputs.close(time + 1, changes)

    async def status(self, _: web.Request) -> web.Response:
        for task in self.tasks:
            if task.done():
                return web.Response(status=500, text=f"the runtime has failed: {task.exception()!r}")
        if self.running.is_set():
            return web.json_response({"running": {"upper": self.outputs.upper}})
        return web.json_response({"needs_outputs": {}} if self.manifest else "needs_program")

    async def commit(self, request: web.Request) -> web.Response:
        body = await request.json()
        assert body.keys() <= {"at", "after", "wait", "hold", "events"}
        async with self.lock:
            assert self.manifest
            if body.get("after") not in (None, self.committed):
                return web.Response(status=409, text=f"the last commit is at {self.committed}")
            if (hold := body.get("hold")) is not None:
                if hold < self.held:
                    return web.Response(status=410, text=f"the earliest available time is {self.held}")
                self.held = hold
            self.commits += 1
            number = self.commits
            self.fault(number, "before")
            time = max(body.get("at", 0), self.committed + 1)
            rows = []
            for event in body["events"]:
                at = event.get("at", time)
                assert self.committed < at <= time
                row = Update(parse(event["key"]), parse(event["val"]), event["diff"], at)
                rows.append((event["input"], row))
                if self.manifest["events"][event["input"]] == "pulse":
                    assert event["diff"] > 0
                    # A later commit is at the next moment or later.
                    rows.append((event["input"], Update(row.key, row.value, -event["diff"], at + 1)))
                else:
                    self.kept[event["input"], event["key"], event["val"]] += event["diff"]
                    assert self.kept[event["input"], event["key"], event["val"]] >= 0, event
            await self.close(rows, time)
            self.committed = time
            self.fault(number, "after")
        return web.json_response({"committed": time})

    async def in_effect(self, _: web.Request) -> web.Response:
        events = [dict(input=i, key=k, val=v, diff=n) for (i, k, v), n in self.kept.items() if n]
        return web.json_response({"at": self.committed, "events": events})

    async def changes(self, request: web.Request) -> web.StreamResponse:
        [side] = {"inputs", "outputs"} & request.query.keys()
        start = request.query.get("from")
        collections = self.inputs if side == "inputs" else self.outputs
        while not collections.upper:
            await asyncio.sleep(0.01)
        response = web.StreamResponse()
        await response.prepare(request)
        follower = collections.follow(request.query[side].split(","), None if start is None else int(start))
        try:
            while True:
                upper, changes = await follower.lines.get()
                line = {
                    "upper": upper,
                    "changes": {
                        name: [dict(key=spell(k), val=spell(v), time=t, diff=n) for (k, v), t, n in rows]
                        for name, rows in changes.items()
                    },
                }
                await response.write(json.dumps(line).encode() + b"\n")
        except ConnectionError:
            return response  # The engine has ended.
        finally:
            collections.followers.remove(follower)

    async def lookup(self, request: web.Request) -> web.Response:
        assert self.manifest
        found = []
        for body in await request.json():
            assert body["output"] in self.manifest["lookups"]
            if body["at"] > self.committed:
                return web.Response(status=425, text="the outputs have not reached that time")
            if body["at"] < self.held:
                return web.Response(status=410, text=f"the earliest available time is {self.held}")
            rows = await self.db.peek(body["output"], body["at"], parse(body["key"]))
            found.append([dict(val=term(row.value), diff=row.diff) for row in rows])
        return web.json_response(found)

    async def hold(self, request: web.Request) -> web.Response:
        at = (await request.json())["at"]
        if at < self.held:
            return web.Response(status=410, text=f"the earliest available time is {self.held}")
        self.held = at
        return web.Response()

    async def time(self, _: web.Request) -> web.Response:
        return web.json_response({"now": await self.now()})


def spell(value: Any) -> str:
    """A term of a relation can have an Option, which parse gives back as None or its value."""
    if isinstance(value, Option):
        return "inject(0,tuple())" if value.value is None else f"inject(1,{spell(value.value)})"
    if type(value) is tuple:
        return "tuple(" + ",".join(map(spell, value)) + ")"
    return term(value)


class Option:
    def __init__(self, value: Term | None):
        self.value = value

    def __eq__(self, other: object) -> bool:
        return isinstance(other, Option) and self.value == other.value

    def __hash__(self) -> int:
        return hash(self.value)


def relations(found: dict[str, Source]) -> str:
    """A query for all relations of a runtime at once. Each row is a name and its columns as JSON."""
    casts = {"text": "{0}::text", "json": "to_jsonb({0})::text", "boolean": "{0}::int", "bigint": "{0}"}
    arms = []
    for name, source in found.items():
        cells = ", ".join(casts[kind].format(f'"{column}"') for column, kind in source.columns)
        table = relation(source.relation).as_string()
        arms.append(f"SELECT '{name}' AS name, jsonb_build_array({cells})::text AS cells FROM {table}")
    return " UNION ALL ".join(arms)


def shaped(shape: str, cells: list[Any]) -> Row:
    """Arrange the columns of a row as its input declares them, like the host of a runtime does."""
    rest = iter(cells)

    def build(node: ast.expr) -> Any:
        match node:
            case ast.Tuple(parts):
                return tuple(map(build, parts))
            case ast.Call():
                return Option(next(rest))
            case ast.Name("Owner"):
                return next(rest), next(rest)
            case _:
                return next(rest)

    tree = ast.parse(shape, mode="eval").body
    assert isinstance(tree, ast.Tuple)
    key, value = map(build, tree.elts)
    # Parentheses always make a tuple in DDIR, also around one field.
    if shape[tree.elts[1].col_offset - 1] == "(":
        value = (value,)
    assert not list(rest)
    return key, value


def environment(env: dict[str, str]):
    return patch.dict("os.environ", env)
