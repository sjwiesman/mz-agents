"""The engine's dataflow, run by a DDIR runtime that Materialize owns.

It takes the place of the private server in server.py. The runtime makes every input durable before it computes
anything from it, and keeps every output in a table. The engine keeps nothing, so it can end at any moment and
another one can go on, see recovery.py.

    PUT  /program    the program and the columns of its tables. The first one is for good
    POST /events     one cut of inputs, durable at once and as a whole
    GET  /events     the inputs that are in effect, for an engine that has just started
    GET  /changes    what the program puts out, or the rows of the relations that it reads
    POST /lookup     one row of an output at an earlier cut
    POST /hold       keep the cuts that a worker may still ask about
    GET  /now        the time of Materialize, for a fence

Only one engine can feed the runtime. Each commit names the one before it. If another engine has committed since,
the runtime refuses, and this engine is over before it has changed anything.
"""

import asyncio
import json
import logging
import os
from collections import Counter, defaultdict
from collections.abc import AsyncGenerator, Iterable
from contextlib import aclosing, asynccontextmanager
from typing import Any
from urllib.parse import unquote, urlsplit

import aiohttp

from .bridge import Cut
from .codec import Change, Term, Update, term
from .programs import durable
from .registry import Deployed
from .server import Server, ServerError, Tail
from .sources import Translator, attach, sources

log = logging.getLogger(__name__)

# Rows of these count at one time only. The runtime withdraws them by itself.
PULSES = frozenset(
    {
        *("authorize", "fates", "finish", "lost", "reports", "service_done", "settlements"),
        # What a stream stages.
        *("branch", "end", "hidden", "hit", "intent", "item", "link", "observation", "proposal"),
        *("read", "reread", "reverse", "rule", "stock", "use"),
    }
)
# Workers ask for single rows of these. No table has them.
LOOKUPS = ("blocked", "receipts", "reuse", "rows", "steps", "witnesses")
SLOT = "slot bigint, assigned_at bigint"
ENTRY = "workflow text, row_key text"
OWNER = "owner_workflow text, owner_key text"
# The schemas of the tables, which the runtime creates.
RESULTS, SCHEDULER = "mw_engine", "mw_introspection"
# The columns of the table for each output, first those of the key. runtime.sql reads the results. The outputs that
# say what to do next are only for the engine, and hold a nested record as jsonb.
OUTPUTS = {
    RESULTS: {
        "allocations": "resource text, operation text",
        "balances": f"{ENTRY}, amount bigint",
        "bindings": f"{ENTRY}, admission text, admitted_at bigint, {OWNER}, review_source text, accept_label text, "
        "request text, value text, status text, proof text, finished_at bigint",
        "evaluate": f"{SLOT}, owner jsonb, call jsonb",
        "failures": f"subject text, part text, kind text, {OWNER}, name text, args text, reason text, since bigint",
        "in_doubt": "operation text, action text, undo bigint",
        "invalid": "ticket bigint",
        "live": f"{ENTRY}, value text",
        "missing_rows": f"subject text, part text, {OWNER}, name text, args text, source text, source_key text, "
        "since bigint",
        "open_jobs": f"{SLOT}, job text, driver_workflow text, driver_key text, resource text, handler text, "
        "verb bigint, operation text, lease_due_at bigint",
        "operations": "operation text, owner text, resource text, kind text, action text, subkey text, target text, "
        "previous text, answer text, status text, started_ms bigint, settled_at bigint",
        "overdue": SLOT,
        "release_labels": "admission text, label text, value text",
        "send": f"{SLOT}, operation text, owner jsonb, verb bigint, action text, action_key text, target text, "
        "previous text, receipt text, prior text, usage_limit bigint",
        "service": f"{SLOT}, resource text",
        "skip": SLOT,
        "standing": f"{ENTRY}, value text",
        "transfer": SLOT,
        "waiting": f"request text, part text, {OWNER}, action text, action_key text, reason text, name text, "
        "needs bigint, place bigint",
    },
    SCHEDULER: {
        "evaluation_queue": "session text, workflow text, driver_key text, eligible_at bigint, alone boolean, "
        "function text",
        "isolation": "session text, process bigint, phase text",
        "leases": "session text, slot bigint, assigned_at bigint, lease_due_at bigint",
        "processes": "session text, process bigint, slots bigint",
        "progress": "session text, received_through bigint, published_through bigint, activation_n bigint",
        "running": "session text, slot bigint, assigned_at bigint, job text, workflow text, driver_key text, "
        "resource text, handler text, verb text, operation text, lease_due_at bigint",
        "runtimes": "session text, slot_limit bigint",
        "service_queue": "session text, resource text, eligible_at bigint, alone boolean, workflow text, "
        "driver_key text, handler text, verb text",
        "slots": "session text, slot bigint, process bigint, fingerprint text",
    },
}
# The engine reacts to these. The others are for SQL.
FOLLOWED = frozenset(
    {
        *("allocations", "bindings", "evaluate", "in_doubt", "invalid"),
        *("overdue", "send", "service", "skip", "transfer"),
    }
)


class Starting(ServerError):
    """The runtime cannot answer yet."""


class Superseded(ServerError):
    """Another engine feeds this runtime now."""

    def __init__(self, detail: str):
        super().__init__(f"another engine has taken over this DDIR runtime: {detail}")


def parse(text: str) -> Any:
    """The reverse of term. A list is text, as in a frame. An option is None or its value."""
    value, end = _parse(text, 0)
    if end != len(text):
        raise ValueError(f"extra text after a DDIR term at {end}")
    return value


def _parse(text: str, at: int) -> tuple[Any, int]:
    if text.startswith("list(", at):
        end = text.index(")", at)
        items = text[at + 5 : end]
        return bytes(map(int, items.split(","))).decode() if items else "", end + 1
    if text.startswith("tuple(", at):
        fields = []
        at += 6
        while text[at] != ")":
            value, at = _parse(text, at + (text[at] == ","))
            fields.append(value)
        return tuple(fields), at + 1
    if text.startswith("inject(", at):
        value, end = _parse(text, at + 9)
        if text[at + 7 : at + 9] not in ("0,", "1,") or text[end] != ")":
            raise ValueError(f"expected an option at {at}")
        return value if text[at + 7] == "1" else None, end + 1
    end = at
    while end < len(text) and text[end] not in ",)":
        end += 1
    return int(text[at:end]), end


async def lines(content: aiohttp.StreamReader) -> AsyncGenerator[bytes]:
    """Lines of any length."""
    parts: list[bytes] = []
    async for chunk in content.iter_any():
        first, *rest = chunk.split(b"\n")
        parts.append(first)
        for start in rest:
            yield b"".join(parts)
            parts = [start]


def manifest(deployed: Deployed, inputs: Iterable[str]) -> dict[str, Any]:
    """What the runtime has to know. It depends on the views of the application and not on its code."""
    return {
        "program": attach(durable(), deployed),
        "events": {name: "pulse" if name in PULSES else "keep" for name in inputs},
        "inputs": {name: list(map(list, source.columns)) for name, source in sources(deployed).items()},
        "outputs": {
            schema: {name: [column.split(" ", 1) for column in columns.split(", ")] for name, columns in tables.items()}
            for schema, tables in OUTPUTS.items()
        },
        "lookups": list(LOOKUPS),
        # The engine alone says how far the inputs are complete.
        "clock": "events",
    }


class Host(Server):
    """The runtime as the engine sees it, with the methods of a private server."""

    def __init__(self, http: aiohttp.ClientSession, inputs: tuple[str, ...], deployed: Deployed):
        self.http, self.inputs, self.deployed = http, inputs, deployed
        # The last cut, which is also the time of the last commit.
        self.epoch = 0
        self.staged: list[Change] = []
        self.tails: dict[str, Tail] = {}
        self.changed: AsyncGenerator[tuple[int, dict[str, list[Update]]]] | None = None
        self.held = 0

    async def call(self, method: str, path: str, body: object = None) -> Any:
        """One request. An answer that is lost leaves open whether it was carried out, so the engine has to end."""
        try:
            async with self.http.request(method, path, json=body) as response:
                data = await response.read()
        except aiohttp.ClientConnectorError as error:
            raise Starting(f"{method} {path}: {error}") from error
        except (aiohttp.ClientError, OSError) as error:
            raise ServerError(f"{method} {path}: {error or type(error).__name__}") from error
        if response.status == 503:
            raise Starting(f"{method} {path}: {data.decode()}")
        if response.status == 409 and path == "/events":
            raise Superseded(data.decode())
        if response.status == 409 and path == "/program":
            raise ServerError(
                "this DDIR runtime was made for other views or another version of the engine. Create a new one"
            )
        if response.status != 200:
            raise ServerError(f"{method} {path}: {response.status} {data.decode()}")
        return json.loads(data) if data else None

    async def install(self):
        """Hand over the program, and wait until Materialize has made its tables."""
        waiting = installed = False
        body = manifest(self.deployed, self.inputs)
        while True:
            try:
                if not installed:
                    await self.call("PUT", "/program", body)
                    installed = True
                status = await self.call("GET", "/status")
            except Starting as error:
                # The container of the runtime can start after this one.
                status = str(error)
            if isinstance(status, dict) and "running" in status:
                if status["running"]["upper"] is None:
                    raise ServerError("the inputs of the DDIR runtime have ended")
                if status["running"]["upper"]:
                    return
            if not waiting:
                log.warning("Waiting for the DDIR runtime")
                waiting = True
            await asyncio.sleep(0.2)

    async def take_over(self) -> list[Change]:
        """Become the only engine, and return the inputs that are in effect.

        The empty commit is the only one that does not name the one before it. It moves the time of the last commit,
        and that refuses whatever an earlier engine still sends.
        """
        self.epoch = (await self.call("POST", "/events", {"events": [], "wait": True}))["committed"]
        kept = await self.call("GET", "/events")
        if kept["at"] != self.epoch:
            raise Superseded(f"it has committed at {kept['at']}")
        return [(row["input"], Update(parse(row["key"]), parse(row["val"]), row["diff"])) for row in kept["events"]]

    async def now(self) -> int:
        """At or after every write to Materialize that was committed before this request."""
        return (await self.call("GET", "/now"))["now"]

    async def changes(
        self, side: str, names: Iterable[str], start: int | None = None
    ) -> AsyncGenerator[tuple[int, dict[str, list[Update]]]]:
        """Follow inputs or outputs from this time on, or from their present contents.

        Each item closes every time before the first number.
        """
        params = {side: ",".join(names)} | ({} if start is None else {"from": str(start)})
        try:
            async with self.http.get("/changes", params=params) as response:
                if response.status != 200:
                    raise ServerError(f"GET /changes: {response.status} {await response.text()}")
                async with aclosing(lines(response.content)) as received:
                    async for line in received:
                        cut = json.loads(line)
                        if cut["upper"] is None:
                            break
                        yield (
                            cut["upper"],
                            {
                                name: [Update(parse(c["key"]), parse(c["val"]), c["diff"], c["time"]) for c in rows]
                                for name, rows in cut["changes"].items()
                            },
                        )
        except (aiohttp.ClientError, OSError) as error:
            raise ServerError(f"GET /changes: {error or type(error).__name__}") from error
        raise ServerError(f"the DDIR runtime no longer sends its {side}")

    async def contents(self, *names: str) -> dict[str, list[Update]]:
        """What these outputs hold after the last cut."""
        found: dict[str, Counter[tuple[Term, Term]]] = {name: Counter() for name in names}
        async with aclosing(self.changes("outputs", names)) as stream:
            async for upper, delta in stream:
                for name, rows in delta.items():
                    for row in rows:
                        found[name][row.key, row.value] += row.diff
                if upper > self.epoch:
                    break
        return {name: [Update(k, v, n) for (k, v), n in rows.items() if n] for name, rows in found.items()}

    async def tail(self, name: str) -> Tail:
        """What the engine does not follow stays empty."""
        if self.changed is not None:
            raise ServerError("the tails are open")
        return self.tails.setdefault(name, Tail())

    async def follow(self, epoch: int):
        """Read the tails until they are complete through this epoch. By then everything is in the tables too."""
        assert self.changed is not None
        while any(tail.upper <= epoch for tail in self.tails.values()):
            upper, delta = await anext(self.changed)
            for name, rows in delta.items():
                self.tails[name].pending.extend(rows)
            for tail in self.tails.values():
                tail.upper = upper

    async def peek(self, name: str, epoch: int, key: Term | None = None) -> list[Update]:
        if key is None:
            raise ServerError("a lookup needs a key")
        found = await self.call("POST", "/lookup", {"output": name, "key": term(key), "at": epoch})
        return [Update(key, parse(row["val"]), row["diff"]) for row in found]

    async def stage(self, rows: Iterable[Change]):
        """Nothing reads these before the next cut, so they need not be durable before it either."""
        time = self.epoch + 1
        self.staged.extend((name, Update(row.key, row.value, 1, time)) for name, row in rows)

    async def advance(self, rows: Iterable[Change] = (), through: int | None = None) -> int:
        """Commit a cut and wait for what the program makes of it.

        A cut has a time of its own, and staged facts have the one right after the last cut. So there can be two
        commits. An engine that ends between them leaves facts of a stream without its finish. recovery.py ends
        that run, and the program then drops the facts.
        """
        epoch = self.epoch + 1 if through is None else through
        if epoch <= self.epoch:
            raise ValueError("cannot reopen a closed timestamp")
        if self.changed is None:
            followed = sorted(FOLLOWED & self.tails.keys())
            if followed:
                self.changed = self.changes("outputs", followed, self.epoch + 1)
        times: dict[int, list[dict]] = defaultdict(list)
        times[epoch] = []
        for channel, row in [*self.staged, *rows]:
            if channel not in self.inputs:
                raise ValueError(f"unknown input {channel!r}")
            if channel in PULSES and row.diff < 0:
                continue
            times[row.time or epoch].append(
                {"input": channel, "key": term(row.key), "val": term(row.value), "diff": row.diff}
            )
        self.staged = []
        for time, events in sorted(times.items()):
            done = await self.call("POST", "/events", {"at": time, "after": self.epoch, "events": events})
            if done["committed"] != time:
                raise ServerError(f"the runtime has committed at {done['committed']} instead of {time}")
            self.epoch = time
        if self.changed is not None:
            await self.follow(epoch)
        return epoch

    async def trim(self, floors: dict[str, int]):
        """Keep the cuts that a running evaluation reads. The runtime forgets this after a minute.

        It has one floor for all outputs. The engine names the floor of rows only when it moves. The other outputs
        need no history.
        """
        self.held = max(self.held, floors.get("rows", 0))
        if self.held:
            await self.call("POST", "/hold", {"at": self.held})

    async def cuts(self) -> AsyncGenerator[Cut]:
        """What the engine follows, with one cut for each time at which a relation changed.

        The first cut has everything there is. It is later than the last commit of the engine before this one, so the
        runtime can take it.
        """
        pending: dict[int, Counter[Change]] = defaultdict(Counter)
        translator = Translator(self.deployed)
        begun = False
        async with aclosing(self.changes("inputs", sources(self.deployed))) as stream:
            async for upper, delta in stream:
                for name, rows in delta.items():
                    for row in rows:
                        pending[row.time][name, Update(row.key, row.value)] += row.diff
                if not begun:
                    if upper - 1 <= self.epoch:
                        continue
                    begun = True
                    everything: Counter[Change] = Counter()
                    for changes in pending.values():
                        everything.update(changes)
                    pending = defaultdict(Counter, {upper - 1: everything})
                pending.setdefault(upper - 1, Counter())
                for time in sorted(t for t in pending if t < upper):
                    yield translator.cut(time, pending.pop(time))


@asynccontextmanager
async def runtime(deployed: Deployed, inputs: tuple[str, ...]) -> AsyncGenerator[Host]:
    """Connect to the DDIR runtime that Materialize gave to this container."""
    url = os.environ["MZ_DDIR_RUNTIME_URL"]
    connector = None
    if (parts := urlsplit(url)).scheme == "unix":
        connector, url = aiohttp.UnixConnector(unquote(parts.path), limit=0), "http://runtime"
    async with aiohttp.ClientSession(
        url,
        connector=connector or aiohttp.TCPConnector(limit=0),
        headers={"Authorization": f"Bearer {os.environ['MZ_DDIR_RUNTIME_TOKEN']}"},
        timeout=aiohttp.ClientTimeout(total=None, sock_connect=10),
    ) as http:
        client = Host(http, inputs, deployed)
        await client.install()
        yield client
