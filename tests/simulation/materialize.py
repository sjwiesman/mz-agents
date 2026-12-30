"""Stand in for Materialize, as far as the runtime can tell.

There is one timeline. A commit and a strict serializable read never go back on it. The subscription delivers
every change with its own commit time, and progress past a time only after everything at that time.
"""

import asyncio
import json
from base64 import b64encode
from collections import Counter
from collections.abc import AsyncIterator, Callable, Iterable
from typing import Any

from mz_workflows_contracts import application_id

from .clock import START, Jitter, now, sleep
from .copies import COPIES, variants
from .schedule import Edit, Schedule

type Event = tuple[str, str, str | None, str, str | None, int | None, int | None]

# The columns of delivery_log, in order.
LOG = (
    "operation",
    "owner",
    "resource",
    "kind",
    "action",
    "subkey",
    "target",
    "previous",
    "result",
    "refusal",
    "status",
    "started_ms",
    "epoch",
    "settled_at",
)


class Materialize:
    def __init__(self, artifact: bytes, live: Iterable[tuple[str, str]], jitter: Jitter, schedule: Schedule):
        self.live, self.jitter = tuple(live), jitter
        self.activation = 0
        self.active = application_id(artifact)
        # Every build that somebody has deployed, by its fingerprint.
        self.builds = {self.active: artifact}
        # Progress arrives at least this often, and soon after a commit or a read.
        self.tick = schedule.tick
        self.schedule = schedule
        self.tables: dict[str, dict[str, dict[str, Any]]] = {}
        self.sessions: list[str] = []
        self.settlements: list[tuple[str, str | None, str | None]] = []
        self.retries: list[tuple[str, str]] = []
        self.log: list[dict[str, Any]] = []
        # The newest version of each key, as in mirror_heads.
        self.heads: dict[tuple[str, str, str], tuple] = {}
        self.versions: list[tuple] = []
        self.sample = 0
        self.oracle = START
        self.changes: list[tuple[int, int, Event]] = []
        self.seen: Counter[Event] = Counter()
        self.woken = asyncio.Event()
        self.watchers: list[Callable[[], None]] = []

    # The timeline

    def time(self) -> int:
        self.oracle = max(self.oracle, START + now())
        return self.oracle

    def commit(self):
        """Give what is in the tables a timestamp, and queue what changed in the projections."""
        stamp = self.time()
        view = Counter(self.events())
        for event in sorted(view.keys() | self.seen.keys(), key=repr):
            if diff := view[event] - self.seen[event]:
                self.changes.append((stamp, diff, event))
        self.seen = view
        # An empty publication need not advance the subscription between
        # two fences. This permits two replies just one millisecond apart.
        if self.changes or not self.schedule.fast:
            self.woken.set()
        for watch in self.watchers:
            watch()

    def events(self):
        """The view source_events of inputs.sql."""
        if gated := {"timers": "app.signals", "needs": "app.terms"}.get(self.schedule.workload):
            readiness = list(self.tables.get("app.coverage", {}).values())
            if len(readiness) != 1 or readiness[0]["ready"] is not True:
                yield "rows", gated, None, "blocked", None, None, None
        # A loading source can temporarily lose all copies of a key. A duplicate
        # makes a key unreadable even when both copies contain the same bytes.
        if self.tables.get("app.coverage", {}).get("orders", {}).get("ready") is False:
            yield "rows", "app.orders", None, "blocked", None, None, None
        for source, rows in self.tables.items():
            if source in ("app.coverage", COPIES):
                continue
            for key, row in ((k, row) for k in rows for row in variants(self.tables, source, k)):
                payload = json.dumps(row, separators=(",", ":"), sort_keys=True)
                yield "rows", source, key, payload, None, None, None
                for of, name in self.live:
                    if of == source and isinstance(row.get(name), int):
                        yield "facts", source, key, "", name, row[name], None
                if workflow := {"app.pages": "bundle", "app.lots": "lot", "app.crews": "crew"}.get(source):
                    items = row["items"]
                    for position, member in enumerate(items, 1):
                        yield "members", workflow, key, member["id"], None, position, len(items)
                if isinstance(row.get("outcome"), str):
                    yield "labels", source, key, payload, row["outcome"], None, None
        for fingerprint, artifact in self.builds.items():
            yield "builds", fingerprint, "", b64encode(artifact).decode(), None, None, None
        yield "active", self.active, "", "", None, self.activation, None
        for workflow, key in self.retries:
            yield "retries", workflow, key, "", None, None, None
        unknown = self.unknown()
        for operation, receipt, refusal in self.settlements:
            if row := unknown.get(operation):
                text = receipt if receipt is not None else refusal or "it did not happen"
                yield (
                    "by_hand",
                    row["action"],
                    operation,
                    text,
                    None,
                    int(receipt is not None),
                    int(row["target"] is None),
                )

    async def subscribe(self) -> AsyncIterator[tuple]:
        self.commit()
        self.changes.clear()
        stamp = self.time()
        for event, n in self.seen.items():
            yield stamp, False, n, *event
        yield stamp, False, 1, "rows", "", None, "", None, None, None
        while True:
            # A frontier at F promises that every change before F has been sent, so later commits get later times.
            # The runtime can commit while this yields.
            frontier = self.oracle = self.time() + 1
            batch, self.changes = self.changes, []
            self.woken.clear()
            for time, diff, event in batch:
                yield time, False, diff, *event
            yield (frontier, True, *[None] * 8)
            try:
                async with asyncio.timeout(self.tick / 1000):
                    await self.woken.wait()
            except TimeoutError:
                pass
            # Without a delay the next cut ends at the very time of the commit, as it often does in Materialize.
            await sleep(self.schedule.progress_ms + self.jitter.ms("progress", 0, 25))

    # What applications and people write

    def edit(self, *edits: Edit):
        for edit in edits:
            self.apply(edit)
        self.commit()

    def apply(self, edit: Edit):
        rows = self.tables.setdefault(edit.table, {})
        if edit.row is None:
            rows.pop(edit.key, None)
        elif edit.table == "app.payloads":
            # A compact schedule expands to distinct, ordered blocks of bytes.
            size = edit.row["size"]
            data = "".join(f"{i:08x}" * 128 for i in range(size // 1024 + 1))[:size]
            rows[edit.key] = {"id": edit.key, "data": data}
        else:
            rows[edit.key] = {"id": edit.key, **edit.row}

    def settle(self, operation: str, *, receipt: str | None = None, refusal: str | None = None):
        self.settlements.append((operation, receipt, refusal))
        self.commit()

    def withdraw(self, operation: str):
        """Somebody deletes what they wrote about this call."""
        self.settlements = [row for row in self.settlements if row[0] != operation]
        self.commit()

    def retry(self, workflow: str, key: str):
        self.retries.append((workflow, key))
        self.commit()

    def deploy(self, artifact: bytes) -> str:
        fingerprint = application_id(artifact)
        if fingerprint not in self.builds:
            self.builds[fingerprint] = artifact
            self.commit()
        return fingerprint

    def activate(self, fingerprint: str):
        self.activation += 1
        self.active = fingerprint
        self.commit()

    # What the runtime reads and writes

    async def insert(self, db: Any, rows: list[tuple], history: list[tuple], diagnostics: dict[str, list[tuple]]):
        await sleep(self.schedule.publish_ms + self.jitter.ms("insert", 1, 20))
        [(_, sample, received, published, activation)] = diagnostics["samples"]
        assert sample == self.sample + 1 and published <= received and activation <= self.activation
        self.sample = sample
        # Text in PostgreSQL has no NUL, and one bad jsonb value makes a whole view fail.
        assert not any(isinstance(value, str) and "\0" in value for row in rows + history for value in row)
        for row in rows:
            key = row[0], row[1], row[2]
            if key not in self.heads or self.heads[key][3] < row[3]:
                self.heads[key] = row
        self.versions.extend(rows)
        # A second one would repeat what a person wrote, because their row joins this one in inputs.sql.
        doubted = [row["operation"] for row in self.log if row["status"] == "unknown"]
        new = [row[LOG.index("operation")] for row in history if row[LOG.index("status")] == "unknown"]
        assert not set(new) & set(doubted) and len(new) == len(set(new)), "an outcome became unknown twice"
        self.log.extend(dict(zip(LOG, row, strict=True)) for row in history)
        self.commit()

    def outputs(self, kind: str = "live") -> dict[tuple[str, str], Any]:
        return {(row[1], row[2]): json.loads(row[4]) for key, row in self.heads.items() if key[0] == kind and row[4]}

    def failures(self) -> list[dict[str, Any]]:
        """The view failures. Its rows start with the owner."""
        return [json.loads(row[4]) for key, row in self.heads.items() if key[0] == "failures" and row[4]]

    def unknown(self) -> dict[str, dict[str, Any]]:
        """The view unknown_outcomes."""
        known = {row["operation"] for row in self.log if row["status"] != "unknown"}
        return {
            row["operation"]: row for row in self.log if row["status"] == "unknown" and row["operation"] not in known
        }

    def balance(self, measure: str, name: str) -> int:
        row = self.heads.get(("balances", measure, name))
        return row[14] or 0 if row else 0

    async def connect(self, url: str) -> "Connection":
        return Connection(self)


class Rows:
    def __init__(self, rows: list[tuple]):
        self.rows = rows

    async def fetchall(self) -> list[tuple]:
        return self.rows


class Connection:
    """The statements of the listener, and no others."""

    def __init__(self, db: Materialize):
        self.db = db

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_):
        pass

    def cursor(self):
        return self

    def stream(self, query: str):
        assert query.startswith("SUBSCRIBE source_events")
        return self.db.subscribe()

    async def execute(self, query: str, values: tuple = ()) -> Rows:
        await sleep(self.db.jitter.ms("query", 1, 20))
        match query.split():
            case ["SELECT", "mz_now()::text", *_]:
                if self.db.schedule.fence_ms:
                    await sleep(self.db.schedule.fence_ms)
                self.db.woken.set()
                return Rows([(str(self.db.time()),)])
            case ["SELECT", "1", "FROM", "mw.installed"]:
                return Rows([(1,)])
            case ["SELECT", "fingerprint,", "artifact", *_]:
                return Rows(list(self.db.builds.items()))
            case ["SELECT", "session", *_]:
                return Rows([(session,) for session in self.db.sessions])
            case ["INSERT", "INTO", "sessions", *_]:
                self.db.sessions.append(values[0])
                self.db.time()
                return Rows([])
        raise NotImplementedError(query)
