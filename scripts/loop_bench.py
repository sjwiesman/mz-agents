"""Measures how the cost of a loop grows with its length, on a real engine and runtime.

    uv run python scripts/loop_bench.py --engine materialize --series cursor,events --sizes 16,32,64 \\
        --output /tmp/loop-bench.jsonl

Each (series, size, repeat) runs in a fresh `Simulation` (Materialize, a scratch database) or
`DdirSimulation` (ddir, `$MZ_WORKFLOWS_DDIR_SERVER`), with scripted observables and actions. No provider
keys are needed. One JSON line per measurement goes to `--output`, and a table of growth per doubling to
stdout.

Series, each a workflow defined here:

cursor        one case pages through `size` pages with `ctx.loop`, a fixed-size cursor as state.
cursor_commit the same, committing one action per page.
events        `size` events sent one at a time to a `ctx.each` with fixed-size state, settled after each.
conversation  `size` messages of 256 characters to a chat whose state is the whole message list and whose
              model is asked with the whole history. The model answers 256 characters.
history       the conversation with a `History` as its state and its model's argument.
agent         one `run_agent` decision of `size` tool hops (a row read each), then a final answer.
fanout        `size` unrelated cases, each paged ten times with a commit per page, then one measured case
              of ten pages. Growth here is cost that unrelated history adds to a fixed case.

Measured over the run of each series (fanout: over the measured case only):

seconds        wall time.
wire_bytes     bytes of every protocol message between runtime and workers, both ways.
invokes        Invoke messages sent.
attempts       body attempts in workers: how often a body ran from the top.
hashes         identity hashes computed in workers and runtime, and `hashed_bytes`, the canonical bytes
               hashed. `call_hashes` counts observation fingerprints alone.
sql_rows       Materialize: rows the runtime's own queries returned (fetchone, fetchmany, fetchall), and
               `sql_bytes` their JSON size, by statement in `sql`. Subscriptions are not counted.
table_bytes    Materialize: COPY text size of each engine table at the end, and `intent_rows`.
interned_bytes ddir: the text of every value the engine interned.
transitions    `ctx.fold` transitions run in workers, every attempt counted.

`--mode incremental` lets a fold reuse the transition records of the case's latest run, as workers do.
`--mode cold` turns that off, so every transition runs on every attempt; it changes nothing else.
"""

from __future__ import annotations

import argparse
import io
import json
import os
import platform
import re
import subprocess
import sys
import threading
import time
from collections import defaultdict
from collections.abc import Callable, Generator
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import psycopg
from pydantic import BaseModel

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from mz_workflows import Continue, Ctx, NotIdempotent, ReplayCtx, Stop, Workflow, action, observable, view
from mz_workflows.agents import Read, model, run_agent
from mz_workflows.agents.testing import Turn, scripted
from mz_workflows.protocol import identity, objects
from mz_workflows.protocol.canonical import IDENTITY_VERSION
from mz_workflows.protocol.session import MemoryChannel
from mz_workflows.runtime.sqltext import ident
from mz_workflows.sdk import history
from mz_workflows.sdk._fold import _Fold
from mz_workflows.sdk.history import History
from mz_workflows.sdk.invoke import Invocation

PAD = "x" * 64
TEXT = 256
FANOUT_PAGES = 10


# Workflows.


class Cursor(BaseModel):
    n: int = 0
    pad: str = PAD


class Acc(BaseModel):
    count: int = 0
    last: str = ""


class Note(BaseModel):
    case: str
    page: int


class Item(BaseModel):
    item_id: str
    v: int


@observable("bench.next_page", version="1")
async def next_page(n: int) -> int:
    return n + 1


@observable("bench.chat", version="1")
async def chat_model(history: list[dict[str, str]]) -> str:
    return "a" * TEXT


@observable("bench.chat_history", version="1")
async def chat_history_model(history: list[dict[str, str]]) -> str:
    return "a" * TEXT


@observable("bench.fold_model", version="1")
async def fold_model(history: list[dict[str, Any]]) -> int:
    return len(history)


@action("bench.note", key=("case", "page"), idempotency=NotIdempotent())
async def note(args: Note, idempotency_key: str) -> None:
    return None


items = view("bench.items", key="item_id", row=Item, description="An item.")


def _moves(turn: Turn) -> list[tuple[str, Any]] | str:
    done = sum(1 for name, _ in turn.calls if name == "lookup")
    return [("lookup", {"item_id": f"i{done}"})] if done < int(turn.brief) else "done"


_ask = scripted(_moves)
agent_model = model("bench.agent", _ask, version="1")


def _agent_answer(request: dict[str, Any]) -> dict[str, Any]:
    content = _ask(request)
    called = any(b["type"] == "tool_use" for b in content)
    return {"content": content, "stop_reason": "tool_use" if called else "end_turn", "usage": {}}


cursor_wf = Workflow("bench_cursor")


@cursor_wf.run
async def page_through(ctx: Ctx, inp: dict) -> int:
    pages = ctx.loop("pages", init=Cursor())
    async for it in pages:
        n = await ctx.observe(next_page, it.state.n)
        if inp.get("commit"):
            ctx.commit(note, Note(case=ctx.key, page=it.state.n))
        it.state = Cursor(n=n)
        if n >= inp["pages"]:
            it.stop()
    return ctx.end(pages.state.n)


events_wf = Workflow("bench_events")


@events_wf.run
async def count_events(ctx: Ctx, _: dict) -> int:
    seen = ctx.each("items", ctx.events("item"), init=Acc())
    async for it in seen:
        it.state = Acc(count=it.state.count + 1, last=it.item)
    return seen.state.count


chat_wf = Workflow("bench_chat")


@chat_wf.run
async def converse(ctx: Ctx, _: dict) -> int:
    turns = ctx.each("turns", ctx.events("message"), init=[])
    async for turn in turns:
        history = [*turn.state, {"role": "user", "content": turn.item}]
        reply = await ctx.observe(chat_model, history)
        turn.state = [*history, {"role": "assistant", "content": reply}]
    return len(turns.state)


history_wf = Workflow("bench_history")


@history_wf.run
async def converse_history(ctx: Ctx, _: dict) -> int:
    turns = ctx.each("turns", ctx.events("message"), init=History())
    async for turn in turns:
        asked = turn.state.append({"role": "user", "content": turn.item})
        reply = await ctx.observe(chat_history_model, asked)
        turn.state = asked.append({"role": "assistant", "content": reply})
    return len(turns.state)


fold_wf = Workflow("bench_fold")


async def hop(r: ReplayCtx, i: int, state: History, hops: int) -> Continue[History] | Stop[History]:
    """One hop of an agent written as a fold: ask the model with the history so far, read the item it
    names, and add both to the history."""
    if i == hops:
        return Stop(state)
    reply = await r.observe(fold_model, state)
    item = r.rows(items, fields=("v",)).get(f"i{i}")
    return Continue(state.append({"reply": reply, "v": item.v if item else None}))


@fold_wf.run
async def fold_agent(ctx: Ctx, inp: dict) -> int:
    return len(await ctx.fold("agent", init=History(), inputs=inp["hops"], step=hop))


agent_wf = Workflow("bench_agent")


@agent_wf.run
async def decide(ctx: Ctx, inp: dict) -> str:
    tools = [Read(items, fields=("v",), name="lookup")]
    hops = inp["hops"]
    return ctx.end((await run_agent(ctx, agent_model, str(hops), name="agent", tools=tools, max_turns=hops + 2)).output)


WORKFLOWS = [cursor_wf, events_wf, chat_wf, history_wf, fold_wf, agent_wf]
ACTIONS = [note]
OBSERVABLES = [next_page, chat_model, chat_history_model, fold_model, agent_model]
VIEWS = [items]


# Meters.


@dataclass
class Meter:
    """Counters the patched functions add to. One measurement reads and resets them."""

    lock: threading.Lock = field(default_factory=threading.Lock)
    wire_bytes: int = 0
    attempts: int = 0
    hashes: int = 0
    call_hashes: int = 0
    hashed_bytes: int = 0
    transitions: int = 0
    sql: dict[str, list[int]] = field(default_factory=lambda: defaultdict(lambda: [0, 0, 0]))

    def reset(self) -> None:
        with self.lock:
            self.wire_bytes = self.attempts = self.hashes = self.call_hashes = self.hashed_bytes = 0
            self.transitions = 0
            self.sql = defaultdict(lambda: [0, 0, 0])

    def snapshot(self) -> dict[str, Any]:
        with self.lock:
            sql = {k: {"statements": v[0], "rows": v[1], "bytes": v[2]} for k, v in sorted(self.sql.items())}
            return {
                "wire_bytes": self.wire_bytes,
                "attempts": self.attempts,
                "hashes": self.hashes,
                "call_hashes": self.call_hashes,
                "hashed_bytes": self.hashed_bytes,
                "transitions": self.transitions,
                "sql_rows": sum(v["rows"] for v in sql.values()),
                "sql_bytes": sum(v["bytes"] for v in sql.values()),
                "sql": sql,
            }


METER = Meter()


def _statement(query: Any) -> str:
    text = query.decode() if isinstance(query, bytes) else str(query or "")
    text = re.sub(r"\s+", " ", text).strip()
    text = re.sub(r"\(\s*(\$\d+|%s)(\s*,\s*(\$\d+|%s))*\s*\)", "(…)", text)
    return text[:120] or "(no query text)"


def _row_bytes(rows: list[Any]) -> int:
    return sum(len(json.dumps(r, default=str)) for r in rows)


def install_meters(mode: str) -> None:
    run = _Fold._run

    def counted_run(self: _Fold, index: int, state: Any) -> Any:
        with METER.lock:
            METER.transitions += 1
        return run(self, index, state)

    _Fold._run = counted_run  # type: ignore[method-assign]
    if mode == "cold":
        _Fold._reuse = lambda *_: None  # ty: ignore[invalid-assignment]

    send = MemoryChannel.send

    def counted_send(self: MemoryChannel, data: bytes) -> None:
        with METER.lock:
            METER.wire_bytes += len(data)
        send(self, data)

    MemoryChannel.send = counted_send  # type: ignore[method-assign]

    attempt = Invocation.attempt

    def counted_attempt(self: Invocation) -> Any:
        before = self.attempts
        try:
            return attempt(self)
        finally:
            with METER.lock:
                METER.attempts += self.attempts - before

    Invocation.attempt = counted_attempt  # type: ignore[method-assign]

    hash_ = identity.identity_hash

    def counted_hash(tag: str, doc: Any) -> str:
        out = hash_(tag, doc)
        size = len(objects.encode([tag, IDENTITY_VERSION, doc]))
        with METER.lock:
            METER.hashes += 1
            METER.hashed_bytes += size
            METER.call_hashes += tag == "call"
        return out

    identity.identity_hash = counted_hash  # ty: ignore[invalid-assignment]

    object_id = objects.object_id

    def counted_object_id(value: Any) -> str:
        out = object_id(value)
        with METER.lock:
            METER.hashes += 1
            METER.hashed_bytes += len(objects.encode(value))
        return out

    objects.object_id = counted_object_id  # ty: ignore[invalid-assignment]
    history.object_id = counted_object_id  # ty: ignore[invalid-assignment]

    for name in ("fetchone", "fetchmany", "fetchall"):
        original = getattr(psycopg.AsyncCursor, name)

        def make(original: Callable[..., Any]) -> Callable[..., Any]:
            async def counted(self: Any, *args: Any, **kwargs: Any) -> Any:
                out = await original(self, *args, **kwargs)
                rows = [] if out is None else (out if isinstance(out, list) else [out])
                query = getattr(getattr(self, "_query", None), "query", None)
                with METER.lock:
                    entry = METER.sql[_statement(query)]
                    entry[0] += 1
                    entry[1] += len(rows)
                    entry[2] += _row_bytes(rows)
                return out

            return counted

        setattr(psycopg.AsyncCursor, name, make(original))


# Engines.


@contextmanager
def simulation(engine: str) -> Generator[Any]:
    if engine == "ddir":
        from mz_workflows.ddir.testing import DdirSimulation

        sim = DdirSimulation(*WORKFLOWS, actions=ACTIONS, observables=OBSERVABLES, views=VIEWS, time_scale=60_000)
    else:
        from mz_workflows.testing import Simulation

        sim = Simulation(*WORKFLOWS, actions=ACTIONS, observables=OBSERVABLES, views=VIEWS, time_scale=60_000)
    with sim:
        sim.observable(next_page).returns(lambda n: n + 1)
        sim.observable(chat_model).returns(lambda history: "a" * TEXT)
        sim.observable(agent_model).returns(_agent_answer)
        yield sim


def engine_state(sim: Any) -> dict[str, Any]:
    if hasattr(sim, "_query"):
        tables = sorted(
            r[0]
            for r in sim._query(
                "SELECT t.name FROM mz_tables t JOIN mz_schemas s ON s.id = t.schema_id "
                "JOIN mz_databases d ON d.id = s.database_id WHERE s.name = 'agents' AND d.name = current_database()"
            )
        )
        sizes: dict[str, int] = {}
        for table in tables:
            buf = io.BytesIO()
            stmt = f"COPY (SELECT * FROM agents.{ident(table)}) TO STDOUT"
            with sim._lock, sim.conn.cursor().copy(stmt) as copy:
                for chunk in copy:
                    buf.write(chunk)
            sizes[table] = buf.tell()
        ((intents,),) = sim._query("SELECT count(*) FROM intents")
        return {"table_bytes": sizes, "table_bytes_total": sum(sizes.values()), "intent_rows": intents}
    names = sim.runtime.engine.names
    return {"interned_bytes": sum(len(v.encode()) for v in names._values.values())}


# Series. Each runs one measurement on `sim` and returns extra fields.


def run_cursor(sim: Any, size: int, commit: bool = False) -> dict[str, Any]:
    sim.start(cursor_wf, "c", {"pages": size, "commit": commit})
    sim.settle(timeout=_timeout(size))
    _check(sim.output(cursor_wf, "c") == size, f"cursor ended at {sim.output(cursor_wf, 'c')}, not {size}")
    return {}


def run_events(sim: Any, size: int) -> dict[str, Any]:
    sim.start(events_wf, "c", {})
    sim.settle()
    for i in range(size):
        sim.send(events_wf, "c", "item", f"{i:06d}")
        sim.settle()
    last = sim.output(events_wf, "c", scope=f"each:items:{size - 1}")
    _check(last is not None and last["count"] == size, f"the last iteration left {last}")
    return {}


def run_conversation(sim: Any, size: int) -> dict[str, Any]:
    sim.start(chat_wf, "c", {})
    sim.settle()
    for i in range(size):
        sim.send(chat_wf, "c", "message", f"{i:06d}".ljust(TEXT, "m"))
        sim.settle()
    calls = len(sim.observable(chat_model).calls())
    _check(calls == size, f"the model was asked {calls} times for {size} messages")
    return {"model_calls": calls}


def run_history(sim: Any, size: int) -> dict[str, Any]:
    sim.start(history_wf, "c", {})
    sim.settle()
    for i in range(size):
        sim.send(history_wf, "c", "message", f"{i:06d}".ljust(TEXT, "m"))
        sim.settle()
    calls = sim.observable(chat_history_model).calls()
    _check(len(calls) == size, f"the model was asked {len(calls)} times for {size} messages")
    _check(len(calls[-1][0]) == 2 * size - 1, "the model was not given the whole history")
    _check(sim.output(history_wf, "c") == 2 * size, "the history does not hold every message")
    return {"model_calls": len(calls)}


def run_fold_agent(sim: Any, size: int) -> dict[str, Any]:
    table = sim.table(items)
    for i in range(size):
        table.insert(Item(item_id=f"i{i}", v=i))
    sim.start(fold_wf, "c", {"hops": size})
    sim.settle(timeout=_timeout(size))
    calls = sim.observable(fold_model).calls()
    _check(sim.output(fold_wf, "c") == size, f"the fold decided {sim.output(fold_wf, 'c')!r}")
    _check(len(calls) == size, f"the model was asked {len(calls)} times for {size} hops")
    _check(len(calls[-1][0]) == size - 1, "the model was not given the whole history")
    return {"model_calls": len(calls)}


def run_agent_series(sim: Any, size: int) -> dict[str, Any]:
    table = sim.table(items)
    for i in range(size):
        table.insert(Item(item_id=f"i{i}", v=i))
    sim.start(agent_wf, "c", {"hops": size})
    sim.settle(timeout=_timeout(size))
    calls = len(sim.observable(agent_model).calls())
    _check(sim.output(agent_wf, "c") == "done", f"the agent decided {sim.output(agent_wf, 'c')!r}")
    _check(calls == size + 1, f"the model was asked {calls} times for {size} hops")
    return {"model_calls": calls}


def run_fanout(sim: Any, size: int) -> dict[str, Any]:
    for i in range(size):
        sim.start(cursor_wf, f"other-{i}", {"pages": FANOUT_PAGES, "commit": True})
    sim.settle(timeout=_timeout(size * FANOUT_PAGES))
    METER.reset()
    sim.start(cursor_wf, "c", {"pages": FANOUT_PAGES, "commit": True})
    sim.settle()
    _check(sim.output(cursor_wf, "c") == FANOUT_PAGES, "the measured case did not finish")
    return {}


SERIES: dict[str, Callable[[Any, int], dict[str, Any]]] = {
    "cursor": run_cursor,
    "cursor_commit": lambda sim, size: run_cursor(sim, size, commit=True),
    "events": run_events,
    "conversation": run_conversation,
    "history": run_history,
    "fold_agent": run_fold_agent,
    "agent": run_agent_series,
    "fanout": run_fanout,
}


def _check(ok: bool, problem: str) -> None:
    """Refuses a measurement whose series did not do its work: its numbers would describe something else."""
    if not ok:
        raise RuntimeError(problem)


def _timeout(units: int) -> Any:
    from datetime import timedelta

    return timedelta(seconds=max(60, units * 2))


def measure(engine: str, series: str, size: int, repeat: int, settings: dict[str, Any]) -> dict[str, Any]:
    with simulation(engine) as sim:
        METER.reset()
        sent_before = sim.sent("invoke")
        started = time.monotonic()
        extra = SERIES[series](sim, size)
        seconds = time.monotonic() - started
        row: dict[str, Any] = {
            "series": series,
            "engine": engine,
            "mode": settings["mode"],
            "size": size,
            "repeat": repeat,
            "seconds": round(seconds, 3),
            "invokes": sim.sent("invoke") - sent_before,
            **METER.snapshot(),
            **engine_state(sim),
            **extra,
        }
    row.update(settings)
    return row


GROWTH = ["wire_bytes", "attempts", "transitions", "call_hashes", "hashed_bytes", "sql_rows", "sql_bytes",
          "table_bytes_total", "interned_bytes", "seconds"]  # fmt: skip


def summarize(rows: list[dict[str, Any]]) -> None:
    """Prints, per series and engine, each metric's median at each size and its ratio per doubling."""
    groups: dict[tuple[str, str], dict[int, list[dict[str, Any]]]] = defaultdict(lambda: defaultdict(list))
    for r in rows:
        groups[(r["series"], r["engine"])][r["size"]].append(r)
    for (series, engine), by_size in groups.items():
        sizes = sorted(by_size)
        print(f"\n{series} on {engine}")
        print(f"{'metric':<18}" + "".join(f"{s:>14}" for s in sizes))
        for metric in GROWTH:
            medians = []
            for s in sizes:
                vals = sorted(r[metric] for r in by_size[s] if r.get(metric) is not None)
                medians.append(vals[len(vals) // 2] if vals else None)
            if all(m is None for m in medians):
                continue
            line = f"{metric:<18}"
            for i, m in enumerate(medians):
                ratio = ""
                if i and m is not None and medians[i - 1]:
                    ratio = f" x{m / medians[i - 1]:.2f}"
                line += f"{str(m) + ratio:>14}"
            print(line)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--engine", choices=["materialize", "ddir"], default="materialize")
    parser.add_argument("--mode", choices=["cold", "incremental"], default="cold")
    parser.add_argument("--series", default=",".join(SERIES))
    parser.add_argument("--sizes", default="16,32,64")
    parser.add_argument("--repeat", type=int, default=1)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    series = args.series.split(",")
    unknown = [s for s in series if s not in SERIES]
    if unknown:
        parser.error(f"unknown series {unknown}; choose from {list(SERIES)}")
    sizes = [int(s) for s in args.sizes.split(",")]
    revision = subprocess.run(["git", "rev-parse", "--short", "HEAD"], capture_output=True, text=True).stdout.strip()
    settings = {
        "mode": args.mode,
        "revision": revision,
        "python": platform.python_version(),
        "materialize_url": os.environ.get("MZ_URL", "default") if args.engine == "materialize" else None,
    }
    install_meters(args.mode)
    rows: list[dict[str, Any]] = []
    out = args.output.open("a") if args.output else None
    try:
        for s in series:
            for size in sizes:
                for r in range(args.repeat):
                    row = measure(args.engine, s, size, r, settings)
                    rows.append(row)
                    print(f"{s} size={size} repeat={r}: {row['seconds']}s", file=sys.stderr)
                    if out:
                        out.write(json.dumps(row) + "\n")
                        out.flush()
    finally:
        if out:
            out.close()
    summarize(rows)


if __name__ == "__main__":
    main()
