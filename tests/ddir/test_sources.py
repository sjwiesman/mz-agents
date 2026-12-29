"""A DDIR runtime reads the relations of an application itself. Its program must see what the SQL of inputs.sql makes.

Both adapters get the same random rows, with everything that a column can hold: nulls, numbers out of range, text that
looks like a number, repeated keys and pages that are not lists.
"""

import asyncio
import json
from collections import Counter
from random import Random
from typing import LiteralString, cast

import pytest
from pydantic import BaseModel

from mz_workflows import Live
from mz_workflows_runtime.codec import Update
from mz_workflows_runtime.deployment import install
from mz_workflows_runtime.host import parse
from mz_workflows_runtime.inputs import source_change
from mz_workflows_runtime.programs import source
from mz_workflows_runtime.registry import load
from mz_workflows_runtime.server import server
from mz_workflows_runtime.sources import Translator, attach, label, sources
from tests.host import relations, shaped, spell
from tests.reference.db import scratch
from tests.sdk.test_finalize import application, contract

CHANNELS = {"blocked_sources": "blocked", "rows": "source_rows", "facts": "facts_in", "labels": "labels"}
PROGRAM = (
    source("types")
    + """
input rows as source_rows : (RowKey, Json);
input blocked_sources as raw_blocked_sources : (Text, ());
input facts as facts_in : (RowKey, (Text, int));
input labels : (RowKey, (Text, Json));
input constants : (Text, int);
output seen_blocked = raw_blocked_sources | distinct;
output seen_source_rows = source_rows;
output seen_facts_in = facts_in;
output seen_labels = labels;
"""
)


class Vote(BaseModel):
    id: str
    outcome: str
    note: str | None


class Item(BaseModel):
    units: Live
    price: Live
    other: int


def example():
    app, _ = application(contract)
    items = app.view("app.inventory", "id", Item, readiness="app.loaded")
    app.pool("stock", over=items, limit="units", price="price")
    # Names with other characters, and two that differ only in where the dot is.
    app.view("app.Votes_x", "id", Vote)
    app.view("app_votes.x", "id", Vote, readiness="app.loaded")
    return app


def fill(db, random: Random):
    numbers = [
        *("0", "-1", "5", "-0", "7.0", "1.5", "1e3", "1e-7", "1000000000000000", "1000000000000001"),
        *(
            "-1000000000000000",
            "-1000000000000001",
            "99999999999999999999",
            "true",
            "null",
            '"5"',
            '"1-2"',
            "[1]",
            None,
        ),
    ]
    lists = ['[{"id":"x"}, {}, {"id":2}]', "[]", "{}", "null", None, '[{"id":"a"}, {"id":"a"}]', '["x", null]', "3"]
    texts = ["plain", 'a "quoted" \\ one', "é\n\t", "", "null", "-", None]
    keys = ["a", "b", "c d", 'q"', "-1", ""] + ([None] if random.random() < 0.3 else [])
    for _ in range(random.randint(0, 25)):
        key = random.choice(keys)
        db.execute(
            "INSERT INTO app.inventory VALUES (%s, %s, %s, %s)",
            (key, random.choice(numbers), random.choice(numbers), random.choice([None, 0, -(2**63), 2**63 - 1])),
        )
        db.execute("INSERT INTO app.pages VALUES (%s, %s)", (key, random.choice(lists)))
        for table in ('app."Votes_x"', "app_votes.x"):
            query = f"INSERT INTO {table} VALUES (%s, %s, %s)"
            db.execute(query, (key, random.choice(texts), random.choice(texts)))
    readiness: list[list[bool | None]] = [[], [True], [True], [True], [False], [None], [True, True]]
    for ready in random.choice(readiness):
        db.execute("INSERT INTO app.loaded VALUES (%s)", (ready,))


@pytest.mark.parametrize("seed", range(6))
def test_both_adapters_agree(mz, seed):
    app = example()
    deployed = load(app.build_artifact())
    found = sources(deployed)
    with scratch(mz) as db:
        db.execute("CREATE SCHEMA app")
        db.execute("CREATE SCHEMA app_votes")
        db.execute("CREATE TABLE app.pages(symbol text, orders jsonb)")
        db.execute("CREATE TABLE app.inventory(id text, units jsonb, price jsonb, other bigint)")
        db.execute("CREATE TABLE app.loaded(ready boolean)")
        db.execute('CREATE TABLE app."Votes_x"(id text, outcome text, note text)')
        db.execute("CREATE TABLE app_votes.x(id text, outcome text, note text)")
        install(db, app.build_artifact())
        fill(db, Random(seed))
        events = db.execute("SELECT * FROM mw.source_events").fetchall()
        rows = [
            (name, shaped(found[name].shape, json.loads(cells)))
            for name, cells in db.execute(cast(LiteralString, relations(found))).fetchall()
        ]

    expected: dict[str, Counter] = {name: Counter() for name in (*CHANNELS, "members")}
    for channel, name, *rest in events:
        if name and (channel in expected):
            into, row = source_change(1, channel, name, *rest)
            expected[into][row.key, row.value] += 1
    # A source is blocked or not. How many reasons there are makes no difference.
    expected["blocked_sources"] = Counter(set(expected["blocked_sources"]))
    # An engine on a runtime takes every column with whole numbers, because rules can change with a build.
    assert not any("other" in value[0] for _, value in expected["facts"])

    async def run():
        program = attach(PROGRAM, deployed)
        inputs = ("rows", "blocked_sources", "facts", "labels", "constants")
        seen: dict[str, Counter] = {}
        async with server(program, (*inputs, *(name for name in found if name != "retries"))) as ddir:
            tails = {name: await ddir.tail(f"seen_{output}") for name, output in CHANNELS.items()}
            feeds = [f"feed mw {n} {spell(k)} val={spell(v)} diff=1 time=5" for n, (k, v) in rows if n != "retries"]
            await ddir.request("\n".join(["open", *feeds, "shut"]))
            await ddir.advance([("constants", Update("", 1))], 5)
            for name, tail in tails.items():
                seen[name] = Counter({(row.key, row.value): row.diff for row in tail.drain(5)})
        return seen

    seen = asyncio.run(run())
    seen["facts"] = Counter({(k, v): n for (k, v), n in seen["facts"].items() if ".other/" not in v[0]})
    changes = Counter((name, Update(parse(spell(key)), parse(spell(value)))) for name, (key, value) in rows)
    cut = Translator(deployed).cut(5, changes)
    seen["members"] = Counter()
    for name, row in cut.rows:
        if name == "members":
            seen["members"][row.key, row.value] += row.diff
    for name, content in expected.items():
        assert seen[name] == content, (name, seen[name] - content, content - seen[name])


def test_names_of_inputs():
    names = [label("view", name) for name in ("a.b_c", "a_b.c", "a.B", "a.b", "a.b c", "a.é")]
    assert len(set(names)) == len(names)
    assert all(name.isascii() and name.isidentifier() for name in names)
