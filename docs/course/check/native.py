"""Run a lesson on the native runtime and a real Materialize, and report the views at each time.

    uv run python docs/course/check/native.py lesson.json

A lesson with timers or windows needs real time to pass, so this covers lessons without them.
"""

import asyncio
import json
import sys
import typing
from contextlib import nullcontext
from itertools import count
from pathlib import Path
from types import ModuleType

from psycopg import sql

sys.path[:0] = [str(Path(__file__).parents[3]), str(Path(__file__).parents[1] / "host")]

import host as page  # noqa: E402

from examples.sandbox import sandbox  # noqa: E402
from mz_workflows import App  # noqa: E402

TYPES = {int: "bigint", bool: "boolean", str: "text", float: "double precision"}
COLUMNS = {
    "decision_status": "workflow, row_key, last_value, valid",
    "final_outputs": "workflow, row_key, value",
    "pending_decisions": "workflow, row_key, proposed AS value",
    "pool_balances": "pool, pool_key, pool_limit::bigint, used::bigint, held::bigint, available::bigint",
    "counter_values": "counter, counter_key, n",
    "unknown_outcomes": "owner, action, action_key, target::text, reason",
}


def column(name: str, annotation) -> sql.Composable:
    kinds = [a for a in (typing.get_args(annotation) or (annotation,)) if a is not type(None)]
    kind = TYPES.get(kinds[0], "bigint" if "Live" in str(annotation) else "jsonb")
    source = sql.SQL("payload->{}" if kind == "jsonb" else "payload->>{}").format(sql.Literal(name))
    return sql.SQL("({})::{} AS {}").format(source, sql.SQL(kind), sql.Identifier(name))


async def run(program: str, log: str, end: int = 0, workers: int = 2, **_) -> list[dict]:
    module = sys.modules["lesson"] = ModuleType("lesson")
    exec(compile(program, "lesson.py", "exec"), module.__dict__)
    app = next(value for value in vars(module).values() if isinstance(value, App))

    def setup(db):
        for name, view in app.views.items():
            schema, short = name.split(".")
            table, target = sql.Identifier(schema, f"{short}_rows"), sql.Identifier(schema, short)
            fields = sql.SQL(", ").join(column(k, f.annotation) for k, f in view.model.model_fields.items())
            db.execute(sql.SQL("CREATE TABLE {} (k text, rev bigint, payload jsonb)").format(table))
            # A transaction can only insert, so the newest revision of a key wins and a null removes it.
            latest = sql.SQL("SELECT DISTINCT ON (k) * FROM {} ORDER BY k, rev DESC").format(table)
            query = sql.SQL("CREATE VIEW {} AS SELECT {} FROM ({}) latest WHERE payload IS NOT NULL")
            db.execute(query.format(target, fields, latest))

    times = []
    revisions = count(1)
    async with sandbox(app, setup, workers=workers) as demo:

        class Target:
            """The part of the page host that the log parser calls."""

            views: typing.ClassVar = {name.rpartition(".")[2]: view for name, view in app.views.items()}

            def set_row(self, view, key, row):
                schema, short = view.name.split(".")
                table = sql.Identifier(schema, f"{short}_rows")
                payload = None if row is None else json.dumps(row)
                query = sql.SQL("INSERT INTO {} VALUES ({}, {}, {}::jsonb)")
                values = map(sql.Literal, (key, next(revisions), payload))
                demo.db.execute(query.format(table, *values))

        target: typing.Any = Target()
        target.app = app
        steps = list(page.parse(target, log))
        for time in range(max([end, *(at for at, _, _ in steps)]) + 1):
            due = [change for at, _, change in steps if at == time]
            with demo.db.transaction() if due else nullcontext():
                for change in due:
                    change()
            await demo.drain.wait()
            now = {}
            for view, columns in COLUMNS.items():
                cursor = demo.db.execute(typing.cast(typing.Any, f"SELECT {columns} FROM mw.{view} ORDER BY 1, 2, 3"))
                names = [c.name for c in cursor.description or ()]
                now[view] = [dict(zip(names, row, strict=True)) for row in cursor.fetchall()]
            times.append(now)
    return times


if __name__ == "__main__":
    lesson = json.loads(Path(sys.argv[1]).read_text())
    print(json.dumps(asyncio.run(run(**lesson))))
