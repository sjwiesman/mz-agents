"""Research projections for warehouse handoff over the installed allocation resolver."""

import asyncio
from contextlib import asynccontextmanager

from psycopg import sql
from psycopg.conninfo import make_conninfo

from mz_workflows.runtime.install import SQL
from mz_workflows.runtime.maintenance import can_retract
from mz_workflows.runtime.prefix import connect, feed
from tests.engine.test_booking import compact
from tests.engine.test_effects import connection
from tests.engine.test_local_actions import Lab
from tests.reference import cycle
from tests.reference.db import scratch
from tests.reference.local_actions import schema
from tests.reference.stock_app import app, calls


@asynccontextmanager
async def warehouse(mz, tmp_path, *, movements=False):
    scripts = schema(tmp_path)
    scripts.remove("local_inputs.sql")
    # The posting audit reads the installed action receipts.
    scripts.insert(
        scripts.index(str(SQL / "graph.sql")), "stock_movements.sql" if movements else "reconciled_stock.sql"
    )
    with scratch(mz, *scripts) as db:
        cycle.install(db, app)
        url = make_conninfo(mz, dbname=db.info.dbname)
        async with (
            asyncio.timeout(180),
            await connect(url) as writer,
            feed(url, guarded=True) as stream,
            connection(app) as socket,
        ):
            yield Lab(db, app, writer, stream, socket, calls)


async def collect(t, table):
    """One source maintainer removes all copies of superseded rows."""
    key, types = {
        "reports": ("revision", "text int8 text int8"),
        "movements": ("posting", "text int8 text text int8"),
        "archives": ("last_posting", "text int8 int8 numeric numeric"),
    }[table]
    query = sql.SQL("SELECT * FROM {}").format(sql.Identifier("expired_" + table))
    rows = t.rows(query)
    assert rows
    target = sql.Identifier(table)
    if await can_retract(t.writer):
        fields = sql.SQL(",").join(sql.SQL("%s::{}").format(sql.Identifier(k)) for k in types.split())
        statement = sql.SQL("INSERT INTO {} SELECT {} FROM mz_catalog.repeat_row(-1)").format(target, fields)
        async with t.writer.transaction():
            await t.writer.cursor().executemany(statement, rows)
    else:
        statement = sql.SQL("DELETE FROM {} WHERE sku=%s AND {}=%s").format(target, sql.Identifier(key))
        with t.db.transaction():
            for pair in {row[:2] for row in rows}:
                t.db.execute(statement, pair)
    assert not t.rows(query)


def archive(t, rows):
    assert rows
    with t.db.transaction():
        t.db.cursor().executemany("INSERT INTO archives VALUES (%s,%s,%s,%s,%s)", rows)


def test_handoff(mz, tmp_path):
    async def run():
        async with warehouse(mz, tmp_path) as t:
            t.db.execute("INSERT INTO reports VALUES ('X',1,'net',10),('X',1,'covered',0)")
            await t.advance()
            await t.drive("a", {"X": 2})
            await t.drain()
            await t.drive("a", {"X": 2}, paid=True)
            await t.drain()
            assert t.outputs() == {"fulfill:a": "committed"}
            assert t.balances() == {"X": 8}
            await t.drive("a")
            await t.drain()
            await compact(t.writer)
            assert not t.outputs() and t.balances() == {"X": 8}

            # One unit ships, an identical report is delivered twice, then
            # the other ships. The next cart was quoted before either shipment.
            await t.drive("b", {"X": 8}, paid=True)
            await t.drain(stop_before_actions=True)
            offer = await t.request("b")
            t.db.execute("INSERT INTO reports VALUES ('X',2,'net',9),('X',2,'covered',1),('X',2,'covered',1)")
            assert t.rows("SELECT net, covered FROM balances") == [(9, 1)]
            assert t.rows("SELECT supply FROM inventory") == [(10,)]
            t.db.execute("INSERT INTO reports VALUES ('X',3,'net',8),('X',3,'covered',2)")
            await collect(t, "reports")
            await compact(t.writer)
            assert t.rows("SELECT net, covered FROM balances") == [(8, 2)]
            assert await t.send(offer) == {offer.ticket: "accept"}
            await t.drain()
            assert t.balances() == {"X": 0}

            # A late replay after source GC cannot reset the counter. A return
            # increases inventory once and leaves the cumulative posting alone.
            t.db.execute("INSERT INTO reports VALUES ('X',2,'net',9),('X',2,'covered',1)")
            t.db.execute("INSERT INTO reports VALUES ('X',4,'net',9),('X',4,'covered',2)")
            await t.advance()
            await t.drive("a", {"X": 2}, paid=True)
            await t.drain()
            await compact(t.writer)
            assert t.outputs() == {"fulfill:a": "committed", "fulfill:b": "committed"}
            assert t.balances() == {"X": 1}
            assert t.rows("SELECT count(*) FROM confirmed") == [(2,)]
            assert t.rows("SELECT count(*) FROM frozen WHERE scope='quota'") == [(1,)]

    asyncio.run(run())


def test_split_reports(mz, tmp_path):
    async def run():
        async with warehouse(mz, tmp_path) as t:
            t.db.execute("""INSERT INTO reports VALUES
                ('X',1,'net',10),('X',1,'covered',0),('Y',1,'net',3),('Y',1,'covered',0)""")
            await t.advance()
            await t.drive("a", {"X": 2}, paid=True)
            await t.drain()
            await t.drive("b", {"X": 8, "Y": 1}, paid=True)
            await t.drain(stop_before_actions=True)
            offer = await t.request("b")
            # A net-only dip would terminally refuse b. Invalidate even an
            # already prepared offer while coverage is unknown.
            t.db.execute("INSERT INTO reports VALUES ('X',2,'net',9)")
            await t.advance()
            await compact(t.writer)
            assert await t.send(offer) == {offer.ticket: "retry"}
            await t.drive("c", {"Y": 2}, paid=True)
            await t.drain()
            assert t.outputs() == {"fulfill:a": "committed", "fulfill:c": "committed"}
            assert t.balances() == {"X": None, "Y": 1}
            assert not t.rows("SELECT * FROM operations WHERE subkey='b'")
            t.db.execute("INSERT INTO reports VALUES ('X',2,'covered',1)")
            await t.advance()
            await t.drain()
            assert t.outputs()["fulfill:b"] == "committed"
            assert t.balances() == {"X": 0, "Y": 0}

            # Coverage first would invent one unit. A conflicting copy at
            # the same revision must also prevent a permanent answer.
            t.db.execute("INSERT INTO reports VALUES ('X',3,'covered',2)")
            await t.advance()
            await t.drive("d", {"X": 1}, paid=True)
            await t.drain()
            assert "fulfill:d" not in t.outputs()
            t.db.execute("INSERT INTO reports VALUES ('X',3,'net',8),('X',3,'net',9)")
            assert not t.rows("SELECT * FROM inventory WHERE sku='X'")
            # Two unrelated units were lost. Only the covered two offset usage.
            t.db.execute("INSERT INTO reports VALUES ('X',4,'net',6),('X',4,'covered',2)")
            await t.advance()
            await t.drain()
            assert t.outputs()["fulfill:d"] == "rejected"
            assert t.balances() == {"X": -2, "Y": 0}

    asyncio.run(run())


def test_postings(mz, tmp_path):
    async def run():
        async with warehouse(mz, tmp_path, movements=True) as t:
            t.db.execute("""INSERT INTO movements VALUES
                ('X',1,'other',NULL,10),('Y',1,'other',NULL,5),('Z',1,'other',NULL,6)""")
            await t.advance()
            await t.drive("a", {"X": 3, "Y": 1})
            await t.drain()
            assert not t.rows("SELECT * FROM purchased")
            await t.drive("a", {"X": 3, "Y": 1}, paid=True)
            await t.drain()
            await t.drive("a")
            await t.drain()
            await compact(t.writer)
            assert t.balances() == {"X": 7, "Y": 4, "Z": 6}
            t.db.execute("""INSERT INTO movements VALUES
                ('X',2,'ship','a',1),('X',2,'ship','a',1),('Y',2,'ship','a',1)""")
            assert t.rows("SELECT * FROM open_purchases") == [("a", "X", 2)]
            assert dict(t.rows("SELECT sku,supply FROM inventory")) == {"X": 10, "Y": 5, "Z": 6}
            assert not t.rows("SELECT * FROM archivable WHERE sku='X'")
            # The final unit is cancelled with a guarantee it cannot ship.
            # A restocked return is an independent movement. Neither can
            # resurrect the original charge. A sale elsewhere reduces Y.
            t.db.execute("""INSERT INTO movements VALUES
                ('X',3,'ship','a',1),('X',4,'void','a',1),
                ('X',5,'other',NULL,1),('Y',3,'other',NULL,-2)""")
            await t.advance()
            assert not t.rows("SELECT * FROM open_purchases")
            assert t.balances() == {"X": 9, "Y": 2, "Z": 6}
            await compact(t.writer)
            archive(t, t.rows("SELECT * FROM archivable"))
            await collect(t, "movements")
            assert not t.rows("SELECT * FROM purchased")
            assert t.rows("SELECT count(*) FROM confirmed") == [(1,)]
            # Redelivery at the original warehouse position is behind the
            # cut. A fresh sale after the cut still consumes capacity.
            t.db.execute("INSERT INTO movements VALUES ('X',2,'ship','a',1),('Y',4,'other',NULL,-1)")
            await t.advance()
            assert t.balances() == {"X": 9, "Y": 1, "Z": 6}
            pending_cut = t.rows("SELECT * FROM archivable")
            await t.drive("b", {"X": 9, "Y": 1}, paid=True)
            await t.drain()
            # A purchase after the read must survive publication of the cut.
            archive(t, pending_cut)
            await collect(t, "movements")
            await collect(t, "archives")
            assert sorted(t.rows("SELECT * FROM open_purchases")) == [("b", "X", 9), ("b", "Y", 1)]
            assert t.outputs() == {"fulfill:b": "committed"}
            assert t.balances() == {"X": 0, "Y": 0, "Z": 6}
            # A gap and a void larger than the committed quantity each
            # withhold the limit. An independent SKU stays available.
            t.db.execute("""INSERT INTO movements VALUES
                ('X',7,'other',NULL,1),('Y',5,'void','b',2)""")
            await t.advance()
            assert t.balances() == {"X": None, "Y": None, "Z": 6}
            # An archived cart, conflicting redelivery and a real cart on
            # the wrong SKU all block admission, even when net is positive.
            t.db.execute("""INSERT INTO movements VALUES
                ('X',6,'void','a',1),('Y',5,'ship','b',1),('Z',2,'ship','b',1)""")
            await t.advance()
            assert t.balances() == {"X": None, "Y": None, "Z": None}
            await t.drive("c", {"Z": 1}, paid=True)
            await t.drain()
            assert not t.rows("SELECT * FROM operations WHERE subkey='c'")

    asyncio.run(run())
