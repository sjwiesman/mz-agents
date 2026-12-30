"""Race bounded cleanup with publications and track retention of worker snapshots."""

from random import Random
from typing import cast
from unittest.mock import patch

import psycopg
import pytest

from mz_workflows_runtime.engine import LOOKUPS, Engine
from mz_workflows_runtime.maintenance import retire_mirror

from .clock import Direct, execute
from .generate import explore
from .run import World


class Page(list):
    async def fetchall(self):
        return self


class Mirror:
    """Deliver the recorded publications in order, including between selection and retirement."""

    def __init__(self, versions, blind, rng):
        self.pending = list(reversed(versions))
        self.rows = []
        self.heads = {}
        self.blind = blind
        self.rng = rng
        self.probes = 0

    def publish(self):
        for _ in range(min(len(self.pending), self.rng.randint(1, 5))):
            row = self.pending.pop()
            self.rows.append(row)
            self.heads[row[:3]] = max(row, self.heads.get(row[:3], row), key=lambda r: r[3])

    async def execute(self, query, params: tuple = ()):
        if isinstance(query, str):
            if query.startswith("EXPLAIN"):
                self.probes += 1
                if not self.blind:
                    raise psycopg.errors.UndefinedFunction()
                return
            assert query == "SELECT * FROM obsolete LIMIT %s"
            stale = [row for row in self.rows if row[3] < self.heads[row[:3]][3]]
            self.rng.shuffle(stale)
            page = Page(stale[: params[0]])
            self.publish()
            return page
        sql = query.as_string()
        assert sql.count("%s") == len(params)
        if self.blind:
            assert sql.startswith("INSERT INTO mirror") and "repeat_row(-1)" in sql
            width = 15
        else:
            assert sql.startswith("DELETE FROM mirror WHERE (kind,workflow,row_key,epoch) IN")
            width = 4
        for i in range(0, len(params), width):
            target = tuple(params[i : i + width])
            [victim] = [row for row in self.rows if row[:width] == target]
            assert victim[3] < self.heads[victim[:3]][3]
            self.rows.remove(victim)

    async def drain(self):
        total = len(self.pending)
        retired = 0
        db = cast(psycopg.AsyncConnection, self)
        for _ in range(total + 2):
            self.publish()
            limit = self.rng.randint(1, 7)
            n = await retire_mirror(db, limit)
            assert 0 <= n <= limit
            retired += n
            assert len(self.rows) + len(self.pending) + retired == total
            assert all(head in self.rows for head in self.heads.values())
            if not self.pending and len(self.rows) == len(self.heads):
                break
        assert await retire_mirror(db, 1) == 0
        assert self.probes == 1
        assert retired > 0 and len(self.rows) == len(self.heads)


# Some seeds, such as 0, replace no answer, and then nothing can retire.
@pytest.mark.parametrize("seed", [*range(1, 8), 16])
def test_retention(seed):
    family = ("timers", "graph", "accounting", "decisions")[seed % 4]
    plan = explore(seed, family)
    floors = dict.fromkeys(LOOKUPS, 0)
    finish, request = Engine.finish, Direct.request

    async def traced(db, command, **kwargs):
        result = await request(db, command, **kwargs)
        for line in command.splitlines():
            if line.startswith("trim mw::"):
                _, relation, stamp = line.split()
                name = relation.removeprefix("mw::")
                if name in floors:
                    assert floors[name] <= int(stamp)
                    floors[name] = int(stamp)
        return result

    async def checked(engine, cut, reports):
        await finish(engine, cut, reports)
        pinned = [report.oldest for report in reports if report.oldest is not None]
        # A trim beyond a live pin loses its snapshot. A floor that fails to
        # advance after release keeps unnecessary versions indefinitely.
        assert set(floors.values()) == {min(pinned, default=cut.time)}

    async def simulate():
        world = World(plan, None)
        with patch.object(Engine, "finish", checked), patch.object(Direct, "request", traced):
            result = await world.run()
        assert not result.broken, result.broken
        assert all(floors.values())
        for blind in (True, False):
            mirror = Mirror(world.db.versions, blind, Random(seed))
            await mirror.drain()
            assert mirror.heads == world.db.heads

    execute(simulate)
