"""A fresh installation through the public CLI, with two separate Python processes."""

import asyncio
import sys
from contextlib import asynccontextmanager

from psycopg.conninfo import make_conninfo

from tests.ddir.test_quote import OUTPUT, quotes, setup, wait
from tests.reference.db import scratch

app = quotes([])
TARGET = "tests.ddir.test_cli:app"


@asynccontextmanager
async def command(*args):
    process = await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "mz_workflows.cli",
        *args,
        stdout=asyncio.subprocess.PIPE,
    )
    try:
        yield process
    finally:
        if process.returncode is None:
            process.terminate()
        await process.wait()


def test_quote_cli(mz):
    async def run():
        with scratch(mz) as db:
            setup(db)
            url = make_conninfo(mz, dbname=db.info.dbname)
            async with asyncio.timeout(45):
                async with command("install", TARGET, "--url", url) as install:
                    assert await install.wait() == 0
                async with command("run", TARGET, "--port", "0", "--url", url) as runtime:
                    assert runtime.stdout
                    address = (await runtime.stdout.readline()).decode().strip()
                    assert address.startswith("ws://")
                    async with command("serve", TARGET, "--connect", address):
                        await wait(db, OUTPUT, [("A17", 12)])
                        db.execute("UPDATE app.rates SET price=5 WHERE zone='West'")
                        await wait(db, OUTPUT, [("A17", 15)])
                        [(n,)] = db.execute("SELECT count(*) FROM mw.obsolete").fetchall()
                        assert n > 0
                        async with command("maintain", "--limit", "1", "--url", url) as maintenance:
                            assert await maintenance.wait() == 0
                        await wait(db, "SELECT count(*) FROM mw.obsolete", [(0,)])
                        await wait(db, OUTPUT, [("A17", 15)])

    asyncio.run(run())
