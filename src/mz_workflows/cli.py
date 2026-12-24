"""Install a built application, run its DDIR runtime, or reclaim mirror rows.

No command imports application code. mz-workflows-sdk builds the artifact and serves the functions.
"""

import argparse
import asyncio
import os
from pathlib import Path

import psycopg

from mz_workflows.runtime.deployment import install
from mz_workflows.runtime.engine import listen
from mz_workflows.runtime.maintenance import can_retract, maintain
from mz_workflows.runtime.prefix import connect

DEFAULT_URL = "postgresql://materialize@localhost:16875/materialize"


async def run(url: str, port: int, workers: int) -> None:
    async with listen(url, port=port, workers=workers) as address:
        print(address, flush=True)
        await asyncio.Event().wait()


async def cleanup(url: str, limit: int) -> None:
    async with await connect(url) as db:
        await can_retract(db)
        while await maintain(db, limit=limit):
            pass


def main() -> None:
    parser = argparse.ArgumentParser(prog="mz-workflows")
    database = argparse.ArgumentParser(add_help=False)
    # The help names the variable and not its value, which can hold a password.
    database.add_argument(
        "--url", default=os.getenv("MZ_URL", DEFAULT_URL), help=f"Materialize URL (default: $MZ_URL, or {DEFAULT_URL})"
    )
    actions = parser.add_subparsers(dest="command", required=True)
    command = actions.add_parser("install", parents=[database], help="Install an artifact into Materialize")
    command.add_argument("artifact", type=Path, help="The file that mz-workflows-sdk build wrote")
    command = actions.add_parser("run", parents=[database], help="Run the installed application")
    command.add_argument(
        "--port", type=int, default=8888, help="Port for workers, or 0 for any free one (default: %(default)s)"
    )
    command.add_argument(
        "--workers", type=int, default=1, help="Maximum active worker connections (default: %(default)s)"
    )
    command = actions.add_parser("maintain", parents=[database], help="Reclaim superseded output mirror rows")
    command.add_argument("--limit", type=int, default=128, help="Rows to reclaim in each batch (default: %(default)s)")
    opts = parser.parse_args()
    match opts.command:
        case "install":
            artifact = opts.artifact.read_bytes()
            with psycopg.connect(opts.url, autocommit=True) as conn:
                install(conn, artifact)
        case "run":
            asyncio.run(run(opts.url, opts.port, opts.workers))
        case "maintain":
            asyncio.run(cleanup(opts.url, opts.limit))


if __name__ == "__main__":
    main()
