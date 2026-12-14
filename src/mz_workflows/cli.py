"""Install an application, run a Materialize runtime, or serve its Python functions."""

import argparse
import asyncio
import os
from importlib import import_module

import psycopg

from mz_workflows import App
from mz_workflows.runtime.certification import recover_abandoned
from mz_workflows.runtime.engine import connect, listen
from mz_workflows.runtime.install import install
from mz_workflows.runtime.maintenance import maintain
from mz_workflows.sdk.worker import serve

DEFAULT_URL = "postgresql://materialize@localhost:16875/materialize"


async def run(app: App, url: str, port: int, workers: int) -> None:
    async with listen(app, url, port=port, workers=workers) as address:
        print(address, flush=True)
        await asyncio.Event().wait()


async def cleanup(url: str, limit: int) -> None:
    async with await connect(url) as db:
        while await maintain(db, limit=limit):
            pass


async def recover(url: str, ticket: str) -> None:
    async with await connect(url) as db:
        released = await recover_abandoned(db, ticket)
        print("Released abandoned ticket" if released else "Ticket is already absent")


def main() -> None:
    parser = argparse.ArgumentParser(prog="mz-workflows")
    actions = parser.add_subparsers(dest="command", required=True)
    for name in ("install", "run", "serve"):
        command = actions.add_parser(name)
        command.add_argument("app", help="Python module:attribute")
        if name == "serve":
            command.add_argument("--connect", default="ws://127.0.0.1:8888/connect")
        else:
            command.add_argument("--url", default=os.getenv("MZ_URL", DEFAULT_URL))
            if name == "run":
                command.add_argument("--port", type=int, default=8888)
                command.add_argument("--workers", type=int, default=1, help="Maximum active worker connections")
    command = actions.add_parser(
        "recover",
        help="Release a named abandoned ticket offline",
        description="Stop all writers and drain their database sessions first. Releasing a live ticket is unsafe.",
    )
    command.add_argument("ticket", help="Exact ticket from mw.outstanding")
    command.add_argument("--url", default=os.getenv("MZ_URL", DEFAULT_URL))
    command = actions.add_parser("maintain", help="Reclaim unreachable history in certified batches")
    command.add_argument("--url", default=os.getenv("MZ_URL", DEFAULT_URL))
    command.add_argument("--limit", type=int, default=128)
    opts = parser.parse_args()
    if opts.command == "recover":
        asyncio.run(recover(opts.url, opts.ticket))
        return
    if opts.command == "maintain":
        asyncio.run(cleanup(opts.url, opts.limit))
        return
    module, _, attr = opts.app.partition(":")
    app = getattr(import_module(module), attr or "app")
    if not isinstance(app, App):
        parser.error("expected an App")
    if opts.command == "install":
        with psycopg.connect(opts.url, autocommit=True) as conn:
            install(conn, app)
    elif opts.command == "run":
        asyncio.run(run(app, opts.url, opts.port, opts.workers))
    else:
        asyncio.run(serve(app, opts.connect))


if __name__ == "__main__":
    main()
