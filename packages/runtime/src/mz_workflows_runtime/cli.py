"""Install a built application, run its DDIR runtime, switch between its builds, or reclaim mirror rows.

No command imports application code. mz-workflows-sdk builds the artifact and serves the functions.
"""

import argparse
import asyncio
import os
import sys
import time
from contextlib import AbstractAsyncContextManager
from pathlib import Path

import psycopg

from mz_workflows_runtime.deployment import DeployError, activate, connected, create_runtime, deploy, install, publish
from mz_workflows_runtime.engine import Effect
from mz_workflows_runtime.listener import WORKERS, SessionError, listen, resume
from mz_workflows_runtime.maintenance import can_retract, maintain
from mz_workflows_runtime.prefix import connect
from mz_workflows_runtime.replay import Fingerprint, replay
from mz_workflows_runtime.server import ServerError

DEFAULT_URL = "postgresql://materialize@localhost:16875/materialize"


def allow_connections(workers: int) -> None:
    """Let this process have as many files open as its workers need.

    Every connection is an open file, and the system often allows a process only 256 or 1,024 of them. A process may
    raise its own soft limit up to the hard one. Past the limit, new workers wait in vain while the others go on.
    """
    try:
        import resource
    except ImportError:  # Windows has no such limit.
        return
    # Two builds can be connected during an upgrade. The rest is for the database, the dataflow and the journal.
    needed = 2 * workers + 64
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    if soft == resource.RLIM_INFINITY or soft >= needed:
        return
    most = needed if hard == resource.RLIM_INFINITY else min(needed, hard)
    try:
        resource.setrlimit(resource.RLIMIT_NOFILE, (most, hard))
    except (OSError, ValueError):
        most = soft
    if most < needed:
        print(
            f"warning: {workers} workers for each of two builds need {needed} open files, and the system allows "
            f"{most}. Raise the hard limit (ulimit -Hn) or lower --workers.",
            file=sys.stderr,
        )


async def run(runtime: AbstractAsyncContextManager[str]) -> None:
    async with runtime as address:
        print(address, flush=True)
        await asyncio.Event().wait()


async def rerun(path: Path, workers: int) -> None:
    fingerprint = Fingerprint()

    def see(effect: Effect, sender: int | None):
        fingerprint.see(effect, sender)
        print(effect)

    try:
        await replay(path, see, workers)
    finally:
        print(fingerprint, file=sys.stderr)


def switch(conn: psycopg.Connection, fingerprint: str, patience: float, force: bool) -> None:
    """Activate a build once it has a worker. New workers usually start just before this command."""
    end = time.monotonic() + patience
    while not force and not connected(conn, fingerprint) and time.monotonic() < end:
        time.sleep(0.5)
    activate(conn, fingerprint, force=force)


def first(error: BaseException) -> BaseException:
    while isinstance(error, BaseExceptionGroup):
        error = error.exceptions[0]
    return error


async def cleanup(url: str, limit: int) -> None:
    async with await connect(url) as db:
        query = "SELECT 1 FROM information_schema.tables WHERE table_schema = 'mw' AND table_name = 'mirror'"
        if not await (await db.execute(query)).fetchall():
            return  # The tables of a DDIR runtime hold nothing that is superseded.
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
    command.add_argument(
        "--durable",
        action="store_true",
        help="Prepare it for an engine on a DDIR runtime of Materialize. Then run create-runtime, create a "
        "container with the engine and this artifact, and run publish",
    )
    command = actions.add_parser(
        "create-runtime",
        parents=[database],
        help="Create the DDIR runtime of a durable installation. It reads the views of the application",
    )
    command.add_argument("artifact", type=Path, help="The file that was installed")
    command.add_argument("name", help="The runtime, as schema.name")
    command.add_argument("--size", required=True, help="The size of its replica")
    command = actions.add_parser(
        "publish", parents=[database], help="Create the public views over the results of a DDIR runtime"
    )
    command.add_argument(
        "--wait", type=float, default=60, help="Seconds to wait for the tables of the runtime (default: %(default)s)"
    )
    command = actions.add_parser(
        "deploy", parents=[database], help="Add another build of the installed application, and print its fingerprint"
    )
    command.add_argument("artifact", type=Path, help="The file that mz-workflows-sdk build wrote")
    command = actions.add_parser(
        "activate", parents=[database], help="Let a deployed build take over, or go back to one"
    )
    command.add_argument("fingerprint", help="What deploy printed")
    command.add_argument(
        "--wait", type=float, default=60, help="Seconds to wait for a worker of the build (default: %(default)s)"
    )
    command.add_argument(
        "--force",
        action="store_true",
        help="Activate it without a worker, and without code that can undo its open work",
    )
    command = actions.add_parser(
        "run",
        parents=[database],
        help="Run the installed application. In a container USING DDIR RUNTIME it needs no URL, and goes on where an "
        "earlier engine stopped",
    )
    command.add_argument(
        "--host", default="127.0.0.1", help="Address to listen on for workers. In a container use 0.0.0.0"
    )
    command.add_argument(
        "--port", type=int, default=8888, help="Port for workers, or 0 for any free one (default: %(default)s)"
    )
    command.add_argument(
        "--workers", type=int, default=WORKERS, help="Maximum worker connections of each build (default: %(default)s)"
    )
    command.add_argument(
        "--shards",
        type=int,
        default=1,
        help="Split the workers among this many processes, each of which can use a core. Only in a container USING "
        "DDIR RUNTIME (default: %(default)s)",
    )
    command.add_argument(
        "--allow-repeats",
        action="store_true",
        help="Run on a database that an earlier session has used. Actions that it completed can happen again",
    )
    command.add_argument(
        "--artifact",
        type=Path,
        default=os.getenv("MZ_WORKFLOWS_ARTIFACT"),
        help="The application, for an engine in a container USING DDIR RUNTIME (default: $MZ_WORKFLOWS_ARTIFACT)",
    )
    command.add_argument(
        "--journal",
        type=Path,
        help="Record every input in this new file, so that replay can repeat the session. "
        "It holds application rows and provider answers",
    )
    command.add_argument(
        "--journal-limit", type=int, default=256, help="Stop recording after this many MiB (default: %(default)s)"
    )
    command = actions.add_parser("replay", help="Run a journal again, without a database, workers or providers")
    command.add_argument("journal", type=Path, help="The file that run --journal wrote")
    command.add_argument("--dataflow-workers", type=int, default=1, help="DDIR threads (default: %(default)s)")
    command = actions.add_parser(
        "maintain", parents=[database], help="Reclaim superseded outputs and old scheduler history"
    )
    command.add_argument("--limit", type=int, default=128, help="Rows to reclaim in each batch (default: %(default)s)")
    opts = parser.parse_args()
    match opts.command:
        case "install":
            artifact = opts.artifact.read_bytes()
            with psycopg.connect(opts.url, autocommit=True) as conn:
                install(conn, artifact, durable=opts.durable)
        case "create-runtime":
            with psycopg.connect(opts.url, autocommit=True) as conn:
                create_runtime(conn, opts.artifact.read_bytes(), opts.name, opts.size)
        case "deploy" | "activate" | "publish":
            try:
                with psycopg.connect(opts.url, autocommit=True) as conn:
                    if opts.command == "publish":
                        publish(conn, patience=opts.wait)
                    elif opts.command == "deploy":
                        print(deploy(conn, opts.artifact.read_bytes()))
                    else:
                        switch(conn, opts.fingerprint, opts.wait, opts.force)
            except DeployError as error:
                sys.exit(str(error))
        case "run":
            allow_connections(opts.workers)
            if "MZ_DDIR_RUNTIME_URL" in os.environ:
                if opts.journal or opts.allow_repeats:
                    parser.error("a DDIR runtime keeps its own log and repeats nothing: --journal and --allow-repeats")
                if opts.artifact is None or not Path(opts.artifact).is_file():
                    parser.error("a DDIR runtime needs the application: --artifact or $MZ_WORKFLOWS_ARTIFACT")
                runtime = resume(
                    Path(opts.artifact).read_bytes(),
                    opts.host,
                    opts.port,
                    workers=opts.workers,
                    shards=opts.shards,
                    apart=opts.shards > 1,
                )
            else:
                if opts.shards != 1:
                    parser.error("--shards needs a DDIR runtime")
                runtime = listen(
                    opts.url,
                    opts.host,
                    opts.port,
                    workers=opts.workers,
                    allow_repeats=opts.allow_repeats,
                    journal=opts.journal,
                    journal_limit=opts.journal_limit << 20,
                )
            try:
                asyncio.run(run(runtime))
            except* (SessionError, ServerError) as group:
                sys.exit(str(first(group)))
        case "replay":
            asyncio.run(rerun(opts.journal, opts.dataflow_workers))
        case "maintain":
            asyncio.run(cleanup(opts.url, opts.limit))


if __name__ == "__main__":
    main()
