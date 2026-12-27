"""Build the artifact of a Python application, or serve its functions to a runtime.

Both commands import the application, so they run where its code is installed. Neither needs a database.
"""

import argparse
import os
import sys
from importlib import import_module
from pathlib import Path

from mz_workflows.sdk.app import App
from mz_workflows.sdk.process import MAX_WORKERS
from mz_workflows.sdk.worker import serve_until_stopped
from mz_workflows_contracts import application_id


def call_budget(text: str) -> int:
    """The range that serve accepts, checked before the application is imported."""
    try:
        calls = int(text)
    except ValueError:
        calls = -1
    if not 0 <= calls <= 1024:
        raise argparse.ArgumentTypeError(f"expected a number from 0 to 1024, not {text}")
    return calls


def worker_count(text: str) -> int:
    count = int(text) if text.isdecimal() else 0
    if not 1 <= count <= MAX_WORKERS:
        raise argparse.ArgumentTypeError(f"expected a number from 1 to {MAX_WORKERS}, not {text}")
    return count


def main() -> None:
    parser = argparse.ArgumentParser(prog="mz-workflows-sdk")
    target = argparse.ArgumentParser(add_help=False)
    target.add_argument("app", help="Python module:attribute of the App. The attribute defaults to app")
    actions = parser.add_subparsers(dest="command", required=True)
    command = actions.add_parser("build", parents=[target], help="Write the artifact and print its fingerprint")
    command.add_argument("--out", type=Path, required=True, help="The file to write")
    command = actions.add_parser("serve", parents=[target], help="Run a worker process for a runtime")
    command.add_argument(
        "--connect",
        default="ws://127.0.0.1:8888/connect",
        help="The address that mz-workflows run printed (default: %(default)s)",
    )
    command.add_argument(
        "--workers",
        type=worker_count,
        default=1,
        metavar="N",
        help="The jobs that this process runs at once, each in a thread of its own (default: %(default)s)",
    )
    command.add_argument(
        "--call-budget",
        type=call_budget,
        default=128,
        metavar="CALLS",
        help="The nested calls without a stored answer that one job can run, from 0 to 1024 (default: %(default)s)",
    )
    command.add_argument(
        "--code",
        help="What identifies this version of the code, such as a commit. All workers of one build must agree "
        "(default: a hash of the files that define the handlers)",
    )
    opts = parser.parse_args()
    # A console script has its own directory on the import path, where python -m has the working directory.
    sys.path.insert(0, os.getcwd())
    module, _, attr = opts.app.partition(":")
    app = getattr(import_module(module), attr or "app")
    if not isinstance(app, App):
        parser.error("expected an App")
    if opts.command == "serve":
        serve_until_stopped(app, opts.connect, workers=opts.workers, batch_size=opts.call_budget, code=opts.code)
        return
    try:
        raw = app.build_artifact()
    except ValueError as exc:
        parser.error(str(exc))
    opts.out.write_bytes(raw)
    print(application_id(raw))


if __name__ == "__main__":
    main()
