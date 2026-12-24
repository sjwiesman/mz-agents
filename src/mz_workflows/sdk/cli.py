"""Build the artifact of a Python application, or serve its functions to a runtime.

Both commands import the application, so they run where its code is installed. Neither needs a database.
"""

import argparse
import asyncio
import os
import sys
from importlib import import_module
from pathlib import Path

from mz_workflows.sdk.app import App
from mz_workflows.sdk.worker import serve
from mz_workflows_contracts import application_id


def main() -> None:
    parser = argparse.ArgumentParser(prog="mz-workflows-sdk")
    target = argparse.ArgumentParser(add_help=False)
    target.add_argument("app", help="Python module:attribute of the App. The attribute defaults to app")
    actions = parser.add_subparsers(dest="command", required=True)
    command = actions.add_parser("build", parents=[target], help="Write the artifact and print its fingerprint")
    command.add_argument("--out", type=Path, required=True, help="The file to write")
    command = actions.add_parser("serve", parents=[target], help="Connect a worker to a runtime")
    command.add_argument(
        "--connect",
        default="ws://127.0.0.1:8888/connect",
        help="The address that mz-workflows run printed (default: %(default)s)",
    )
    opts = parser.parse_args()
    # A console script has its own directory on the import path, where python -m has the working directory.
    sys.path.insert(0, os.getcwd())
    module, _, attr = opts.app.partition(":")
    app = getattr(import_module(module), attr or "app")
    if not isinstance(app, App):
        parser.error("expected an App")
    if opts.command == "serve":
        asyncio.run(serve(app, opts.connect))
        return
    try:
        raw = app.build_artifact()
    except ValueError as exc:
        parser.error(str(exc))
    opts.out.write_bytes(raw)
    print(application_id(raw))


if __name__ == "__main__":
    main()
