"""Write the specification of an app to a file, and print its fingerprint.

    python -m mz_workflows.sdk.build my_app:app --out app.pb

This imports the app, so it runs where the code of the app is installed. It needs no database.
"""

import argparse
from importlib import import_module
from pathlib import Path

from mz_workflows.sdk.app import App
from mz_workflows_contracts import application_id


def main() -> None:
    parser = argparse.ArgumentParser(prog="python -m mz_workflows.sdk.build")
    parser.add_argument("app", help="Python module:attribute")
    parser.add_argument("--out", type=Path, required=True, help="The file to write")
    opts = parser.parse_args()
    module, _, attr = opts.app.partition(":")
    app = getattr(import_module(module), attr or "app")
    if not isinstance(app, App):
        parser.error("expected an App")
    try:
        raw = app.build_artifact()
    except ValueError as exc:
        parser.error(str(exc))
    opts.out.write_bytes(raw)
    print(application_id(raw))


if __name__ == "__main__":
    main()
