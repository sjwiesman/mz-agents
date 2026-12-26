"""The Python worker of `check`. It serves the application whose artifact it gets.

That is the pricing example in the live check. The recorded trace belongs to a larger application, which also
declares an action.

    uv run --locked python -m tests.conformance.embedded.traces <artifact-path> <websocket-address>
"""

import asyncio
import sys
from pathlib import Path

from examples.workflows.pricing import app as pricing
from mz_workflows.sdk.worker import serve
from tests.protocol import traces


def main() -> None:
    path, address = sys.argv[1:]
    artifact = Path(path).read_bytes()
    for app in (pricing.app, traces.app):
        if app.build_artifact() == artifact:
            asyncio.run(serve(app, address))
            return
    sys.exit("unknown artifact")


if __name__ == "__main__":
    main()
