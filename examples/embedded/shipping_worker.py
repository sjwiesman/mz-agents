"""Serve the shipping application with a log of your choice as its carrier.

    uv run --locked python -m examples.embedded.shipping_worker <artifact-path> <websocket-address> <log-path>

The worker refuses an artifact that differs from its own. Write one with

    uv run --locked mz-workflows-sdk build examples.embedded.shipping --out <artifact-path>
"""

import asyncio
import sys
from pathlib import Path

from examples.embedded.shipping import shipping
from mz_workflows.sdk.worker import serve


def main() -> None:
    if len(sys.argv) != 4:
        sys.exit("usage: shipping_worker <artifact-path> <websocket-address> <log-path>")
    path, url, log = sys.argv[1:]
    app = shipping(Path(log))
    if app.build_artifact() != Path(path).read_bytes():
        sys.exit("the artifact is not the one that this application builds")
    asyncio.run(serve(app, url))


if __name__ == "__main__":
    main()
