"""Serve the pricing application on several connections from one event loop.

    uv run --locked python -m examples.workflows.pricing.sessions <artifact-path> <websocket-address> <sessions>

Each session is a task with its own socket and native session. The number of the session is added to the
address as a path. A session connects again after close code 1012, so the peer can cancel a job and replay
it. It ends when the peer closes normally. Any other error ends the process.
"""

import asyncio
import sys
from pathlib import Path

from websockets.exceptions import ConnectionClosedError
from websockets.frames import CloseCode

from examples.workflows.pricing.app import app
from mz_workflows.sdk.worker import serve


async def session(url: str) -> None:
    while True:
        try:
            await serve(app, url)
            return
        except ConnectionClosedError as lost:
            if lost.rcvd is None or lost.rcvd.code != CloseCode.SERVICE_RESTART:
                raise


async def run(url: str, sessions: int) -> None:
    async with asyncio.TaskGroup() as group:
        for i in range(sessions):
            group.create_task(session(f"{url}/{i}"))


def main() -> None:
    if len(sys.argv) != 4:
        sys.exit("usage: python -m examples.workflows.pricing.sessions <artifact-path> <websocket-address> <sessions>")
    path, url, sessions = sys.argv[1:]
    if app.build_artifact() != Path(path).read_bytes():
        sys.exit("the artifact is not the one that this application builds")
    asyncio.run(run(url, int(sessions)))


if __name__ == "__main__":
    main()
