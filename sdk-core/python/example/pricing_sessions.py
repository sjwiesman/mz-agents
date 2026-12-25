"""Serve pricing.py on several connections from one process, for tests/conformance/embedded/bench.py.

    sdk-core/python/launch.sh pricing_sessions <artifact-path> <websocket-address> <sessions>

Each session has its own thread, socket and native session. The threads share one interpreter lock. The
path of a connection is the number of its session. A session connects again after close code 1012, so the
peer can cancel a job and replay it. It ends when the peer closes normally.
"""

import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from example.pricing import worker
from websockets.exceptions import ConnectionClosedError
from websockets.frames import CloseCode


def session(artifact: bytes, url: str) -> None:
    while True:
        try:
            worker.serve(artifact, url)
            return
        except ConnectionClosedError as lost:
            if lost.rcvd is None or lost.rcvd.code != CloseCode.SERVICE_RESTART:
                raise


def main() -> None:
    path, url, sessions = sys.argv[1:]
    artifact, count = Path(path).read_bytes(), int(sessions)
    with ThreadPoolExecutor(count) as pool:
        for running in [pool.submit(session, artifact, f"{url}/{i}") for i in range(count)]:
            running.result()


if __name__ == "__main__":
    main()
