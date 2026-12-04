"""A `ddir_server` subprocess and an asyncio client for its line protocol.

Every command is one line, or a `begin` ... `end` body, prefixed with a request ID. The server answers
`<id> data ...` lines, then `<id> ok ...` or `<id> err ...`. A `tail` stays open after its `ok` and sends
`<id> data <row> time=<epoch>` for every change, or with `as corgi` binary frames: a header line
`<id> frame <kind> <nbytes>` and exactly that many bytes (see `frames`). A `feed ... frame <nbytes>` is
followed by its bytes the same way. The server orders every command of a connection, and a
`spin` does not answer until every tail has sent the changes before the frontier it waited for, so on one
connection a tail's rows arrive before the `ok` of the `spin` that closed their epoch. An `open` ... `shut`
body runs as one request, with one answer on the `open`'s ID.

The binary is `$MZ_WORKFLOWS_DDIR_SERVER`, built from differential dataflow's `master-next` branch
(`cargo build --release -p ddir-server`; see `scripts/build_ddir.sh`).
"""

from __future__ import annotations

import asyncio
import contextlib
import itertools
import os
import socket
import subprocess
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from pathlib import Path

ENV = "MZ_WORKFLOWS_DDIR_SERVER"


class DdirError(Exception):
    """The server answered `err`."""


def server_binary() -> Path | None:
    """The `ddir_server` binary `$MZ_WORKFLOWS_DDIR_SERVER` names, or None when it is unset or missing."""
    path = os.environ.get(ENV)
    if not path:
        return None
    p = Path(path)
    return p if p.is_file() else None


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class DdirServer:
    """A `ddir_server` process listening on a free local port. `stop` ends it, and its state with it."""

    def __init__(self, binary: Path | None = None) -> None:
        binary = binary or server_binary()
        if binary is None:
            raise RuntimeError(f"set ${ENV} to a ddir_server binary (scripts/build_ddir.sh builds one)")
        self.port = _free_port()
        env = {
            **os.environ,
            "DDIR_BIND": f"127.0.0.1:{self.port}",
            "DDIR_WS_BIND": f"127.0.0.1:{_free_port()}",
            "DDIR_MAX_PROGRAM_BYTES": str(4 * 1024 * 1024),
            "DDIR_MAX_FEED_BYTES": str(256 * 1024 * 1024),
        }
        self.process = subprocess.Popen(
            [str(binary)], env=env, stdin=subprocess.PIPE, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE
        )
        assert self.process.stderr is not None
        for line in self.process.stderr:
            if b"tcp listening" in line:
                break
        else:
            raise RuntimeError(f"ddir_server exited with {self.process.wait()}")

    def stop(self) -> None:
        if self.process.poll() is None:
            self.process.terminate()
            try:
                self.process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.process.kill()


@dataclass
class _Pending:
    rows: list = field(default_factory=list)  # `data` lines as text, and frames as (kind, payload).
    done: asyncio.Future = field(default_factory=lambda: asyncio.get_running_loop().create_future())


class Connection:
    """One TCP session. Commands may be sent from many tasks: each is written whole, and each answer is
    matched to its request by ID."""

    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self._reader = reader
        self._writer = writer
        self._ids = itertools.count(1)
        self._pending: dict[str, _Pending] = {}
        self._tails: dict[str, Callable[[str, bytes], None]] = {}
        self._task = asyncio.create_task(self._read(), name="ddir:read")

    @classmethod
    async def open(cls, port: int) -> Connection:
        reader, writer = await asyncio.open_connection("127.0.0.1", port, limit=64 * 1024 * 1024)
        return cls(reader, writer)

    async def _read(self) -> None:
        try:
            while line := await self._reader.readline():
                text = line.decode().rstrip("\n")
                rid, _, rest = text.partition(" ")
                kind, _, body = rest.partition(" ")
                if kind == "frame":
                    frame, _, size = body.partition(" ")
                    payload = await self._reader.readexactly(int(size))
                    if rid in self._tails:
                        self._tails[rid](frame, payload)
                    elif (p := self._pending.get(rid)) is not None:
                        p.rows.append((frame, payload))
                    continue
                p = self._pending.get(rid)
                if p is None:
                    continue
                if kind == "data":
                    p.rows.append(body)
                elif kind in ("ok", "err"):
                    del self._pending[rid]
                    if kind == "ok":
                        p.done.set_result((body, p.rows))
                    else:
                        p.done.set_exception(DdirError(body))
        finally:
            for p in self._pending.values():
                if not p.done.done():
                    p.done.set_exception(ConnectionError("ddir connection closed"))
                    p.done.add_done_callback(lambda f: f.exception())  # Nobody may be waiting any more.

    def send(
        self, line: str, body: Sequence[str | bytes] | None = None, end: str | None = None, payload: bytes = b""
    ) -> asyncio.Future:
        """Writes one command, then `payload` (a frame's bytes), then its body and end line when it has a body,
        and returns a future of its `ok` text and its `data` lines and frames, which raises DdirError on
        `err`. A body item is a text line, or bytes written as they are (a frame's header line and bytes).
        Commands are written, and so ordered at the server, in the order `send` is called."""
        rid = f"r{next(self._ids)}"
        p = _Pending()
        self._pending[rid] = p
        out = bytearray(f"{rid} {line}\n".encode())
        out += payload
        if body is not None:
            for item in body:
                out += item if isinstance(item, bytes) else f"{item}\n".encode()
            out += f"{end}\n".encode()
        self._writer.write(out)
        return p.done

    async def command(
        self, line: str, body: Sequence[str | bytes] | None = None, end: str | None = None, payload: bytes = b""
    ) -> tuple[str, list]:
        """Sends one command (as `send`) and returns its `ok` text and its `data` lines and frames."""
        fut = self.send(line, body, end, payload)
        await self._writer.drain()
        return await fut

    async def tail(self, trace: str, on_frame: Callable[[str, bytes], None]) -> None:
        """Follows `trace` in binary: `on_frame` gets the kind and payload of each frame (`schema`, `data`,
        `progress`), from the reader task."""
        rid = f"r{next(self._ids)}"
        self._tails[rid] = on_frame
        p = _Pending()
        self._pending[rid] = p
        self._writer.write(f"{rid} tail {trace} as corgi\n".encode())
        await self._writer.drain()
        await p.done

    async def close(self) -> None:
        self._task.cancel()
        with contextlib.suppress(asyncio.CancelledError, Exception):
            await self._task
        self._writer.close()
        with contextlib.suppress(Exception):
            await self._writer.wait_closed()
