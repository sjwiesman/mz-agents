"""A `ddir_server` subprocess and an asyncio client for its line protocol.

Every command is one line, or a `begin` ... `end` body, prefixed with a request ID. The server answers
`<id> data ...` lines, then `<id> ok ...` or `<id> err ...`. A `tail` stays open after its `ok` and sends
`<id> data <row> time=<epoch>` for every change. The server orders every command of a connection, and a
`spin` does not answer until every tail on it has sent the changes before the frontier its program's
inputs are sealed to, so on one connection a tail's rows arrive before the `ok` of the spin that follows
the seals closing their epoch. The commands between `<id> open` and `<id> shut` run as one group, back to
back, and only the group is answered.

The binary is `$MZ_AGENTS_DDIR_SERVER`, built from differential dataflow's `master-next` branch
(`cargo build --release -p ddir-server`; see `scripts/build_ddir.sh`).
"""

from __future__ import annotations

import asyncio
import contextlib
import itertools
import os
import socket
import subprocess
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path

ENV = "MZ_AGENTS_DDIR_SERVER"


class DdirError(Exception):
    """The server answered `err`."""


def server_binary() -> Path | None:
    """The `ddir_server` binary `$MZ_AGENTS_DDIR_SERVER` names, or None when it is unset or missing."""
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
    rows: list[str] = field(default_factory=list)
    done: asyncio.Future = field(default_factory=lambda: asyncio.get_running_loop().create_future())


class Connection:
    """One TCP session. Commands may be sent from many tasks: each is written whole, and each answer is
    matched to its request by ID."""

    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self._reader = reader
        self._writer = writer
        self._ids = itertools.count(1)
        self._pending: dict[str, _Pending] = {}
        self._tails: dict[str, Callable[[str], None]] = {}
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
                if rid in self._tails and kind == "data":
                    self._tails[rid](body)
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

    def send(self, line: str, body: list[str] | None = None, end: str | None = None) -> asyncio.Future:
        """Writes one command, with its body lines and end line when it has a body, and returns a future of
        its `ok` text and `data` lines, which raises DdirError on `err`. Commands are written, and so
        ordered at the server, in the order `send` is called."""
        rid = f"r{next(self._ids)}"
        p = _Pending()
        self._pending[rid] = p
        text = f"{rid} {line}\n"
        if body is not None:
            text += "".join(f"{b}\n" for b in body) + f"{end}\n"
        self._writer.write(text.encode())
        return p.done

    def send_group(self, commands: list[tuple[str, list[str] | None, str | None]]) -> asyncio.Future:
        """Writes `commands`, each a line with its body lines and end line when it has a body, as one group
        between `open` and `shut`, and returns a future of the group's one answer, as `send` does. The server
        runs them back to back, and their own request IDs would get no answer, so they are written without."""
        rid = f"r{next(self._ids)}"
        p = _Pending()
        self._pending[rid] = p
        text = [f"{rid} open\n"]
        for line, body, end in commands:
            text.append(f"{line}\n")
            if body is not None:
                text.append("".join(f"{b}\n" for b in body) + f"{end}\n")
        text.append(f"{rid} shut\n")
        self._writer.write("".join(text).encode())
        return p.done

    async def command(self, line: str, body: list[str] | None = None, end: str | None = None) -> tuple[str, list[str]]:
        """Sends one command (as `send`) and returns its `ok` text and `data` lines."""
        fut = self.send(line, body, end)
        await self._writer.drain()
        return await fut

    async def tail(self, trace: str, on_row: Callable[[str], None]) -> None:
        """Follows `trace`: `on_row` gets the text after `data` of each change line, from the reader task."""
        rid = f"r{next(self._ids)}"
        self._tails[rid] = on_row
        p = _Pending()
        self._pending[rid] = p
        self._writer.write(f"{rid} tail {trace}\n".encode())
        await self._writer.drain()
        await p.done

    async def close(self) -> None:
        self._task.cancel()
        with contextlib.suppress(asyncio.CancelledError, Exception):
            await self._task
        self._writer.close()
        with contextlib.suppress(Exception):
            await self._writer.wait_closed()
