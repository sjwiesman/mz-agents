"""Measures what loading state mid-invocation costs: today's `needs` rounds against fetching mid-round.

    uv run python scripts/needs_bench.py                                  # ddir, depths 0 to 32, every mode
    uv run python scripts/needs_bench.py --scenarios ddir,heavy --depths 1,4,16
    uv run python scripts/needs_bench.py --modes restart_http,ws_phase1,ws_phase2

A synthetic body reads `warm_keys` keys `w0`, `w1`, ... that the case's previous run read, then follows a
chain of dependent reads: its input key `k0` names `k1`, which names `k2`, and so on for `depth` reads past
the input. The runtime's store is a dict whose every lookup waits `fetch_ms`. Each invocation starts with
its warm snapshot, `k0` and every `w` key, as the runtime's warm start sends today, so every other key is
loaded while the invocation runs. The body spins `setup_us` before its first read, as a body that rebuilds
an agent framework's state does, and `step_us` after each read.

restart_http    today: the body answers `needs` for its first missing key, the runtime fetches it, and sends
                the whole snapshot again in a new HTTP/1.1 request (httpx to uvicorn); the body runs again from
                the top
restart_h2c     the same rounds as HTTP/2 requests without TLS, by prior knowledge (httpx to hypercorn)
restart_h2      the same rounds as HTTP/2 requests over TLS (httpx to hypercorn)
restart_h3      the same rounds as HTTP/3 requests over QUIC, which always has TLS (aioquic to hypercorn)
ws_phase2       the WebSocket protocol of the plan, with phase 2: the body blocks on a missing key, the
                worker sends `fetch`, the runtime answers `values` with only that key on the same WebSocket,
                and the body goes on where it stopped. The warm snapshot crosses once
ws_phase1       phase 1 alone, not run by default: today's `needs` rounds as messages on one WebSocket

Every request mode keeps one connection open across invocations, so TLS costs its encryption, not its
handshake. The TLS modes use a self-signed certificate made at start.

`rtt_ms` delays every message by half of it on the runtime side, as a network between runtime and worker
would. Messages are JSON in every mode, so the modes differ only in transport and in protocol. Each cell
runs invocations one at a time for about `--seconds`, and prints per invocation: the mean milliseconds, the
messages exchanged with the worker, the bytes the runtime sent, and how many times the body ran. After each
scenario it prints, per mode, the time at depth 0 and the least-squares cost of each further key loaded.
"""

from __future__ import annotations

import argparse
import asyncio
import concurrent.futures
import contextlib
import datetime
import ipaddress
import json
import multiprocessing as mp
import socket
import ssl
import statistics
import tempfile
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

SCENARIOS: dict[str, dict[str, float]] = {
    # A light body on a fast engine: ddir's median fetch.
    "ddir": {"fetch_ms": 0.5, "setup_us": 100, "step_us": 20, "value_bytes": 200, "rtt_ms": 0},
    # The same body on Materialize's median fetch.
    "materialize": {"fetch_ms": 6, "setup_us": 100, "step_us": 20, "value_bytes": 200, "rtt_ms": 0},
    # A body that spends 10 ms before its first read, as `langchain_invoices` does each round.
    "heavy": {"fetch_ms": 0.5, "setup_us": 10_000, "step_us": 20, "value_bytes": 200, "rtt_ms": 0},
    # Large rows: each value is 20 KB, so a resent snapshot grows by 20 KB a round.
    "big_state": {"fetch_ms": 0.5, "setup_us": 100, "step_us": 20, "value_bytes": 20_000, "rtt_ms": 0},
    # A worker 10 ms away from the runtime.
    "remote": {"fetch_ms": 0.5, "setup_us": 100, "step_us": 20, "value_bytes": 200, "rtt_ms": 10},
    # A case whose previous run read 24 keys, the largest snapshot the phase 0 profiles saw (25 keys).
    "warm": {"fetch_ms": 0.5, "setup_us": 100, "step_us": 20, "value_bytes": 200, "rtt_ms": 0, "warm_keys": 24},
}
MODES = ("restart_http", "restart_h2c", "restart_h2", "restart_h3", "ws_phase1", "ws_phase2")
DEFAULT_MODES = ("restart_http", "restart_h2c", "restart_h2", "restart_h3", "ws_phase2")
BODY_THREADS = 64  # A blocked body holds its thread, so the worker's pool bounds invocations in flight.


class Missing(Exception):
    """The snapshot lacks a key the body read: in restart mode, the round ends with `needs`."""

    def __init__(self, key: str) -> None:
        self.key = key


def _spin(us: float) -> None:
    end = time.perf_counter() + us / 1e6
    while time.perf_counter() < end:
        pass


def body(params: dict[str, Any], get: Callable[[str], dict[str, Any]]) -> dict[str, Any]:
    """Reads the `warm` keys, then follows the chain from `k0` for `depth` reads. `get` returns a key's value,
    or raises Missing."""
    _spin(params["setup_us"])
    for i in range(params["warm"]):
        get(f"w{i}")
        _spin(params["step_us"])
    value = get("k0")
    for _ in range(params["depth"]):
        value = get(value["next"])
        _spin(params["step_us"])
    return {"last": value["next"]}


def _restart_round(message: bytes) -> bytes:
    """One `needs` round: parses the request and its whole snapshot, and runs the body from the top."""
    m = json.loads(message)
    snapshot = m["snapshot"]

    def get(key: str) -> dict[str, Any]:
        if key not in snapshot:
            raise Missing(key)
        return snapshot[key]

    try:
        return json.dumps({"id": m["id"], "done": body(m["params"], get)}).encode()
    except Missing as e:
        return json.dumps({"id": m["id"], "needs": e.key}).encode()


def _serve_http(port: int) -> None:
    import uvicorn

    uvicorn.run(_restart_app(), host="127.0.0.1", port=port, log_level="error")


def _certificate(directory: Path) -> tuple[str, str]:
    """A self-signed certificate for localhost and 127.0.0.1, as (certfile, keyfile) in `directory`."""
    from cryptography import x509
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import ec
    from cryptography.x509.oid import NameOID

    key = ec.generate_private_key(ec.SECP256R1())
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "localhost")])
    now = datetime.datetime.now(datetime.UTC)
    cert = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - datetime.timedelta(days=1))
        .not_valid_after(now + datetime.timedelta(days=1))
        .add_extension(
            x509.SubjectAlternativeName([x509.DNSName("localhost"), x509.IPAddress(ipaddress.ip_address("127.0.0.1"))]),
            critical=False,
        )
        .sign(key, hashes.SHA256())
    )
    certfile, keyfile = directory / "cert.pem", directory / "key.pem"
    certfile.write_bytes(cert.public_bytes(serialization.Encoding.PEM))
    keyfile.write_bytes(
        key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption())
    )
    return str(certfile), str(keyfile)


def _restart_app() -> Any:
    """The restart rounds as an ASGI app, each round on a thread of its own pool."""
    from starlette.applications import Starlette
    from starlette.requests import Request
    from starlette.responses import Response
    from starlette.routing import Route

    pool = concurrent.futures.ThreadPoolExecutor(BODY_THREADS)

    async def invoke(request: Request) -> Response:
        out = await asyncio.get_running_loop().run_in_executor(pool, _restart_round, await request.body())
        return Response(out, media_type="application/json")

    return Starlette(routes=[Route("/invoke", invoke, methods=["POST"])])


def _serve_hypercorn(tls_port: int, plain_port: int, certfile: str, keyfile: str) -> None:
    """Serves the restart rounds over HTTP/2 with TLS and HTTP/3 on `tls_port` (TCP and UDP), and HTTP/2
    without TLS on `plain_port`."""
    from hypercorn.asyncio import serve
    from hypercorn.config import Config

    config = Config()
    config.bind = [f"127.0.0.1:{tls_port}"]
    config.quic_bind = [f"127.0.0.1:{tls_port}"]
    config.insecure_bind = [f"127.0.0.1:{plain_port}"]
    config.certfile, config.keyfile = certfile, keyfile
    config.alpn_protocols = ["h2"]
    config.loglevel = "ERROR"
    config.keep_alive_max_requests = 10**9  # The default, 1000, closes a connection mid-cell.
    asyncio.run(serve(_restart_app(), config))  # type: ignore[arg-type]


class _H3:
    """A minimal HTTP/3 client: POSTs on one QUIC connection, each request on a stream of its own."""

    @staticmethod
    @contextlib.asynccontextmanager
    async def connect(port: int) -> Any:
        from aioquic.asyncio import connect
        from aioquic.asyncio.protocol import QuicConnectionProtocol
        from aioquic.h3.connection import H3_ALPN, H3Connection
        from aioquic.h3.events import DataReceived, HeadersReceived
        from aioquic.quic.configuration import QuicConfiguration

        class Protocol(QuicConnectionProtocol):
            def __init__(self, *args: Any, **kwargs: Any) -> None:
                super().__init__(*args, **kwargs)
                self.http = H3Connection(self._quic)
                self.waiting: dict[int, tuple[asyncio.Future[bytes], bytearray]] = {}

            def quic_event_received(self, event: Any) -> None:
                for e in self.http.handle_event(event):
                    if isinstance(e, HeadersReceived | DataReceived) and e.stream_id in self.waiting:
                        answer, body = self.waiting[e.stream_id]
                        if isinstance(e, DataReceived):
                            body += e.data
                        if e.stream_ended:
                            del self.waiting[e.stream_id]
                            answer.set_result(bytes(body))

            async def post(self, path: str, content: bytes) -> bytes:
                stream = self._quic.get_next_available_stream_id()
                headers = [
                    (b":method", b"POST"),
                    (b":scheme", b"https"),
                    (b":authority", b"localhost"),
                    (b":path", path.encode()),
                    (b"content-type", b"application/json"),
                    (b"content-length", str(len(content)).encode()),
                ]
                self.http.send_headers(stream, headers)
                self.http.send_data(stream, content, end_stream=True)
                answer: asyncio.Future[bytes] = asyncio.get_running_loop().create_future()
                self.waiting[stream] = (answer, bytearray())
                self.transmit()
                return await answer

        configuration = QuicConfiguration(is_client=True, alpn_protocols=H3_ALPN, verify_mode=ssl.CERT_NONE)
        configuration.server_name = "localhost"
        async with connect("127.0.0.1", port, configuration=configuration, create_protocol=Protocol) as client:
            yield client


def _serve_ws(port: int) -> None:
    """Answers restart rounds (`snapshot`) and phase 2 invocations (`invoke`, then `values`) on one server."""
    from websockets.asyncio.server import ServerConnection, serve

    pool = concurrent.futures.ThreadPoolExecutor(BODY_THREADS)

    async def handle(conn: ServerConnection) -> None:
        loop = asyncio.get_running_loop()
        waiting: dict[int, concurrent.futures.Future[dict[str, Any]]] = {}
        tasks: set[asyncio.Task] = set()

        async def restart(message: bytes) -> None:
            await conn.send(await loop.run_in_executor(pool, _restart_round, message))

        async def invoke(m: dict[str, Any]) -> None:
            i, snapshot = m["id"], m["invoke"]

            def get(key: str) -> dict[str, Any]:
                if key not in snapshot:
                    answer: concurrent.futures.Future[dict[str, Any]] = concurrent.futures.Future()
                    waiting[i] = answer
                    asyncio.run_coroutine_threadsafe(conn.send(json.dumps({"id": i, "fetch": [key]})), loop)
                    snapshot.update(answer.result())
                return snapshot[key]

            out = await loop.run_in_executor(pool, body, m["params"], get)
            await conn.send(json.dumps({"id": i, "done": out}))

        async for raw in conn:
            message = raw if isinstance(raw, bytes) else raw.encode()
            m = json.loads(message)
            if "values" in m:
                waiting.pop(m["id"]).set_result(m["values"])
                continue
            task = asyncio.create_task(invoke(m) if "invoke" in m else restart(message))
            tasks.add(task)
            task.add_done_callback(tasks.discard)

    async def main() -> None:
        async with serve(handle, "127.0.0.1", port, compression=None, max_size=None) as server:
            await server.serve_forever()

    asyncio.run(main())


@dataclass
class Cost:
    """What the runtime spent on one cell, summed over its invocations."""

    invocations: int = 0
    seconds: float = 0.0
    messages: int = 0  # Messages between runtime and worker, both directions.
    sent_bytes: int = 0  # Bytes the runtime sent.
    body_runs: int = 0  # Times the body started from the top.


class Runtime:
    """The runtime's side: the store, the network delay, and a connection to the worker."""

    def __init__(self, params: dict[str, Any], scenario: dict[str, float]) -> None:
        self.params = params
        self.fetch_s = scenario["fetch_ms"] / 1000
        self.half_rtt_s = scenario["rtt_ms"] / 2000
        pad = "x" * int(scenario["value_bytes"])
        self.store = {f"k{i}": {"next": f"k{i + 1}", "pad": pad} for i in range(params["depth"] + 1)}
        self.warm = {f"w{i}": {"pad": pad} for i in range(params["warm"])}
        self.cost = Cost()
        self._next_id = 0

    def new_id(self) -> int:
        self._next_id += 1
        return self._next_id

    async def fetch(self, key: str) -> dict[str, Any]:
        """A store lookup at the invocation's read time."""
        await asyncio.sleep(self.fetch_s)
        return self.store[key]

    async def delay(self) -> None:
        """Half a round trip of network, once per message."""
        self.cost.messages += 1
        if self.half_rtt_s:
            await asyncio.sleep(self.half_rtt_s)

    def encode(self, message: dict[str, Any]) -> bytes:
        out = json.dumps(message).encode()
        self.cost.sent_bytes += len(out)
        return out

    async def restart(self, send: Callable[[bytes], Awaitable[bytes]]) -> None:
        """One invocation in `needs` rounds over a request/response `send`."""
        snapshot = {**self.warm, "k0": self.store["k0"]}
        while True:
            message = self.encode({"id": self.new_id(), "params": self.params, "snapshot": snapshot})
            await self.delay()
            self.cost.body_runs += 1
            answer = json.loads(await send(message))
            await self.delay()
            if "done" in answer:
                return
            snapshot[answer["needs"]] = await self.fetch(answer["needs"])

    async def fetch_mid_round(self, conn: Any) -> None:
        """One phase 2 invocation on a WebSocket: sends the warm snapshot once, then answers each `fetch` with
        only the keys it names until the body is done."""
        i = self.new_id()
        await self.delay()
        self.cost.body_runs += 1
        invoke = {**self.warm, "k0": self.store["k0"]}
        await conn.send(self.encode({"id": i, "params": self.params, "invoke": invoke}))
        while True:
            answer = json.loads(await conn.recv())
            await self.delay()
            if "done" in answer:
                return
            values = {k: await self.fetch(k) for k in answer["fetch"]}
            await self.delay()
            await conn.send(self.encode({"id": i, "values": values}))


async def _cell(mode: str, ports: dict[str, int], params: dict[str, Any], scenario: dict[str, float], seconds: float):
    """Runs one (mode, depth, scenario) cell for about `seconds` after a warm-up, one invocation at a time."""
    import httpx
    from websockets.asyncio.client import connect

    rt = Runtime(params, scenario)
    async with contextlib.AsyncExitStack() as stack:
        once: Callable[[], Awaitable[None]]
        if mode in ("restart_http", "restart_h2c", "restart_h2"):
            url, http2 = {
                "restart_http": (f"http://127.0.0.1:{ports['http']}", False),
                "restart_h2c": (f"http://127.0.0.1:{ports['h2c']}", True),
                "restart_h2": (f"https://127.0.0.1:{ports['tls']}", True),
            }[mode]
            http = await stack.enter_async_context(
                httpx.AsyncClient(base_url=url, http1=not http2, http2=http2, verify=False)
            )
            expected = "HTTP/2" if http2 else "HTTP/1.1"

            async def post(message: bytes) -> bytes:
                r = await http.post("/invoke", content=message)
                r.raise_for_status()
                assert r.http_version == expected, f"{mode} spoke {r.http_version}"
                return r.content

            async def once() -> None:
                await rt.restart(post)

        elif mode == "restart_h3":
            h3 = await stack.enter_async_context(_H3.connect(ports["tls"]))

            async def h3_post(message: bytes) -> bytes:
                return await h3.post("/invoke", message)

            async def once() -> None:
                await rt.restart(h3_post)

        else:
            ws = await stack.enter_async_context(
                connect(f"ws://127.0.0.1:{ports['ws']}", compression=None, max_size=None)
            )

            async def roundtrip(message: bytes) -> bytes:
                await ws.send(message)
                out = await ws.recv()
                return out if isinstance(out, bytes) else out.encode()

            async def once() -> None:
                if mode == "ws_phase1":
                    await rt.restart(roundtrip)
                else:
                    await rt.fetch_mid_round(ws)

        for _ in range(5):
            await once()
        rt.cost = Cost()
        started = time.perf_counter()
        while time.perf_counter() - started < seconds or rt.cost.invocations < 10:
            await once()
            rt.cost.invocations += 1
        rt.cost.seconds = time.perf_counter() - started
    return rt.cost


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--depths", default="0,1,2,4,8,16,32", help="dependent reads past the input key")
    parser.add_argument("--scenarios", default="ddir", help=f"of {', '.join(SCENARIOS)}")
    parser.add_argument("--modes", default=",".join(DEFAULT_MODES), help=f"of {', '.join(MODES)}")
    parser.add_argument("--seconds", type=float, default=1.5, help="time per cell")
    parser.add_argument("--out", help="also write the results as JSON")
    args = parser.parse_args()
    depths = [int(d) for d in args.depths.split(",")]
    scenarios = args.scenarios.split(",")
    modes = args.modes.split(",")

    ctx = mp.get_context("spawn")
    ports = {"http": _free_port(), "ws": _free_port(), "tls": _free_port(), "h2c": _free_port()}
    certfile, keyfile = _certificate(Path(tempfile.mkdtemp()))
    servers = [
        ctx.Process(target=_serve_http, args=(ports["http"],), daemon=True),
        ctx.Process(target=_serve_ws, args=(ports["ws"],), daemon=True),
        ctx.Process(target=_serve_hypercorn, args=(ports["tls"], ports["h2c"], certfile, keyfile), daemon=True),
    ]
    for p in servers:
        p.start()
    time.sleep(3)  # Each server binds and imports.

    results: list[dict[str, Any]] = []
    try:
        for name in scenarios:
            scenario = SCENARIOS[name]
            print(f"\n{name}: {scenario}")
            print(f"{'depth':>5}  {'mode':<13}{'ms':>9}{'vs first':>10}{'msgs':>7}{'KB sent':>9}{'body runs':>11}")
            for depth in depths:
                params = {
                    "depth": depth,
                    "warm": int(scenario.get("warm_keys", 0)),
                    "setup_us": scenario["setup_us"],
                    "step_us": scenario["step_us"],
                }
                base = None
                for mode in modes:
                    cost = asyncio.run(_cell(mode, ports, params, scenario, args.seconds))
                    n = cost.invocations
                    ms = cost.seconds / n * 1000
                    base = base or ms
                    results.append(
                        {
                            "scenario": name,
                            "depth": depth,
                            "mode": mode,
                            "ms": round(ms, 3),
                            "messages": cost.messages / n,
                            "kb_sent": round(cost.sent_bytes / n / 1024, 2),
                            "body_runs": cost.body_runs / n,
                        }
                    )
                    print(
                        f"{depth:>5}  {mode:<13}{ms:>9.2f}{ms / base:>9.2f}x{cost.messages / n:>7.0f}"
                        f"{cost.sent_bytes / n / 1024:>9.1f}{cost.body_runs / n:>11.0f}",
                        flush=True,
                    )
            if len(depths) > 1:
                print(f"\n{'mode':<13}{'ms at depth 0':>15}{'ms per key':>12}{'at the deepest':>16}")
                for mode in modes:
                    rows = [r for r in results if r["scenario"] == name and r["mode"] == mode]
                    slope, intercept = statistics.linear_regression([r["depth"] for r in rows], [r["ms"] for r in rows])
                    print(f"{mode:<13}{intercept:>15.2f}{slope:>12.3f}{rows[-1]['ms']:>16.2f}")
    finally:
        for p in servers:
            p.terminate()
    if args.out:
        with open(args.out, "w") as f:
            json.dump(results, f, indent=2)


if __name__ == "__main__":
    main()
