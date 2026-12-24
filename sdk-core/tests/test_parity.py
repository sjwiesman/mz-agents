"""Give the native and the Wasm build of the core the same bytes, and compare all that they answer.

The artifact, the frames and their order come from tests/protocol/traces.py. The operations of the host
between those frames are written out in `job`. Node runs the Wasm build without any imports.

This checks the schema, the artifact and the script of operations, and needs no build of the core:

    uv run --locked pytest -q sdk-core/tests/test_parity.py -k fixtures

The whole file needs Node and both builds:

    cargo build --release --manifest-path sdk-core/Cargo.toml -p mz-sdk-ffi
    cargo build --release --manifest-path sdk-core/Cargo.toml -p mz-sdk-ffi --target wasm32-unknown-unknown
    uv run --locked pytest -q sdk-core/tests/test_parity.py
"""

import ctypes
import json
import subprocess
import sys
from collections.abc import Iterator
from importlib import import_module
from pathlib import Path
from typing import Any

import pytest
from grpc_tools import protoc

from mz_workflows_contracts.protocol import runtime_pb2 as pb
from tests.protocol.traces import app, traces

HERE = Path(__file__).parent
TARGET = HERE.parent / "target"
NATIVE = TARGET / "release" / f"libmz_sdk_ffi.{'dylib' if sys.platform == 'darwin' else 'so'}"
WASM = TARGET / "wasm32-unknown-unknown" / "release" / "mz_sdk_ffi.wasm"

# The name of one field of a oneof, and the fields of its message. A token is a name until `Session` resolves it.
type Choice = tuple[str, Any]
# An operation of the host, the frames that the core then sends, and its transfer.
type Step = tuple[Choice, list[pb.Frame], Choice]

IDLE: Choice = ("idle", {})
AWAIT: Choice = ("await_reply", {})
CANCEL: Choice = ("abort", {"reason": "REASON_CANCELLED"})
CANCELLED: Choice = ("closed", {"code": "CODE_CANCELLED"})


class MzBuffer(ctypes.Structure):
    _fields_ = [("data", ctypes.c_void_p), ("len", ctypes.c_size_t)]


class Native:
    """The C ABI of the shared library."""

    def __init__(self, path: Path):
        self.lib = ctypes.CDLL(str(path))
        handle, size, out = ctypes.c_void_p, ctypes.c_size_t, ctypes.POINTER(MzBuffer)
        for name, result, arguments in [
            ("mz_abi_version", ctypes.c_uint32, []),
            ("mz_open", ctypes.c_int32, [handle, size, ctypes.POINTER(handle), out]),
            ("mz_step", ctypes.c_int32, [handle, handle, size, out]),
            ("mz_free", None, [out]),
            ("mz_close", None, [handle]),
        ]:
            function = getattr(self.lib, name)
            function.restype, function.argtypes = result, arguments
        assert self.lib.mz_abi_version() == 1
        self.held: tuple[MzBuffer, bytes] | None = None

    def open(self, artifact: bytes) -> tuple[int, bytes]:
        session = ctypes.c_void_p()
        output = self._call(lambda data, size, out: self.lib.mz_open(data, size, ctypes.byref(session), out), artifact)
        return session.value or 0, output

    def step(self, session: int, data: bytes) -> bytes:
        return self._call(lambda *arguments: self.lib.mz_step(session, *arguments), data)

    def close(self, session: int) -> None:
        self.lib.mz_close(session)
        self._release()

    def _call(self, invoke, data: bytes) -> bytes:
        memory, buffer = ctypes.create_string_buffer(data), MzBuffer()
        assert invoke(memory, len(data), ctypes.byref(buffer)) == 0
        # The core may not keep a pointer to its input.
        ctypes.memset(memory, 0xFF, len(memory))
        output = ctypes.string_at(buffer.data, buffer.len)
        self._release()
        self.held = buffer, output
        return output

    def _release(self) -> None:
        """Free the output of the call before, which has to survive the call that has just returned."""
        if self.held:
            buffer, output = self.held
            assert ctypes.string_at(buffer.data, buffer.len) == output
            self.lib.mz_free(ctypes.byref(buffer))
            self.held = None


class Wasm:
    """The same calls to the Wasm module, which wasm_host.mjs makes in a Node process."""

    def __init__(self, node: subprocess.Popen[str]):
        self.node = node

    def ask(self, op: str, session: int = 0, data: bytes = b"") -> dict[str, Any]:
        assert self.node.stdin and self.node.stdout
        print(json.dumps({"op": op, "session": session, "data": data.hex()}), file=self.node.stdin, flush=True)
        reply = self.node.stdout.readline()
        assert reply, f"Node stopped with status {self.node.wait()} during {op}"
        return json.loads(reply)

    def open(self, artifact: bytes) -> tuple[int, bytes]:
        reply = self.ask("open", data=artifact)
        return reply["session"], bytes.fromhex(reply["data"])

    def step(self, session: int, data: bytes) -> bytes:
        return bytes.fromhex(self.ask("step", session, data)["data"])

    def close(self, session: int) -> None:
        self.ask("close", session)


class Session:
    """A session on every engine. Each one gets the same bytes and has to give the expected output.

    Without engines, the expected output stands in for theirs, which checks the script of operations.
    """

    def __init__(self, host: Any, engines: list[Native | Wasm], artifact: bytes, frames: list[pb.Frame], then: Choice):
        self.host, self.engines, self.tokens = host, engines, {}
        opened = [engine.open(artifact) for engine in engines]
        self.handles = [handle for handle, _ in opened]
        assert all((handle == 0) == (then[0] == "closed") for handle in self.handles)
        self._check([raw for _, raw in opened], frames, then)

    def run(self, steps: list[Step]) -> None:
        for operation, frames, then in steps:
            self.step(self._message(self.host.Input, operation).SerializeToString(), frames, then)

    def step(self, data: bytes, frames: list[pb.Frame], then: Choice) -> None:
        pairs = zip(self.engines, self.handles, strict=True)
        self._check([engine.step(handle, data) for engine, handle in pairs], frames, then)

    def close(self) -> None:
        for engine, handle in zip(self.engines, self.handles, strict=True):
            engine.close(handle)

    def _message(self, kind: Any, choice: Choice) -> Any:
        name, fields = choice
        if isinstance(fields, dict) and "token" in fields:
            fields = {**fields, "token": self.tokens.get(fields["token"], fields["token"])}
        return kind(**{name: fields})

    def _check(self, raw: list[bytes], frames: list[pb.Frame], then: Choice) -> None:
        name, fields = then
        outputs = [self.host.Output.FromString(data) for data in raw]
        if name == "run":
            token = outputs[0].run.token if outputs else len(self.tokens) + 1
            assert token > 0 and token not in self.tokens.values()
            self.tokens[fields["token"]] = token
        expected = self._message(self.host.Output, then)
        # Equal frames can differ in the bytes of a map, so compare them as messages.
        sent = [[pb.Frame.FromString(frame) for frame in output.frames] for output in outputs]
        for output in outputs:
            output.ClearField("frames")
        assert all(output == outputs[0] for output in outputs)
        assert all(each == frames for each in sent)
        for output in outputs:
            if name in ("rejected", "closed"):
                getattr(output, name).ClearField("message")
            assert output == expected


def job(epoch: int, *, blocked: bool = False) -> tuple[pb.Frame, list[Step]]:
    """The hello frame, and every step of the assignment at this epoch, with the operations of both callbacks."""
    trace = traces()["nested call and repeat"]
    for _, frame in trace[1:]:
        frame.assignment.epoch = epoch
    invoke, found, values = (frame for side, frame in trace if side == "runtime")
    hello, lookup, fetch, batch, finish = (frame for side, frame in trace if side == "worker")
    total, price = f"total at {epoch}", f"price at {epoch}"
    ask = ("call", {"token": total, "fn": "price", "args": '["West"]'})
    steps: list[Step] = [
        (receive(invoke), [], ("run", {"token": total, "fn": "total", "args": invoke.invoke.args})),
        (ask, [lookup], AWAIT),
        (receive(found), [], ("run", {"token": price, "fn": "price", "args": '["West"]'})),
        # The caller is suspended.
        (complete(total, "0"), [], inactive(total)),
        (("read", {"token": price, "source": "app.rates", "key": "West"}), [fetch], AWAIT),
    ]
    if blocked:
        # Neither a caught unwind nor a return from cleanup may turn a blocked read into a result.
        values.values.CopyFrom(pb.Values(read_id=1, blocked=True))
        batch.batch.ClearField("facts")
        for _ in range(2):
            batch.batch.facts.add().end.suspended = True
        finish.finish.count = 4
        return hello, [
            *steps,
            (receive(values), [], ("unwind", {"token": price})),
            (complete(price, "4"), [], ("rejected", {"token": price, "code": "CODE_STOPPED"})),
            (("unwound", {"token": price}), [], ("unwind", {"token": total})),
            (("unwound", {"token": total}), [batch, finish], IDLE),
        ]
    return hello, [
        *steps,
        (receive(values), [], ("resume", {"token": price, "value": values.values.payload})),
        (complete(price, "4"), [], ("resume", {"token": total, "value": "4"})),
        # The child has ended.
        (complete(price, "4"), [], inactive(price)),
        (ask, [], ("resume", {"token": total, "value": "4"})),
        (complete(total, "8"), [batch, finish], IDLE),
    ]


def receive(frame: pb.Frame) -> Choice:
    return "frame", frame.SerializeToString()


def complete(token: str, result: str) -> Choice:
    return "complete", {"token": token, "result": result}


def inactive(token: str) -> Choice:
    return "rejected", {"token": token, "code": "CODE_INACTIVE_TOKEN"}


def check(host: Any, engines: list[Native | Wasm]) -> None:
    artifact = app.build_artifact()
    hello, steps = job(10)
    start, *rest = job(11)[1]
    # A session serves one job after another, and a token of the first is never valid in the second.
    steps = [*steps, start, (complete("total at 10", "8"), [], inactive("total at 10")), *rest]

    def cancel_everywhere() -> None:
        for count in range(1, len(steps) + 1):
            session = Session(host, engines, artifact, [hello], IDLE)
            session.run(steps[:count])
            session.run([(CANCEL, [], CANCELLED), (complete("total at 10", "8"), [], CANCELLED)])
            session.close()

    Session(host, engines, b"\xff", [], ("closed", {"code": "CODE_INVALID_ARTIFACT"}))
    kept = Session(host, engines, artifact, [hello], IDLE)
    kept.step(b"", [], ("rejected", {"code": "CODE_INVALID_INPUT"}))
    kept.run(steps[:5])
    # Other sessions come and go while this one waits for a reply.
    cancel_everywhere()
    kept.run(steps[5:])
    kept.run(job(12, blocked=True)[1])
    kept.run(job(13)[1])
    kept.close()

    # Wasm memory never shrinks, so a session or an output that leaks shows as growth.
    for wasm in (engine for engine in engines if isinstance(engine, Wasm)):
        before = wasm.ask("memory")
        for _ in range(30):
            cancel_everywhere()
        assert wasm.ask("memory") == before


@pytest.fixture(scope="module")
def host(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Any]:
    """The generated module of host.proto, under the name that sdk-core/proto/README.md gives it."""
    out = tmp_path_factory.mktemp("host")
    arguments = [f"-Imz_workflows_host={HERE.parent / 'proto'}", f"--python_out={out}", "mz_workflows_host/host.proto"]
    assert protoc.main(["protoc", *arguments]) == 0
    with pytest.MonkeyPatch.context() as patch:
        patch.syspath_prepend(out)
        yield import_module("mz_workflows_host.host_pb2")


def test_the_fixtures_are_consistent(host):
    check(host, [])


def test_native_and_wasm_give_the_same_outputs(host):
    for path in (NATIVE, WASM):
        assert path.exists(), f"{path} is missing. The top of this file has the commands that build it."
    command = ["node", str(HERE / "wasm_host.mjs"), str(WASM)]
    with subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) as node:
        check(host, [Native(NATIVE), Wasm(node)])
    assert node.returncode == 0
