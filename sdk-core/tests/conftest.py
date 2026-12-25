"""Exercise the same byte interface in the shared library and in import-free WebAssembly."""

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

HERE = Path(__file__).parent
TARGET = HERE.parent / "target"
NATIVE = TARGET / "release" / f"libmz_sdk_ffi.{'dylib' if sys.platform == 'darwin' else 'so'}"
WASM = TARGET / "wasm32-unknown-unknown" / "release" / "mz_sdk_ffi.wasm"


class MzBuffer(ctypes.Structure):
    _fields_ = [("data", ctypes.c_void_p), ("len", ctypes.c_size_t)]


class Native:
    """The C ABI of the shared library."""

    def __init__(self, path: Path):
        self.lib = ctypes.CDLL(str(path))
        handle, size, out = ctypes.c_void_p, ctypes.c_size_t, ctypes.POINTER(MzBuffer)
        for name, result, arguments in [
            ("mz_abi_version", ctypes.c_uint32, []),
            ("mz_build", ctypes.c_int32, [handle, size, out]),
            ("mz_expand", ctypes.c_int32, [handle, size, out]),
            ("mz_plan", ctypes.c_int32, [handle, size, out]),
            ("mz_rules", ctypes.c_int32, [handle, size, out]),
            ("mz_value", ctypes.c_int32, [handle, size, out]),
            ("mz_open", ctypes.c_int32, [handle, size, ctypes.POINTER(handle), out]),
            ("mz_step", ctypes.c_int32, [handle, handle, size, out]),
            ("mz_free", None, [out]),
            ("mz_close", None, [handle]),
        ]:
            function = getattr(self.lib, name)
            function.restype, function.argtypes = result, arguments
        assert self.lib.mz_abi_version() == 1
        self.held: tuple[MzBuffer, bytes] | None = None

    def build(self, declarations: bytes) -> bytes:
        return self._call(self.lib.mz_build, declarations)

    def plan(self, request: bytes) -> bytes:
        return self._call(self.lib.mz_plan, request)

    def rules(self, request: bytes) -> bytes:
        return self._call(self.lib.mz_rules, request)

    def value(self, request: bytes) -> bytes:
        return self._call(self.lib.mz_value, request)

    def expand(self, declarations: bytes) -> bytes:
        return self._call(self.lib.mz_expand, declarations)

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

    def plan(self, request: bytes) -> bytes:
        return bytes.fromhex(self.ask("plan", data=request)["data"])

    def ask(self, op: str, session: int = 0, data: bytes = b"") -> dict[str, Any]:
        assert self.node.stdin and self.node.stdout
        print(json.dumps({"op": op, "session": session, "data": data.hex()}), file=self.node.stdin, flush=True)
        reply = self.node.stdout.readline()
        assert reply, f"Node stopped with status {self.node.wait()} during {op}"
        return json.loads(reply)

    def open(self, artifact: bytes) -> tuple[int, bytes]:
        reply = self.ask("open", data=artifact)
        return reply["session"], bytes.fromhex(reply["data"])

    def build(self, declarations: bytes) -> bytes:
        return bytes.fromhex(self.ask("build", data=declarations)["data"])

    def rules(self, request: bytes) -> bytes:
        return bytes.fromhex(self.ask("rules", data=request)["data"])

    def value(self, request: bytes) -> bytes:
        return bytes.fromhex(self.ask("value", data=request)["data"])

    def expand(self, declarations: bytes) -> bytes:
        return bytes.fromhex(self.ask("expand", data=declarations)["data"])

    def step(self, session: int, data: bytes) -> bytes:
        return bytes.fromhex(self.ask("step", session, data)["data"])

    def close(self, session: int) -> None:
        self.ask("close", session)


@pytest.fixture(scope="session")
def host(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Any]:
    """The generated module of host.proto, under the name that sdk-core/proto/README.md gives it."""
    out = tmp_path_factory.mktemp("host")
    arguments = [
        f"-Imz_workflows_host={HERE.parent / 'proto'}",
        f"-I{HERE.parents[1] / 'proto'}",
        f"--python_out={out}",
        "mz_workflows_host/host.proto",
        "mz_workflows_host/expansion.proto",
    ]
    assert protoc.main(["protoc", *arguments]) == 0
    with pytest.MonkeyPatch.context() as patch:
        patch.syspath_prepend(out)
        yield import_module("mz_workflows_host.host_pb2")


@pytest.fixture(scope="session")
def engines() -> Iterator[list[Native | Wasm]]:
    for path in (NATIVE, WASM):
        assert path.exists(), f"{path} is missing. Run bash scripts/check_sdk_core.sh."
    command = ["node", str(HERE / "wasm_host.mjs"), str(WASM)]
    with subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) as node:
        native = Native(NATIVE)
        try:
            yield [native, Wasm(node)]
        finally:
            native._release()
            assert node.stdin
            node.stdin.close()
    assert node.returncode == 0
