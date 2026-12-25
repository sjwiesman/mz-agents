"""Run the jobs of the benchmark from Python, through the PyO3 extension or the C ABI.

    client.py <pyo3|ctypes> <library> <fixture-directory> <warmup-jobs> <measured-jobs>

README.md describes the fixture and the report. Both bindings share everything except `open` and `step`.
"""

import ctypes
import gc
import json
import sys
from collections.abc import Callable
from importlib.machinery import ExtensionFileLoader
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
from time import perf_counter_ns, process_time_ns

# The generated host schema comes from this checkout, like the library.
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "python"))

from mz_workflows_host import host_pb2 as pb

type Step = Callable[[bytes], bytes]


class MzBuffer(ctypes.Structure):
    _fields_ = [("data", ctypes.c_void_p), ("len", ctypes.c_size_t)]


def open_pyo3(library: str, artifact: bytes) -> Step:
    # The path is explicit because cargo's file name is not one that `import` finds.
    spec = spec_from_file_location("_native", library, loader=ExtensionFileLoader("_native", library))
    assert spec and spec.loader
    native = module_from_spec(spec)
    spec.loader.exec_module(native)
    session, _ = native.open(artifact)
    assert session, "the core refused the artifact"
    return session.step


def open_ctypes(library: str, artifact: bytes) -> Step:
    lib = ctypes.CDLL(library)
    # c_char_p lends the bytes object to the call without a copy. The length travels separately.
    data, size, out = ctypes.c_char_p, ctypes.c_size_t, ctypes.POINTER(MzBuffer)
    lib.mz_open.argtypes = [data, size, ctypes.POINTER(ctypes.c_void_p), out]
    lib.mz_step.argtypes = [ctypes.c_void_p, data, size, out]
    lib.mz_free.argtypes, lib.mz_free.restype = [out], None
    assert lib.mz_abi_version() == 1

    def take(status: int, buffer: MzBuffer) -> bytes:
        assert status == 0, f"the native core failed with status {status}"
        try:
            return ctypes.string_at(buffer.data, buffer.len)
        finally:
            lib.mz_free(ctypes.byref(buffer))

    session, buffer = ctypes.c_void_p(), MzBuffer()
    take(lib.mz_open(artifact, len(artifact), ctypes.byref(session), ctypes.byref(buffer)), buffer)
    assert session, "the core refused the artifact"

    # The process owns its only session until it exits.
    def step(data: bytes) -> bytes:
        buffer = MzBuffer()
        return take(lib.mz_step(session, data, len(data), ctypes.byref(buffer)), buffer)

    return step


def main(binding: str, library: str, fixture: str, warmup: int, jobs: int) -> None:
    def read(name: str) -> bytes:
        return (Path(fixture) / name).read_bytes()

    artifact, invoke, expected = read("artifact"), read("invoke"), [read("batch"), read("finish")]
    args, result = read("args").decode(), read("result").decode()

    start = perf_counter_ns()
    step = {"pyo3": open_pyo3, "ctypes": open_ctypes}[binding](library, artifact)
    open_ns = perf_counter_ns() - start

    def echo(run: pb.Run) -> str:
        """The callback. It checks its arguments and returns the prepared result."""
        assert (run.fn, run.args) == ("echo", args)
        return result

    def job() -> pb.Output:
        output = pb.Output.FromString(step(pb.Input(frame=invoke).SerializeToString()))
        assert output.WhichOneof("transfer") == "run", output
        run = output.run
        complete = pb.Complete(token=run.token, result=echo(run))
        return pb.Output.FromString(step(pb.Input(complete=complete).SerializeToString()))

    def checked() -> int:
        start = perf_counter_ns()
        output = job()
        elapsed = perf_counter_ns() - start
        assert output.WhichOneof("transfer") == "idle", output
        assert list(output.frames) == expected
        return elapsed

    # Count the bytes of the first job only, so that the others run the bare adapter.
    sizes: list[int] = []
    bare = step

    def counted(data: bytes) -> bytes:
        output = bare(data)
        sizes.extend((len(data), len(output)))
        return output

    step = counted
    samples = [checked()]
    step = bare
    samples += [checked() for _ in range(warmup - 1)]

    collections = sum(generation["collections"] for generation in gc.get_stats())
    cpu = process_time_ns()
    samples += [checked() for _ in range(jobs)]
    cpu_ns = process_time_ns() - cpu
    collections = sum(generation["collections"] for generation in gc.get_stats()) - collections

    crossing_ns = 0
    for _ in range(2):
        start = perf_counter_ns()
        for _ in range(warmup):
            output = pb.Output.FromString(step(pb.Input().SerializeToString()))
            assert output.WhichOneof("transfer") == "rejected"
        crossing_ns = (perf_counter_ns() - start) // warmup

    report = {
        "open_ns": open_ns,
        "crossing_ns": crossing_ns,
        "bytes_in": sum(sizes[::2]),
        "bytes_out": sum(sizes[1::2]),
        "cpu_ns": cpu_ns,
        "gc_count": collections,
        "samples": samples,
    }
    print(json.dumps(report))


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2], sys.argv[3], int(sys.argv[4]), int(sys.argv[5]))
