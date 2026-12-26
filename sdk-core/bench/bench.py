"""Give every binding the same jobs, check that they exchange the same bytes, and compare their cost.

test.sh builds the clients and runs this. README.md explains the numbers.
"""

import argparse
import json
import platform
import resource
import subprocess
import sys
from pathlib import Path
from statistics import median, quantiles
from tempfile import TemporaryDirectory
from typing import Any

from mz_workflows import App, Ctx
from mz_workflows_contracts.protocol import runtime_pb2 as pb

HERE = Path(__file__).resolve().parent
RELEASE = HERE.parent / "target" / "release"
SUFFIX = "dylib" if sys.platform == "darwin" else "so"

# Calls into the library for one step. The C ABI needs a second one to release the output.
CALLS_PER_STEP = {"rust": 1, "pyo3": 1, "ctypes": 2, "java": 2}
STEPS_PER_JOB = 2

# Title, key, width and decimals. README.md defines each one.
COLUMNS = [
    ("p50 us", "p50_us", 9, 2),
    ("p95 us", "p95_us", 9, 2),
    ("p99 us", "p99_us", 9, 2),
    ("CPU us", "cpu_us", 9, 2),
    ("+p50 us", "above_p50_us", 9, 2),
    ("+CPU us", "above_cpu_us", 9, 2),
    ("p50 low", "p50_low_us", 9, 2),
    ("p50 high", "p50_high_us", 10, 2),
    ("reject us", "crossing_us", 11, 2),
    ("calls", "calls", 7, 0),
    ("open us", "open_us", 9, 0),
    ("first us", "first_us", 10, 0),
    ("warmup ms", "warmup_ms", 11, 0),
]

app = App("bench")


@app.compute()
async def echo(ctx: Ctx, text: str) -> str:
    return text


def write_fixture(out: Path, size: int) -> None:
    """Write one assignment of `echo` with a text of `size` bytes, and the frames that must answer it."""
    text = json.dumps("x" * size)

    def frame(**message: Any) -> bytes:
        return pb.Frame(id="job", assignment=pb.AssignmentId(slot=1, epoch=10), **message).SerializeToString()

    files = {
        "artifact": app.build_artifact(),
        "invoke": frame(invoke=pb.Invoke(owner="bench", fn="echo", args=f"[{text}]")),
        "args": f"[{text}]".encode(),
        "result": text.encode(),
        "batch": frame(batch=pb.Batch(first=1, facts=[pb.Fact(end=pb.End(result=text))])),
        "finish": frame(finish=pb.Finish(count=1)),
    }
    out.mkdir()
    for name, data in files.items():
        (out / name).write_bytes(data)


def commands(java_classpath: str) -> dict[str, list[str]]:
    ffi = str(RELEASE / f"libmz_sdk_ffi.{SUFFIX}")
    python = [sys.executable, str(HERE / "client.py")]
    return {
        "rust": [str(RELEASE / "examples" / "replay")],
        "pyo3": [*python, "pyo3", str(RELEASE / f"libmz_workflows_host.{SUFFIX}")],
        "ctypes": [*python, "ctypes", ffi],
        "java": [
            "java",
            "--illegal-native-access=deny",
            "--enable-native-access=ALL-UNNAMED",
            f"-Dcom.materialize.workflows.library={ffi}",
            "-cp",
            java_classpath,
            "Replay",
        ],
    }


def run(command: list[str], fixture: Path, warmup: int, jobs: int) -> tuple[dict[str, Any], int]:
    """The report of one fresh process, and the CPU time of that process in nanoseconds."""
    before = resource.getrusage(resource.RUSAGE_CHILDREN)
    done = subprocess.run([*command, str(fixture), str(warmup), str(jobs)], stdout=subprocess.PIPE, check=True)
    after = resource.getrusage(resource.RUSAGE_CHILDREN)
    cpu = after.ru_utime + after.ru_stime - before.ru_utime - before.ru_stime
    return json.loads(done.stdout), int(cpu * 1e9)


def measure(name: str, command: list[str], fixture: Path, warmup: int, jobs: int) -> dict[str, Any]:
    """Reduce one process to its percentiles, means and counts."""
    report, cpu = run(command, fixture, warmup, jobs)
    samples = report.pop("samples")
    assert len(samples) == warmup + jobs
    if name == "rust":
        # Rust has no portable CPU clock in its standard library. Startup, warmup and the crossings are
        # the same in a process without measured jobs, so the difference is the CPU time of the jobs.
        report["cpu_ns"] = cpu - run(command, fixture, warmup, 0)[1]
    cuts = quantiles(samples[warmup:], n=100, method="inclusive")
    return {
        "p50_us": cuts[49] / 1e3,
        "p95_us": cuts[94] / 1e3,
        "p99_us": cuts[98] / 1e3,
        "cpu_us": report.pop("cpu_ns") / jobs / 1e3,
        "crossing_us": report.pop("crossing_ns") / 1e3,
        "open_us": report.pop("open_ns") / 1e3,
        "first_us": samples[0] / 1e3,
        "warmup_ms": sum(samples[:warmup]) / 1e6,
        **report,
    }


def show(size: int, rounds: dict[str, list[dict[str, Any]]]) -> dict[str, dict[str, Any]]:
    """Print the medians over the rounds, and return them with the counts of the boundary."""
    # Every host has to hand the core the same input and get the same output.
    exchanged = {(run["bytes_in"], run["bytes_out"]) for runs in rounds.values() for run in runs}
    assert len(exchanged) == 1, f"the hosts exchanged different bytes: {exchanged}"
    ((bytes_in, bytes_out),) = exchanged

    results: dict[str, dict[str, Any]] = {}
    for name, runs in rounds.items():
        row: dict[str, Any] = {key: median(run[key] for run in runs) for key in runs[0]}
        row["p50_low_us"] = min(run["p50_us"] for run in runs)
        row["p50_high_us"] = max(run["p50_us"] for run in runs)
        row["calls"] = STEPS_PER_JOB * CALLS_PER_STEP[name]
        results[name] = row
    for row in results.values():
        row["above_p50_us"] = row["p50_us"] - results["rust"]["p50_us"]
        row["above_cpu_us"] = row["cpu_us"] - results["rust"]["cpu_us"]

    print(f"\n{size} byte text: {STEPS_PER_JOB} steps, {bytes_in} bytes in and {bytes_out} bytes out per job")
    print(" " * 6 + "".join(f"{title:>{width}}" for title, _, width, _ in COLUMNS))
    for name, row in results.items():
        print(f"{name:6}" + "".join(f"{row[key]:{width}.{digits}f}" for _, key, width, digits in COLUMNS))
    java = results["java"]
    print(
        f"JVM: {java['startup_ms']:.0f} ms to main. While measuring: {java['gc_count']:.0f} collections in "
        f"{java['gc_ms']:.0f} ms, {java['jit_ms']:.0f} ms of JIT compilation, "
        f"{java['allocated']:.0f} bytes allocated per job"
    )
    print(f"Python: {results['pyo3']['gc_count']:.0f} and {results['ctypes']['gc_count']:.0f} cyclic collections")
    return results


def positive(text: str) -> int:
    if (number := int(text)) < 1:
        raise argparse.ArgumentTypeError("must be at least 1")
    return number


def main() -> None:
    parser = argparse.ArgumentParser(prog="test.sh", description="Measure the cost of each binding above Rust")
    parser.add_argument("--java-classpath", required=True, help=argparse.SUPPRESS)
    parser.add_argument("--sizes", type=positive, nargs="+", default=[1024, 65536], help="bytes of text per job")
    parser.add_argument("--warmup", type=positive, default=5000, help="jobs before the measured ones")
    parser.add_argument("--jobs", type=positive, default=5000, help="measured jobs of one process, at least 2")
    parser.add_argument("--rounds", type=positive, default=3, help="fresh processes for each binding and size")
    parser.add_argument("--json", type=Path, help="also write the medians to this file")
    options = parser.parse_args()
    if options.jobs < 2:
        parser.error("percentiles need at least 2 jobs")

    print(f"{platform.platform()}, Python {platform.python_version()}")
    print(f"{options.rounds} rounds of {options.warmup} warmup and {options.jobs} measured jobs")
    clients = commands(options.java_classpath)
    names = list(clients)
    results = {}
    with TemporaryDirectory() as directory:
        for size in options.sizes:
            fixture = Path(directory) / str(size)
            write_fixture(fixture, size)
            rounds: dict[str, list[dict[str, Any]]] = {name: [] for name in names}
            for index in range(options.rounds):
                # Rotate the order, so that a drift of the machine does not always hit the same binding.
                first = index % len(names)
                for name in names[first:] + names[:first]:
                    rounds[name].append(measure(name, clients[name], fixture, options.warmup, options.jobs))
            results[size] = show(size, rounds)
    if options.json:
        options.json.write_text(json.dumps(results, indent=2) + "\n")


if __name__ == "__main__":
    main()
