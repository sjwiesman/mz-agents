"""Assemble the importable package from a cargo build, or write the generated modules of the host schemas.

    python sdk-core/python/stage.py             fill sdk-core/target/python and print that directory
    python sdk-core/python/stage.py generate    write mz_workflows_host from sdk-core/proto

The staged package has the host code, the generated modules and the extension that cargo built. Every
file is replaced in one step, so a worker can start while another one stages. An installed package has
its own extension and needs no staging.
"""

import argparse
import shutil
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

HERE = Path(__file__).resolve().parent
TARGET = HERE.parent / "target"
STAGED = TARGET / "python"
LIBRARY = TARGET / "release" / f"libmz_sdk_python.{'dylib' if sys.platform == 'darwin' else 'so'}"
GENERATED = [f"mz_workflows_host/{name}_pb2.{kind}" for name in ("expansion", "host") for kind in ("py", "pyi")]


def generate(out: Path = HERE) -> None:
    """Write the generated modules below `out`."""
    # Only this needs the compiler, which is a development dependency.
    from grpc_tools import protoc

    # sdk-core/proto/README.md explains the prefix.
    arguments = [
        f"-Imz_workflows_host={HERE.parent / 'proto'}",
        f"-I{HERE.parents[1] / 'proto'}",
        f"--python_out={out}",
        f"--pyi_out={out}",
        "mz_workflows_host/expansion.proto",
        "mz_workflows_host/host.proto",
    ]
    if protoc.main(["protoc", *arguments]) != 0:
        raise RuntimeError("protoc failed")


def stage() -> Path:
    if not LIBRARY.exists():
        raise FileNotFoundError(f"{LIBRARY} is missing. Run cargo build -p mz-sdk-python --release in sdk-core")
    sources = [path.relative_to(HERE) for path in (HERE / "mz_sdk_python").glob("*.py*")]
    with TemporaryDirectory(dir=TARGET) as directory:
        scratch = Path(directory)
        for source in [*sources, *map(Path, GENERATED)]:
            (scratch / source).parent.mkdir(exist_ok=True)
            shutil.copy(HERE / source, scratch / source)
        shutil.copy(LIBRARY, scratch / "mz_sdk_python" / "_native.abi3.so")
        for built in [path for path in scratch.rglob("*") if path.is_file()]:
            staged = STAGED / built.relative_to(scratch)
            staged.parent.mkdir(parents=True, exist_ok=True)
            built.replace(staged)
    return STAGED


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Assemble the Python host, or generate its schema modules")
    parser.add_argument("command", nargs="?", choices=["stage", "generate"], default="stage")
    if parser.parse_args().command == "generate":
        generate()
    else:
        print(stage())
