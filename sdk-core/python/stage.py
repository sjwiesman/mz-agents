"""Assemble the importable package in sdk-core/target/python, and print that directory.

It has the host code, the extension that cargo built and the generated module of host.proto. Every file
is replaced in one step, so a worker can start while another one stages.
"""

import shutil
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

from grpc_tools import protoc

HERE = Path(__file__).resolve().parent
TARGET = HERE.parent / "target"
STAGED = TARGET / "python"
LIBRARY = TARGET / "release" / f"libmz_sdk_python.{'dylib' if sys.platform == 'darwin' else 'so'}"


def stage() -> Path:
    if not LIBRARY.exists():
        raise FileNotFoundError(f"{LIBRARY} is missing. Run cargo build -p mz-sdk-python --release in sdk-core")
    with TemporaryDirectory(dir=TARGET) as directory:
        scratch = Path(directory)
        package = scratch / "mz_sdk_python"
        package.mkdir()
        for source in (HERE / "mz_sdk_python").glob("*.py*"):
            shutil.copy(source, package)
        shutil.copy(LIBRARY, package / "_native.abi3.so")
        # sdk-core/proto/README.md explains the prefix.
        arguments = [
            f"-Imz_workflows_host={HERE.parent / 'proto'}",
            f"-I{HERE.parents[1] / 'proto'}",
            f"--python_out={scratch}",
            "mz_workflows_host/host.proto",
            "mz_workflows_host/expansion.proto",
        ]
        if protoc.main(["protoc", *arguments]) != 0:
            raise RuntimeError("protoc failed")
        for built in [path for path in scratch.rglob("*") if path.is_file()]:
            staged = STAGED / built.relative_to(scratch)
            staged.parent.mkdir(parents=True, exist_ok=True)
            built.replace(staged)
    return STAGED


if __name__ == "__main__":
    print(stage())
