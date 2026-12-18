"""Load both DDIR programs from an unpacked wheel in isolation."""

import sys
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZipFile

with TemporaryDirectory() as directory:
    package = Path(directory)
    root = Path("mz_workflows/runtime/ddp")
    with ZipFile(sys.argv[1]) as wheel:
        wheel.extractall(package)
    sys.path.insert(0, directory)
    from mz_workflows.runtime import engine, programs, waits

    assert package / root == programs.DDP_ROOT
    expected = {*programs.DEFINITIONS, *(f"program/{part}" for part in programs.PARTS), "waits"}
    assert len(expected) == len(programs.DEFINITIONS) + len(programs.PARTS) + 1
    for base in [Path(__file__).resolve().parents[2] / "src" / root, programs.DDP_ROOT]:
        assert {path.relative_to(base).with_suffix("").as_posix() for path in base.rglob("*.ddp")} == expected
    assert engine.program(1) and waits.QUERY
