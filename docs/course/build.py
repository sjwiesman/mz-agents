"""Collect the course into one folder of static files.

    uv run python docs/course/build.py OUT --engine course_engine.wasm --pyodide DIR --wheels DIR

Get the inputs with docs/course/fetch.sh. The page loads nothing from any other server except its fonts.
"""

import argparse
import base64
import json
import shutil
import zipfile
from pathlib import Path

HERE = Path(__file__).parent
ROOT = HERE.parents[1]
PYODIDE = ("pyodide.mjs", "pyodide.asm.mjs", "pyodide.asm.wasm", "python_stdlib.zip", "pyodide-lock.json")
# Only what the worker downloads before it starts, to show how much is left.
MEASURED = ("engine.wasm", "python.json", "pyodide.asm.wasm", "python_stdlib.zip", "pyodide-lock.json")
SKIP = ("agents/anthropic.py", "agents/openai.py", "cli.py", "runtime/maintenance.py")


def python(wheels: Path) -> dict:
    """The SDK, the runtime, the host and their packages, by the path each has in site-packages."""
    text, binary = {}, {}

    def add(path: str, data: bytes):
        try:
            text[path] = data.decode()
        except UnicodeDecodeError:
            binary[path] = base64.b64encode(data).decode()

    for wheel in sorted(wheels.glob("*.whl")):
        with zipfile.ZipFile(wheel) as archive:
            for name in archive.namelist():
                if not name.endswith(("/", ".pyi", "RECORD", "WHEEL", ".typed", ".proto")):
                    add(name, archive.read(name))
    package = ROOT / "src/mz_workflows"
    for path in sorted(package.rglob("*")):
        name = path.relative_to(package).as_posix()
        if path.suffix in (".py", ".ddp") and name not in SKIP:
            add(f"mz_workflows/{name}", path.read_bytes())
    for path in sorted((HERE / "host").glob("*.py")):
        add(path.name, path.read_bytes())
    return {"text": text, "binary": binary}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("out", type=Path)
    for name in ("engine", "pyodide", "wheels"):
        parser.add_argument(f"--{name}", type=Path, required=True)
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    for path in (HERE / "page").iterdir():
        shutil.copy(path, args.out)
    shutil.copy(args.engine, args.out / "engine.wasm")
    for name in PYODIDE:
        shutil.copy(args.pyodide / name, args.out)
    (args.out / "python.json").write_text(json.dumps(python(args.wheels)))
    files = [{"name": name, "size": (args.out / name).stat().st_size} for name in MEASURED]
    (args.out / "files.js").write_text(f"const FILES = {json.dumps(files)};\n")
    for path in sorted(args.out.iterdir()):
        print(f"{path.stat().st_size:>10,}  {path.name}")


if __name__ == "__main__":
    main()
