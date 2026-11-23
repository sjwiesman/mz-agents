"""Run the independent v2 checks after build.py has installed local bindings."""

import os
import subprocess
import sys
from pathlib import Path

root = Path(__file__).resolve().parent
repo = root.parent
env = {**os.environ, "PYTHONPATH": str(root / "python"), "PYO3_PYTHON": sys.executable}
commands = [
    ["cargo", "fmt", "--manifest-path", str(root / "Cargo.toml"), "--all", "--check"],
    [
        "cargo",
        "clippy",
        "--manifest-path",
        str(root / "Cargo.toml"),
        "--workspace",
        "--all-targets",
        "--offline",
        "--",
        "-D",
        "warnings",
    ],
    ["cargo", "test", "--manifest-path", str(root / "Cargo.toml"), "-p", "mz-agents-core", "--offline"],
    ["ruff", "check", str(root)],
    ["ruff", "format", "--check", str(root)],
    ["ruff", "check", "--select", "C901", str(root / "python")],
    [sys.executable, "-m", "pytest", "-c", str(root / "python/pyproject.toml"), str(root / "python/tests"), "-q"],
    ["npm", "test", "--prefix", str(root / "typescript")],
]
for command in commands:
    subprocess.run(command, cwd=repo, env=env, check=True)
