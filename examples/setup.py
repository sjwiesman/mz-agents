"""Creates an example's world tables, for running it as real processes.

    python -m examples.setup workflows/refunds [--url URL]

An example is named by its path under `examples/`, or by its bare name when only one
directory has an example of that name. The URL defaults to $MZ_URL. The tables are the
demo's SETUP SQL.
"""

from __future__ import annotations

import argparse
import importlib
from pathlib import Path

import psycopg

from examples.harness import MZ_URL
from mz_workflows.runtime.sqltext import statements

ROOT = Path(__file__).parent
EXAMPLES = sorted(p.parent.relative_to(ROOT).as_posix() for p in ROOT.glob("*/*/demo.py"))


def resolve(name: str) -> str:
    """The example's path under `examples/`, from that path or an unambiguous bare name."""
    if name in EXAMPLES:
        return name
    matches = [e for e in EXAMPLES if e.split("/")[-1] == name]
    if len(matches) == 1:
        return matches[0]
    if matches:
        raise SystemExit(f"error: {name} is ambiguous, pass one of {', '.join(matches)}")
    raise SystemExit(f"error: no example {name}, pass one of {', '.join(EXAMPLES)}")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("example", help="workflows/<name> or agents/<name>")
    parser.add_argument("--url", default=MZ_URL)
    args = parser.parse_args()
    example = resolve(args.example)
    sql = getattr(importlib.import_module(f"examples.{example.replace('/', '.')}.demo"), "SETUP", "")
    with psycopg.connect(args.url, autocommit=True) as conn:
        for stmt in statements(sql):
            conn.execute(stmt)
    print(f"created the {example} tables" if sql.strip() else f"{example} needs no tables")


if __name__ == "__main__":
    main()
