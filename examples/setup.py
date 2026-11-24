"""Creates an example's world tables, for running it as real processes.

    python -m examples.setup refunds [--url URL]

The URL defaults to $MZ_URL. The tables are the demo's SETUP SQL.
"""

from __future__ import annotations

import argparse
import importlib
from pathlib import Path

import psycopg

from examples.harness import MZ_URL
from mz_agents.runtime.sqltext import statements

EXAMPLES = sorted(p.parent.name for p in Path(__file__).parent.glob("*/demo.py"))


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("example", choices=EXAMPLES)
    parser.add_argument("--url", default=MZ_URL)
    args = parser.parse_args()
    sql = getattr(importlib.import_module(f"examples.{args.example}.demo"), "SETUP", "")
    with psycopg.connect(args.url, autocommit=True) as conn:
        for stmt in statements(sql):
            conn.execute(stmt)
    print(f"created the {args.example} tables" if sql.strip() else f"{args.example} needs no tables")


if __name__ == "__main__":
    main()
